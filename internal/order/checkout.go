package order

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
)

const (
	// DefaultPaymentTTL is how long a PENDING_PAYMENT order waits for payment when not configured.
	DefaultPaymentTTL = 15 * time.Minute

	persistPaymentRefTimeout = 5 * time.Second
)

var (
	// ErrReservationNotFound means the reservation does not exist or belongs to another user.
	ErrReservationNotFound = errors.New("reservation not found")
	// ErrReservationExpired means the reservation hold (or the resumed order's payment window) has passed.
	ErrReservationExpired = errors.New("reservation expired")
	// ErrAlreadyCheckedOut means an order already exists for the reservation (one order per reservation).
	ErrAlreadyCheckedOut = errors.New("reservation already checked out")
	// ErrReservationNotActive means the reservation was cancelled and can no longer be checked out.
	ErrReservationNotActive = errors.New("reservation is not active")
	// ErrOrderNotPayable means the order left PENDING_PAYMENT before its payment reference was stored.
	ErrOrderNotPayable = errors.New("order is no longer payable")
)

// PaymentUnavailableError reports that the order was committed but the payment intent could not be
// created. Retrying checkout with the same Idempotency-Key resumes this order.
type PaymentUnavailableError struct {
	OrderID uuid.UUID
	Err     error
}

func (e *PaymentUnavailableError) Error() string {
	return fmt.Sprintf("create payment intent for order %s: %v", e.OrderID, e.Err)
}

// Unwrap exposes the underlying gateway error.
func (e *PaymentUnavailableError) Unwrap() error { return e.Err }

// CheckoutResult is the 201 response body of POST /v1/checkout.
type CheckoutResult struct {
	OrderID    uuid.UUID `json:"order_id"`
	Status     Status    `json:"status"`
	Amount     int64     `json:"amount"`
	PaymentRef *string   `json:"payment_ref"`
	PayBefore  time.Time `json:"pay_before"`
}

// CheckoutConfig configures CheckoutService.
type CheckoutConfig struct {
	// PaymentTTL is the payment window granted to a new order (pay_before = now + PaymentTTL).
	PaymentTTL time.Duration
	// CallbackURL is the webhook URL handed to the gateway with every payment intent.
	CallbackURL string
}

// CheckoutService converts a HELD reservation into a PENDING_PAYMENT order in one database transaction
// and then, after commit, requests a payment intent from the gateway.
type CheckoutService struct {
	repo        Repository
	txPool      postgres.Beginner
	payments    payment.Client
	paymentTTL  time.Duration
	callbackURL string
	nowFn       func() time.Time
	log         *slog.Logger
	// writeEvent writes order.created in the checkout transaction (W4-02); outbox.Add in production.
	writeEvent outbox.Writer
}

// NewCheckoutService constructs a CheckoutService.
func NewCheckoutService(repo Repository, txPool postgres.Beginner, payments payment.Client, cfg CheckoutConfig, log *slog.Logger) *CheckoutService {
	if cfg.PaymentTTL <= 0 {
		cfg.PaymentTTL = DefaultPaymentTTL
	}
	if log == nil {
		log = slog.Default()
	}
	return &CheckoutService{
		repo:        repo,
		txPool:      txPool,
		payments:    payments,
		paymentTTL:  cfg.PaymentTTL,
		callbackURL: cfg.CallbackURL,
		nowFn:       time.Now,
		log:         log,
		writeEvent:  outbox.Add,
	}
}

// Checkout turns reservationID (owned by userID) into an order. checkoutKey is the request's
// Idempotency-Key; it is stored on the order so a retry with the same key can resume an order whose
// payment intent failed. A different key for an already checked-out reservation gets ErrAlreadyCheckedOut.
//
// Stock is not touched here: the units decremented in Redis at reservation time stay held by the order
// until it is PAID (sold in PostgreSQL), FAILED, or EXPIRED (returned to Redis).
func (s *CheckoutService) Checkout(ctx context.Context, userID, reservationID uuid.UUID, checkoutKey string) (CheckoutResult, error) {
	now := s.nowFn().UTC()

	var ord Order
	err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
		var txErr error
		ord, txErr = s.convertInTx(ctx, tx, s.repo.WithTx(tx), userID, reservationID, checkoutKey, now)
		return txErr
	})
	if err != nil {
		return CheckoutResult{}, err
	}

	// The transaction is committed and its row locks are released. Only now talk to the gateway.
	if ord.PaymentRef == nil {
		ord, err = s.attachPaymentIntent(ctx, ord)
		if err != nil {
			return CheckoutResult{}, err
		}
	}
	return toCheckoutResult(ord), nil
}

// convertInTx runs inside the checkout transaction. It must not perform any network call other than to
// PostgreSQL on tx.
func (s *CheckoutService) convertInTx(
	ctx context.Context,
	tx pgx.Tx,
	repo Repository,
	userID, reservationID uuid.UUID,
	checkoutKey string,
	now time.Time,
) (Order, error) {
	resv, err := repo.LockReservationForCheckout(ctx, reservationID, userID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Order{}, ErrReservationNotFound
		}
		return Order{}, err
	}

	switch reservation.Status(resv.Status) {
	case reservation.StatusHeld:
		// Checked below.
	case reservation.StatusExpired:
		return Order{}, ErrReservationExpired
	case reservation.StatusConverted:
		return s.resumableOrder(ctx, repo, resv.ID, userID, checkoutKey, now)
	default:
		return Order{}, ErrReservationNotActive
	}

	// The sweeper may not have run yet: the deadline itself decides, under the row lock.
	if !resv.ExpiresAt.After(now) {
		return Order{}, ErrReservationExpired
	}

	pricing, err := repo.GetCategoryPricing(ctx, resv.CategoryID)
	if err != nil {
		return Order{}, fmt.Errorf("load category pricing: %w", err)
	}
	if resv.Qty <= 0 || pricing.PriceIDR < 0 || pricing.PriceIDR > math.MaxInt64/int64(resv.Qty) {
		return Order{}, fmt.Errorf("invalid pricing for reservation %s: qty=%d price=%d", resv.ID, resv.Qty, pricing.PriceIDR)
	}

	created, err := repo.CreateOrder(ctx, CreateOrderInput{
		ID:            uuid.New(),
		UserID:        userID,
		ReservationID: resv.ID,
		TotalIDR:      int64(resv.Qty) * pricing.PriceIDR,
		PayBefore:     now.Add(s.paymentTTL),
		CheckoutKey:   checkoutKey,
	})
	if err != nil {
		if errors.Is(err, ErrDuplicateReservation) {
			return Order{}, ErrAlreadyCheckedOut
		}
		return Order{}, err
	}

	if _, err := repo.CreateOrderItem(ctx, CreateOrderItemInput{
		ID:           uuid.New(),
		OrderID:      created.ID,
		CategoryID:   resv.CategoryID,
		Qty:          resv.Qty,
		UnitPriceIDR: pricing.PriceIDR,
	}); err != nil {
		return Order{}, err
	}

	converted, err := repo.MarkReservationConverted(ctx, resv.ID)
	if err != nil {
		return Order{}, err
	}
	if !converted {
		// Impossible while we hold the row lock; refuse rather than create an orphan order.
		return Order{}, fmt.Errorf("reservation %s left HELD while locked", resv.ID)
	}
	// Same transaction: the order and its order.created event commit or roll back together. A resumed
	// order (resumableOrder) already has its event and writes none.
	if err := s.writeEvent(ctx, tx, newOrderCreatedEvent(created, resv, pricing.PriceIDR)); err != nil {
		return Order{}, fmt.Errorf("write order.created: %w", err)
	}
	return created, nil
}

// resumableOrder decides what a checkout of an already CONVERTED reservation means. Only the request
// that created the order (same Idempotency-Key, same user) may resume it, and only while it is payable.
func (s *CheckoutService) resumableOrder(
	ctx context.Context,
	repo Repository,
	reservationID, userID uuid.UUID,
	checkoutKey string,
	now time.Time,
) (Order, error) {
	existing, err := repo.GetOrderByReservationID(ctx, reservationID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Order{}, fmt.Errorf("converted reservation %s has no order", reservationID)
		}
		return Order{}, err
	}
	if checkoutKey == "" || existing.CheckoutKey != checkoutKey || existing.UserID != userID {
		return Order{}, ErrAlreadyCheckedOut
	}
	if existing.Status != StatusPendingPayment {
		return Order{}, ErrAlreadyCheckedOut
	}
	if !existing.PayBefore.After(now) {
		return Order{}, ErrReservationExpired
	}
	return existing, nil
}

// attachPaymentIntent asks the gateway for a payment reference and stores it on the order.
func (s *CheckoutService) attachPaymentIntent(ctx context.Context, ord Order) (Order, error) {
	intent, err := s.payments.CreateIntent(ctx, payment.IntentRequest{
		OrderID:     ord.ID,
		AmountIDR:   ord.TotalIDR,
		CallbackURL: s.callbackURL,
	})
	if err != nil {
		s.log.Warn("payment intent creation failed; order kept PENDING_PAYMENT for retry",
			slog.String("order_id", ord.ID.String()),
			slog.String("error", err.Error()),
		)
		return Order{}, &PaymentUnavailableError{OrderID: ord.ID, Err: err}
	}

	// The intent exists at the gateway now; persist the reference even if the client went away.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistPaymentRefTimeout)
	defer cancel()

	updated, err := s.repo.SetPaymentRef(persistCtx, ord.ID, intent.PaymentRef)
	if err != nil {
		if errors.Is(err, ErrNotPending) {
			return s.settledByWebhook(persistCtx, ord.ID, intent.PaymentRef)
		}
		return Order{}, fmt.Errorf("store payment ref: %w", err)
	}
	return updated, nil
}

// settledByWebhook handles the race where the payment webhook (W3-04) reached the order before checkout
// stored the reference: the webhook attached the same reference and already moved the order on. That is a
// successful checkout whose order is simply further along; any other state means the order is not payable.
func (s *CheckoutService) settledByWebhook(ctx context.Context, orderID uuid.UUID, paymentRef string) (Order, error) {
	current, err := s.repo.GetOrderByID(ctx, orderID)
	if err != nil {
		return Order{}, fmt.Errorf("reload order after payment ref conflict: %w", err)
	}
	if current.PaymentRef != nil && *current.PaymentRef == paymentRef {
		return current, nil
	}
	return Order{}, ErrOrderNotPayable
}

func toCheckoutResult(o Order) CheckoutResult {
	return CheckoutResult{
		OrderID:    o.ID,
		Status:     o.Status,
		Amount:     o.TotalIDR,
		PaymentRef: o.PaymentRef,
		PayBefore:  o.PayBefore.UTC(),
	}
}
