package reservation

import "errors"

// MaxQtyPerUser is the maximum ticket quantity a single user may hold per reservation.
const MaxQtyPerUser int32 = 4

var (
	// ErrInvalidQty indicates requested quantity is outside [1, MaxQtyPerUser].
	ErrInvalidQty = errors.New("quantity must be between 1 and 4")
	// ErrEventNotOnSale indicates the event is not published or outside its sale window.
	ErrEventNotOnSale = errors.New("event is not currently on sale")
	// ErrReservationInProgress indicates another concurrent reservation request by the same user is active.
	ErrReservationInProgress = errors.New("reservation request is already in progress")
	// ErrSoldOut indicates insufficient remaining stock for the ticket category.
	ErrSoldOut = errors.New("ticket category is sold out")
	// ErrForbidden indicates the authenticated user does not own the target reservation.
	ErrForbidden = errors.New("forbidden: reservation belongs to another user")
	// ErrInvalidTransition indicates the requested state change is not allowed from the current state.
	ErrInvalidTransition = errors.New("invalid reservation state transition")
	// ErrQueueTokenRejected indicates the waiting room admission does not cover this reservation (W5-01).
	ErrQueueTokenRejected = errors.New("queue token does not admit this reservation")
)

// CanTransition reports whether moving from state `from` to `to` is allowed by the reservation state machine.
func CanTransition(from, to Status) bool {
	if from != StatusHeld {
		return false
	}
	return to == StatusConverted || to == StatusReleased || to == StatusExpired
}
