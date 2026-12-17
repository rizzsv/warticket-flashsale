package waitingroom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
)

// QueueHeader carries the admission token (X-Queue-Token) on POST /v1/reservations.
const QueueHeader = "X-Queue-Token"

// claimGrace keeps a used marker a little past the token's expiry, so clock skew cannot reopen it.
const claimGrace = time.Minute

// cleanupTimeout bounds the Redis call that releases or consumes an admission after the request.
const cleanupTimeout = 3 * time.Second

type admissionKey struct{}

// WithAdmission attaches a verified admission to ctx.
func WithAdmission(ctx context.Context, a Admission) context.Context {
	return context.WithValue(ctx, admissionKey{}, a)
}

// AdmissionFromContext returns the admission RequireAdmission verified for this request.
func AdmissionFromContext(ctx context.Context) (Admission, bool) {
	a, ok := ctx.Value(admissionKey{}).(Admission)
	return a, ok
}

// RequireAdmission protects reservation creation (W5-01 step 4). It runs after auth.RequireAuth and rejects
// with 403 a request whose X-Queue-Token is missing, forged, expired, someone else's, or already used. The
// admission is claimed for the request: kept on 201, given back on any other answer so a failed attempt (sold
// out, validation, ...) can be retried. The event match is checked by EventGate once the category's event is
// known.
func RequireAdmission(signer *TokenSigner, store *Store, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			identity, ok := auth.UserFromContext(r.Context())
			if !ok {
				httpx.WriteError(w, log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
				return
			}
			raw := strings.TrimSpace(r.Header.Get(QueueHeader))
			if raw == "" {
				httpx.WriteError(w, log, http.StatusForbidden, "QUEUE_TOKEN_REQUIRED",
					"join the event's waiting room and send the admission token in "+QueueHeader)
				return
			}
			adm, err := signer.Verify(raw)
			switch {
			case errors.Is(err, ErrTokenExpired):
				httpx.WriteError(w, log, http.StatusForbidden, "QUEUE_TOKEN_EXPIRED", "admission token has expired; join the waiting room again")
				return
			case err != nil:
				httpx.WriteError(w, log, http.StatusForbidden, "QUEUE_TOKEN_INVALID", "admission token is not valid")
				return
			case adm.UserID != identity.UserID:
				// Tokens are bound to the user so a place in the queue cannot be shared or sold (W5-01 pitfall).
				httpx.WriteError(w, log, http.StatusForbidden, "QUEUE_TOKEN_INVALID", "admission token belongs to another user")
				return
			}
			claimed, err := store.Claim(r.Context(), adm.ID, time.Until(adm.ExpiresAt)+claimGrace)
			if err != nil {
				// Fail closed: without Redis the token's single use cannot be enforced (and stock lives there).
				log.Error("queue token claim failed", slog.String("admission_id", adm.ID), slog.String("error", err.Error()))
				httpx.WriteError(w, log, http.StatusServiceUnavailable, "QUEUE_UNAVAILABLE", "waiting room is temporarily unavailable")
				return
			}
			if !claimed {
				httpx.WriteError(w, log, http.StatusForbidden, "QUEUE_TOKEN_USED", "admission token was already used for a reservation")
				return
			}

			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r.WithContext(WithAdmission(r.Context(), adm)))

			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), cleanupTimeout)
			defer cancel()
			if ww.Status() == http.StatusCreated {
				if err := store.Consume(ctx, adm); err != nil {
					log.Warn("end used admission failed", slog.String("admission_id", adm.ID), slog.String("error", err.Error()))
				}
				return
			}
			if err := store.Unclaim(ctx, adm.ID); err != nil {
				log.Warn("give back admission failed", slog.String("admission_id", adm.ID), slog.String("error", err.Error()))
			}
		})
	}
}

// EventGate is the reservation check that the verified admission is for the reserved category's event
// (reservation.WithAdmissionCheck). Without an admission in ctx it rejects: the route must run RequireAdmission.
func EventGate(ctx context.Context, eventID uuid.UUID) error {
	adm, ok := AdmissionFromContext(ctx)
	if !ok {
		return fmt.Errorf("%w: no admission", reservation.ErrQueueTokenRejected)
	}
	if adm.EventID != eventID {
		return fmt.Errorf("%w: admission is for another event", reservation.ErrQueueTokenRejected)
	}
	return nil
}
