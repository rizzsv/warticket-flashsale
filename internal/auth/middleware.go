package auth

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

type identityContextKey struct{}

// WithUser attaches an authenticated Identity to ctx.
func WithUser(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, identityContextKey{}, id)
}

// UserFromContext retrieves the authenticated Identity from ctx.
func UserFromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityContextKey{}).(Identity)
	return id, ok
}

// RequireAuth validates the Authorization: Bearer <jwt> header and injects Identity into the request context.
func RequireAuth(tokens *TokenManager, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw := strings.TrimSpace(r.Header.Get("Authorization"))
			if raw == "" {
				httpx.WriteError(w, log, http.StatusUnauthorized, "UNAUTHORIZED", "missing authorization header")
				return
			}

			parts := strings.SplitN(raw, " ", 2)
			if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || strings.TrimSpace(parts[1]) == "" {
				httpx.WriteError(w, log, http.StatusUnauthorized, "UNAUTHORIZED", "invalid authorization header format")
				return
			}

			identity, err := tokens.Verify(strings.TrimSpace(parts[1]))
			if err != nil {
				httpx.WriteError(w, log, http.StatusUnauthorized, "UNAUTHORIZED", "invalid or expired token")
				return
			}

			next.ServeHTTP(w, r.WithContext(WithUser(r.Context(), identity)))
		})
	}
}

// RequireRole ensures the authenticated user in context has the required role, otherwise returning 403.
func RequireRole(role string, log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			identity, ok := UserFromContext(r.Context())
			if !ok {
				httpx.WriteError(w, log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
				return
			}
			if identity.Role != role {
				httpx.WriteError(w, log, http.StatusForbidden, "FORBIDDEN", "insufficient permissions")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
