package waitingroom

import (
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

// tokenAudience separates admission tokens from access tokens: an access token has no audience, and an admission
// token has no role, so neither verifies as the other even before the different keys are considered.
const tokenAudience = "warticket-queue"

// keyLabel derives the admission token key from JWT_SECRET (domain separation: one secret to manage, two keys).
const keyLabel = "warticket/queue-token/v1"

var (
	// ErrTokenInvalid means the admission token is malformed, forged, or not an admission token.
	ErrTokenInvalid = errors.New("invalid queue token")
	// ErrTokenExpired means the admission token was valid but its admission has ended.
	ErrTokenExpired = errors.New("queue token expired")
)

// Admission is one user's admission to one event: what an admission token carries.
type Admission struct {
	// ID identifies the admission ("<event>.<n>"); it is the token's jti, so all tokens of one admission are
	// used up by one successful reservation.
	ID        string
	UserID    uuid.UUID
	EventID   uuid.UUID
	ExpiresAt time.Time
}

type tokenClaims struct {
	EventID string `json:"event_id"`
	jwt.RegisteredClaims
}

// TokenSigner issues and verifies admission tokens (HS256).
type TokenSigner struct {
	key    []byte
	issuer string
	nowFn  func() time.Time
}

// NewTokenSigner returns a signer whose key is derived from the access-token secret.
func NewTokenSigner(jwtSecret, issuer string) (*TokenSigner, error) {
	if jwtSecret == "" {
		return nil, errors.New("queue token secret must not be empty")
	}
	if issuer == "" {
		return nil, errors.New("queue token issuer must not be empty")
	}
	mac := hmac.New(sha256.New, []byte(jwtSecret))
	mac.Write([]byte(keyLabel))
	return &TokenSigner{key: mac.Sum(nil), issuer: issuer, nowFn: time.Now}, nil
}

// Issue signs a token for a.
func (s *TokenSigner) Issue(a Admission) (string, error) {
	if a.ID == "" || a.UserID == uuid.Nil || a.EventID == uuid.Nil || a.ExpiresAt.IsZero() {
		return "", errors.New("incomplete admission")
	}
	claims := tokenClaims{
		EventID: a.EventID.String(),
		RegisteredClaims: jwt.RegisteredClaims{
			ID:        a.ID,
			Subject:   a.UserID.String(),
			Issuer:    s.issuer,
			Audience:  jwt.ClaimStrings{tokenAudience},
			IssuedAt:  jwt.NewNumericDate(s.nowFn()),
			ExpiresAt: jwt.NewNumericDate(a.ExpiresAt),
		},
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(s.key)
	if err != nil {
		return "", fmt.Errorf("sign queue token: %w", err)
	}
	return signed, nil
}

// Verify checks the signature, algorithm, issuer, audience and expiry of raw and returns its admission.
func (s *TokenSigner) Verify(raw string) (Admission, error) {
	if raw == "" {
		return Admission{}, ErrTokenInvalid
	}
	var claims tokenClaims
	_, err := jwt.ParseWithClaims(raw, &claims, func(*jwt.Token) (any, error) { return s.key, nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}),
		jwt.WithIssuer(s.issuer),
		jwt.WithAudience(tokenAudience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(s.nowFn),
	)
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return Admission{}, ErrTokenExpired
		}
		return Admission{}, ErrTokenInvalid
	}
	userID, uerr := uuid.Parse(claims.Subject)
	eventID, eerr := uuid.Parse(claims.EventID)
	if uerr != nil || eerr != nil || claims.ID == "" || claims.ExpiresAt == nil {
		return Admission{}, ErrTokenInvalid
	}
	return Admission{ID: claims.ID, UserID: userID, EventID: eventID, ExpiresAt: claims.ExpiresAt.UTC()}, nil
}
