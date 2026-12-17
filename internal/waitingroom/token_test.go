package waitingroom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
)

const testSecret = "unit-test-secret-0123456789abcdef0123456789"

func newSigner(t *testing.T, secret string, now time.Time) *TokenSigner {
	t.Helper()
	s, err := NewTokenSigner(secret, "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	s.nowFn = func() time.Time { return now }
	return s
}

func admission(now time.Time) Admission {
	return Admission{ID: "ev.1", UserID: uuid.New(), EventID: uuid.New(), ExpiresAt: now.Add(5 * time.Minute).Truncate(time.Second)}
}

func TestTokenRoundTrip(t *testing.T) {
	now := time.Now()
	s := newSigner(t, testSecret, now)
	a := admission(now)
	tok, err := s.Issue(a)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Verify(tok)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != a.ID || got.UserID != a.UserID || got.EventID != a.EventID || !got.ExpiresAt.Equal(a.ExpiresAt) {
		t.Fatalf("got %+v, want %+v", got, a)
	}
}

func TestTokenRejections(t *testing.T) {
	now := time.Now()
	s := newSigner(t, testSecret, now)
	a := admission(now)
	valid, err := s.Issue(a)
	if err != nil {
		t.Fatal(err)
	}
	other, err := newSigner(t, "another-secret-0123456789abcdef0123456789", now).Issue(a)
	if err != nil {
		t.Fatal(err)
	}
	expiredTok, err := s.Issue(Admission{ID: a.ID, UserID: a.UserID, EventID: a.EventID, ExpiresAt: now.Add(-time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	// An access token signed with the same secret: no audience, different key.
	tm, err := auth.NewTokenManager(testSecret, "warticket-api", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	access, _, err := tm.Issue(a.UserID, auth.RoleUser)
	if err != nil {
		t.Fatal(err)
	}
	// Signed with the derived key but without the audience: still not an admission token.
	noAud, err := jwt.NewWithClaims(jwt.SigningMethodHS256, tokenClaims{EventID: a.EventID.String(), RegisteredClaims: jwt.RegisteredClaims{
		ID: a.ID, Subject: a.UserID.String(), Issuer: "warticket-api", ExpiresAt: jwt.NewNumericDate(a.ExpiresAt),
	}}).SignedString(s.key)
	if err != nil {
		t.Fatal(err)
	}
	noneAlg, err := jwt.NewWithClaims(jwt.SigningMethodNone, tokenClaims{EventID: a.EventID.String(), RegisteredClaims: jwt.RegisteredClaims{
		ID: a.ID, Subject: a.UserID.String(), Issuer: "warticket-api", Audience: jwt.ClaimStrings{tokenAudience},
		ExpiresAt: jwt.NewNumericDate(a.ExpiresAt),
	}}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(valid, ".")
	tampered := parts[0] + "." + parts[1] + "x." + parts[2]

	for _, tc := range []struct {
		name  string
		token string
		want  error
	}{
		{"empty", "", ErrTokenInvalid},
		{"garbage", "not-a-token", ErrTokenInvalid},
		{"other key", other, ErrTokenInvalid},
		{"tampered payload", tampered, ErrTokenInvalid},
		{"expired", expiredTok, ErrTokenExpired},
		{"access token", access, ErrTokenInvalid},
		{"no audience", noAud, ErrTokenInvalid},
		{"alg none", noneAlg, ErrTokenInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := s.Verify(tc.token); !errors.Is(err, tc.want) {
				t.Fatalf("Verify = %v, want %v", err, tc.want)
			}
		})
	}
}

// An admission token must not work as an access token either.
func TestAdmissionTokenIsNotAnAccessToken(t *testing.T) {
	now := time.Now()
	tok, err := newSigner(t, testSecret, now).Issue(admission(now))
	if err != nil {
		t.Fatal(err)
	}
	tm, err := auth.NewTokenManager(testSecret, "warticket-api", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tm.Verify(tok); err == nil {
		t.Fatal("admission token accepted as an access token")
	}
}

func TestIssueRefusesAnIncompleteAdmission(t *testing.T) {
	now := time.Now()
	s := newSigner(t, testSecret, now)
	full := admission(now)
	for name, a := range map[string]Admission{
		"no id":     {UserID: full.UserID, EventID: full.EventID, ExpiresAt: full.ExpiresAt},
		"no user":   {ID: full.ID, EventID: full.EventID, ExpiresAt: full.ExpiresAt},
		"no event":  {ID: full.ID, UserID: full.UserID, ExpiresAt: full.ExpiresAt},
		"no expiry": {ID: full.ID, UserID: full.UserID, EventID: full.EventID},
	} {
		if _, err := s.Issue(a); err == nil {
			t.Errorf("%s: issued", name)
		}
	}
	if _, err := NewTokenSigner("", "x"); err == nil {
		t.Error("empty secret accepted")
	}
	if _, err := NewTokenSigner("x", ""); err == nil {
		t.Error("empty issuer accepted")
	}
}

func TestEventGate(t *testing.T) {
	ev := uuid.New()
	if err := EventGate(context.Background(), ev); !errors.Is(err, reservation.ErrQueueTokenRejected) {
		t.Fatalf("no admission: %v", err)
	}
	ctx := WithAdmission(context.Background(), Admission{ID: "x.1", UserID: uuid.New(), EventID: uuid.New()})
	if err := EventGate(ctx, ev); !errors.Is(err, reservation.ErrQueueTokenRejected) {
		t.Fatalf("other event: %v", err)
	}
	ctx = WithAdmission(context.Background(), Admission{ID: "x.1", UserID: uuid.New(), EventID: ev})
	if err := EventGate(ctx, ev); err != nil {
		t.Fatalf("same event: %v", err)
	}
}

func TestEstimatedWaitAndRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		pos  int64
		rate int
		want int64
	}{{0, 50, 0}, {1, 50, 1}, {50, 50, 1}, {51, 50, 2}, {1000, 50, 20}, {5, 0, 0}} {
		if got := EstimatedWait(tc.pos, tc.rate); got != tc.want {
			t.Errorf("EstimatedWait(%d, %d) = %d, want %d", tc.pos, tc.rate, got, tc.want)
		}
	}
	for wait, want := range map[int64]int{0: 1, 2: 1, 3: 2, 9: 5, 19: 10, 20: 10, 500: 10} {
		if got := RetryAfter(wait); got != want {
			t.Errorf("RetryAfter(%d) = %d, want %d", wait, got, want)
		}
	}
}
