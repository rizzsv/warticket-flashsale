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

// W5-05: buyers who joined together must not all come back in the same second.
func TestSpreadRetryAfter(t *testing.T) {
	lowest := func(int) int { return 0 }
	highest := func(n int) int { return n - 1 }
	for r, want := range map[int][2]int{1: {1, 1}, 2: {1, 2}, 5: {3, 5}, 10: {5, 10}} {
		if lo, hi := SpreadRetryAfter(r, lowest), SpreadRetryAfter(r, highest); lo != want[0] || hi != want[1] {
			t.Errorf("SpreadRetryAfter(%d) spans [%d, %d], want %v", r, lo, hi, want)
		}
	}
	if got := SpreadRetryAfter(10, nil); got != 10 {
		t.Errorf("without a source of randomness = %d, want 10", got)
	}
	// With the real source: always inside [5, 10], never above the 10 s cap, and actually spread.
	seen := map[int]int{}
	for range 3000 {
		v := SpreadRetryAfter(10, cryptoIntN)
		if v < 5 || v > 10 {
			t.Fatalf("SpreadRetryAfter(10) = %d, outside [5, 10]", v)
		}
		seen[v]++
	}
	for v := 5; v <= 10; v++ {
		if seen[v] < 300 { // expected 500 each
			t.Errorf("value %d seen %d times in 3000: not uniform (%v)", v, seen[v], seen)
		}
	}
}

// The waiting view must hand out the spread value, not the bare one (W5-05).
func TestWaitingViewSpreadsRetryAfter(t *testing.T) {
	far := Place{InQueue: true, Position: 4000} // 80 s at 50/s → RetryAfter 10
	for draw, want := range map[int]int{0: 5, 5: 10} {
		s := &Service{cfg: Config{DefaultAdmitRate: 50}, intn: func(int) int { return draw }}
		v, err := s.view(uuid.New(), uuid.New(), far)
		if err != nil || v.Status != StatusWaiting || v.RetryAfterSeconds != want || v.EstimatedWaitSeconds != 80 {
			t.Errorf("draw %d: %+v, %v; want WAITING, retry_after %d, wait 80", draw, v, err, want)
		}
	}
	near := Place{InQueue: true, Position: 10} // 1 s → always 1
	s := &Service{cfg: Config{DefaultAdmitRate: 50}, intn: func(n int) int { return n - 1 }}
	if v, err := s.view(uuid.New(), uuid.New(), near); err != nil || v.RetryAfterSeconds != 1 {
		t.Errorf("near the head: retry_after %d, %v; want 1", v.RetryAfterSeconds, err)
	}
}
