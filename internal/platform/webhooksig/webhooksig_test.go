package webhooksig

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

const testSecret = "0123456789abcdef0123456789abcdef"

func mustSigner(t *testing.T) *Signer {
	t.Helper()
	s, err := NewSigner(testSecret, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The vector was computed independently with Python:
// hmac.new(secret, b"1765881600." + body, hashlib.sha256).hexdigest()
func TestSignMatchesIndependentVector(t *testing.T) {
	s := mustSigner(t)
	ts, sig := s.Sign(time.Unix(1765881600, 0), []byte(`{"event_id":"e1"}`))
	if ts != "1765881600" {
		t.Fatalf("timestamp = %q", ts)
	}
	const want = "c60dafb43f27602d544ee0776d86a26ae15afc8884ad1805f38df77fe87161fa"
	if sig != want {
		t.Fatalf("signature = %s, want %s", sig, want)
	}
}

func TestVerifyAcceptsValidSignatureWithinTolerance(t *testing.T) {
	s := mustSigner(t)
	body := []byte(`{"event_id":"e1","status":"PAID"}`)
	signedAt := time.Unix(1765881600, 0)
	ts, sig := s.Sign(signedAt, body)
	for _, now := range []time.Time{
		signedAt,
		signedAt.Add(DefaultTolerance),  // exactly at the edge, late
		signedAt.Add(-DefaultTolerance), // exactly at the edge, receiver clock behind
	} {
		if err := s.Verify(ts, sig, body, now); err != nil {
			t.Fatalf("Verify at %v: %v", now.Sub(signedAt), err)
		}
	}
}

func TestVerifyRejectsWrongSignature(t *testing.T) {
	s := mustSigner(t)
	body := []byte(`{"event_id":"e1","status":"PAID"}`)
	now := time.Unix(1765881600, 0)
	ts, sig := s.Sign(now, body)
	other, err := NewSigner(strings.Repeat("z", MinSecretBytes), 0)
	if err != nil {
		t.Fatal(err)
	}
	_, foreignSig := other.Sign(now, body)
	flipped := []byte(sig)
	if flipped[0] == 'a' {
		flipped[0] = 'b'
	} else {
		flipped[0] = 'a'
	}

	cases := map[string]struct {
		ts, sig string
		body    []byte
	}{
		"body tampered":            {ts, sig, []byte(`{"event_id":"e1","status":"FAILED"}`)},
		"body re-marshalled":       {ts, sig, []byte(`{"status":"PAID","event_id":"e1"}`)},
		"timestamp swapped":        {strconv.FormatInt(now.Unix()+1, 10), sig, body},
		"signed with other secret": {ts, foreignSig, body},
		"one hex digit flipped":    {ts, string(flipped), body},
		"upper-case hex of other":  {ts, strings.ToUpper(foreignSig), body},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := s.Verify(c.ts, c.sig, c.body, now); !errors.Is(err, ErrBadSignature) {
				t.Fatalf("Verify = %v, want ErrBadSignature", err)
			}
		})
	}
}

func TestVerifyRejectsStaleAndFutureTimestamps(t *testing.T) {
	s := mustSigner(t)
	body := []byte(`{"event_id":"e1"}`)
	signedAt := time.Unix(1765881600, 0)
	ts, sig := s.Sign(signedAt, body)
	for name, now := range map[string]time.Time{
		"replayed 5m1s later":      signedAt.Add(DefaultTolerance + time.Second),
		"replayed an hour later":   signedAt.Add(time.Hour),
		"timestamp 5m1s in future": signedAt.Add(-DefaultTolerance - time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			if err := s.Verify(ts, sig, body, now); !errors.Is(err, ErrStale) {
				t.Fatalf("Verify = %v, want ErrStale", err)
			}
		})
	}
}

func TestVerifyRejectsMissingAndMalformedHeaders(t *testing.T) {
	s := mustSigner(t)
	body := []byte(`{}`)
	now := time.Unix(1765881600, 0)
	ts, sig := s.Sign(now, body)
	cases := map[string]struct {
		ts, sig string
		want    error
	}{
		"no timestamp":           {"", sig, ErrMissingHeader},
		"no signature":           {ts, "", ErrMissingHeader},
		"signature too short":    {ts, sig[:10], ErrMalformed},
		"signature not hex":      {ts, strings.Repeat("g", 64), ErrMalformed},
		"timestamp not a number": {"abc", sig, ErrMalformed},
		"timestamp with plus":    {"+" + ts, sig, ErrMalformed},
		"timestamp leading zero": {"0" + ts, sig, ErrMalformed},
		"timestamp negative":     {"-1", sig, ErrMalformed},
		"timestamp too long":     {strings.Repeat("1", 40), sig, ErrMalformed},
		"timestamp milliseconds": {ts + "000", sig, ErrMalformed},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if err := s.Verify(c.ts, c.sig, body, now); !errors.Is(err, c.want) {
				t.Fatalf("Verify = %v, want %v", err, c.want)
			}
		})
	}
}

func TestNewSignerValidation(t *testing.T) {
	if _, err := NewSigner(strings.Repeat("x", MinSecretBytes-1), 0); !errors.Is(err, ErrSecretTooShort) {
		t.Fatalf("short secret: %v", err)
	}
	s, err := NewSigner(testSecret, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{}`)
	signedAt := time.Unix(1765881600, 0)
	ts, sig := s.Sign(signedAt, body)
	if err := s.Verify(ts, sig, body, signedAt.Add(2*time.Second)); !errors.Is(err, ErrStale) {
		t.Fatalf("custom tolerance not applied: %v", err)
	}
}
