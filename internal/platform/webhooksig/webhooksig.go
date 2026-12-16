// Package webhooksig signs and verifies payment webhooks with HMAC-SHA256.
//
// The signed message is `timestamp + "." + rawBody`, where timestamp is the decimal Unix time in seconds
// sent in X-Timestamp. Binding the timestamp into the MAC lets the receiver reject replays of an old,
// correctly signed request once it falls outside the tolerance window. Verification always works on the raw
// request bytes (never on re-marshalled JSON) and compares MACs in constant time with hmac.Equal.
package webhooksig

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"time"
)

const (
	// HeaderSignature carries hex(hmac_sha256(secret, timestamp + "." + body)).
	HeaderSignature = "X-Signature"
	// HeaderTimestamp carries the signing time as decimal Unix seconds.
	HeaderTimestamp = "X-Timestamp"
	// DefaultTolerance is the maximum allowed distance between the signing time and the receiver's clock.
	DefaultTolerance = 5 * time.Minute
	// MinSecretBytes is the minimum shared-secret length accepted by NewSigner (256 bits).
	MinSecretBytes = 32

	signatureHexLen = sha256.Size * 2
	// maxTimestampLen bounds the header before parsing; Unix seconds fit in 11 digits until year 5138.
	maxTimestampLen = 12
)

var (
	// ErrSecretTooShort is returned when the shared secret is shorter than MinSecretBytes.
	ErrSecretTooShort = errors.New("webhook secret must be at least 32 bytes")
	// ErrMissingHeader is returned when X-Signature or X-Timestamp is absent.
	ErrMissingHeader = errors.New("missing webhook signature header")
	// ErrMalformed is returned when a header is not in the expected format.
	ErrMalformed = errors.New("malformed webhook signature header")
	// ErrStale is returned when the timestamp is outside the tolerance window (too old or in the future).
	ErrStale = errors.New("webhook timestamp outside tolerance")
	// ErrBadSignature is returned when the MAC does not match.
	ErrBadSignature = errors.New("webhook signature mismatch")
)

// Signer signs and verifies webhook payloads with one shared secret.
type Signer struct {
	secret    []byte
	tolerance time.Duration
}

// NewSigner returns a Signer. tolerance <= 0 means DefaultTolerance.
func NewSigner(secret string, tolerance time.Duration) (*Signer, error) {
	if len(secret) < MinSecretBytes {
		return nil, ErrSecretTooShort
	}
	if tolerance <= 0 {
		tolerance = DefaultTolerance
	}
	return &Signer{secret: []byte(secret), tolerance: tolerance}, nil
}

// Sign returns the X-Timestamp and X-Signature header values for body signed at t.
func (s *Signer) Sign(t time.Time, body []byte) (timestamp, signature string) {
	timestamp = strconv.FormatInt(t.Unix(), 10)
	return timestamp, hex.EncodeToString(s.mac(timestamp, body))
}

// Verify checks the headers against the raw body at time now. It returns nil only when the timestamp is
// within tolerance and the signature matches.
func (s *Signer) Verify(timestamp, signature string, body []byte, now time.Time) error {
	if timestamp == "" || signature == "" {
		return ErrMissingHeader
	}
	if len(timestamp) > maxTimestampLen || len(signature) != signatureHexLen {
		return ErrMalformed
	}
	unix, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || unix <= 0 || strconv.FormatInt(unix, 10) != timestamp {
		// The canonical form check rejects "+123" or "0123": the MAC covers the exact header bytes, and a
		// second spelling of the same instant would otherwise verify as a different message.
		return ErrMalformed
	}
	given, err := hex.DecodeString(signature)
	if err != nil {
		return ErrMalformed
	}
	if !hmac.Equal(given, s.mac(timestamp, body)) {
		return ErrBadSignature
	}
	skew := now.Sub(time.Unix(unix, 0))
	if skew > s.tolerance || skew < -s.tolerance {
		return ErrStale
	}
	return nil
}

func (s *Signer) mac(timestamp string, body []byte) []byte {
	m := hmac.New(sha256.New, s.secret)
	// hash.Hash.Write is documented to never return an error.
	m.Write([]byte(timestamp))
	m.Write([]byte{'.'})
	m.Write(body)
	return m.Sum(nil)
}
