// Package ticket issues e-tickets for paid orders (W4-04): the order.paid.ticket consumer creates the tickets
// and emails them, the order.paid.confirm consumer records the confirmation, and GET /v1/orders/{id}/tickets
// shows them to the buyer. Both consumers are idempotent receivers: delivery is at-least-once (outbox relay),
// so the same message may arrive more than once.
package ticket

import (
	"crypto/rand"
	"encoding/base32"
	"fmt"

	qrcode "github.com/skip2/go-qrcode"
)

const (
	// CodeLength is the length of a ticket code: 10 random bytes (80 bits) in base32.
	CodeLength = 16
	codeBytes  = 10
	// qrSize is the QR image width and height in pixels.
	qrSize = 256
	// qrPrefix namespaces the QR content so a gate scanner can tell a ticket from any other QR code.
	qrPrefix = "WARTICKET:"
)

var codeEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// NewCode returns a random ticket code: 80 bits from crypto/rand in base32 (A–Z, 2–7), 16 characters.
// Codes are unguessable; uniqueness is enforced by uq_tickets_code.
func NewCode() (string, error) {
	var b [codeBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("ticket code: %w", err)
	}
	return codeEncoding.EncodeToString(b[:]), nil
}

// QRContent is what a ticket's QR code encodes.
func QRContent(code string) string { return qrPrefix + code }

// NewQRPNG renders the ticket's QR code as a PNG.
func NewQRPNG(code string) ([]byte, error) {
	png, err := qrcode.Encode(QRContent(code), qrcode.Medium, qrSize)
	if err != nil {
		return nil, fmt.Errorf("ticket qr: %w", err)
	}
	return png, nil
}
