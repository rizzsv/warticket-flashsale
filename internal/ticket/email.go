package ticket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"net/mail"
	"strings"
	texttemplate "text/template"
	"time"

	"github.com/google/uuid"
	gomail "github.com/wneessen/go-mail"
)

// contentTypePNG is the MIME type of the QR images (go-mail has no constant for it).
const contentTypePNG gomail.ContentType = "image/png"

// Email is the ticket email of one order.
type Email struct {
	To      string
	OrderID uuid.UUID
	Tickets []EmailTicket
}

// EmailTicket is one ticket in the email.
type EmailTicket struct {
	Seq          int32
	Code         string
	EventName    string
	CategoryName string
	QRPNG        []byte
}

// Mailer delivers ticket emails.
type Mailer interface {
	SendTickets(ctx context.Context, e Email) error
}

// SMTPConfig configures SMTPMailer.
type SMTPConfig struct {
	Host string
	Port int
	// From is the sender, "Name <address>" or a bare address.
	From string
	// TLSPolicy is "none", "opportunistic" (STARTTLS when offered) or "mandatory".
	TLSPolicy string
	Timeout   time.Duration
}

// SMTPMailer sends ticket emails over SMTP (Mailpit in development).
type SMTPMailer struct {
	client *gomail.Client
	from   string
}

// NewSMTPMailer returns an SMTPMailer. It does not connect: every send dials, sends and closes.
func NewSMTPMailer(cfg SMTPConfig) (*SMTPMailer, error) {
	if _, err := mail.ParseAddress(cfg.From); err != nil {
		return nil, fmt.Errorf("smtp from %q: %w", cfg.From, err)
	}
	policy, err := tlsPolicy(cfg.TLSPolicy)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	client, err := gomail.NewClient(cfg.Host, gomail.WithPort(cfg.Port), gomail.WithTLSPolicy(policy),
		gomail.WithTimeout(timeout))
	if err != nil {
		return nil, fmt.Errorf("smtp client: %w", err)
	}
	return &SMTPMailer{client: client, from: cfg.From}, nil
}

func tlsPolicy(s string) (gomail.TLSPolicy, error) {
	switch strings.ToLower(s) {
	case "none":
		return gomail.NoTLS, nil
	case "", "opportunistic":
		return gomail.TLSOpportunistic, nil
	case "mandatory":
		return gomail.TLSMandatory, nil
	default:
		return 0, fmt.Errorf("smtp tls policy %q: want none, opportunistic or mandatory", s)
	}
}

// SendTickets sends e.
func (m *SMTPMailer) SendTickets(ctx context.Context, e Email) error {
	msg, err := buildMessage(m.from, e)
	if err != nil {
		return err
	}
	if err := m.client.DialAndSendWithContext(ctx, msg); err != nil {
		return fmt.Errorf("smtp send: %w", err)
	}
	return nil
}

// emailMessageID is stable per order, so a resent email (at-least-once) is recognisably the same message.
func emailMessageID(orderID uuid.UUID) string {
	return "tickets." + orderID.String() + "@warticket.local"
}

// qrContentID is the id the HTML refers to as cid:<id> (htmlEmail spells it out, so the scheme stays static
// for html/template); the Content-ID header carries it in angle brackets (RFC 2392).
func qrContentID(t EmailTicket) string { return fmt.Sprintf("qr-%d@warticket.local", t.Seq) }

func qrFileName(t EmailTicket) string { return fmt.Sprintf("tiket-%d-%s.png", t.Seq, t.Code) }

func buildMessage(from string, e Email) (*gomail.Msg, error) {
	if len(e.Tickets) == 0 {
		return nil, errors.New("ticket email without tickets")
	}
	html, text, err := renderEmail(e)
	if err != nil {
		return nil, err
	}
	msg := gomail.NewMsg()
	if err := msg.From(from); err != nil {
		return nil, fmt.Errorf("email from: %w", err)
	}
	if err := msg.To(e.To); err != nil {
		return nil, fmt.Errorf("email to: %w", err)
	}
	msg.Subject(emailSubject(e))
	msg.SetMessageIDWithValue(emailMessageID(e.OrderID))
	msg.SetDate()
	msg.SetBodyString(gomail.TypeTextPlain, text)
	msg.AddAlternativeString(gomail.TypeTextHTML, html)
	for _, t := range e.Tickets {
		// Inline for the HTML body, and as an attachment to save or print.
		if err := msg.EmbedReader(qrFileName(t), bytes.NewReader(t.QRPNG), gomail.WithFileContentID("<"+qrContentID(t)+">"),
			gomail.WithFileContentType(contentTypePNG)); err != nil {
			return nil, fmt.Errorf("embed qr: %w", err)
		}
		if err := msg.AttachReader(qrFileName(t), bytes.NewReader(t.QRPNG),
			gomail.WithFileContentType(contentTypePNG)); err != nil {
			return nil, fmt.Errorf("attach qr: %w", err)
		}
	}
	return msg, nil
}

func emailSubject(e Email) string {
	return fmt.Sprintf("E-tiket kamu (%d tiket) - order %s", len(e.Tickets), e.OrderID.String()[:8])
}

type emailView struct {
	OrderID string
	Tickets []EmailTicket
}

func renderEmail(e Email) (html, text string, err error) {
	v := emailView{OrderID: e.OrderID.String(), Tickets: e.Tickets}
	var hb, tb bytes.Buffer
	if err := htmlEmail.Execute(&hb, v); err != nil {
		return "", "", fmt.Errorf("render html email: %w", err)
	}
	if err := textEmail.Execute(&tb, v); err != nil {
		return "", "", fmt.Errorf("render text email: %w", err)
	}
	return hb.String(), tb.String(), nil
}

var htmlEmail = htmltemplate.Must(htmltemplate.New("html").Parse(`<!DOCTYPE html>
<html lang="id">
<body style="margin:0;padding:24px;background:#f4f4f5;font-family:Arial,Helvetica,sans-serif;color:#18181b">
<div style="max-width:560px;margin:0 auto;background:#ffffff;border-radius:8px;padding:24px">
<h1 style="font-size:20px;margin:0 0 8px">Pembayaran diterima. Ini e-tiket kamu.</h1>
<p style="margin:0 0 16px;color:#52525b">Order <code>{{.OrderID}}</code> &middot; {{len .Tickets}} tiket</p>
{{range .Tickets}}<table role="presentation" style="width:100%;border:1px solid #e4e4e7;border-radius:8px;margin:0 0 12px">
<tr>
<td style="width:180px;padding:12px"><img src="cid:qr-{{.Seq}}@warticket.local" width="160" height="160" alt="QR tiket {{.Code}}"></td>
<td style="padding:12px;vertical-align:top">
<div style="font-weight:bold;font-size:16px">{{.EventName}}</div>
<div style="color:#52525b;margin:4px 0 12px">{{.CategoryName}} &middot; tiket {{.Seq}}</div>
<div style="font-size:12px;color:#71717a">Kode tiket</div>
<div style="font-family:monospace;font-size:18px;letter-spacing:1px">{{.Code}}</div>
</td>
</tr>
</table>
{{end}}<p style="margin:16px 0 0;color:#52525b">Tunjukkan QR atau kode tiket di pintu masuk. Satu kode berlaku untuk satu orang.</p>
</div>
</body>
</html>
`))

var textEmail = texttemplate.Must(texttemplate.New("text").Parse(`Pembayaran diterima. Ini e-tiket kamu.

Order {{.OrderID}} - {{len .Tickets}} tiket
{{range .Tickets}}
Tiket {{.Seq}}: {{.EventName}} - {{.CategoryName}}
Kode: {{.Code}}
{{end}}
Tunjukkan QR (lampiran) atau kode tiket di pintu masuk. Satu kode berlaku untuk satu orang.
`))
