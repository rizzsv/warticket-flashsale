package ticket

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func sampleEmail() Email {
	return Email{To: "buyer@example.com", OrderID: uuid.MustParse("6f1c2d3e-0000-4000-8000-000000000001"), Tickets: []EmailTicket{
		{Seq: 1, Code: "AAAABBBBCCCCDDDD", EventName: `Konser <script>alert(1)</script>`, CategoryName: "VIP", QRPNG: []byte("png-1")},
		{Seq: 2, Code: "EEEEFFFFGGGGHHHH", EventName: "Konser", CategoryName: "VIP", QRPNG: []byte("png-2")},
	}}
}

func TestRenderEmailListsCodesAndEscapesNames(t *testing.T) {
	html, text, err := renderEmail(sampleEmail())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"AAAABBBBCCCCDDDD", "EEEEFFFFGGGGHHHH", `src="cid:qr-1@warticket.local"`, `src="cid:qr-2@warticket.local"`,
		"&lt;script&gt;", "6f1c2d3e-0000-4000-8000-000000000001", "2 tiket"} {
		if !strings.Contains(html, want) {
			t.Errorf("html lacks %q", want)
		}
	}
	if strings.Contains(html, "<script>") || strings.Contains(html, "ZgotmplZ") {
		t.Error("html is not escaped correctly")
	}
	for _, want := range []string{"Kode: AAAABBBBCCCCDDDD", "Kode: EEEEFFFFGGGGHHHH"} {
		if !strings.Contains(text, want) {
			t.Errorf("text lacks %q", want)
		}
	}
}

func TestBuildMessageEmbedsAndAttachesEachQR(t *testing.T) {
	msg, err := buildMessage("WarTicket <tiket@warticket.local>", sampleEmail())
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if _, err := msg.WriteTo(&b); err != nil {
		t.Fatal(err)
	}
	raw := strings.ReplaceAll(b.String(), "\r\n ", " ") // unfold headers (RFC 5322 §2.2.3)
	raw = strings.ReplaceAll(raw, "Content-Id:", "Content-ID:")
	if !regexp.MustCompile(`Message-ID:\s+<tickets\.6f1c2d3e-0000-4000-8000-000000000001@warticket\.local>`).MatchString(raw) {
		t.Error("message lacks the per-order Message-ID")
	}
	for _, want := range []string{"To: <buyer@example.com>", "Content-ID: <qr-1@warticket.local>", "Content-ID: <qr-2@warticket.local>",
		`filename="tiket-1-AAAABBBBCCCCDDDD.png"`, "image/png", "multipart/alternative"} {
		if !strings.Contains(raw, want) {
			t.Errorf("message lacks %q", want)
		}
	}
	if n := strings.Count(raw, "Content-Disposition: attachment"); n != 2 {
		t.Errorf("%d attachments, want 2", n)
	}
}

func TestBuildMessageRefusesNoTickets(t *testing.T) {
	if _, err := buildMessage("tiket@warticket.local", Email{To: "a@b.c", OrderID: uuid.New()}); err == nil {
		t.Fatal("want error")
	}
}

func TestNewSMTPMailerValidates(t *testing.T) {
	if _, err := NewSMTPMailer(SMTPConfig{Host: "localhost", Port: 1025, From: "nope"}); err == nil {
		t.Error("bad from accepted")
	}
	if _, err := NewSMTPMailer(SMTPConfig{Host: "localhost", Port: 1025, From: "a@b.c", TLSPolicy: "starttls"}); err == nil {
		t.Error("bad tls policy accepted")
	}
	for _, p := range []string{"none", "opportunistic", "mandatory", ""} {
		if _, err := NewSMTPMailer(SMTPConfig{Host: "localhost", Port: 1025, From: "a@b.c", TLSPolicy: p}); err != nil {
			t.Errorf("policy %q: %v", p, err)
		}
	}
}

// A send to a closed port fails promptly with an error (no panic, no hang).
func TestSMTPMailerReportsConnectionFailure(t *testing.T) {
	m, err := NewSMTPMailer(SMTPConfig{Host: "127.0.0.1", Port: 1, From: "a@b.c", TLSPolicy: "none"})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SendTickets(context.Background(), sampleEmail()); err == nil {
		t.Fatal("send to a closed port succeeded")
	}
}
