package ticket

import (
	"bytes"
	"image/png"
	"regexp"
	"testing"
)

var codePattern = regexp.MustCompile(`^[A-Z2-7]{16}$`) // same as chk_tickets_code_format

// Testing (W4-04): length, alphabet and no collision in 100,000 samples.
func TestNewCodeIsSixteenBase32CharsWithoutCollisions(t *testing.T) {
	const samples = 100_000
	seen := make(map[string]struct{}, samples)
	for range samples {
		c, err := NewCode()
		if err != nil {
			t.Fatal(err)
		}
		if len(c) != CodeLength || !codePattern.MatchString(c) {
			t.Fatalf("code %q: want 16 characters of A-Z2-7", c)
		}
		if _, dup := seen[c]; dup {
			t.Fatalf("collision after %d codes: %s", len(seen), c)
		}
		seen[c] = struct{}{}
	}
}

// Every one of the 32 symbols shows up: the generator is not stuck on a subset (e.g. a broken source).
func TestNewCodeUsesTheWholeAlphabet(t *testing.T) {
	used := map[rune]bool{}
	for range 2_000 {
		c, err := NewCode()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range c {
			used[r] = true
		}
	}
	if len(used) != 32 {
		t.Fatalf("%d distinct symbols, want 32", len(used))
	}
}

func TestNewQRPNGIsADecodablePNG(t *testing.T) {
	b, err := NewQRPNG("ABCDEFGHIJKLMNOP")
	if err != nil {
		t.Fatal(err)
	}
	img, err := png.Decode(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	if s := img.Bounds().Size(); s.X != qrSize || s.Y != qrSize {
		t.Fatalf("size %v, want %dx%d", s, qrSize, qrSize)
	}
	if QRContent("ABC") != "WARTICKET:ABC" {
		t.Fatal(QRContent("ABC"))
	}
}
