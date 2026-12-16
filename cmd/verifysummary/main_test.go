package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/report"
)

func TestPrint(t *testing.T) {
	var b bytes.Buffer
	if ok, err := printComparison(&b, report.Comparison{Rows: 3}); err != nil || !ok || !strings.HasPrefix(b.String(), "OK:") {
		t.Fatalf("match: %q", b.String())
	}
	b.Reset()
	cmp := report.Comparison{Rows: 2, Mismatches: []report.Mismatch{{EventID: uuid.New(), CategoryID: uuid.New(),
		DirectTicketsSold: 5, SummaryTicketsSold: 4, DirectRevenueIDR: 500, SummaryRevenueIDR: 400, DirectOrdersCount: 2, SummaryOrdersCount: 1}}}
	if ok, err := printComparison(&b, cmp); err != nil || ok || !strings.Contains(b.String(), "MISMATCH: 1 of 2") ||
		!strings.Contains(b.String(), "5/4") || !strings.Contains(b.String(), "500/400") {
		t.Fatalf("mismatch: %q", b.String())
	}
}
