// Command verifysummary compares the sales read model (sales_summary, W4-05) with a direct count over PAID
// orders and exits 1 when they differ. Run it after the queues have drained, e.g. after a load test:
//
//	make verify-summary
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/report"
)

func main() {
	ok, err := run(os.Stdout)
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify-summary: %v\n", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

func run(out io.Writer) (bool, error) {
	cfg, err := config.Load()
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := postgres.New(ctx, postgres.Config{
		URL: cfg.DatabaseURL, MaxConns: 2, MinConns: 0, MaxConnLifetime: cfg.DBMaxConnLifetime, PingTimeout: cfg.DBPingTimeout,
	})
	if err != nil {
		return false, err
	}
	defer pool.Close()

	cmp, err := report.NewStore(pool).Compare(ctx)
	if err != nil {
		return false, err
	}
	return printComparison(out, cmp)
}

// printComparison writes the result and reports whether the read model matches.
func printComparison(out io.Writer, cmp report.Comparison) (bool, error) {
	var b strings.Builder
	ok := len(cmp.Mismatches) == 0
	if ok {
		b.WriteString(fmt.Sprintf("OK: sales_summary matches PAID orders (%d event/category rows)\n", cmp.Rows))
	} else {
		b.WriteString(fmt.Sprintf("MISMATCH: %d of %d event/category rows differ (orders = direct count, summary = read model)\n",
			len(cmp.Mismatches), cmp.Rows))
		b.WriteString(fmt.Sprintf("%-36s  %-36s  %-22s  %-26s  %s\n", "EVENT", "CATEGORY", "TICKETS orders/summary",
			"REVENUE orders/summary", "ORDERS orders/summary"))
		for _, m := range cmp.Mismatches {
			b.WriteString(fmt.Sprintf("%-36s  %-36s  %-22s  %-26s  %s\n", m.EventID, m.CategoryID,
				fmt.Sprintf("%d/%d", m.DirectTicketsSold, m.SummaryTicketsSold),
				fmt.Sprintf("%d/%d", m.DirectRevenueIDR, m.SummaryRevenueIDR),
				fmt.Sprintf("%d/%d", m.DirectOrdersCount, m.SummaryOrdersCount)))
		}
	}
	_, err := io.WriteString(out, b.String())
	return ok, err
}
