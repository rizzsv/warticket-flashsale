//go:build integration

package ticket_test

import "sync/atomic"

func addInt(p *int64)        { atomic.AddInt64(p, 1) }
func loadInt(p *int64) int64 { return atomic.LoadInt64(p) }
