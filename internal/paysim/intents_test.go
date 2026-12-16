package paysim

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

func sampleInput() CreateIntentInput {
	return CreateIntentInput{OrderID: uuid.New(), AmountIDR: 750_000, CallbackURL: "http://api.test/v1/webhooks/payment"}
}

func mustCreate(t *testing.T, s *IntentStore, key string, in CreateIntentInput) Intent {
	t.Helper()
	it, _, err := s.Create(key, in)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return it
}

func TestIntentStoreSameKeySamePayloadReturnsSameIntent(t *testing.T) {
	s := NewIntentStore()
	in := sampleInput()
	first, created, err := s.Create("order-key", in)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}
	if !strings.HasPrefix(first.Ref, "pay_") || len(first.Ref) != len("pay_")+26 || first.Status != IntentPending {
		t.Fatalf("unexpected intent %+v", first)
	}
	again, created, err := s.Create("order-key", in)
	if err != nil || created {
		t.Fatalf("second create: created=%v err=%v", created, err)
	}
	if again.Ref != first.Ref || s.Count() != 1 {
		t.Fatalf("same key must return the same intent: %s vs %s (count %d)", again.Ref, first.Ref, s.Count())
	}
}

func TestIntentStoreSameKeyDifferentPayloadIsRejected(t *testing.T) {
	s := NewIntentStore()
	in := sampleInput()
	if _, _, err := s.Create("k", in); err != nil {
		t.Fatal(err)
	}
	for name, changed := range map[string]CreateIntentInput{
		"amount":   {OrderID: in.OrderID, AmountIDR: in.AmountIDR + 1, CallbackURL: in.CallbackURL},
		"order":    {OrderID: uuid.New(), AmountIDR: in.AmountIDR, CallbackURL: in.CallbackURL},
		"callback": {OrderID: in.OrderID, AmountIDR: in.AmountIDR, CallbackURL: "http://evil.test/hook"},
	} {
		if _, _, err := s.Create("k", changed); !errors.Is(err, ErrKeyReused) {
			t.Fatalf("%s changed: err=%v, want ErrKeyReused", name, err)
		}
	}
	if s.Count() != 1 {
		t.Fatalf("rejected requests must not create intents, count=%d", s.Count())
	}
}

func TestIntentStoreConcurrentSameKeyCreatesOneIntent(t *testing.T) {
	s := NewIntentStore()
	in := sampleInput()
	const n = 64
	refs := make([]string, n)
	createdCount := make([]bool, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			it, created, err := s.Create("same", in)
			if err != nil {
				t.Errorf("create: %v", err)
				return
			}
			refs[i], createdCount[i] = it.Ref, created
		}()
	}
	close(start)
	wg.Wait()
	creators := 0
	for i := range n {
		if refs[i] != refs[0] {
			t.Fatalf("goroutine %d got %s, want %s", i, refs[i], refs[0])
		}
		if createdCount[i] {
			creators++
		}
	}
	if creators != 1 || s.Count() != 1 {
		t.Fatalf("creators=%d count=%d, want 1/1", creators, s.Count())
	}
}

func TestIntentStoreEmptyKeyDoesNotDeduplicate(t *testing.T) {
	s := NewIntentStore()
	in := sampleInput()
	a := mustCreate(t, s, "", in)
	b := mustCreate(t, s, "", in)
	if a.Ref == b.Ref || s.Count() != 2 {
		t.Fatalf("without a key every call creates an intent: %s %s count=%d", a.Ref, b.Ref, s.Count())
	}
}

func TestIntentStoreSettleOnce(t *testing.T) {
	s := NewIntentStore()
	it := mustCreate(t, s, "k", sampleInput())
	if _, err := s.Settle(it.Ref, IntentPending); err == nil {
		t.Fatal("settling to PENDING must be rejected")
	}
	paid, err := s.Settle(it.Ref, IntentPaid)
	if err != nil || paid.Status != IntentPaid {
		t.Fatalf("settle: %+v %v", paid, err)
	}
	if _, err := s.Settle(it.Ref, IntentFailed); !errors.Is(err, ErrAlreadySettled) {
		t.Fatalf("second settle: %v", err)
	}
	if got, err := s.Get(it.Ref); err != nil || got.Status != IntentPaid {
		t.Fatalf("status changed by rejected settle: %s (%v)", got.Status, err)
	}
	if _, err := s.Settle("pay_unknown", IntentPaid); !errors.Is(err, ErrIntentNotFound) {
		t.Fatalf("unknown ref: %v", err)
	}
	if _, err := s.Get("pay_unknown"); !errors.Is(err, ErrIntentNotFound) {
		t.Fatalf("get unknown ref: %v", err)
	}
	// A replay of the original key still returns the (now settled) intent, not a fresh one.
	again, created, err := s.Create("k", CreateIntentInput{OrderID: it.OrderID, AmountIDR: it.AmountIDR, CallbackURL: it.CallbackURL})
	if err != nil || created || again.Ref != it.Ref || again.Status != IntentPaid {
		t.Fatalf("replay after settle: %+v created=%v err=%v", again, created, err)
	}
}
