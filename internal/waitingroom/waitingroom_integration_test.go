//go:build integration

package waitingroom

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var rdb *testutil.RedisEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var err error
	rdb, err = testutil.StartRedis(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start redis: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	if err := rdb.Container.Terminate(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "terminate redis: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fresh empties the test Redis (this package's own container), so queues of earlier tests do not leak in.
func fresh(t *testing.T) *Store {
	t.Helper()
	if err := rdb.Client.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	return NewStore(rdb.Client)
}

func joinAll(t *testing.T, s *Store, ev uuid.UUID, users []uuid.UUID) {
	t.Helper()
	for _, u := range users {
		if _, err := s.Enter(context.Background(), ev, u, true); err != nil {
			t.Fatal(err)
		}
	}
}

func users(n int) []uuid.UUID {
	out := make([]uuid.UUID, n)
	for i := range out {
		out[i] = uuid.New()
	}
	return out
}

// admissionNumber is n of the admission id "<event>.<n>": the order in which users were admitted.
func admissionNumber(t *testing.T, s *Store, ev, u uuid.UUID) int {
	t.Helper()
	p, err := s.Enter(context.Background(), ev, u, false)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Admitted {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimPrefix(p.AdmissionID, ev.String()+"."))
	if err != nil {
		t.Fatalf("admission id %q: %v", p.AdmissionID, err)
	}
	return n
}

// AC1: 1,000 users join at the same time; they are admitted at ADMIT_RATE per second, in join order.
func TestIntegrationThousandUsersAdmittedInJoinOrderAtAdmitRate(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	ev := uuid.New()
	us := users(1000)

	positions := make([]int64, len(us))
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, u := range us {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p, err := s.Enter(ctx, ev, u, true)
			if err != nil {
				t.Error(err)
				return
			}
			positions[i] = p.Position
		}()
	}
	close(start)
	wg.Wait()
	// Join order is the order the joins reached Redis; each got a distinct position 1..1000.
	seen := map[int64]bool{}
	for _, p := range positions {
		if p < 1 || p > 1000 || seen[p] {
			t.Fatalf("position %d repeated or out of range", p)
		}
		seen[p] = true
	}

	const rate = 200
	type sample struct {
		at       time.Duration
		admitted int64
	}
	var samples []sample
	var total int64
	begin := time.Now()
	for total < 1000 {
		if time.Since(begin) > 15*time.Second {
			t.Fatalf("only %d admitted after 15 s", total)
		}
		n, _, err := s.Admit(ctx, ev, rate, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if n > rate {
			t.Fatalf("one run admitted %d, more than the rate %d", n, rate)
		}
		total += n
		samples = append(samples, sample{time.Since(begin), total})
		time.Sleep(100 * time.Millisecond) // the admission job's tick, shortened
	}
	elapsed := samples[len(samples)-1].at
	// 1,000 at 200/s takes 5 s; the clock starts at the first run, so no burst on top.
	if elapsed < 4500*time.Millisecond || elapsed > 7*time.Second {
		t.Fatalf("1000 admitted in %s at %d/s, want about 5 s", elapsed, rate)
	}
	for _, sm := range samples {
		if limit := int64(sm.at.Seconds()*rate) + rate/10; sm.admitted > limit {
			t.Fatalf("%d admitted after %s, more than rate allows (%d)", sm.admitted, sm.at, limit)
		}
	}
	t.Logf("1000 admitted in %s at %d/s over %d runs", elapsed.Round(time.Millisecond), rate, len(samples))

	// Admission order = join order: sort users by the position they got when joining.
	idx := make([]int, len(us))
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(a, b int) bool { return positions[idx[a]] < positions[idx[b]] })
	for rank, i := range idx {
		if n := admissionNumber(t, s, ev, us[i]); n != rank+1 {
			t.Fatalf("user who joined %d-th was admitted %d-th", rank+1, n)
		}
	}
}

// Several admission jobs (workers, or an API that ran one by mistake) do not raise the rate.
func TestIntegrationTwoAdmissionJobsShareTheRate(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	ev := uuid.New()
	joinAll(t, s, ev, users(600))
	const rate = 100
	var total atomic.Int64
	ctx2, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	begin := time.Now()
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx2.Err() == nil {
				n, _, err := s.Admit(ctx, ev, rate, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				total.Add(n)
				time.Sleep(37 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(begin).Seconds()
	if got, limit := total.Load(), int64(elapsed*rate)+rate/10; got > limit || got < int64((elapsed-0.5)*rate) {
		t.Fatalf("two jobs admitted %d in %.2f s at %d/s, want about %d", got, elapsed, rate, int64(elapsed*rate))
	}
	t.Logf("two jobs admitted %d in %.2f s at %d/s", total.Load(), elapsed, rate)
}

// AC3: a user who joins twice keeps the first place; an admitted user gets the same admission back.
func TestIntegrationJoiningTwiceKeepsThePlace(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	ev := uuid.New()
	us := users(5)
	joinAll(t, s, ev, us)
	for range 3 {
		p, err := s.Enter(ctx, ev, us[1], true)
		if err != nil {
			t.Fatal(err)
		}
		if p.Position != 2 {
			t.Fatalf("second join moved user to %d, want 2", p.Position)
		}
	}
	if st, err := s.Stats(ctx, ev); err != nil || st.Waiting != 5 {
		t.Fatalf("waiting = %d (%v), want 5", st.Waiting, err)
	}

	// Admit the first two (rate 2/s, after one second).
	time.Sleep(1100 * time.Millisecond)
	waitAdmitted(t, s, ev, us[0])
	first, err := s.Enter(ctx, ev, us[0], true)
	if err != nil || !first.Admitted {
		t.Fatalf("admitted user joining again: %+v %v", first, err)
	}
	again, err := s.Enter(ctx, ev, us[0], true)
	if err != nil || again.AdmissionID != first.AdmissionID {
		t.Fatalf("second join changed the admission: %q → %q (%v)", first.AdmissionID, again.AdmissionID, err)
	}
	// After the admission is used, joining again goes to the back.
	if err := s.Consume(ctx, Admission{ID: first.AdmissionID, UserID: us[0], EventID: ev}); err != nil {
		t.Fatal(err)
	}
	back, err := s.Enter(ctx, ev, us[0], true)
	if err != nil || back.Admitted || back.Position != 5 {
		t.Fatalf("join after a used admission: %+v %v, want position 5", back, err)
	}
}

func stats(t *testing.T, s *Store, ev uuid.UUID) Stats {
	t.Helper()
	st, err := s.Stats(context.Background(), ev)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func waitAdmitted(t *testing.T, s *Store, ev, u uuid.UUID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, _, err := s.Admit(context.Background(), ev, 1, time.Minute); err != nil {
			t.Fatal(err)
		}
		p, err := s.Enter(context.Background(), ev, u, false)
		if err != nil {
			t.Fatal(err)
		}
		if p.Admitted {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("user not admitted within 5 s")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// An admission ends after its TTL: the user is no longer in the queue and must join again.
func TestIntegrationAdmissionExpires(t *testing.T) {
	s := fresh(t)
	ctx := context.Background()
	ev := uuid.New()
	u := uuid.New()
	joinAll(t, s, ev, []uuid.UUID{u})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, _, err := s.Admit(ctx, ev, 10, 1500*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if p, err := s.Enter(ctx, ev, u, false); err != nil {
			t.Fatal(err)
		} else if p.Admitted {
			if p.AdmissionTTL <= 0 || p.AdmissionTTL > 1500*time.Millisecond {
				t.Fatalf("admission ttl %s", p.AdmissionTTL)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not admitted")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if st := stats(t, s, ev); st.Admitted != 1 {
		t.Fatalf("admitted = %d, want 1", st.Admitted)
	}
	time.Sleep(1600 * time.Millisecond)
	p, err := s.Enter(ctx, ev, u, false)
	if err != nil || p.InQueue {
		t.Fatalf("after expiry: %+v %v, want not in queue", p, err)
	}
	if st := stats(t, s, ev); st.Admitted != 0 {
		t.Fatalf("admitted = %d after expiry, want 0", st.Admitted)
	}
}

type fakeCatalog struct {
	ev   catalog.Event
	cats []catalog.TicketCategory
}

func (f fakeCatalog) GetEventByID(context.Context, uuid.UUID) (catalog.Event, error) {
	return f.ev, nil
}
func (f fakeCatalog) ListCategoriesByEventID(context.Context, uuid.UUID) ([]catalog.TicketCategory, error) {
	return f.cats, nil
}

// AC4: when every category is sold out, admission stops and waiting users see SOLD_OUT; if stock comes back
// (expired holds), admission resumes in order.
func TestIntegrationSoldOutStopsTheQueue(t *testing.T) {
	ctx := context.Background()
	s := fresh(t)
	stocks := stock.NewRedisStore(rdb.Client)
	ev := uuid.New()
	catA, catB := uuid.New(), uuid.New()
	now := time.Now()
	cat := fakeCatalog{
		ev:   catalog.Event{ID: ev, Status: "PUBLISHED", SaleStartsAt: now.Add(-time.Hour), SaleEndsAt: now.Add(time.Hour)},
		cats: []catalog.TicketCategory{{ID: catA, EventID: ev}, {ID: catB, EventID: ev}},
	}
	cfg := Config{DefaultAdmitRate: 1000, AdmissionTTL: time.Minute, Interval: 100 * time.Millisecond}
	adm := NewAdmitter(s, cat, stocks, cfg, quietLog())
	signer, err := NewTokenSigner(testSecret, "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	svc := NewService(s, signer, nil, cfg, quietLog())
	us := users(10)
	joinAll(t, s, ev, us)
	for _, c := range []uuid.UUID{catA, catB} {
		if err := rdb.Client.Set(ctx, stock.Key(c), 0, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(200 * time.Millisecond)
	res, err := adm.Tick(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Admitted != 0 || res.SoldOut != 1 {
		t.Fatalf("sold out tick: %+v", res)
	}
	for i, u := range us {
		v, err := svc.Status(ctx, ev, u)
		if err != nil {
			t.Fatal(err)
		}
		if v.Status != StatusSoldOut || v.Position != int64(i+1) || v.AdmissionToken != "" {
			t.Fatalf("user %d: %+v, want SOLD_OUT at %d", i, v, i+1)
		}
	}

	// One seat comes back: the queue resumes from the head.
	if err := rdb.Client.Set(ctx, stock.Key(catB), 1, 0).Err(); err != nil {
		t.Fatal(err)
	}
	// The first run after the pause starts the admission clock; admissions follow on the next runs.
	deadline := time.Now().Add(3 * time.Second)
	for {
		if res, err = adm.Tick(ctx); err != nil || res.SoldOut != 0 {
			t.Fatalf("tick after stock came back: %+v %v", res, err)
		}
		if res.Admitted > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("queue did not resume within 3 s")
		}
		time.Sleep(100 * time.Millisecond)
	}
	v, err := svc.Status(ctx, ev, us[0])
	if err != nil || v.Status != StatusAdmitted || v.AdmissionToken == "" {
		t.Fatalf("head of the queue after resume: %+v %v", v, err)
	}
	a, err := signer.Verify(v.AdmissionToken)
	if err != nil || a.UserID != us[0] || a.EventID != ev {
		t.Fatalf("admission token %+v %v", a, err)
	}
}

// Before the sale opens, users can join but nobody is admitted.
func TestIntegrationNoAdmissionBeforeTheSaleOpens(t *testing.T) {
	ctx := context.Background()
	s := fresh(t)
	ev := uuid.New()
	now := time.Now()
	cat := fakeCatalog{ev: catalog.Event{ID: ev, Status: "PUBLISHED", SaleStartsAt: now.Add(time.Hour), SaleEndsAt: now.Add(2 * time.Hour)}}
	adm := NewAdmitter(s, cat, stock.NewRedisStore(rdb.Client), Config{DefaultAdmitRate: 1000, AdmissionTTL: time.Minute, Interval: time.Second}, quietLog())
	joinAll(t, s, ev, users(3))
	time.Sleep(200 * time.Millisecond)
	if res, err := adm.Tick(ctx); err != nil || res.Admitted != 0 {
		t.Fatalf("tick before sale: %+v %v", res, err)
	}
	if st := stats(t, s, ev); st.Waiting != 3 {
		t.Fatalf("waiting = %d, want 3", st.Waiting)
	}
}

// AC2 at the middleware: missing, forged, someone else's, expired and reused tokens get 403; a failed
// reservation gives the token back; parallel requests with one token reach the handler once.
func TestIntegrationRequireAdmission(t *testing.T) {
	ctx := context.Background()
	s := fresh(t)
	now := time.Now()
	signer, err := NewTokenSigner(testSecret, "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	expired := &TokenSigner{key: signer.key, issuer: signer.issuer, nowFn: func() time.Time { return now.Add(-time.Hour) }}
	owner, stranger := uuid.New(), uuid.New()
	ev := uuid.New()
	issue := func(sg *TokenSigner, exp time.Time) string {
		tok, err := sg.Issue(Admission{ID: ev.String() + "." + uuid.NewString(), UserID: owner, EventID: ev, ExpiresAt: exp})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}

	var handled atomic.Int64
	status := atomic.Int64{}
	status.Store(http.StatusCreated)
	r := chi.NewRouter()
	r.With(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			u, err := uuid.Parse(req.Header.Get("X-Test-User"))
			if err != nil {
				http.Error(w, "no user", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, req.WithContext(auth.WithUser(req.Context(), auth.Identity{UserID: u, Role: auth.RoleUser})))
		})
	}, RequireAdmission(signer, s, quietLog())).Post("/v1/reservations", func(w http.ResponseWriter, req *http.Request) {
		if err := EventGate(req.Context(), ev); err != nil {
			http.Error(w, "gate", http.StatusForbidden)
			return
		}
		handled.Add(1)
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(int(status.Load()))
	})
	srv := httptest.NewServer(r)
	defer srv.Close()

	post := func(user uuid.UUID, token string) (int, string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/reservations", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Test-User", user.String())
		if token != "" {
			req.Header.Set(QueueHeader, token)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(res.Body)
		if cerr := res.Body.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if len(raw) > 0 && raw[0] == '{' {
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Fatalf("decode %q: %v", raw, err)
			}
		}
		return res.StatusCode, body.Error.Code
	}

	valid := issue(signer, now.Add(time.Minute))
	for _, tc := range []struct {
		name  string
		user  uuid.UUID
		token string
		code  string
	}{
		{"missing", owner, "", "QUEUE_TOKEN_REQUIRED"},
		{"forged", owner, "abc.def.ghi", "QUEUE_TOKEN_INVALID"},
		{"another user's", stranger, valid, "QUEUE_TOKEN_INVALID"},
		{"expired", owner, issue(expired, now.Add(-30*time.Minute)), "QUEUE_TOKEN_EXPIRED"},
	} {
		if st, code := post(tc.user, tc.token); st != http.StatusForbidden || code != tc.code {
			t.Errorf("%s: %d %s, want 403 %s", tc.name, st, code, tc.code)
		}
	}
	if handled.Load() != 0 {
		t.Fatalf("handler reached %d times by rejected requests", handled.Load())
	}

	// A failed reservation (409) gives the token back; the retry succeeds; a third use is refused.
	status.Store(http.StatusConflict)
	if st, _ := post(owner, valid); st != http.StatusConflict {
		t.Fatalf("failing reservation: %d", st)
	}
	status.Store(http.StatusCreated)
	if st, _ := post(owner, valid); st != http.StatusCreated {
		t.Fatalf("retry with the same token: %d, want 201", st)
	}
	if st, code := post(owner, valid); st != http.StatusForbidden || code != "QUEUE_TOKEN_USED" {
		t.Fatalf("reuse after success: %d %s, want 403 QUEUE_TOKEN_USED", st, code)
	}

	// 20 parallel requests with one fresh token: one reaches the handler.
	handled.Store(0)
	fresh := issue(signer, now.Add(time.Minute))
	var created atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st, _ := post(owner, fresh); st == http.StatusCreated {
				created.Add(1)
			}
		}()
	}
	wg.Wait()
	if handled.Load() != 1 || created.Load() != 1 {
		t.Fatalf("parallel use of one token: handled %d, created %d, want 1 and 1", handled.Load(), created.Load())
	}
}
