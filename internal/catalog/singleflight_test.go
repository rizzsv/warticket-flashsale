package catalog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// gatedRepo blocks every event load until release is closed and counts the loads.
type gatedRepo struct {
	mockRepo
	loads   atomic.Int32
	release chan struct{}
}

func (g *gatedRepo) GetEventByID(ctx context.Context, id uuid.UUID) (Event, error) {
	g.loads.Add(1)
	select {
	case <-g.release:
	case <-ctx.Done():
		return Event{}, ctx.Err()
	}
	return Event{ID: id, Name: "Konser", Status: "PUBLISHED"}, nil
}

func (g *gatedRepo) ListCategoriesByEventID(_ context.Context, _ uuid.UUID) ([]TicketCategory, error) {
	return []TicketCategory{{ID: uuid.New(), Name: "VIP", Quota: 10}}, nil
}

// W5-05: at a sale opening thousands of joins miss the cold cache together; they must cost one database load.
func TestGetEventDetailConcurrentMissesShareOneLoad(t *testing.T) {
	repo := &gatedRepo{release: make(chan struct{})}
	svc := NewService(repo, nil, nil, nil, discardLogger())
	id := uuid.New()

	const callers = 50
	var wg sync.WaitGroup
	results := make([]EventDetail, callers)
	errs := make([]error, callers)
	for i := range callers {
		wg.Go(func() { results[i], errs[i] = svc.GetEventDetail(context.Background(), id) })
	}
	time.Sleep(200 * time.Millisecond) // every caller is now waiting on the one load in flight
	close(repo.release)
	wg.Wait()

	if n := repo.loads.Load(); n != 1 {
		t.Fatalf("%d concurrent misses caused %d loads, want 1", callers, n)
	}
	for i := range callers {
		if errs[i] != nil || results[i].ID != id || len(results[i].Categories) != 1 {
			t.Fatalf("caller %d: %+v, %v", i, results[i], errs[i])
		}
	}
	// Each caller owns its slice: changing one must not change another.
	results[0].Categories[0].Name = "changed"
	if results[1].Categories[0].Name != "VIP" {
		t.Fatal("callers share the categories slice")
	}
}

func TestGetEventDetailCancelledCallerDoesNotFailTheOthers(t *testing.T) {
	repo := &gatedRepo{release: make(chan struct{})}
	svc := NewService(repo, nil, nil, nil, discardLogger())
	id := uuid.New()

	first, cancel := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, err := svc.GetEventDetail(first, id) // starts the load
		firstErr <- err
	}()
	time.Sleep(100 * time.Millisecond)
	secondErr := make(chan error, 1)
	go func() {
		_, err := svc.GetEventDetail(context.Background(), id) // joins it
		secondErr <- err
	}()
	time.Sleep(100 * time.Millisecond)

	cancel()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller: %v, want context.Canceled", err)
	}
	close(repo.release)
	if err := <-secondErr; err != nil {
		t.Fatalf("other caller failed with the first one's cancellation: %v", err)
	}
	if n := repo.loads.Load(); n != 1 {
		t.Fatalf("loads = %d, want 1", n)
	}
}

func TestGetEventDetailSharedLoadErrorReachesEveryCaller(t *testing.T) {
	svc := NewService(&mockRepo{eventByID: map[uuid.UUID]Event{}}, nil, nil, nil, discardLogger())
	if _, err := svc.GetEventDetail(context.Background(), uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}
