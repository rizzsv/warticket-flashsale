package waitingroom

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

//go:embed scripts/enter.lua
var enterLua string

//go:embed scripts/admit.lua
var admitLua string

//go:embed scripts/consume.lua
var consumeLua string

var (
	enterScript   = goredis.NewScript(enterLua)
	admitScript   = goredis.NewScript(admitLua)
	consumeScript = goredis.NewScript(consumeLua)
)

// Redis keys. The queue lives only in Redis (see docs/design/waiting-room.md § Durability): a Redis restart
// empties it and ends admissions; reservations and orders are in PostgreSQL and are not affected.
const eventsKey = "queue:events"

func queueKey(eventID uuid.UUID) string        { return "queue:" + eventID.String() }
func seqKey(eventID uuid.UUID) string          { return "queue:" + eventID.String() + ":seq" }
func clockKey(eventID uuid.UUID) string        { return "queue:" + eventID.String() + ":clock" }
func rateKey(eventID uuid.UUID) string         { return "queue:" + eventID.String() + ":rate" }
func soldOutKey(eventID uuid.UUID) string      { return "queue:" + eventID.String() + ":soldout" }
func admissionSeqKey(eventID uuid.UUID) string { return "queue:" + eventID.String() + ":admissions" }
func admittedKey(eventID uuid.UUID) string     { return "admitted:" + eventID.String() }
func admitKeyPrefix(eventID uuid.UUID) string  { return "admit:" + eventID.String() + ":" }
func admitKey(eventID, userID uuid.UUID) string {
	return admitKeyPrefix(eventID) + userID.String()
}

// usedKey marks an admission whose token made (or is making) a reservation.
func usedKey(admissionID string) string { return "queue:token:used:" + admissionID }

// Place is a user's place in an event's waiting room as Redis holds it.
type Place struct {
	// InQueue is false when the user never joined, or their admission ended and they have not joined again.
	InQueue bool
	// Admitted is set once the admission job let the user in; AdmissionID and AdmissionTTL describe it.
	Admitted     bool
	AdmissionID  string
	AdmissionTTL time.Duration
	// Position is 1-based among the users still waiting (only when InQueue and not Admitted).
	Position int64
	SoldOut  bool
	// Rate is the event's admit rate override; 0 means the default.
	Rate int
}

// Store keeps waiting rooms in Redis. All state changes run as Lua scripts, so concurrent joins, admissions
// from several workers and reads never see a half-applied change.
type Store struct {
	client *goredis.Client
}

// NewStore returns a Store on client.
func NewStore(client *goredis.Client) *Store { return &Store{client: client} }

// Enter returns the user's place, joining the queue first when join is true. Joining again keeps the place.
func (s *Store) Enter(ctx context.Context, eventID, userID uuid.UUID, join bool) (Place, error) {
	flag := "0"
	if join {
		flag = "1"
	}
	keys := []string{queueKey(eventID), seqKey(eventID), admitKey(eventID, userID), eventsKey, soldOutKey(eventID), rateKey(eventID)}
	res, err := enterScript.Run(ctx, s.client, keys, userID.String(), eventID.String(), flag).Slice()
	if err != nil {
		return Place{}, fmt.Errorf("queue enter script: %w", err)
	}
	if len(res) != 5 {
		return Place{}, fmt.Errorf("queue enter script returned %d values", len(res))
	}
	state, ok := res[0].(int64)
	if !ok {
		return Place{}, fmt.Errorf("queue enter script: unexpected state %v", res[0])
	}
	p := Place{SoldOut: res[3] == int64(1)}
	if r, ok := res[4].(string); ok && r != "" {
		if p.Rate, err = strconv.Atoi(r); err != nil {
			return Place{}, fmt.Errorf("parse admit rate %q: %w", r, err)
		}
	}
	switch state {
	case 2:
		id, idOK := res[1].(string)
		ttl, ttlOK := res[2].(int64)
		if !idOK || !ttlOK || id == "" {
			return Place{}, fmt.Errorf("queue enter script: unexpected admission %v %v", res[1], res[2])
		}
		p.InQueue, p.Admitted, p.AdmissionID, p.AdmissionTTL = true, true, id, time.Duration(ttl)*time.Millisecond
	case 1:
		rank, rankOK := res[1].(int64)
		if !rankOK {
			return Place{}, fmt.Errorf("queue enter script: unexpected rank %v", res[1])
		}
		p.InQueue, p.Position = true, rank+1
	}
	return p, nil
}

// Admit admits up to rate users per second of elapsed Redis time from the head of the event's queue, for ttl
// each. It returns how many were admitted and how many still wait.
func (s *Store) Admit(ctx context.Context, eventID uuid.UUID, defaultRate int, ttl time.Duration) (admitted, waiting int64, err error) {
	keys := []string{queueKey(eventID), clockKey(eventID), rateKey(eventID), admittedKey(eventID), admissionSeqKey(eventID), eventsKey}
	res, err := admitScript.Run(ctx, s.client, keys, defaultRate, ttl.Milliseconds(), eventID.String(), admitKeyPrefix(eventID)).Int64Slice()
	if err != nil {
		return 0, 0, fmt.Errorf("queue admit script: %w", err)
	}
	if len(res) != 2 {
		return 0, 0, fmt.Errorf("queue admit script returned %d values", len(res))
	}
	return res[0], res[1], nil
}

// QueuedEvents lists the events that have users waiting.
func (s *Store) QueuedEvents(ctx context.Context) ([]uuid.UUID, error) {
	raw, err := s.client.SMembers(ctx, eventsKey).Result()
	if err != nil {
		return nil, fmt.Errorf("list queued events: %w", err)
	}
	out := make([]uuid.UUID, 0, len(raw))
	for _, r := range raw {
		id, err := uuid.Parse(r)
		if err != nil {
			continue // not ours; never written by this package
		}
		out = append(out, id)
	}
	return out, nil
}

// SetSoldOut raises (for ttl, refreshed by the admission job) or clears the event's sold-out flag.
func (s *Store) SetSoldOut(ctx context.Context, eventID uuid.UUID, soldOut bool, ttl time.Duration) error {
	var err error
	if soldOut {
		err = s.client.Set(ctx, soldOutKey(eventID), 1, ttl).Err()
	} else {
		err = s.client.Del(ctx, soldOutKey(eventID)).Err()
	}
	if err != nil {
		return fmt.Errorf("set sold-out flag: %w", err)
	}
	return nil
}

// SetRate overrides the event's admit rate (W5-01 step 6).
func (s *Store) SetRate(ctx context.Context, eventID uuid.UUID, rate int) error {
	if err := s.client.Set(ctx, rateKey(eventID), rate, 0).Err(); err != nil {
		return fmt.Errorf("set admit rate: %w", err)
	}
	return nil
}

// Stats is the size of an event's waiting room.
type Stats struct {
	Waiting  int64 `json:"waiting"`
	Admitted int64 `json:"admitted"`
	// Rate is the override, 0 when the default applies.
	Rate    int  `json:"-"`
	SoldOut bool `json:"sold_out"`
}

// Stats counts waiting users and admissions that have not ended.
func (s *Store) Stats(ctx context.Context, eventID uuid.UUID) (Stats, error) {
	pipe := s.client.Pipeline()
	waiting := pipe.ZCard(ctx, queueKey(eventID))
	admitted := pipe.ZCount(ctx, admittedKey(eventID), "("+strconv.FormatInt(time.Now().UnixMilli(), 10), "+inf")
	rate := pipe.Get(ctx, rateKey(eventID))
	soldOut := pipe.Exists(ctx, soldOutKey(eventID))
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return Stats{}, fmt.Errorf("queue stats: %w", err)
	}
	st := Stats{Waiting: waiting.Val(), Admitted: admitted.Val(), SoldOut: soldOut.Val() == 1}
	if v := rate.Val(); v != "" {
		r, err := strconv.Atoi(v)
		if err != nil {
			return Stats{}, fmt.Errorf("parse admit rate %q: %w", v, err)
		}
		st.Rate = r
	}
	return st, nil
}

// Claim marks the admission as used, until ttl, unless it already is. It reports whether this call claimed it.
func (s *Store) Claim(ctx context.Context, admissionID string, ttl time.Duration) (bool, error) {
	err := s.client.SetArgs(ctx, usedKey(admissionID), 1, goredis.SetArgs{Mode: "NX", TTL: ttl}).Err()
	switch {
	case errors.Is(err, goredis.Nil):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("claim queue token: %w", err)
	}
	return true, nil
}

// Unclaim gives the admission back after its reservation failed, so the user can try again with it.
func (s *Store) Unclaim(ctx context.Context, admissionID string) error {
	if err := s.client.Del(ctx, usedKey(admissionID)).Err(); err != nil {
		return fmt.Errorf("unclaim queue token: %w", err)
	}
	return nil
}

// Consume ends the admission after its successful reservation. The used marker stays until the token expires.
func (s *Store) Consume(ctx context.Context, a Admission) error {
	keys := []string{admitKey(a.EventID, a.UserID), admittedKey(a.EventID)}
	if err := consumeScript.Run(ctx, s.client, keys, a.ID, a.UserID.String()).Err(); err != nil {
		return fmt.Errorf("consume admission: %w", err)
	}
	return nil
}
