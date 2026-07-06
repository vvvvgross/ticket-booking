package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/vvvvgross/ticket-booking/internal/domain"
)

const (
	seatHoldPrefix = "seat:hold:"
	seatMapPrefix  = "seat:map:"
)

const releaseHoldIfOwnerScript = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`

type Store struct {
	client       *goredis.Client
	holdDuration time.Duration
}

func NewStore(addr string, db int, holdDuration time.Duration) *Store {
	return &Store{
		client: goredis.NewClient(&goredis.Options{
			Addr: addr,
			DB:   db,
		}),
		holdDuration: holdDuration,
	}
}

func (s *Store) Ping(ctx context.Context) error {
	return s.client.Ping(ctx).Err()
}

func (s *Store) Close() error {
	return s.client.Close()
}

func (s *Store) holdKey(eventID, seatID string) string {
	return fmt.Sprintf("%s%s:%s", seatHoldPrefix, eventID, seatID)
}

func (s *Store) mapKey(eventID string) string {
	return seatMapPrefix + eventID
}

// TryHoldSeat atomically locks a seat for the configured TTL.
// The bookingID is stored as an owner token, so later release operations can be safe.
func (s *Store) TryHoldSeat(ctx context.Context, eventID, seatID, bookingID string) (bool, error) {
	key := s.holdKey(eventID, seatID)
	ok, err := s.client.SetNX(ctx, key, bookingID, s.holdDuration).Result()
	if err != nil {
		return false, err
	}
	return ok, nil
}

func (s *Store) IsHoldOwnedBy(ctx context.Context, eventID, seatID, bookingID string) (bool, error) {
	value, err := s.client.Get(ctx, s.holdKey(eventID, seatID)).Result()
	if err == goredis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return value == bookingID, nil
}

// ReleaseHoldOwned deletes the Redis hold only when the stored owner token equals bookingID.
// This prevents an old booking from deleting a newer booking's lock after TTL expiry/reacquire.
func (s *Store) ReleaseHoldOwned(ctx context.Context, eventID, seatID, bookingID string) error {
	return s.client.Eval(ctx, releaseHoldIfOwnerScript, []string{s.holdKey(eventID, seatID)}, bookingID).Err()
}

func (s *Store) IsSeatHeld(ctx context.Context, eventID, seatID string) (bool, error) {
	n, err := s.client.Exists(ctx, s.holdKey(eventID, seatID)).Result()
	return n > 0, err
}

func (s *Store) ActiveHoldsCount(ctx context.Context) (int64, error) {
	var cursor uint64
	var count int64
	for {
		keys, next, err := s.client.Scan(ctx, cursor, seatHoldPrefix+"*", 100).Result()
		if err != nil {
			return 0, err
		}
		count += int64(len(keys))
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return count, nil
}

func (s *Store) CacheSeatMap(ctx context.Context, eventID string, seats []domain.Seat, ttl time.Duration) error {
	data, err := json.Marshal(seats)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, s.mapKey(eventID), data, ttl).Err()
}

func (s *Store) GetCachedSeatMap(ctx context.Context, eventID string) ([]domain.Seat, bool, error) {
	data, err := s.client.Get(ctx, s.mapKey(eventID)).Bytes()
	if err == goredis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var seats []domain.Seat
	if err := json.Unmarshal(data, &seats); err != nil {
		return nil, false, err
	}
	return seats, true, nil
}

func (s *Store) InvalidateSeatMap(ctx context.Context, eventID string) error {
	return s.client.Del(ctx, s.mapKey(eventID)).Err()
}

func (s *Store) MergeHeldStatus(ctx context.Context, eventID string, seats []domain.Seat) ([]domain.Seat, error) {
	if len(seats) == 0 {
		return seats, nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*goredis.IntCmd, len(seats))
	for i, seat := range seats {
		cmds[i] = pipe.Exists(ctx, s.holdKey(eventID, seat.ID))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	result := make([]domain.Seat, len(seats))
	copy(result, seats)
	for i, cmd := range cmds {
		if cmd.Val() > 0 && result[i].Status == domain.SeatAvailable {
			result[i].Status = domain.SeatHeld
		}
	}
	return result, nil
}
