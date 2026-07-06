package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/vvvvgross/ticket-booking/internal/domain"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	cfg.MaxConns = 32
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) GetEvent(ctx context.Context, eventID string) (*domain.Event, error) {
	var e domain.Event
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, venue, starts_at, total_seats, COALESCE(description, '')
		FROM events WHERE id = $1
	`, eventID).Scan(&e.ID, &e.Name, &e.Venue, &e.StartsAt, &e.TotalSeats, &e.Description)
	if err != nil {
		return nil, err
	}
	return &e, nil
}

func (s *Store) ListSeats(ctx context.Context, eventID string) ([]domain.Seat, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, event_id, row_num, number, status
		FROM seats WHERE event_id = $1
		ORDER BY row_num, number
	`, eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var seats []domain.Seat
	for rows.Next() {
		var seat domain.Seat
		if err := rows.Scan(&seat.ID, &seat.EventID, &seat.Row, &seat.Number, &seat.Status); err != nil {
			return nil, err
		}
		seats = append(seats, seat)
	}
	return seats, rows.Err()
}

func (s *Store) SeatBelongsToEvent(ctx context.Context, eventID, seatID string) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM seats WHERE event_id = $1 AND id = $2)
	`, eventID, seatID).Scan(&exists)
	return exists, err
}

func (s *Store) GetSeatStatusForEvent(ctx context.Context, eventID, seatID string) (domain.SeatStatus, error) {
	var status domain.SeatStatus
	err := s.pool.QueryRow(ctx, `
		SELECT status
		FROM seats
		WHERE event_id = $1 AND id = $2
	`, eventID, seatID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: seat does not belong to event", domain.ErrInvalidInput)
	}
	return status, err
}

func (s *Store) GetBooking(ctx context.Context, bookingID string) (*domain.Booking, error) {
	var b domain.Booking
	var confirmedAt *time.Time
	var failureReason *string
	err := s.pool.QueryRow(ctx, `
		SELECT id, user_id, event_id, seat_id, status, created_at, expires_at, confirmed_at, failure_reason
		FROM bookings WHERE id = $1
	`, bookingID).Scan(
		&b.ID, &b.UserID, &b.EventID, &b.SeatID, &b.Status,
		&b.CreatedAt, &b.ExpiresAt, &confirmedAt, &failureReason,
	)
	if err != nil {
		return nil, err
	}
	b.ConfirmedAt = confirmedAt
	b.FailureReason = failureReason
	return &b, nil
}

func (s *Store) CreatePendingBooking(ctx context.Context, booking domain.Booking) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO bookings (id, user_id, event_id, seat_id, status, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, booking.ID, booking.UserID, booking.EventID, booking.SeatID,
		domain.BookingPending, booking.CreatedAt, booking.ExpiresAt)
	return err
}

// CreatePendingBookingAndMarkSeatHeld is the worker-side phase-1 persistence step.
// It validates that the seat belongs to the requested event, locks the seat row,
// marks it as held and creates the pending booking in one transaction.
func (s *Store) CreatePendingBookingAndMarkSeatHeld(ctx context.Context, booking domain.Booking) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var seatStatus domain.SeatStatus
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM seats
		WHERE id = $1 AND event_id = $2
		FOR UPDATE
	`, booking.SeatID, booking.EventID).Scan(&seatStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: seat does not belong to event", domain.ErrInvalidInput)
	}
	if err != nil {
		return fmt.Errorf("lock seat: %w", err)
	}
	if seatStatus != domain.SeatAvailable {
		return fmt.Errorf("%w: current status=%s", domain.ErrSeatTaken, seatStatus)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO bookings (id, user_id, event_id, seat_id, status, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, booking.ID, booking.UserID, booking.EventID, booking.SeatID,
		domain.BookingPending, booking.CreatedAt, booking.ExpiresAt)
	if err != nil {
		return fmt.Errorf("create pending booking: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE seats
		SET status = $3
		WHERE id = $1 AND event_id = $2 AND status = 'available'
	`, booking.SeatID, booking.EventID, domain.SeatHeld)
	if err != nil {
		return fmt.Errorf("mark seat held: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: seat was changed concurrently", domain.ErrSeatTaken)
	}

	return tx.Commit(ctx)
}

func (s *Store) CreateFailedBooking(ctx context.Context, booking domain.Booking, status domain.BookingStatus, reason string) error {
	if status == domain.BookingPending || status == domain.BookingConfirmed {
		return fmt.Errorf("failed booking status expected, got %s", status)
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO bookings (id, user_id, event_id, seat_id, status, created_at, expires_at, failure_reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (id) DO UPDATE
		SET status = EXCLUDED.status,
		    failure_reason = EXCLUDED.failure_reason
		WHERE bookings.status = 'pending'
	`, booking.ID, booking.UserID, booking.EventID, booking.SeatID,
		status, booking.CreatedAt, booking.ExpiresAt, reason)
	return err
}

func (s *Store) MarkBookingFailed(ctx context.Context, bookingID string, status domain.BookingStatus, reason string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE bookings
		SET status = $2, failure_reason = $3
		WHERE id = $1 AND status = 'pending'
	`, bookingID, status, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrBookingNotPending
	}
	return nil
}

func (s *Store) ConfirmBooking(ctx context.Context, bookingID string) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var seatID, eventID string
	var status domain.BookingStatus
	var expiresAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT seat_id, event_id, status, expires_at
		FROM bookings
		WHERE id = $1
		FOR UPDATE
	`, bookingID).Scan(&seatID, &eventID, &status, &expiresAt)
	if err != nil {
		return fmt.Errorf("lock booking: %w", err)
	}
	if status != domain.BookingPending {
		return fmt.Errorf("%w: %s", domain.ErrBookingNotPending, status)
	}

	now := time.Now().UTC()
	if !expiresAt.After(now) {
		if _, err := tx.Exec(ctx, `
			UPDATE bookings
			SET status = $2, failure_reason = 'hold expired before confirmation'
			WHERE id = $1 AND status = 'pending'
		`, bookingID, domain.BookingExpired); err != nil {
			return fmt.Errorf("mark booking expired: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE seats
			SET status = 'available'
			WHERE id = $1 AND event_id = $2 AND status = 'held'
		`, seatID, eventID); err != nil {
			return fmt.Errorf("release expired seat: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit expired booking: %w", err)
		}
		return domain.ErrBookingExpired
	}

	var seatStatus domain.SeatStatus
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM seats
		WHERE id = $1 AND event_id = $2
		FOR UPDATE
	`, seatID, eventID).Scan(&seatStatus)
	if err != nil {
		return fmt.Errorf("lock seat: %w", err)
	}
	if seatStatus == domain.SeatSold {
		return domain.ErrSeatTaken
	}
	if seatStatus != domain.SeatHeld {
		return fmt.Errorf("%w: current status=%s", domain.ErrSeatNotAvailable, seatStatus)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE bookings
		SET status = $2, confirmed_at = $3
		WHERE id = $1 AND status = 'pending' AND expires_at > $3
	`, bookingID, domain.BookingConfirmed, now)
	if err != nil {
		return fmt.Errorf("confirm booking: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrBookingExpired
	}

	tag, err = tx.Exec(ctx, `
		UPDATE seats
		SET status = $3
		WHERE id = $1 AND event_id = $2 AND status = 'held'
	`, seatID, eventID, domain.SeatSold)
	if err != nil {
		return fmt.Errorf("mark seat sold: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrSeatNotAvailable
	}

	return tx.Commit(ctx)
}

func (s *Store) ExpirePendingBookings(ctx context.Context) ([]domain.Booking, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, user_id, event_id, seat_id, created_at, expires_at
		FROM bookings
		WHERE status = 'pending' AND expires_at <= NOW()
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var expired []domain.Booking
	for rows.Next() {
		var b domain.Booking
		if err := rows.Scan(&b.ID, &b.UserID, &b.EventID, &b.SeatID, &b.CreatedAt, &b.ExpiresAt); err != nil {
			return nil, err
		}
		expired = append(expired, b)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, b := range expired {
		if _, err := tx.Exec(ctx, `
			UPDATE bookings
			SET status = 'expired', failure_reason = 'hold expired by timeout worker'
			WHERE id = $1 AND status = 'pending'
		`, b.ID); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE seats
			SET status = 'available'
			WHERE id = $1 AND event_id = $2 AND status = 'held'
		`, b.SeatID, b.EventID); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return expired, nil
}

func (s *Store) MarkSeatHeld(ctx context.Context, eventID, seatID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE seats SET status = 'held'
		WHERE id = $1 AND event_id = $2 AND status = 'available'
	`, seatID, eventID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrSeatNotAvailable
	}
	return nil
}

func (s *Store) ReleaseSeat(ctx context.Context, eventID, seatID string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE seats SET status = 'available'
		WHERE id = $1 AND event_id = $2 AND status = 'held'
	`, seatID, eventID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrSeatNotAvailable
	}
	return nil
}
