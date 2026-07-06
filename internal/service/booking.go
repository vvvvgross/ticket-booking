package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/vvvvgross/ticket-booking/internal/domain"
	kafkaclient "github.com/vvvvgross/ticket-booking/internal/kafka"
	"github.com/vvvvgross/ticket-booking/internal/metrics"
	"github.com/vvvvgross/ticket-booking/internal/repository/postgres"
	redisstore "github.com/vvvvgross/ticket-booking/internal/repository/redis"
)

type BookingService struct {
	pg      *postgres.Store
	redis   *redisstore.Store
	kafka   *kafkaclient.Producer
	log     *slog.Logger
	holdTTL time.Duration
}

func NewBookingService(
	pg *postgres.Store,
	redis *redisstore.Store,
	kafka *kafkaclient.Producer,
	log *slog.Logger,
	holdTTL time.Duration,
) *BookingService {
	return &BookingService{
		pg:      pg,
		redis:   redis,
		kafka:   kafka,
		log:     log,
		holdTTL: holdTTL,
	}
}

// RequestBooking performs the hot anti-double-booking check synchronously in Redis.
// Only the request that acquires SET NX is pushed to Kafka for async PostgreSQL persistence.
func (s *BookingService) RequestBooking(ctx context.Context, eventID string, req domain.BookingRequest) (*domain.BookingAcceptedResponse, error) {
	tracer := otel.Tracer("booking-service")
	ctx, span := tracer.Start(ctx, "RequestBooking")
	defer span.End()

	eventID = strings.TrimSpace(eventID)
	req.UserID = strings.TrimSpace(req.UserID)
	req.SeatID = strings.TrimSpace(req.SeatID)

	if req.UserID == "" || req.SeatID == "" {
		metrics.BookingRequestsTotal.WithLabelValues("bad_request").Inc()
		return nil, fmt.Errorf("%w: user_id and seat_id are required", domain.ErrInvalidInput)
	}
	if _, err := uuid.Parse(eventID); err != nil {
		metrics.BookingRequestsTotal.WithLabelValues("bad_request").Inc()
		return nil, fmt.Errorf("%w: invalid event_id", domain.ErrInvalidInput)
	}
	if _, err := uuid.Parse(req.SeatID); err != nil {
		metrics.BookingRequestsTotal.WithLabelValues("bad_request").Inc()
		return nil, fmt.Errorf("%w: invalid seat_id", domain.ErrInvalidInput)
	}

	orderID := uuid.New().String()
	now := time.Now().UTC()
	expiresAt := now.Add(s.holdTTL)
	span.SetAttributes(
		attribute.String("order.id", orderID),
		attribute.String("event.id", eventID),
		attribute.String("seat.id", req.SeatID),
	)

	held, err := s.redis.TryHoldSeat(ctx, eventID, req.SeatID, orderID)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		metrics.BookingRequestsTotal.WithLabelValues("redis_error").Inc()
		return nil, fmt.Errorf("redis hold: %w", err)
	}
	if !held {
		metrics.BookingRequestsTotal.WithLabelValues("seat_taken").Inc()
		return nil, domain.ErrSeatTaken
	}

	// The expensive write path is still async, but the winner gets a cheap correctness check
	// so we never enqueue an order for a seat from another event or a seat already sold in PostgreSQL.
	seatStatus, err := s.pg.GetSeatStatusForEvent(ctx, eventID, req.SeatID)
	if err != nil {
		_ = s.redis.ReleaseHoldOwned(ctx, eventID, req.SeatID, orderID)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if errors.Is(err, domain.ErrInvalidInput) {
			metrics.BookingRequestsTotal.WithLabelValues("bad_request").Inc()
			return nil, err
		}
		metrics.BookingRequestsTotal.WithLabelValues("pg_validation_error").Inc()
		return nil, fmt.Errorf("validate seat: %w", err)
	}
	if seatStatus != domain.SeatAvailable {
		_ = s.redis.ReleaseHoldOwned(ctx, eventID, req.SeatID, orderID)
		metrics.BookingRequestsTotal.WithLabelValues("seat_taken").Inc()
		return nil, fmt.Errorf("%w: current status=%s", domain.ErrSeatTaken, seatStatus)
	}

	event := domain.TicketOrderEvent{
		OrderID:   orderID,
		UserID:    req.UserID,
		EventID:   eventID,
		SeatID:    req.SeatID,
		CreatedAt: now,
		ExpiresAt: expiresAt,
	}

	if err := s.kafka.PublishOrder(ctx, event); err != nil {
		_ = s.redis.ReleaseHoldOwned(ctx, eventID, req.SeatID, orderID)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		metrics.BookingRequestsTotal.WithLabelValues("kafka_error").Inc()
		return nil, fmt.Errorf("publish order: %w", err)
	}

	_ = s.redis.InvalidateSeatMap(ctx, eventID)
	metrics.BookingRequestsTotal.WithLabelValues("accepted").Inc()

	s.log.Info("booking hold accepted",
		"order_id", orderID,
		"event_id", eventID,
		"seat_id", req.SeatID,
		"user_id", req.UserID,
		"expires_at", expiresAt,
	)

	return &domain.BookingAcceptedResponse{
		OrderID:   orderID,
		Status:    string(domain.BookingPending),
		Message:   "Seat hold acquired; booking is queued for PostgreSQL persistence",
		ExpiresAt: expiresAt.Format(time.RFC3339),
	}, nil
}

func (s *BookingService) ReleaseResponse(_ *domain.BookingAcceptedResponse) {}

func (s *BookingService) GetSeatMap(ctx context.Context, eventID string) ([]domain.Seat, error) {
	tracer := otel.Tracer("booking-service")
	ctx, span := tracer.Start(ctx, "GetSeatMap")
	defer span.End()

	if _, err := uuid.Parse(eventID); err != nil {
		return nil, fmt.Errorf("%w: invalid event_id", domain.ErrInvalidInput)
	}

	if cached, ok, err := s.redis.GetCachedSeatMap(ctx, eventID); err == nil && ok {
		return s.redis.MergeHeldStatus(ctx, eventID, cached)
	}

	seats, err := s.pg.ListSeats(ctx, eventID)
	if err != nil {
		span.RecordError(err)
		return nil, err
	}

	merged, err := s.redis.MergeHeldStatus(ctx, eventID, seats)
	if err != nil {
		return nil, err
	}

	_ = s.redis.CacheSeatMap(ctx, eventID, merged, 30*time.Second)
	return merged, nil
}

func (s *BookingService) GetBooking(ctx context.Context, bookingID string) (*domain.Booking, error) {
	if _, err := uuid.Parse(bookingID); err != nil {
		return nil, fmt.Errorf("%w: invalid booking_id", domain.ErrInvalidInput)
	}
	return s.pg.GetBooking(ctx, bookingID)
}

func (s *BookingService) ConfirmBooking(ctx context.Context, bookingID string) error {
	tracer := otel.Tracer("booking-service")
	ctx, span := tracer.Start(ctx, "ConfirmBooking")
	defer span.End()

	if _, err := uuid.Parse(bookingID); err != nil {
		return fmt.Errorf("%w: invalid booking_id", domain.ErrInvalidInput)
	}

	start := time.Now()
	err := s.pg.ConfirmBooking(ctx, bookingID)
	metrics.PostgresTransactionDuration.Observe(time.Since(start).Seconds())

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if errors.Is(err, domain.ErrBookingExpired) {
			if booking, getErr := s.pg.GetBooking(ctx, bookingID); getErr == nil {
				_ = s.redis.ReleaseHoldOwned(ctx, booking.EventID, booking.SeatID, booking.ID)
				_ = s.redis.InvalidateSeatMap(ctx, booking.EventID)
			}
		}
		return err
	}

	booking, err := s.pg.GetBooking(ctx, bookingID)
	if err == nil {
		_ = s.redis.ReleaseHoldOwned(ctx, booking.EventID, booking.SeatID, booking.ID)
		_ = s.redis.InvalidateSeatMap(ctx, booking.EventID)
	}

	s.log.Info("booking confirmed", "booking_id", bookingID)
	return nil
}

// ProcessOrder is called by the Kafka worker — it persists the already-acquired Redis hold to PostgreSQL.
func (s *BookingService) ProcessOrder(ctx context.Context, order domain.TicketOrderEvent) error {
	tracer := otel.Tracer("booking-service")
	ctx, span := tracer.Start(ctx, "ProcessOrder")
	defer span.End()

	start := time.Now()
	if !order.CreatedAt.IsZero() {
		metrics.KafkaQueueDelay.Observe(time.Since(order.CreatedAt).Seconds())
	}

	expiresAt := order.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = order.CreatedAt.Add(s.holdTTL)
	}
	booking := domain.Booking{
		ID:        order.OrderID,
		UserID:    order.UserID,
		EventID:   order.EventID,
		SeatID:    order.SeatID,
		Status:    domain.BookingPending,
		CreatedAt: order.CreatedAt,
		ExpiresAt: expiresAt,
	}

	owned, err := s.redis.IsHoldOwnedBy(ctx, order.EventID, order.SeatID, order.OrderID)
	if err != nil {
		metrics.BookingProcessingDuration.WithLabelValues("redis_error").Observe(time.Since(start).Seconds())
		return fmt.Errorf("redis hold owner check: %w", err)
	}
	if !owned {
		_ = s.pg.CreateFailedBooking(ctx, booking, domain.BookingFailedHoldExpired, "Redis hold was missing or owned by another booking before worker persistence")
		_ = s.redis.InvalidateSeatMap(ctx, order.EventID)
		metrics.BookingProcessingDuration.WithLabelValues("hold_lost").Observe(time.Since(start).Seconds())
		s.log.Warn("booking hold is missing or owner token does not match",
			"order_id", order.OrderID,
			"event_id", order.EventID,
			"seat_id", order.SeatID,
		)
		return nil
	}

	if err := s.pg.CreatePendingBookingAndMarkSeatHeld(ctx, booking); err != nil {
		if errors.Is(err, domain.ErrSeatTaken) || errors.Is(err, domain.ErrSeatNotAvailable) {
			_ = s.redis.ReleaseHoldOwned(ctx, order.EventID, order.SeatID, order.OrderID)
			_ = s.pg.CreateFailedBooking(ctx, booking, domain.BookingFailedSeatTaken, err.Error())
			_ = s.redis.InvalidateSeatMap(ctx, order.EventID)
			metrics.BookingProcessingDuration.WithLabelValues("seat_taken").Observe(time.Since(start).Seconds())
			return nil
		}
		if errors.Is(err, domain.ErrInvalidInput) {
			_ = s.redis.ReleaseHoldOwned(ctx, order.EventID, order.SeatID, order.OrderID)
			_ = s.redis.InvalidateSeatMap(ctx, order.EventID)
			metrics.BookingProcessingDuration.WithLabelValues("invalid_seat").Observe(time.Since(start).Seconds())
			return nil
		}
		metrics.BookingProcessingDuration.WithLabelValues("pg_error").Observe(time.Since(start).Seconds())
		return fmt.Errorf("persist pending booking: %w", err)
	}

	_ = s.redis.InvalidateSeatMap(ctx, order.EventID)
	metrics.BookingProcessingDuration.WithLabelValues("success").Observe(time.Since(start).Seconds())

	s.log.Info("booking persisted as pending",
		"order_id", order.OrderID,
		"seat_id", order.SeatID,
		"expires_at", expiresAt,
	)
	return nil
}

func (s *BookingService) ExpireStaleBookings(ctx context.Context) (int64, error) {
	expired, err := s.pg.ExpirePendingBookings(ctx)
	if err != nil {
		return 0, err
	}
	for _, b := range expired {
		_ = s.redis.ReleaseHoldOwned(ctx, b.EventID, b.SeatID, b.ID)
		_ = s.redis.InvalidateSeatMap(ctx, b.EventID)
		s.log.Info("booking expired by timeout",
			"booking_id", b.ID,
			"seat_id", b.SeatID,
		)
	}
	return int64(len(expired)), nil
}

func (s *BookingService) RefreshHoldMetrics(ctx context.Context) {
	count, err := s.redis.ActiveHoldsCount(ctx)
	if err == nil {
		metrics.RedisActiveHolds.Set(float64(count))
	}
}
