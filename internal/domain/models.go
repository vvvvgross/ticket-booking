package domain

import "time"

type SeatStatus string

const (
	SeatAvailable SeatStatus = "available"
	SeatHeld      SeatStatus = "held"
	SeatSold      SeatStatus = "sold"
)

type BookingStatus string

const (
	BookingPending           BookingStatus = "pending"
	BookingConfirmed         BookingStatus = "confirmed"
	BookingExpired           BookingStatus = "expired"
	BookingFailed            BookingStatus = "failed"
	BookingFailedSeatTaken   BookingStatus = "failed_seat_taken"
	BookingFailedInvalidSeat BookingStatus = "failed_invalid_seat"
	BookingFailedHoldExpired BookingStatus = "failed_hold_expired"
)

const HoldDuration = 10 * time.Minute

type Event struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Venue       string    `json:"venue"`
	StartsAt    time.Time `json:"starts_at"`
	TotalSeats  int       `json:"total_seats"`
	Description string    `json:"description,omitempty"`
}

type Seat struct {
	ID      string     `json:"id"`
	EventID string     `json:"event_id"`
	Row     int        `json:"row"`
	Number  int        `json:"number"`
	Status  SeatStatus `json:"status"`
}

type Booking struct {
	ID            string        `json:"id"`
	UserID        string        `json:"user_id"`
	EventID       string        `json:"event_id"`
	SeatID        string        `json:"seat_id"`
	Status        BookingStatus `json:"status"`
	CreatedAt     time.Time     `json:"created_at"`
	ExpiresAt     time.Time     `json:"expires_at,omitempty"`
	ConfirmedAt   *time.Time    `json:"confirmed_at,omitempty"`
	FailureReason *string       `json:"failure_reason,omitempty"`
}

type BookingRequest struct {
	UserID string `json:"user_id"`
	SeatID string `json:"seat_id"`
}

type BookingAcceptedResponse struct {
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
	Message   string `json:"message"`
	ExpiresAt string `json:"expires_at"`
}

type TicketOrderEvent struct {
	OrderID   string    `json:"order_id"`
	UserID    string    `json:"user_id"`
	EventID   string    `json:"event_id"`
	SeatID    string    `json:"seat_id"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

type SeatMapResponse struct {
	EventID string `json:"event_id"`
	Seats   []Seat `json:"seats"`
}
