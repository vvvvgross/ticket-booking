package domain

import "errors"

var (
	ErrInvalidInput      = errors.New("invalid input")
	ErrSeatTaken         = errors.New("seat is already held or sold")
	ErrBookingExpired    = errors.New("booking expired")
	ErrBookingNotPending = errors.New("booking is not pending")
	ErrSeatNotAvailable  = errors.New("seat is not available")
	ErrHoldLost          = errors.New("redis hold is missing or owned by another booking")
)
