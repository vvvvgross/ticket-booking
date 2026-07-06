package domain

import "testing"

func TestHoldDurationIsTenMinutes(t *testing.T) {
	if HoldDuration.Minutes() != 10 {
		t.Fatalf("expected 10 minute hold, got %v", HoldDuration)
	}
}

func TestBookingStatuses(t *testing.T) {
	statuses := []BookingStatus{
		BookingPending,
		BookingConfirmed,
		BookingExpired,
		BookingFailed,
		BookingFailedSeatTaken,
		BookingFailedInvalidSeat,
		BookingFailedHoldExpired,
	}
	seen := map[BookingStatus]bool{}
	for _, s := range statuses {
		if s == "" {
			t.Fatal("empty booking status")
		}
		if seen[s] {
			t.Fatalf("duplicate booking status: %s", s)
		}
		seen[s] = true
	}
}
