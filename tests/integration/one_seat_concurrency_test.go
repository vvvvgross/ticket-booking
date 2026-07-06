//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestOneSeatThunderingHerd(t *testing.T) {
	baseURL := getenv("API_URL", "http://localhost:8080")
	eventID := getenv("EVENT_ID", "a0000000-0000-4000-8000-000000000001")
	concurrency := getenvInt("CONCURRENCY", 1000)
	client := &http.Client{Timeout: 30 * time.Second}

	seatID, err := fetchFirstAvailableSeat(client, baseURL, eventID)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	statuses := make(chan int, concurrency)
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go func(i int) {
			defer wg.Done()
			status, err := requestBooking(client, baseURL, eventID, seatID, fmt.Sprintf("integration-user-%d", i))
			if err != nil {
				t.Logf("request failed: %v", err)
				statuses <- 0
				return
			}
			statuses <- status
		}(i)
	}
	wg.Wait()
	close(statuses)

	accepted := 0
	conflicts := 0
	other := 0
	for status := range statuses {
		switch status {
		case http.StatusAccepted:
			accepted++
		case http.StatusConflict:
			conflicts++
		default:
			other++
		}
	}

	if accepted != 1 || conflicts != concurrency-1 || other != 0 {
		t.Fatalf("expected accepted=1 conflicts=%d other=0, got accepted=%d conflicts=%d other=%d", concurrency-1, accepted, conflicts, other)
	}
}

func fetchFirstAvailableSeat(client *http.Client, baseURL, eventID string) (string, error) {
	resp, err := client.Get(fmt.Sprintf("%s/api/v1/events/%s/seats", baseURL, eventID))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("seat map status=%d body=%s", resp.StatusCode, string(body))
	}
	var result struct {
		Seats []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"seats"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	for _, seat := range result.Seats {
		if seat.Status == "available" {
			return seat.ID, nil
		}
	}
	return "", fmt.Errorf("no available seats")
}

func requestBooking(client *http.Client, baseURL, eventID, seatID, userID string) (int, error) {
	payload, _ := json.Marshal(map[string]string{"user_id": userID, "seat_id": seatID})
	resp, err := client.Post(fmt.Sprintf("%s/api/v1/events/%s/bookings", baseURL, eventID), "application/json", bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func getenvInt(key string, fallback int) int {
	if value := os.Getenv(key); value != "" {
		parsed, err := strconv.Atoi(value)
		if err == nil {
			return parsed
		}
	}
	return fallback
}
