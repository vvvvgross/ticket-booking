// Thundering herd load test: simulates thousands of concurrent booking requests
// against a single seat to verify Redis SET NX anti-double-booking under peak load.
//
// Usage:
//
//	go run ./scripts/loadtest -url http://localhost:8080 -concurrency 5000
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

var (
	totalRequests atomic.Int64
	acceptedCount atomic.Int64
	conflictCount atomic.Int64
	errorCount    atomic.Int64
	confirmCount  atomic.Int64
)

type bookingResult struct {
	orderID string
	status  int
	err     error
}

type booking struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

func main() {
	baseURL := flag.String("url", "http://localhost:8080", "API base URL")
	eventID := flag.String("event", "a0000000-0000-4000-8000-000000000001", "Event UUID")
	seatID := flag.String("seat", "", "Seat UUID (fetched automatically if empty)")
	concurrency := flag.Int("concurrency", 5000, "Number of concurrent requests")
	pollTimeout := flag.Duration("poll-timeout", 30*time.Second, "How long to wait for async worker persistence")
	confirm := flag.Bool("confirm", true, "Confirm the single winning booking after it becomes pending")
	flag.Parse()

	client := &http.Client{Timeout: 30 * time.Second}

	if *seatID == "" {
		seat, err := fetchFirstAvailableSeat(client, *baseURL, *eventID)
		if err != nil {
			panic(err)
		}
		*seatID = seat
		fmt.Printf("Target seat: %s\n", *seatID)
	}

	fmt.Printf("Starting thundering herd: %d concurrent requests → seat %s\n", *concurrency, *seatID)

	start := time.Now()
	results := make(chan bookingResult, *concurrency)
	var wg sync.WaitGroup
	wg.Add(*concurrency)

	for i := 0; i < *concurrency; i++ {
		go func(userNum int) {
			defer wg.Done()
			orderID, status, err := requestBooking(client, *baseURL, *eventID, *seatID, fmt.Sprintf("user-%d", userNum))
			results <- bookingResult{orderID: orderID, status: status, err: err}
		}(i)
	}

	wg.Wait()
	close(results)
	elapsed := time.Since(start)

	var accepted []string
	for r := range results {
		totalRequests.Add(1)
		if r.err != nil {
			errorCount.Add(1)
			continue
		}
		switch r.status {
		case http.StatusAccepted:
			acceptedCount.Add(1)
			accepted = append(accepted, r.orderID)
		case http.StatusConflict:
			conflictCount.Add(1)
		default:
			errorCount.Add(1)
		}
	}

	var finalBooking *booking
	if len(accepted) > 0 {
		b, err := waitBookingStatus(client, *baseURL, accepted[0], *pollTimeout)
		if err != nil {
			fmt.Printf("Winner status polling failed: %v\n", err)
		} else {
			finalBooking = b
			fmt.Printf("Winner order persisted: id=%s status=%s\n", b.ID, b.Status)
			if *confirm && b.Status == "pending" {
				if err := confirmBooking(client, *baseURL, b.ID); err == nil {
					confirmCount.Add(1)
					if confirmed, err := waitBookingStatus(client, *baseURL, b.ID, *pollTimeout); err == nil {
						finalBooking = confirmed
					}
				} else {
					fmt.Printf("Winner confirm failed: %v\n", err)
				}
			}
		}
	}

	fmt.Println("\n=== Load Test Results ===")
	fmt.Printf("Duration:          %s\n", elapsed)
	fmt.Printf("Total requests:    %d\n", totalRequests.Load())
	fmt.Printf("202 Accepted:      %d\n", acceptedCount.Load())
	fmt.Printf("409 Seat taken:    %d\n", conflictCount.Load())
	fmt.Printf("Other/errors:      %d\n", errorCount.Load())
	fmt.Printf("Confirmed:         %d\n", confirmCount.Load())
	fmt.Printf("RPS:               %.0f\n", float64(totalRequests.Load())/elapsed.Seconds())
	if finalBooking != nil {
		fmt.Printf("Final winner state: %s\n", finalBooking.Status)
	}
	if acceptedCount.Load() == 1 && conflictCount.Load() == int64(*concurrency-1) {
		fmt.Println("Invariant OK: exactly one request acquired the Redis hold; all others were rejected.")
	} else {
		fmt.Println("Invariant FAILED: expected 1 accepted request and all others as 409 conflicts.")
	}
	fmt.Println("\nOpen Grafana (http://localhost:3000) to inspect metrics under load.")
}

func fetchFirstAvailableSeat(client *http.Client, baseURL, eventID string) (string, error) {
	resp, err := client.Get(fmt.Sprintf("%s/api/v1/events/%s/seats", baseURL, eventID))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("seat map status=%d body=%s", resp.StatusCode, string(data))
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
	for _, s := range result.Seats {
		if s.Status == "available" {
			return s.ID, nil
		}
	}
	return "", fmt.Errorf("no available seats found")
}

func requestBooking(client *http.Client, baseURL, eventID, seatID, userID string) (string, int, error) {
	body, _ := json.Marshal(map[string]string{
		"user_id": userID,
		"seat_id": seatID,
	})
	resp, err := client.Post(
		fmt.Sprintf("%s/api/v1/events/%s/bookings", baseURL, eventID),
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", resp.StatusCode, err
	}

	if resp.StatusCode == http.StatusConflict {
		return "", resp.StatusCode, nil
	}
	if resp.StatusCode != http.StatusAccepted {
		return "", resp.StatusCode, fmt.Errorf("unexpected status: %d body=%s", resp.StatusCode, string(data))
	}

	var result struct {
		OrderID string `json:"order_id"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return "", resp.StatusCode, err
	}
	if result.OrderID == "" {
		return "", resp.StatusCode, fmt.Errorf("empty order_id")
	}
	return result.OrderID, resp.StatusCode, nil
}

func waitBookingStatus(client *http.Client, baseURL, orderID string, timeout time.Duration) (*booking, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		b, status, err := getBooking(client, baseURL, orderID)
		if err == nil && status == http.StatusOK {
			return b, nil
		}
		if status != http.StatusNotFound && err != nil {
			return nil, err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil, fmt.Errorf("timeout waiting for booking %s", orderID)
}

func getBooking(client *http.Client, baseURL, orderID string) (*booking, int, error) {
	resp, err := client.Get(fmt.Sprintf("%s/api/v1/bookings/%s", baseURL, orderID))
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, resp.StatusCode, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("get booking status=%d body=%s", resp.StatusCode, string(data))
	}
	var b booking
	if err := json.Unmarshal(data, &b); err != nil {
		return nil, resp.StatusCode, err
	}
	return &b, resp.StatusCode, nil
}

func confirmBooking(client *http.Client, baseURL, orderID string) error {
	resp, err := client.Post(
		fmt.Sprintf("%s/api/v1/bookings/%s/confirm", baseURL, orderID),
		"application/json",
		nil,
	)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("confirm status: %d body=%s", resp.StatusCode, string(data))
	}
	return nil
}
