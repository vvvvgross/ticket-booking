# What was fixed

## P0 — correctness

- Moved the real anti-double-booking decision to the API hot path: `Redis SET NX seat:hold:{eventID}:{seatID}=orderID`.
- API now returns `409 Conflict` when the seat is already held/sold instead of returning `202` for every request.
- PostgreSQL `confirm` rejects expired bookings with `expires_at > NOW()` inside the transaction.
- Redis release is owner-token-safe via Lua: the key is deleted only if its value equals the booking ID.
- PostgreSQL seat updates now verify `RowsAffected()`.
- Added composite seat/event integrity: `bookings(event_id, seat_id)` references `seats(event_id, id)`.
- Worker persists Redis-held orders to PostgreSQL in one transaction: lock seat row, insert pending booking, mark seat held.
- Loadtest now checks actual `202` vs `409` results, polls the winning booking and confirms only the winner.

## P1 — high-load demo

- Worker exposes `/metrics` on port `8081`.
- Prometheus scrapes both API and Worker.
- Added `kafka_queue_delay_seconds` metric.
- Kafka producer key is `eventID:seatID`.
- Kafka topics are created explicitly: `ticket-orders` has 12 partitions, `ticket-orders-dlq` has 3.
- Malformed Kafka messages are sent to DLQ and committed, so poison messages do not block the consumer.
- Added integration test with build tag `integration` for 1000 concurrent requests against one seat.

## P2 — project polish

- Removed artificial `sync.Pool` usage from the booking response path.
- Split compose into core stack and optional observability stack.
- Added GELF logging driver override for Graylog.
- Updated README so it describes the actual behavior and expected loadtest result.
- Added Makefile commands for core stack, observability, loadtest and integration test.
