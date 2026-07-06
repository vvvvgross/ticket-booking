# Ticket Booking & Anti-Double-Booking System

High-load REST API for mass ticket sales with **Thundering Herd** protection and **anti-double-booking guarantees**.

The project models a popular-event sale where thousands of clients can try to reserve the same seat at the same time. The important invariant is simple:

> For one event seat, only one request can acquire the 10-minute hold. All competing requests must be rejected, and only one confirmed ticket can be written to PostgreSQL.

## Architecture

```text
Client
  │
  ├─ POST /events/{eventID}/bookings
  │     API validates request
  │     Redis SET NX seat:hold:{eventID}:{seatID} = orderID, TTL=10m
  │     ├─ lock acquired: publish order to Kafka, return 202 Accepted
  │     └─ lock denied: return 409 Conflict
  │
  ├─ Worker consumes Kafka order
  │     verifies Redis owner token
  │     PostgreSQL transaction:
  │       SELECT seat FOR UPDATE
  │       INSERT pending booking
  │       UPDATE seat -> held
  │
  └─ POST /bookings/{bookingID}/confirm
        PostgreSQL transaction:
          SELECT booking FOR UPDATE
          reject if expires_at <= now()
          SELECT seat FOR UPDATE
          UPDATE booking -> confirmed
          UPDATE seat -> sold
        Redis lock is released only if owner token matches bookingID
```

| Component | Role |
|---|---|
| Go API | Synchronous Redis hold on hot path, asynchronous persistence via Kafka |
| Redis | Atomic distributed seat holds with `SET NX` + TTL + owner-token-safe release |
| Kafka | Buffers accepted orders and smooths PostgreSQL writes |
| PostgreSQL | Source of truth for events, seats and final booking states |
| Worker | Persists pending bookings, expires stale holds, exposes Prometheus metrics |
| Jaeger | Distributed tracing over HTTP → Kafka → Worker |
| Prometheus + Grafana | RPS, Redis holds, Kafka queue delay, PG transaction latency |
| Graylog | Optional centralized logs through Docker GELF logging driver |

## Fixed Business Invariants

This version explicitly protects against the main consistency bugs:

1. **No double booking:** Redis `SET NX` rejects concurrent hold attempts for the same event seat.
2. **No stale confirmation:** `confirm` checks `expires_at > NOW()` inside the PostgreSQL transaction.
3. **Safe Redis unlock:** Redis lock is deleted only when the stored owner token equals the booking ID.
4. **Seat/event consistency:** PostgreSQL has a composite foreign key `(event_id, seat_id) -> seats(event_id, id)`.
5. **RowsAffected checks:** critical `UPDATE seats ... WHERE status = ...` operations verify that exactly one row changed.
6. **Worker metrics:** API and Worker both expose `/metrics`; Prometheus scrapes both.
7. **Kafka partitions:** `ticket-orders` is created explicitly with 12 partitions; producer key is `eventID:seatID`.
8. **DLQ:** malformed Kafka messages are written to `ticket-orders-dlq` and committed so the consumer is not stuck forever.

## Quick Start

Core stack only:

```bash
make up
curl http://localhost:8080/health
```

Full stack with observability:

```bash
make up-observability
```

Services:

| Service | URL | Credentials |
|---|---|---|
| API | http://localhost:8080 | — |
| Worker metrics | http://localhost:8081/metrics | — |
| Grafana | http://localhost:3000 | admin / admin |
| Jaeger | http://localhost:16686 | — |
| Prometheus | http://localhost:9090 | — |
| Graylog | http://localhost:9000 | admin / admin |

## Demo Event

The migration creates one demo event with 100 seats:

```text
a0000000-0000-4000-8000-000000000001
```

Fetch the seat map:

```bash
curl http://localhost:8080/api/v1/events/a0000000-0000-4000-8000-000000000001/seats
```

Create a booking hold:

```bash
curl -X POST http://localhost:8080/api/v1/events/a0000000-0000-4000-8000-000000000001/bookings \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-1","seat_id":"<SEAT_UUID>"}'
```

Confirm the booking:

```bash
curl -X POST http://localhost:8080/api/v1/bookings/<ORDER_ID>/confirm
```

## Load Test: Thundering Herd

Run 5000 concurrent requests against one seat:

```bash
make loadtest-one-seat
# or
CONCURRENCY=5000 make loadtest-one-seat
```

Expected output shape:

```text
202 Accepted:      1
409 Seat taken:    4999
Other/errors:      0
Invariant OK: exactly one request acquired the Redis hold; all others were rejected.
```

The script now checks the actual booking result. It does not treat every `202 Accepted` as a successful booking. The one winning order is polled until the worker persists it as `pending`, then it is confirmed.

## Local Development Without Docker

```bash
export POSTGRES_DSN="postgres://ticket:ticket@localhost:5432/ticket_booking?sslmode=disable"
export REDIS_ADDR="localhost:6379"
export KAFKA_BROKERS="localhost:9092"

make migrate-up
make run-api
make run-worker
```

## API Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/health` | API health check |
| GET | `/metrics` | API Prometheus metrics |
| GET | `/api/v1/events/{id}/seats` | Seat map with Redis-held seats merged into response |
| POST | `/api/v1/events/{id}/bookings` | Acquire Redis hold and enqueue accepted order |
| GET | `/api/v1/bookings/{id}` | Booking status |
| POST | `/api/v1/bookings/{id}/confirm` | Finalize ticket purchase before hold expiry |

## Project Structure

```text
cmd/
  api/                 HTTP server
  worker/              Kafka consumer, expiry loop, worker metrics server
internal/
  config/              Environment configuration
  domain/              Models and domain errors
  handler/             Chi HTTP handlers
  kafka/               Kafka producer/consumer + DLQ + trace headers
  metrics/             Prometheus instrumentation
  repository/          PostgreSQL + Redis stores
  service/             Booking business logic
  tracing/             OpenTelemetry → Jaeger
migrations/            SQL schema + seed data
scripts/loadtest/      Thundering herd simulator
deploy/               Prometheus & Grafana configs
```

## Useful Commands

```bash
make up                  # core services
make up-observability    # core + Jaeger + Prometheus + Grafana + Graylog
make down                # stop and remove volumes
make test                # unit tests
make loadtest-one-seat   # anti-double-booking load test
make test-integration    # 1000 concurrent HTTP requests against one seat
make logs                # API and worker logs
make grafana             # open Grafana
```
