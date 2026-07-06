.PHONY: up up-observability down build run-api run-worker test test-integration loadtest loadtest-one-seat loadtest-many-seats tidy migrate-up migrate-down grafana logs

POSTGRES_DSN ?= postgres://ticket:ticket@localhost:5432/ticket_booking?sslmode=disable
EVENT_ID ?= a0000000-0000-4000-8000-000000000001
CONCURRENCY ?= 5000

up:
	docker compose up -d --build

up-observability:
	docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d --build

down:
	docker compose -f docker-compose.yml -f docker-compose.observability.yml down -v --remove-orphans

build:
	go build -buildvcs=false -o bin/api ./cmd/api
	go build -buildvcs=false -o bin/worker ./cmd/worker

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

tidy:
	go mod tidy

migrate-up:
	psql "$(POSTGRES_DSN)" -f migrations/001_init.up.sql

migrate-down:
	psql "$(POSTGRES_DSN)" -f migrations/001_init.down.sql

loadtest: loadtest-one-seat

loadtest-one-seat:
	go run ./scripts/loadtest -concurrency $(CONCURRENCY) -event $(EVENT_ID)

loadtest-many-seats:
	@echo "Run several one-seat tests against different seats or extend scripts/loadtest for a multi-seat scenario."
	go run ./scripts/loadtest -concurrency $(CONCURRENCY) -event $(EVENT_ID)

grafana:
	open http://localhost:3000 || xdg-open http://localhost:3000 || true

logs:
	docker compose logs -f api worker

test:
	go test ./...

test-integration:
	go test -tags=integration ./tests/integration -count=1
