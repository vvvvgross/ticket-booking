package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vvvvgross/ticket-booking/internal/config"
	kafkaclient "github.com/vvvvgross/ticket-booking/internal/kafka"
	"github.com/vvvvgross/ticket-booking/internal/logging"
	"github.com/vvvvgross/ticket-booking/internal/metrics"
	"github.com/vvvvgross/ticket-booking/internal/repository/postgres"
	redisstore "github.com/vvvvgross/ticket-booking/internal/repository/redis"
	"github.com/vvvvgross/ticket-booking/internal/service"
	"github.com/vvvvgross/ticket-booking/internal/tracing"
)

func main() {
	cfg := config.Load()
	log := logging.New("worker")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.TracingEnabled {
		shutdownTracing, err := tracing.Init(ctx, cfg.ServiceName+"-worker", cfg.Environment, cfg.JaegerEndpoint)
		if err != nil {
			log.Warn("tracing disabled", "error", err)
		} else {
			defer func() { _ = shutdownTracing(context.Background()) }()
		}
	} else {
		log.Info("tracing disabled by config")
	}

	pg, err := postgres.NewStore(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres connection failed", "error", err)
		os.Exit(1)
	}
	defer pg.Close()

	redis := redisstore.NewStore(cfg.RedisAddr, cfg.RedisDB, cfg.HoldDuration)
	if err := redis.Ping(ctx); err != nil {
		log.Error("redis connection failed", "error", err)
		os.Exit(1)
	}
	defer redis.Close()

	consumer := kafkaclient.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaGroupID)
	defer consumer.Close()

	bookingSvc := service.NewBookingService(pg, redis, nil, log, cfg.HoldDuration)

	metricsSrv := startMetricsServer(cfg.MetricsAddr, log)
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(shutdownCtx)
	}()

	go runExpiryLoop(ctx, bookingSvc, log)
	go runMetricsLoop(ctx, bookingSvc)

	log.Info("worker started", "topic", cfg.KafkaTopic, "group", cfg.KafkaGroupID, "metrics_addr", cfg.MetricsAddr)

	for {
		select {
		case <-ctx.Done():
			log.Info("worker shutting down")
			return
		default:
		}

		msg, msgCtx, order, err := consumer.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("fetch message failed", "error", err)
			time.Sleep(time.Second)
			continue
		}

		if err := bookingSvc.ProcessOrder(msgCtx, order); err != nil {
			log.Error("process order failed",
				"order_id", order.OrderID,
				"error", err,
			)
			// Don't commit transient failures — Kafka will retry while Redis owner token is alive.
			continue
		}

		if err := consumer.CommitMessage(ctx, msg); err != nil {
			log.Error("commit message failed", "error", err)
			continue
		}
		metrics.KafkaMessagesProcessed.Inc()
	}
}

func startMetricsServer(addr string, log *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Info("worker metrics server started", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("worker metrics server failed", "error", err)
		}
	}()
	return srv
}

func runExpiryLoop(ctx context.Context, svc *service.BookingService, log *slog.Logger) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := svc.ExpireStaleBookings(ctx)
			if err != nil {
				log.Error("expire bookings failed", "error", err)
			} else if n > 0 {
				log.Info("bookings expired by timeout", "count", n)
			}
		}
	}
}

func runMetricsLoop(ctx context.Context, svc *service.BookingService) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			svc.RefreshHoldMetrics(ctx)
		}
	}
}
