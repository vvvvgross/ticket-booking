package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vvvvgross/ticket-booking/internal/config"
	"github.com/vvvvgross/ticket-booking/internal/handler"
	kafkaclient "github.com/vvvvgross/ticket-booking/internal/kafka"
	"github.com/vvvvgross/ticket-booking/internal/logging"
	"github.com/vvvvgross/ticket-booking/internal/repository/postgres"
	redisstore "github.com/vvvvgross/ticket-booking/internal/repository/redis"
	"github.com/vvvvgross/ticket-booking/internal/service"
	"github.com/vvvvgross/ticket-booking/internal/tracing"
)

func main() {
	cfg := config.Load()
	log := logging.New("api")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.TracingEnabled {
		shutdownTracing, err := tracing.Init(ctx, cfg.ServiceName+"-api", cfg.Environment, cfg.JaegerEndpoint)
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

	producer := kafkaclient.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
	defer producer.Close()

	bookingSvc := service.NewBookingService(pg, redis, producer, log, cfg.HoldDuration)
	api := handler.NewAPI(bookingSvc, log)

	srv := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      api.Router(),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Info("api server started", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	log.Info("shutting down api server")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown error", "error", err)
	}
}
