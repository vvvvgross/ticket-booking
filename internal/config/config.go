package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr    string
	MetricsAddr string

	PostgresDSN string
	RedisAddr   string
	RedisDB     int

	KafkaBrokers []string
	KafkaTopic   string
	KafkaGroupID string

	HoldDuration time.Duration

	JaegerEndpoint string
	TracingEnabled bool
	ServiceName    string
	Environment    string
}

func Load() Config {
	return Config{
		HTTPAddr:    getEnv("HTTP_ADDR", ":8080"),
		MetricsAddr: getEnv("METRICS_ADDR", ":8081"),

		PostgresDSN: getEnv("POSTGRES_DSN", "postgres://ticket:ticket@localhost:5432/ticket_booking?sslmode=disable"),
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		RedisDB:     getEnvInt("REDIS_DB", 0),

		KafkaBrokers: []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
		KafkaTopic:   getEnv("KAFKA_TOPIC", "ticket-orders"),
		KafkaGroupID: getEnv("KAFKA_GROUP_ID", "ticket-booking-workers"),

		HoldDuration: getEnvDuration("HOLD_DURATION", 10*time.Minute),

		JaegerEndpoint: getEnv("JAEGER_ENDPOINT", "localhost:4318"),
		TracingEnabled: getEnvBool("TRACING_ENABLED", true),
		ServiceName:    getEnv("SERVICE_NAME", "ticket-booking"),
		Environment:    getEnv("ENVIRONMENT", "development"),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func getEnvBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}
