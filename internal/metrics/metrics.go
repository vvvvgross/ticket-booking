package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	BookingRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "booking_requests_total",
			Help: "Total number of booking requests received by the API",
		},
		[]string{"status"},
	)

	BookingProcessingDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "booking_processing_duration_seconds",
			Help:    "Time spent processing a booking order in the worker",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)

	RedisActiveHolds = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "redis_active_holds",
			Help: "Number of active seat holds in Redis",
		},
	)

	PostgresTransactionDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "postgres_transaction_duration_seconds",
			Help:    "Duration of PostgreSQL confirm transactions",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1},
		},
	)

	KafkaQueueDelay = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "kafka_queue_delay_seconds",
			Help:    "Time between API accepting an order and worker starting to process it",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		},
	)

	KafkaMessagesProcessed = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "kafka_messages_processed_total",
			Help: "Total Kafka messages processed by workers",
		},
	)

	HTTPRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request latency",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
		},
		[]string{"method", "path", "status"},
	)
)

func Handler() http.Handler {
	return promhttp.Handler()
}

func ObserveHTTP(method, path, status string, d time.Duration) {
	HTTPRequestDuration.WithLabelValues(method, path, status).Observe(d.Seconds())
}
