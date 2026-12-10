package worker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	workerDuplicateTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "worker_duplicate_total",
		Help: "Total worker deliveries skipped because another worker holds the lock.",
	})

	deliveryAttemptsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "delivery_attempts_total",
		Help: "Total worker delivery attempts by channel and outcome.",
	}, []string{"channel", "outcome"})

	retryScheduledTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "retry_scheduled_total",
		Help: "Total retry messages published by channel.",
	}, []string{"channel"})

	dlqTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dlq_total",
		Help: "Total dead-letter messages published by channel.",
	}, []string{"channel"})

	workerPanicTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "worker_panic_total",
		Help: "Total panics recovered while handling worker deliveries.",
	})
)

// observeDelivery увеличивает счётчик результатов доставки.
func observeDelivery(channel, outcome string) {
	deliveryAttemptsTotal.WithLabelValues(channel, outcome).Inc()
}

// observeRetryScheduled увеличивает счётчик запланированных повторов.
func observeRetryScheduled(channel string) {
	retryScheduledTotal.WithLabelValues(channel).Inc()
}

// observeDLQ увеличивает счётчик сообщений, отправленных в DLQ.
func observeDLQ(channel string) {
	dlqTotal.WithLabelValues(channel).Inc()
}
