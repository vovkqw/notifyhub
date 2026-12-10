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

	workerDeliveryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_delivery_total",
		Help: "Total worker delivery attempts by channel and outcome.",
	}, []string{"channel", "outcome"})

	workerPanicTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "worker_panic_total",
		Help: "Total panics recovered while handling worker deliveries.",
	})
)

// observeDelivery увеличивает счётчик результатов доставки.
func observeDelivery(channel, outcome string) {
	workerDeliveryTotal.WithLabelValues(channel, outcome).Inc()
}
