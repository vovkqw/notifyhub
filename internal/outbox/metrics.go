package outbox

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	outboxPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_pending",
		Help: "Number of unpublished outbox events.",
	})

	outboxOldestAge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "outbox_oldest_age_seconds",
		Help: "Age in seconds of the oldest due unpublished outbox event.",
	})

	outboxPublishedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "outbox_published_total",
		Help: "Total outbox publish attempts by result.",
	}, []string{"result"})
)

// setOutboxStats обновляет gauge-метрики состояния outbox.
func setOutboxStats(stats Stats) {
	outboxPending.Set(float64(stats.Pending))
	outboxOldestAge.Set(stats.OldestAge.Seconds())
}

// observeOutboxPublished увеличивает счётчик публикаций.
// Допустимые значения result: success, error.
func observeOutboxPublished(result string) {
	outboxPublishedTotal.WithLabelValues(result).Inc()
}
