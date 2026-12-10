package broker

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	publishTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "broker_publish_total",
		Help: "Total publish attempts by result.",
	}, []string{"result"})

	consumeTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "broker_consume_total",
		Help: "Total consumed messages by result.",
	}, []string{"result"})

	reconnectsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "broker_reconnects_total",
		Help: "Total broker reconnects.",
	})
)

// RecordReconnect увеличивает счётчик переподключений к брокеру.
func RecordReconnect() {
	reconnectsTotal.Inc()
}

// observePublish увеличивает счётчик публикаций.
// Допустимые значения result: success, error, unroutable, nack, timeout.
func observePublish(result string) {
	publishTotal.WithLabelValues(result).Inc()
}

// observeConsume увеличивает счётчик потребления сообщений.
// Допустимые значения result: ack, nack, error.
func observeConsume(result string) {
	consumeTotal.WithLabelValues(result).Inc()
}
