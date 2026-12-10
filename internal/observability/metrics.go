package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// durationBuckets - общие границы гистограмм длительности операций.
var durationBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
}

// Metrics хранит собственный реестр и коллекторы метрик приложения.
type Metrics struct {
	registry *prometheus.Registry

	grpcRequests         *prometheus.CounterVec
	grpcDuration         *prometheus.HistogramVec
	httpRequests         *prometheus.CounterVec
	httpDuration         *prometheus.HistogramVec
	notificationsCreated *prometheus.CounterVec
	idempotencyRequests  *prometheus.CounterVec
	rateLimited          prometheus.Counter
	outboxPending        prometheus.Gauge
	outboxOldestAge      prometheus.Gauge
	outboxPublished      *prometheus.CounterVec
	deliveryAttempts     *prometheus.CounterVec
	deliveryDuration     *prometheus.HistogramVec
	retryScheduled       *prometheus.CounterVec
	dlq                  *prometheus.CounterVec
	workerInFlight       *prometheus.GaugeVec
	workerDuplicate      *prometheus.CounterVec
	providerErrors       *prometheus.CounterVec
	workerPanic          prometheus.Counter
	brokerReconnects     prometheus.Counter
	brokerPublish        *prometheus.CounterVec
	brokerConsume        *prometheus.CounterVec
	replay               *prometheus.CounterVec
}

// NewMetrics собирает коллекторы и регистрирует их в приватном реестре.
func NewMetrics() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),

		grpcRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_grpc_requests_total",
			Help: "Total gRPC requests by method and code.",
		}, []string{"method", "code"}),
		grpcDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "notifyhub_grpc_request_duration_seconds",
			Help:    "gRPC request duration in seconds by method.",
			Buckets: durationBuckets,
		}, []string{"method"}),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_http_requests_total",
			Help: "Total HTTP requests by method and code.",
		}, []string{"method", "code"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "notifyhub_http_request_duration_seconds",
			Help:    "HTTP request duration in seconds by method.",
			Buckets: durationBuckets,
		}, []string{"method"}),
		notificationsCreated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_notifications_created_total",
			Help: "Total notification creation attempts by channel and status.",
		}, []string{"channel", "status"}),
		idempotencyRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_idempotency_requests_total",
			Help: "Total idempotency checks by result.",
		}, []string{"result"}),
		rateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "notifyhub_rate_limited_total",
			Help: "Total requests rejected by rate limiting.",
		}),
		outboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "notifyhub_outbox_pending",
			Help: "Number of pending outbox events.",
		}),
		outboxOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "notifyhub_outbox_oldest_age_seconds",
			Help: "Age in seconds of the oldest pending outbox event.",
		}),
		outboxPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_outbox_published_total",
			Help: "Total outbox publish attempts by result.",
		}, []string{"result"}),
		deliveryAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_delivery_attempts_total",
			Help: "Total delivery attempts by channel and outcome.",
		}, []string{"channel", "outcome"}),
		deliveryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "notifyhub_delivery_duration_seconds",
			Help:    "Delivery duration in seconds by channel.",
			Buckets: durationBuckets,
		}, []string{"channel"}),
		retryScheduled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_retry_scheduled_total",
			Help: "Total scheduled retries by channel.",
		}, []string{"channel"}),
		dlq: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_dlq_total",
			Help: "Total messages sent to the dead-letter queue by channel.",
		}, []string{"channel"}),
		workerInFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "notifyhub_worker_in_flight",
			Help: "Number of worker deliveries in flight by channel.",
		}, []string{"channel"}),
		workerDuplicate: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_worker_duplicate_total",
			Help: "Total duplicate worker deliveries by channel.",
		}, []string{"channel"}),
		providerErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_provider_errors_total",
			Help: "Total provider errors by channel and class.",
		}, []string{"channel", "class"}),
		workerPanic: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "notifyhub_worker_panic_total",
			Help: "Total recovered worker panics.",
		}),
		brokerReconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "notifyhub_broker_reconnects_total",
			Help: "Total broker reconnects.",
		}),
		brokerPublish: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_broker_publish_total",
			Help: "Total broker publish attempts by result.",
		}, []string{"result"}),
		brokerConsume: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_broker_consume_total",
			Help: "Total broker consume attempts by result.",
		}, []string{"result"}),
		replay: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifyhub_replay_total",
			Help: "Total replay operations by result.",
		}, []string{"result"}),
	}

	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.grpcRequests,
		m.grpcDuration,
		m.httpRequests,
		m.httpDuration,
		m.notificationsCreated,
		m.idempotencyRequests,
		m.rateLimited,
		m.outboxPending,
		m.outboxOldestAge,
		m.outboxPublished,
		m.deliveryAttempts,
		m.deliveryDuration,
		m.retryScheduled,
		m.dlq,
		m.workerInFlight,
		m.workerDuplicate,
		m.providerErrors,
		m.workerPanic,
		m.brokerReconnects,
		m.brokerPublish,
		m.brokerConsume,
		m.replay,
	)

	return m
}

// Registry возвращает приватный реестр метрик.
func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler возвращает HTTP-обработчик экспозиции в формате Prometheus.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveGRPC фиксирует результат и длительность gRPC-запроса.
func (m *Metrics) ObserveGRPC(method, code string, duration time.Duration) {
	if m == nil {
		return
	}
	m.grpcRequests.WithLabelValues(method, code).Inc()
	m.grpcDuration.WithLabelValues(method).Observe(duration.Seconds())
}

// ObserveHTTP фиксирует результат и длительность HTTP-запроса.
func (m *Metrics) ObserveHTTP(method, code string, duration time.Duration) {
	if m == nil {
		return
	}
	m.httpRequests.WithLabelValues(method, code).Inc()
	m.httpDuration.WithLabelValues(method).Observe(duration.Seconds())
}

// IncNotificationCreated увеличивает счётчик созданных уведомлений.
func (m *Metrics) IncNotificationCreated(channel, status string) {
	if m == nil {
		return
	}
	m.notificationsCreated.WithLabelValues(channel, status).Inc()
}

// IncIdempotency учитывает результат проверки идемпотентности.
func (m *Metrics) IncIdempotency(result string) {
	if m == nil {
		return
	}
	m.idempotencyRequests.WithLabelValues(result).Inc()
}

// IncRateLimited учитывает запросы, отклонённые ограничителем частоты.
func (m *Metrics) IncRateLimited() {
	if m == nil {
		return
	}
	m.rateLimited.Inc()
}

// SetOutboxStats обновляет gauge-метрики состояния outbox.
func (m *Metrics) SetOutboxStats(pending int64, oldest time.Duration) {
	if m == nil {
		return
	}
	m.outboxPending.Set(float64(pending))
	m.outboxOldestAge.Set(oldest.Seconds())
}

// IncOutboxPublished учитывает попытки публикации outbox.
func (m *Metrics) IncOutboxPublished(result string) {
	if m == nil {
		return
	}
	m.outboxPublished.WithLabelValues(result).Inc()
}

// ObserveDelivery фиксирует попытку доставки и её длительность.
func (m *Metrics) ObserveDelivery(channel, outcome string, duration time.Duration) {
	if m == nil {
		return
	}
	m.deliveryAttempts.WithLabelValues(channel, outcome).Inc()
	m.deliveryDuration.WithLabelValues(channel).Observe(duration.Seconds())
}

// IncRetryScheduled учитывает запланированные повторные доставки.
func (m *Metrics) IncRetryScheduled(channel string) {
	if m == nil {
		return
	}
	m.retryScheduled.WithLabelValues(channel).Inc()
}

// IncDLQ учитывает сообщения, отправленные в DLQ.
func (m *Metrics) IncDLQ(channel string) {
	if m == nil {
		return
	}
	m.dlq.WithLabelValues(channel).Inc()
}

// IncWorkerInFlight увеличивает число активных доставок воркера.
func (m *Metrics) IncWorkerInFlight(channel string) {
	if m == nil {
		return
	}
	m.workerInFlight.WithLabelValues(channel).Inc()
}

// DecWorkerInFlight уменьшает число активных доставок воркера.
func (m *Metrics) DecWorkerInFlight(channel string) {
	if m == nil {
		return
	}
	m.workerInFlight.WithLabelValues(channel).Dec()
}

// IncWorkerDuplicate учитывает доставки, пропущенные из-за блокировки.
func (m *Metrics) IncWorkerDuplicate(channel string) {
	if m == nil {
		return
	}
	m.workerDuplicate.WithLabelValues(channel).Inc()
}

// IncProviderError учитывает ошибки провайдера по классу.
func (m *Metrics) IncProviderError(channel, class string) {
	if m == nil {
		return
	}
	m.providerErrors.WithLabelValues(channel, class).Inc()
}

// IncWorkerPanic учитывает восстановленные паники воркера.
func (m *Metrics) IncWorkerPanic() {
	if m == nil {
		return
	}
	m.workerPanic.Inc()
}

// IncBrokerReconnect учитывает переподключения к брокеру.
func (m *Metrics) IncBrokerReconnect() {
	if m == nil {
		return
	}
	m.brokerReconnects.Inc()
}

// ObserveBrokerPublish учитывает попытки публикации в брокер.
func (m *Metrics) ObserveBrokerPublish(result string) {
	if m == nil {
		return
	}
	m.brokerPublish.WithLabelValues(result).Inc()
}

// ObserveBrokerConsume учитывает попытки чтения из брокера.
func (m *Metrics) ObserveBrokerConsume(result string) {
	if m == nil {
		return
	}
	m.brokerConsume.WithLabelValues(result).Inc()
}

// IncReplay учитывает операции replay по результату.
func (m *Metrics) IncReplay(result string) {
	if m == nil {
		return
	}
	m.replay.WithLabelValues(result).Inc()
}
