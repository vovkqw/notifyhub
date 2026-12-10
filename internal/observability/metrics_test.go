package observability

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

var wantAppMetricNames = []string{
	"notifyhub_grpc_requests_total",
	"notifyhub_grpc_request_duration_seconds",
	"notifyhub_http_requests_total",
	"notifyhub_http_request_duration_seconds",
	"notifyhub_notifications_created_total",
	"notifyhub_idempotency_requests_total",
	"notifyhub_rate_limited_total",
	"notifyhub_outbox_pending",
	"notifyhub_outbox_oldest_age_seconds",
	"notifyhub_outbox_published_total",
	"notifyhub_delivery_attempts_total",
	"notifyhub_delivery_duration_seconds",
	"notifyhub_retry_scheduled_total",
	"notifyhub_dlq_total",
	"notifyhub_worker_in_flight",
	"notifyhub_worker_duplicate_total",
	"notifyhub_provider_errors_total",
	"notifyhub_worker_panic_total",
	"notifyhub_broker_reconnects_total",
	"notifyhub_broker_publish_total",
	"notifyhub_broker_consume_total",
	"notifyhub_replay_total",
}

func exerciseMetrics(m *Metrics) {
	m.ObserveGRPC("/notifyhub.v1.NotificationService/CreateNotification", "OK", 150*time.Millisecond)
	m.ObserveHTTP("POST", "201", 25*time.Millisecond)
	m.IncNotificationCreated("email", "queued")
	m.IncIdempotency("hit")
	m.IncRateLimited()
	m.SetOutboxStats(7, 3*time.Minute)
	m.IncOutboxPublished("success")
	m.ObserveDelivery("email", "success", 250*time.Millisecond)
	m.ObserveDelivery("email", "success", 750*time.Millisecond)
	m.IncRetryScheduled("email")
	m.IncDLQ("email")
	m.IncWorkerInFlight("email")
	m.IncWorkerInFlight("email")
	m.DecWorkerInFlight("email")
	m.IncWorkerDuplicate("email")
	m.IncProviderError("email", "timeout")
	m.IncWorkerPanic()
	m.IncBrokerReconnect()
	m.ObserveBrokerPublish("success")
	m.ObserveBrokerConsume("ack")
	m.IncReplay("success")
}

func assertFloat64(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func gatherMetricFamilies(t *testing.T, gatherer prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func labelsMatch(pairs []*dto.LabelPair, want map[string]string) bool {
	if len(pairs) != len(want) {
		return false
	}
	for _, pair := range pairs {
		value, ok := want[pair.GetName()]
		if !ok || value != pair.GetValue() {
			return false
		}
	}
	return true
}

func histogramStats(
	t *testing.T,
	gatherer prometheus.Gatherer,
	name string,
	labels map[string]string,
) (uint64, float64) {
	t.Helper()

	family := gatherMetricFamilies(t, gatherer)[name]
	if family == nil {
		t.Fatalf("metric %q not found", name)
	}
	for _, metric := range family.GetMetric() {
		if !labelsMatch(metric.GetLabel(), labels) {
			continue
		}
		histogram := metric.GetHistogram()
		if histogram == nil {
			t.Fatalf("metric %q is not a histogram", name)
		}
		return histogram.GetSampleCount(), histogram.GetSampleSum()
	}
	t.Fatalf("metric %q with labels %v not found", name, labels)
	return 0, 0
}

func TestNewMetricsIndependentRegistries(t *testing.T) {
	first := NewMetrics()
	second := NewMetrics()

	if first.Registry() == nil || second.Registry() == nil {
		t.Fatal("Registry() = nil, want private registry")
	}
	if first.Registry() == second.Registry() {
		t.Fatal("NewMetrics() returned instances with the same registry")
	}
	if first.Registry() == prometheus.DefaultRegisterer {
		t.Fatal("NewMetrics() uses prometheus.DefaultRegisterer")
	}

	first.IncNotificationCreated("email", "queued")
	second.IncNotificationCreated("email", "queued")

	assertFloat64(t, "first notifications created",
		testutil.ToFloat64(first.notificationsCreated.WithLabelValues("email", "queued")), 1)
	assertFloat64(t, "second notifications created",
		testutil.ToFloat64(second.notificationsCreated.WithLabelValues("email", "queued")), 1)
}

func TestMetricsRecordAllSignals(t *testing.T) {
	m := NewMetrics()
	exerciseMetrics(m)

	assertFloat64(t, "grpc requests",
		testutil.ToFloat64(m.grpcRequests.WithLabelValues("/notifyhub.v1.NotificationService/CreateNotification", "OK")), 1)
	assertFloat64(t, "http requests",
		testutil.ToFloat64(m.httpRequests.WithLabelValues("POST", "201")), 1)
	assertFloat64(t, "notifications created",
		testutil.ToFloat64(m.notificationsCreated.WithLabelValues("email", "queued")), 1)
	assertFloat64(t, "idempotency requests",
		testutil.ToFloat64(m.idempotencyRequests.WithLabelValues("hit")), 1)
	assertFloat64(t, "rate limited", testutil.ToFloat64(m.rateLimited), 1)
	assertFloat64(t, "outbox pending", testutil.ToFloat64(m.outboxPending), 7)
	assertFloat64(t, "outbox oldest age", testutil.ToFloat64(m.outboxOldestAge), 180)
	assertFloat64(t, "outbox published",
		testutil.ToFloat64(m.outboxPublished.WithLabelValues("success")), 1)
	assertFloat64(t, "delivery attempts",
		testutil.ToFloat64(m.deliveryAttempts.WithLabelValues("email", "success")), 2)
	assertFloat64(t, "retry scheduled",
		testutil.ToFloat64(m.retryScheduled.WithLabelValues("email")), 1)
	assertFloat64(t, "dlq", testutil.ToFloat64(m.dlq.WithLabelValues("email")), 1)
	assertFloat64(t, "worker in flight",
		testutil.ToFloat64(m.workerInFlight.WithLabelValues("email")), 1)
	assertFloat64(t, "worker duplicate",
		testutil.ToFloat64(m.workerDuplicate.WithLabelValues("email")), 1)
	assertFloat64(t, "provider errors",
		testutil.ToFloat64(m.providerErrors.WithLabelValues("email", "timeout")), 1)
	assertFloat64(t, "worker panic", testutil.ToFloat64(m.workerPanic), 1)
	assertFloat64(t, "broker reconnects", testutil.ToFloat64(m.brokerReconnects), 1)
	assertFloat64(t, "broker publish",
		testutil.ToFloat64(m.brokerPublish.WithLabelValues("success")), 1)
	assertFloat64(t, "broker consume",
		testutil.ToFloat64(m.brokerConsume.WithLabelValues("ack")), 1)
	assertFloat64(t, "replay", testutil.ToFloat64(m.replay.WithLabelValues("success")), 1)

	if got := testutil.CollectAndCount(m.deliveryDuration); got != 1 {
		t.Errorf("delivery duration series = %d, want 1", got)
	}

	grpcCount, grpcSum := histogramStats(t, m.Registry(),
		"notifyhub_grpc_request_duration_seconds",
		map[string]string{"method": "/notifyhub.v1.NotificationService/CreateNotification"})
	if grpcCount != 1 {
		t.Errorf("grpc duration sample count = %d, want 1", grpcCount)
	}
	assertFloat64(t, "grpc duration sum", grpcSum, 0.15)

	httpCount, httpSum := histogramStats(t, m.Registry(),
		"notifyhub_http_request_duration_seconds", map[string]string{"method": "POST"})
	if httpCount != 1 {
		t.Errorf("http duration sample count = %d, want 1", httpCount)
	}
	assertFloat64(t, "http duration sum", httpSum, 0.025)

	deliveryCount, deliverySum := histogramStats(t, m.Registry(),
		"notifyhub_delivery_duration_seconds", map[string]string{"channel": "email"})
	if deliveryCount != 2 {
		t.Errorf("delivery duration sample count = %d, want 2", deliveryCount)
	}
	assertFloat64(t, "delivery duration sum", deliverySum, 1)
}

func TestMetricsDurationBuckets(t *testing.T) {
	m := NewMetrics()
	m.ObserveGRPC("Method", "OK", time.Millisecond)
	m.ObserveHTTP("GET", "200", time.Millisecond)
	m.ObserveDelivery("email", "success", time.Millisecond)

	wantBuckets := []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	families := gatherMetricFamilies(t, m.Registry())
	names := []string{
		"notifyhub_grpc_request_duration_seconds",
		"notifyhub_http_request_duration_seconds",
		"notifyhub_delivery_duration_seconds",
	}

	for _, name := range names {
		family := families[name]
		if family == nil {
			t.Errorf("metric %q not found", name)
			continue
		}
		metrics := family.GetMetric()
		if len(metrics) != 1 {
			t.Errorf("metric %q series = %d, want 1", name, len(metrics))
			continue
		}
		buckets := metrics[0].GetHistogram().GetBucket()
		if len(buckets) != len(wantBuckets) {
			t.Errorf("metric %q buckets = %d, want %d", name, len(buckets), len(wantBuckets))
			continue
		}
		for i, bucket := range buckets {
			if bucket.GetUpperBound() != wantBuckets[i] {
				t.Errorf("metric %q bucket %d upper bound = %v, want %v",
					name, i, bucket.GetUpperBound(), wantBuckets[i])
			}
		}
	}
}

func TestMetricsNilSafe(t *testing.T) {
	var m *Metrics

	m.ObserveGRPC("Method", "OK", time.Millisecond)
	m.ObserveHTTP("GET", "200", time.Millisecond)
	m.IncNotificationCreated("email", "queued")
	m.IncIdempotency("hit")
	m.IncRateLimited()
	m.SetOutboxStats(1, time.Minute)
	m.IncOutboxPublished("success")
	m.ObserveDelivery("email", "success", time.Millisecond)
	m.IncRetryScheduled("email")
	m.IncDLQ("email")
	m.IncWorkerInFlight("email")
	m.DecWorkerInFlight("email")
	m.IncWorkerDuplicate("email")
	m.IncProviderError("email", "timeout")
	m.IncWorkerPanic()
	m.IncBrokerReconnect()
	m.ObserveBrokerPublish("success")
	m.ObserveBrokerConsume("ack")
	m.IncReplay("success")

	if m.Registry() != nil {
		t.Errorf("nil Registry() = %v, want nil", m.Registry())
	}

	recorder := httptest.NewRecorder()
	m.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Errorf("nil Handler() status = %d, want %d", recorder.Code, http.StatusOK)
	}
}

func TestMetricsDoNotTouchDefaultRegistry(t *testing.T) {
	m := NewMetrics()
	exerciseMetrics(m)

	appFamilies := gatherMetricFamilies(t, m.Registry())
	defaultFamilies := gatherMetricFamilies(t, prometheus.DefaultGatherer)

	for name := range appFamilies {
		if strings.HasPrefix(name, "go_") || strings.HasPrefix(name, "process_") {
			continue
		}
		if _, ok := defaultFamilies[name]; ok {
			t.Errorf("metric %q is present in prometheus.DefaultGatherer", name)
		}
	}
}

func TestMetricsNamesAndLabelSafety(t *testing.T) {
	m := NewMetrics()
	exerciseMetrics(m)

	families := gatherMetricFamilies(t, m.Registry())
	gotAppNames := make(map[string]bool, len(wantAppMetricNames))
	for name := range families {
		switch {
		case strings.HasPrefix(name, "notifyhub_"):
			gotAppNames[name] = true
		case strings.HasPrefix(name, "go_"), strings.HasPrefix(name, "process_"):
		default:
			t.Errorf("unexpected metric name %q", name)
		}
	}

	for _, name := range wantAppMetricNames {
		if !gotAppNames[name] {
			t.Errorf("metric %q not found", name)
		}
	}
	if len(gotAppNames) != len(wantAppMetricNames) {
		t.Errorf("app metrics = %d, want %d", len(gotAppNames), len(wantAppMetricNames))
	}

	forbiddenLabels := map[string]bool{
		"notification_id": true,
		"message_id":      true,
		"email":           true,
		"payload":         true,
		"error":           true,
		"url":             true,
		"secret":          true,
		"user_agent":      true,
	}
	for name, family := range families {
		for _, metric := range family.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if forbiddenLabels[pair.GetName()] {
					t.Errorf("metric %q has forbidden label %q", name, pair.GetName())
				}
			}
		}
	}
}

func TestMetricsHandler(t *testing.T) {
	m := NewMetrics()
	m.IncNotificationCreated("email", "queued")

	recorder := httptest.NewRecorder()
	m.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("Handler() status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if !strings.Contains(recorder.Body.String(), "notifyhub_notifications_created_total") {
		t.Error("Handler() response does not contain notifyhub_notifications_created_total")
	}
}
