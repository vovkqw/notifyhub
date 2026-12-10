package api

import (
	"context"
	"slices"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/vovkqw/notifyhub/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMetricsUnaryInterceptorRecordsMethodAndCode(t *testing.T) {
	metrics := observability.NewMetrics()
	interceptor := metricsUnaryInterceptor(metrics)
	info := &grpc.UnaryServerInfo{
		FullMethod: "/notifyhub.v1.NotificationService/CreateNotification",
	}

	resp, err := interceptor(context.Background(), nil, info,
		func(context.Context, any) (any, error) { return "ok", nil })
	if err != nil {
		t.Fatalf("success call error = %v", err)
	}
	if resp != "ok" {
		t.Errorf("success call response = %v, want ok", resp)
	}

	_, err = interceptor(context.Background(), nil, info,
		func(context.Context, any) (any, error) {
			return nil, status.Error(codes.InvalidArgument, "secret payload detail")
		})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("error call code = %s, want %s", status.Code(err), codes.InvalidArgument)
	}

	families := apiTestMetricFamilies(t, metrics.Registry())
	requests := families["notifyhub_grpc_requests_total"]
	if requests == nil {
		t.Fatal("notifyhub_grpc_requests_total not found")
	}

	apiTestAssertCounter(t, requests, map[string]string{
		"method": info.FullMethod,
		"code":   codes.OK.String(),
	}, 1)
	apiTestAssertCounter(t, requests, map[string]string{
		"method": info.FullMethod,
		"code":   codes.InvalidArgument.String(),
	}, 1)

	duration := families["notifyhub_grpc_request_duration_seconds"]
	if duration == nil {
		t.Fatal("notifyhub_grpc_request_duration_seconds not found")
	}
	metric := apiTestFindMetric(t, duration, map[string]string{"method": info.FullMethod})
	if got := metric.GetHistogram().GetSampleCount(); got != 2 {
		t.Errorf("duration sample count = %d, want 2", got)
	}

	apiTestAssertLabelNames(t, requests, "code", "method")
	apiTestAssertLabelNames(t, duration, "method")
}

func TestMetricsUnaryInterceptorNilMetrics(t *testing.T) {
	interceptor := metricsUnaryInterceptor(nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/notifyhub.v1.NotificationService/CreateNotification"}

	resp, err := interceptor(context.Background(), nil, info,
		func(context.Context, any) (any, error) { return "ok", nil })
	if err != nil {
		t.Fatalf("nil metrics call error = %v", err)
	}
	if resp != "ok" {
		t.Errorf("nil metrics response = %v, want ok", resp)
	}
}

func apiTestMetricFamilies(t *testing.T, registry prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	result := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func apiTestFindMetric(t *testing.T, family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	t.Helper()

	for _, metric := range family.GetMetric() {
		if apiTestLabelsEqual(metric.GetLabel(), labels) {
			return metric
		}
	}
	t.Fatalf("metric %q with labels %v not found", family.GetName(), labels)
	return nil
}

func apiTestAssertCounter(t *testing.T, family *dto.MetricFamily, labels map[string]string, want float64) {
	t.Helper()

	metric := apiTestFindMetric(t, family, labels)
	if got := metric.GetCounter().GetValue(); got != want {
		t.Errorf("metric %q%v = %v, want %v", family.GetName(), labels, got, want)
	}
}

func apiTestAssertLabelNames(t *testing.T, family *dto.MetricFamily, want ...string) {
	t.Helper()

	slices.Sort(want)
	for _, metric := range family.GetMetric() {
		names := make([]string, 0, len(metric.GetLabel()))
		for _, pair := range metric.GetLabel() {
			names = append(names, pair.GetName())
		}
		slices.Sort(names)
		if !slices.Equal(names, want) {
			t.Fatalf("metric %q labels = %v, want %v", family.GetName(), names, want)
		}
	}
}

func apiTestLabelsEqual(pairs []*dto.LabelPair, want map[string]string) bool {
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
