package broker

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// counterValue возвращает текущее значение счётчика.
func counterValue(t *testing.T, counter prometheus.Counter) float64 {
	t.Helper()

	metric := &dto.Metric{}
	if err := counter.Write(metric); err != nil {
		t.Fatalf("write counter: %v", err)
	}

	return metric.GetCounter().GetValue()
}

func TestRecordReconnect(t *testing.T) {
	before := counterValue(t, reconnectsTotal)

	RecordReconnect()

	after := counterValue(t, reconnectsTotal)
	if after != before+1 {
		t.Fatalf("broker_reconnects_total = %v, want %v", after, before+1)
	}
}

func TestObservePublish(t *testing.T) {
	const result = "test-success"

	counter := publishTotal.WithLabelValues(result)
	before := counterValue(t, counter)

	observePublish(result)

	after := counterValue(t, counter)
	if after != before+1 {
		t.Fatalf("broker_publish_total{result=%q} = %v, want %v", result, after, before+1)
	}
}

func TestObserveConsume(t *testing.T) {
	const result = "test-success"

	counter := consumeTotal.WithLabelValues(result)
	before := counterValue(t, counter)

	observeConsume(result)

	after := counterValue(t, counter)
	if after != before+1 {
		t.Fatalf("broker_consume_total{result=%q} = %v, want %v", result, after, before+1)
	}
}
