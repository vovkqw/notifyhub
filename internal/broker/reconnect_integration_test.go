//go:build integration

package broker_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/testcontainers/testcontainers-go"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/observability"
)

func TestManagerReconnectIntegration(t *testing.T) {
	testcontainers.SkipIfProviderIsNotHealthy(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container := startRabbitMQ(ctx, t)

	amqpURL, err := container.AmqpURL(ctx)
	if err != nil {
		t.Fatalf("get amqp url: %v", err)
	}

	metrics := observability.NewMetrics()
	manager, err := broker.NewManager(broker.ManagerConfig{
		URL:         amqpURL,
		RetryDelays: []time.Duration{testRetryDelay},
		Metrics:     metrics,
		MinBackoff:  10 * time.Millisecond,
		MaxBackoff:  50 * time.Millisecond,
		Jitter: func(delay time.Duration) time.Duration {
			return delay
		},
		HandlerStopTimeout: 2 * time.Second,
		Logger:             slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	before := reconnectCounterValue(t, metrics.Registry())

	runCtx, stop := context.WithCancel(ctx)
	defer stop()

	connections := make(chan *broker.Connection, 4)
	handler := func(handlerCtx context.Context, conn *broker.Connection) error {
		connections <- conn
		<-handlerCtx.Done()
		return nil
	}

	runErr := make(chan error, 1)
	go func() {
		runErr <- manager.Run(runCtx, handler)
	}()

	first := waitManagerConnection(ctx, t, connections, runErr, 5*time.Second)
	if first.IsClosed() {
		t.Fatal("first connection is closed")
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first connection: %v", err)
	}

	second := waitManagerConnection(ctx, t, connections, runErr, 5*time.Second)
	if second == first {
		t.Fatal("manager returned the same connection after loss")
	}
	if second.IsClosed() {
		t.Fatal("second connection is closed")
	}

	after := reconnectCounterValue(t, metrics.Registry())
	if after <= before {
		t.Errorf("notifyhub_broker_reconnects_total = %v, want greater than %v", after, before)
	}

	stop()
	select {
	case err := <-runErr:
		if err != nil {
			t.Errorf("Run() error = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("manager Run did not return after context cancellation")
	}
}

func waitManagerConnection(
	ctx context.Context,
	t *testing.T,
	connections <-chan *broker.Connection,
	runErr <-chan error,
	timeout time.Duration,
) *broker.Connection {
	t.Helper()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case conn := <-connections:
		return conn
	case err := <-runErr:
		t.Fatalf("manager Run() returned early: %v", err)
	case <-ctx.Done():
		t.Fatalf("wait for manager connection: %v", ctx.Err())
	case <-timer.C:
		t.Fatalf("manager did not provide a connection within %s", timeout)
	}

	return nil
}

func reconnectCounterValue(t *testing.T, gatherer prometheus.Gatherer) float64 {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	family := findMetricFamily(families, "notifyhub_broker_reconnects_total")
	if family == nil {
		t.Fatal("notifyhub_broker_reconnects_total metric is missing")
	}
	metrics := family.GetMetric()
	if len(metrics) == 0 {
		t.Fatal("notifyhub_broker_reconnects_total has no values")
	}

	return metrics[0].GetCounter().GetValue()
}
