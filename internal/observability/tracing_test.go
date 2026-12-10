package observability

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	testTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	testSpanID  = "00f067aa0ba902b7"
)

// saveGlobals восстанавливает глобальные настройки OpenTelemetry после теста,
// чтобы не влиять на другие пакеты.
func saveGlobals(t *testing.T) {
	t.Helper()

	provider := otel.GetTracerProvider()
	propagator := otel.GetTextMapPropagator()
	errorHandler := otel.GetErrorHandler()
	t.Cleanup(func() {
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
		otel.SetErrorHandler(errorHandler)
	})
}

func initTestTracing(t *testing.T) *Tracing {
	t.Helper()

	saveGlobals(t)
	tracing, err := InitTracing(context.Background(), TracingConfig{
		ServiceName: "notifyhub-test",
		SampleRatio: 1,
	})
	if err != nil {
		t.Fatalf("InitTracing() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := tracing.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown() error = %v", err)
		}
	})
	return tracing
}

func sampledContext(t *testing.T) context.Context {
	t.Helper()

	traceID, err := trace.TraceIDFromHex(testTraceID)
	if err != nil {
		t.Fatalf("TraceIDFromHex() error = %v", err)
	}
	spanID, err := trace.SpanIDFromHex(testSpanID)
	if err != nil {
		t.Fatalf("SpanIDFromHex() error = %v", err)
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	return trace.ContextWithSpanContext(context.Background(), spanContext)
}

func TestInitTracingWithoutEndpoint(t *testing.T) {
	initTestTracing(t)

	ctx := sampledContext(t)
	member, err := baggage.NewMember("tenant", "acme")
	if err != nil {
		t.Fatalf("NewMember() error = %v", err)
	}
	bag, err := baggage.New(member)
	if err != nil {
		t.Fatalf("baggage.New() error = %v", err)
	}
	ctx = baggage.ContextWithBaggage(ctx, bag)

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	wantTraceparent := "00-" + testTraceID + "-" + testSpanID + "-01"
	if got := carrier["traceparent"]; got != wantTraceparent {
		t.Errorf("traceparent = %q, want %q", got, wantTraceparent)
	}
	if got := carrier["baggage"]; got != "tenant=acme" {
		t.Errorf("baggage = %q, want %q; propagator must include Baggage", got, "tenant=acme")
	}
	if got := TraceparentFromContext(ctx); got != wantTraceparent {
		t.Errorf("TraceparentFromContext() = %q, want %q", got, wantTraceparent)
	}
}

func TestContextFromTraceparentRoundTrip(t *testing.T) {
	initTestTracing(t)

	ctx := sampledContext(t)
	traceparent := TraceparentFromContext(ctx)
	if traceparent == "" {
		t.Fatal("TraceparentFromContext() = empty, want header")
	}

	extracted := trace.SpanContextFromContext(ContextFromTraceparent(context.Background(), traceparent))
	if !extracted.IsValid() {
		t.Fatal("extracted SpanContext is invalid")
	}
	if got := extracted.TraceID().String(); got != testTraceID {
		t.Errorf("TraceID = %q, want %q", got, testTraceID)
	}
	if got := extracted.SpanID().String(); got != testSpanID {
		t.Errorf("SpanID = %q, want %q", got, testSpanID)
	}
	if !extracted.IsSampled() {
		t.Error("extracted SpanContext is not sampled")
	}
}

func TestContextFromTraceparentEmpty(t *testing.T) {
	initTestTracing(t)

	ctx := context.WithValue(context.Background(), contextKey{}, "value")
	got := ContextFromTraceparent(ctx, "")
	if got != ctx {
		t.Error("ContextFromTraceparent() returned a different context for empty header")
	}
}

func TestInitTracingValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  TracingConfig
	}{
		{
			name: "empty service name",
			cfg:  TracingConfig{SampleRatio: 1},
		},
		{
			name: "negative sample ratio",
			cfg:  TracingConfig{ServiceName: "notifyhub-test", SampleRatio: -0.1},
		},
		{
			name: "sample ratio above one",
			cfg:  TracingConfig{ServiceName: "notifyhub-test", SampleRatio: 1.1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saveGlobals(t)
			tracing, err := InitTracing(context.Background(), tt.cfg)
			if err == nil {
				t.Fatal("InitTracing() error = nil, want error")
			}
			if tracing != nil {
				t.Errorf("InitTracing() tracing = %v, want nil", tracing)
			}
		})
	}
}

func TestShutdown(t *testing.T) {
	saveGlobals(t)
	tracing, err := InitTracing(context.Background(), TracingConfig{
		ServiceName: "notifyhub-test",
		SampleRatio: 1,
	})
	if err != nil {
		t.Fatalf("InitTracing() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tracing.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}

	var nilTracing *Tracing
	if err := nilTracing.Shutdown(ctx); err != nil {
		t.Errorf("nil Shutdown() error = %v, want nil", err)
	}
}

type contextKey struct{}
