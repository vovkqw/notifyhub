package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

const (
	traceparentHeader = "traceparent"
	traceBatchTimeout = 2 * time.Second
)

// TracingConfig описывает настройки трассировки процесса.
type TracingConfig struct {
	ServiceName    string
	ServiceVersion string
	Environment    string
	Endpoint       string // host:port или http(s)://host:port; пусто отключает экспортёр
	SampleRatio    float64
	Logger         *slog.Logger
}

// Tracing хранит провайдер трассировки и управляет его завершением.
type Tracing struct {
	provider *sdktrace.TracerProvider
}

// InitTracing собирает TracerProvider, ставит глобальные провайдер,
// пропагатор и обработчик ошибок OpenTelemetry.
func InitTracing(ctx context.Context, cfg TracingConfig) (*Tracing, error) {
	if cfg.ServiceName == "" {
		return nil, errors.New("tracing: service name is required")
	}
	if math.IsNaN(cfg.SampleRatio) || cfg.SampleRatio < 0 || cfg.SampleRatio > 1 {
		return nil, fmt.Errorf("tracing: sample ratio %v must be between 0 and 1", cfg.SampleRatio)
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceNameKey.String(cfg.ServiceName),
			semconv.ServiceVersionKey.String(cfg.ServiceVersion),
			semconv.DeploymentEnvironmentNameKey.String(cfg.Environment),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("tracing: merge resource: %w", err)
	}

	options := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	}

	if cfg.Endpoint != "" {
		exporter, err := newTraceExporter(ctx, cfg.Endpoint)
		if err != nil {
			return nil, err
		}
		// Батч ограничен двумя секундами, чтобы спаны не задерживались в буфере.
		options = append(options, sdktrace.WithSpanProcessor(
			sdktrace.NewBatchSpanProcessor(exporter, sdktrace.WithBatchTimeout(traceBatchTimeout)),
		))
	}

	provider := sdktrace.NewTracerProvider(options...)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	// В лог попадает только текст ошибки экспортёра, без содержимого спанов.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.Error("OpenTelemetry error", slog.String("error", err.Error()))
	}))

	return &Tracing{provider: provider}, nil
}

// newTraceExporter создаёт OTLP/gRPC экспортёр. Соединение устанавливается
// лениво в фоне, поэтому запуск приложения не блокируется.
func newTraceExporter(ctx context.Context, endpoint string) (sdktrace.SpanExporter, error) {
	options := make([]otlptracegrpc.Option, 0, 2)
	if strings.Contains(endpoint, "://") {
		options = append(options, otlptracegrpc.WithEndpointURL(endpoint))
	} else {
		options = append(options, otlptracegrpc.WithEndpoint(endpoint), otlptracegrpc.WithInsecure())
	}

	exporter, err := otlptracegrpc.New(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("tracing: create OTLP trace exporter: %w", err)
	}
	return exporter, nil
}

// Shutdown останавливает провайдер: сначала сбрасывает спаны, затем
// завершает работу. Ошибки обеих операций объединяются.
func (t *Tracing) Shutdown(ctx context.Context) error {
	if t == nil || t.provider == nil {
		return nil
	}

	var errs []error
	if err := t.provider.ForceFlush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("tracing: flush spans: %w", err))
	}
	if err := t.provider.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("tracing: shutdown provider: %w", err))
	}
	return errors.Join(errs...)
}

// TraceparentFromContext возвращает W3C traceparent из текущего контекста.
func TraceparentFromContext(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier[traceparentHeader]
}

// ContextFromTraceparent восстанавливает контекст из заголовка traceparent.
func ContextFromTraceparent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{
		traceparentHeader: traceparent,
	})
}
