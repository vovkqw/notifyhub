// Package gateway публикует gRPC-сервисы NotifyHub по HTTP через grpc-gateway
// и оборачивает их middleware.
package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/observability"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	defaultRateRPS   = 100
	defaultRateBurst = 200
)

// Gateway владеет HTTP-обработчиком и gRPC-клиентом, через который запросы
// уходят в API-сервер.
type Gateway struct {
	Handler http.Handler

	conn *grpc.ClientConn
}

// Option настраивает Gateway при создании.
type Option func(*gatewayOptions)

type gatewayOptions struct {
	metrics *observability.Metrics
}

// WithMetrics задаёт метрики HTTP-запросов и ограничителя частоты.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(options *gatewayOptions) {
		options.metrics = metrics
	}
}

// New подключается к gRPC-endpoint и собирает HTTP-шлюз.
func New(ctx context.Context, grpcEndpoint string, logger *slog.Logger, opts ...Option) (*Gateway, error) {
	return newGateway(ctx, grpcEndpoint, logger, defaultRateRPS, defaultRateBurst, opts...)
}

// newGateway - общий конструктор: тесты через него задают маленький rate limit,
// а обычный запуск оставляет значения New по умолчанию.
func newGateway(
	ctx context.Context,
	grpcEndpoint string,
	logger *slog.Logger,
	rps float64,
	burst int,
	opts ...Option,
) (*Gateway, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	var options gatewayOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	conn, err := grpc.NewClient(
		normalizeEndpoint(grpcEndpoint),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return nil, fmt.Errorf("create grpc client: %w", err)
	}

	mux := runtime.NewServeMux(
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{
			MarshalOptions: protojson.MarshalOptions{
				UseProtoNames:   true,
				EmitUnpopulated: false,
			},
			UnmarshalOptions: protojson.UnmarshalOptions{
				DiscardUnknown: false,
			},
		}),
		runtime.WithIncomingHeaderMatcher(incomingHeaderMatcher),
		runtime.WithErrorHandler(problemErrorHandler),
		runtime.WithRoutingErrorHandler(problemRoutingErrorHandler),
		runtime.WithForwardResponseOption(forwardResponseStatus),
	)

	if err := notifyv1.RegisterNotificationServiceHandler(ctx, mux, conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("register notification service handler: %w", err)
	}
	if err := notifyv1.RegisterWebhookEndpointServiceHandler(ctx, mux, conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("register webhook endpoint service handler: %w", err)
	}

	var handler http.Handler = mux
	handler = rateLimitMiddleware(newKeyedRateLimiter(rps, burst), options.metrics, handler)
	handler = bodyLimitMiddleware(handler)
	handler = recoveryMiddleware(logger, handler)
	handler = loggingMiddleware(logger, handler)
	handler = requestIDMiddleware(handler)
	handler = otelhttp.NewHandler(handler, "http.gateway")
	handler = metricsMiddleware(options.metrics, handler)

	return &Gateway{Handler: handler, conn: conn}, nil
}

// Close закрывает gRPC-соединение шлюза.
func (g *Gateway) Close() error {
	if g == nil || g.conn == nil {
		return nil
	}
	return g.conn.Close()
}

// normalizeEndpoint превращает listen-адреса с wildcard в loopback, к которому
// можно подключиться. Остальные endpoint'ы возвращаются без изменений.
func normalizeEndpoint(endpoint string) string {
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil {
		return endpoint
	}
	if host == "" || host == "0.0.0.0" {
		return net.JoinHostPort("127.0.0.1", port)
	}
	return endpoint
}

// incomingHeaderMatcher пропускает только заголовки, которые понимает API;
// остальные заголовки клиента отбрасываются до вызова gRPC.
func incomingHeaderMatcher(key string) (string, bool) {
	switch strings.ToLower(key) {
	case "x-api-key":
		return "x-api-key", true
	case "idempotency-key":
		return "idempotency-key", true
	case "x-request-id":
		return "x-request-id", true
	default:
		return "", false
	}
}

// forwardResponseStatus выставляет REST-коды для ответов create и cancel;
// остальные RPC сохраняют код шлюза по умолчанию.
func forwardResponseStatus(_ context.Context, w http.ResponseWriter, msg proto.Message) error {
	switch msg.(type) {
	case *notifyv1.CreateNotificationResponse:
		w.WriteHeader(http.StatusAccepted)
	case *notifyv1.CreateWebhookEndpointResponse:
		w.WriteHeader(http.StatusCreated)
	case *notifyv1.CancelNotificationResponse:
		w.WriteHeader(http.StatusOK)
	}
	return nil
}
