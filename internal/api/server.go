package api

import (
	"fmt"
	"log/slog"
	"time"

	"buf.build/go/protovalidate"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/config"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

const maxRecvMsgSize = 1 << 20

// Server владеет настроенным gRPC-сервером и его health-сервисом.
type Server struct {
	GRPC   *grpc.Server
	Health *health.Server
}

type serverOptions struct {
	notificationService    *notification.Service
	webhookEndpointService *notification.WebhookEndpointService
	metrics                *observability.Metrics
}

// ServerOption настраивает сервисы, которые регистрирует NewServer.
type ServerOption func(*serverOptions)

// WithNotificationService регистрирует обработчик сервиса уведомлений.
func WithNotificationService(svc *notification.Service) ServerOption {
	return func(options *serverOptions) {
		options.notificationService = svc
	}
}

// WithWebhookEndpointService регистрирует обработчик сервиса webhook endpoint'ов.
func WithWebhookEndpointService(svc *notification.WebhookEndpointService) ServerOption {
	return func(options *serverOptions) {
		options.webhookEndpointService = svc
	}
}

// WithMetrics задаёт метрики gRPC-запросов.
func WithMetrics(metrics *observability.Metrics) ServerOption {
	return func(options *serverOptions) {
		options.metrics = metrics
	}
}

// NewServer собирает gRPC-сервер с цепочкой интерсепторов и регистрирует
// health, сервис уведомлений, сервис webhook endpoint'ов и, если включено,
// сервис reflection.
func NewServer(cfg config.Config, logger *slog.Logger, opts ...ServerOption) (*Server, error) {
	validator, err := protovalidate.New()
	if err != nil {
		return nil, fmt.Errorf("create protovalidate validator: %w", err)
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	var options serverOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			metricsUnaryInterceptor(options.metrics),
			recoveryInterceptor(logger),
			requestIDInterceptor(),
			loggingInterceptor(logger),
			authInterceptor(cfg.APIKey),
			idempotencyInterceptor(),
			validationInterceptor(validator),
		),
		grpc.MaxRecvMsgSize(maxRecvMsgSize),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    2 * time.Minute,
			Timeout: 20 * time.Second,
		}),
	)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	healthpb.RegisterHealthServer(grpcServer, healthServer)

	notificationServer := notifyv1.NotificationServiceServer(notifyv1.UnimplementedNotificationServiceServer{})
	if options.notificationService != nil {
		notificationServer = newNotificationHandler(options.notificationService)
	}
	notifyv1.RegisterNotificationServiceServer(grpcServer, notificationServer)

	webhookEndpointServer := notifyv1.WebhookEndpointServiceServer(
		notifyv1.UnimplementedWebhookEndpointServiceServer{},
	)
	if options.webhookEndpointService != nil {
		webhookEndpointServer = newWebhookEndpointHandler(options.webhookEndpointService)
	}
	notifyv1.RegisterWebhookEndpointServiceServer(grpcServer, webhookEndpointServer)

	if cfg.AppEnv == "dev" && cfg.GRPCReflection {
		reflection.Register(grpcServer)
	}

	return &Server{GRPC: grpcServer, Health: healthServer}, nil
}
