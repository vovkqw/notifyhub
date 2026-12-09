package api

import (
	"fmt"
	"log/slog"
	"time"

	"buf.build/go/protovalidate"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

const maxRecvMsgSize = 1 << 20

// Server owns the configured gRPC server and its health service.
type Server struct {
	GRPC   *grpc.Server
	Health *health.Server
}

// NewServer builds the gRPC server with its interceptor chain and registers
// the health, notification, webhook endpoint, and optional reflection services.
func NewServer(cfg config.Config, logger *slog.Logger) (*Server, error) {
	validator, err := protovalidate.New()
	if err != nil {
		return nil, fmt.Errorf("create protovalidate validator: %w", err)
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	grpcServer := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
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
	notifyv1.RegisterNotificationServiceServer(grpcServer, notifyv1.UnimplementedNotificationServiceServer{})
	notifyv1.RegisterWebhookEndpointServiceServer(grpcServer, notifyv1.UnimplementedWebhookEndpointServiceServer{})

	if cfg.AppEnv == "dev" && cfg.GRPCReflection {
		reflection.Register(grpcServer)
	}

	return &Server{GRPC: grpcServer, Health: healthServer}, nil
}
