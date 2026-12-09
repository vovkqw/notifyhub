// Package gateway exposes the NotifyHub gRPC services over HTTP using
// grpc-gateway and wraps them with production middleware.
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	defaultRateRPS   = 100
	defaultRateBurst = 200
)

// Gateway owns the HTTP handler and the gRPC client connection used to
// forward requests to the API server.
type Gateway struct {
	Handler http.Handler

	conn *grpc.ClientConn
}

// New dials the gRPC endpoint and builds the HTTP gateway.
func New(ctx context.Context, grpcEndpoint string, logger *slog.Logger) (*Gateway, error) {
	return newGateway(ctx, grpcEndpoint, logger, defaultRateRPS, defaultRateBurst)
}

// newGateway is the shared constructor; tests use it to inject a small rate
// limit while production keeps the New defaults.
func newGateway(
	ctx context.Context,
	grpcEndpoint string,
	logger *slog.Logger,
	rps float64,
	burst int,
) (*Gateway, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	conn, err := grpc.NewClient(
		normalizeEndpoint(grpcEndpoint),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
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
	handler = rateLimitMiddleware(newKeyedRateLimiter(rps, burst), handler)
	handler = bodyLimitMiddleware(handler)
	handler = recoveryMiddleware(logger, handler)
	handler = loggingMiddleware(logger, handler)
	handler = requestIDMiddleware(handler)

	return &Gateway{Handler: handler, conn: conn}, nil
}

// Close releases the gateway's gRPC client connection.
func (g *Gateway) Close() error {
	if g == nil || g.conn == nil {
		return nil
	}
	return g.conn.Close()
}

// normalizeEndpoint turns listen-style wildcard addresses into dialable
// loopback addresses. Other endpoints are returned unchanged.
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

// incomingHeaderMatcher forwards only the headers the API understands; all
// other client headers are dropped before reaching gRPC.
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

// forwardResponseStatus applies the REST status codes for create and cancel
// responses; all other RPCs keep the gateway default.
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
