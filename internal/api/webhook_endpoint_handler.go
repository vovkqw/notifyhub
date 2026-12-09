package api

import (
	"context"
	"errors"

	"github.com/google/uuid"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/notification"
	"google.golang.org/grpc/codes"
)

const reasonEndpointLimit = "ENDPOINT_LIMIT"

// webhookEndpointHandler реализует методы gRPC-сервиса webhook endpoint'ов.
// Не реализованные методы уходят во встроенную заглушку.
type webhookEndpointHandler struct {
	notifyv1.UnimplementedWebhookEndpointServiceServer

	svc *notification.WebhookEndpointService
}

func newWebhookEndpointHandler(svc *notification.WebhookEndpointService) *webhookEndpointHandler {
	return &webhookEndpointHandler{svc: svc}
}

// CreateWebhookEndpoint создаёт endpoint и возвращает секрет подписи.
// Секрет возвращается только в этом ответе.
func (h *webhookEndpointHandler) CreateWebhookEndpoint(
	ctx context.Context,
	req *notifyv1.CreateWebhookEndpointRequest,
) (*notifyv1.CreateWebhookEndpointResponse, error) {
	result, err := h.svc.Create(ctx, req.GetUrl())
	if err != nil {
		return nil, webhookEndpointStatusError(err)
	}

	return &notifyv1.CreateWebhookEndpointResponse{
		Endpoint: webhookEndpointToProto(result.Endpoint),
		Secret:   result.Secret,
	}, nil
}

// ListWebhookEndpoints возвращает все endpoint'ы без секретов.
func (h *webhookEndpointHandler) ListWebhookEndpoints(
	ctx context.Context,
	_ *notifyv1.ListWebhookEndpointsRequest,
) (*notifyv1.ListWebhookEndpointsResponse, error) {
	endpoints, err := h.svc.List(ctx)
	if err != nil {
		return nil, webhookEndpointStatusError(err)
	}

	messages := make([]*notifyv1.WebhookEndpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		messages = append(messages, webhookEndpointToProto(endpoint))
	}

	return &notifyv1.ListWebhookEndpointsResponse{Endpoints: messages}, nil
}

// DisableWebhookEndpoint идемпотентно выключает endpoint по ID.
func (h *webhookEndpointHandler) DisableWebhookEndpoint(
	ctx context.Context,
	req *notifyv1.DisableWebhookEndpointRequest,
) (*notifyv1.DisableWebhookEndpointResponse, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
	}

	endpoint, err := h.svc.Disable(ctx, id)
	if err != nil {
		return nil, webhookEndpointStatusError(err)
	}

	return &notifyv1.DisableWebhookEndpointResponse{
		Endpoint: webhookEndpointToProto(endpoint),
	}, nil
}

// webhookEndpointStatusError отображает ошибки домена в публичный контракт
// gRPC-ошибок.
func webhookEndpointStatusError(err error) error {
	switch {
	case errors.Is(err, notification.ErrInvalidArgument):
		return statusError(codes.InvalidArgument, reasonInvalidArgument)
	case errors.Is(err, notification.ErrNotFound):
		return statusError(codes.NotFound, reasonNotFound)
	case errors.Is(err, notification.ErrEndpointLimit):
		return statusError(codes.ResourceExhausted, reasonEndpointLimit)
	case errors.Is(err, notification.ErrConflict):
		return statusError(codes.AlreadyExists, reasonConflict)
	default:
		return statusError(codes.Internal, reasonInternal)
	}
}

func webhookEndpointToProto(endpoint notification.WebhookEndpoint) *notifyv1.WebhookEndpoint {
	return &notifyv1.WebhookEndpoint{
		Id:        endpoint.ID.String(),
		Url:       endpoint.URL,
		Enabled:   endpoint.Enabled,
		CreatedAt: timestampOrNil(endpoint.CreatedAt),
		UpdatedAt: timestampOrNil(endpoint.UpdatedAt),
	}
}
