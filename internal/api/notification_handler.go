package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/notification"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	reasonEndpointDisabled    = "ENDPOINT_DISABLED"
	reasonIdempotencyConflict = "IDEMPOTENCY_CONFLICT"
	reasonConflict            = "CONFLICT"
	reasonNotFound            = "NOT_FOUND"
	reasonInvalidState        = "INVALID_STATE"
)

// notificationHandler implements the notification gRPC service methods that
// are backed by the notification service. Unimplemented methods fall through
// to the embedded implementation.
type notificationHandler struct {
	notifyv1.UnimplementedNotificationServiceServer

	svc *notification.Service
}

func newNotificationHandler(svc *notification.Service) *notificationHandler {
	return &notificationHandler{svc: svc}
}

// CreateNotification maps the request to the domain input and delegates all
// validation and persistence to the notification service.
func (h *notificationHandler) CreateNotification(
	ctx context.Context,
	req *notifyv1.CreateNotificationRequest,
) (*notifyv1.CreateNotificationResponse, error) {
	in := notification.CreateInput{
		IdempotencyKey: req.GetIdempotencyKey(),
		TemplateSlug:   req.GetTemplate(),
		Data:           map[string]any{},
	}

	switch target := req.GetTarget().(type) {
	case *notifyv1.CreateNotificationRequest_Email:
		if target.Email != nil {
			address := target.Email.GetAddress()
			in.Email = &address
		}
	case *notifyv1.CreateNotificationRequest_WebhookEndpointId:
		id, err := uuid.Parse(target.WebhookEndpointId)
		if err != nil {
			return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
		}
		in.WebhookEndpointID = &id
	}

	if data := req.GetData(); data != nil {
		in.Data = data.AsMap()
		if in.Data == nil {
			in.Data = map[string]any{}
		}
	}

	if scheduledAt := req.GetScheduledAt(); scheduledAt != nil {
		value := scheduledAt.AsTime()
		in.ScheduledAt = &value
	}

	created, err := h.svc.Create(ctx, in)
	if err != nil {
		return nil, notificationStatusError(err)
	}

	message, err := notificationToProto(created)
	if err != nil {
		return nil, statusError(codes.Internal, reasonInternal)
	}

	return &notifyv1.CreateNotificationResponse{Notification: message}, nil
}

// notificationStatusError maps domain errors to the public gRPC error
// contract.
func notificationStatusError(err error) error {
	switch {
	case errors.Is(err, notification.ErrTemplateNotFound),
		errors.Is(err, notification.ErrEndpointNotFound),
		errors.Is(err, notification.ErrInvalidArgument):
		return statusError(codes.InvalidArgument, reasonInvalidArgument)
	case errors.Is(err, notification.ErrEndpointDisabled):
		return statusError(codes.FailedPrecondition, reasonEndpointDisabled)
	case errors.Is(err, notification.ErrIdempotencyConflict):
		return statusError(codes.AlreadyExists, reasonIdempotencyConflict)
	case errors.Is(err, notification.ErrConflict):
		return statusError(codes.AlreadyExists, reasonConflict)
	case errors.Is(err, notification.ErrNotFound):
		return statusError(codes.NotFound, reasonNotFound)
	case errors.Is(err, notification.ErrInvalidState):
		return statusError(codes.FailedPrecondition, reasonInvalidState)
	default:
		return statusError(codes.Internal, reasonInternal)
	}
}

func notificationToProto(n notification.Notification) (*notifyv1.Notification, error) {
	data, err := notificationPayloadToStruct(n.Payload)
	if err != nil {
		return nil, err
	}

	message := &notifyv1.Notification{
		Id:           n.ID.String(),
		Channel:      notificationChannelToProto(n.Channel),
		Status:       notificationStatusToProto(n.Status),
		Template:     stringValue(n.TemplateSlug),
		Data:         data,
		ScheduledAt:  timestampOrNil(n.ScheduledAt),
		AttemptCount: int32(n.Attempts), //nolint:gosec // attempt counts fit the proto integer range
		LastError:    stringValue(n.LastError),
		CreatedAt:    timestampOrNil(n.CreatedAt),
		UpdatedAt:    timestampOrNil(n.UpdatedAt),
		DeliveredAt:  timestampPointerOrNil(n.DeliveredAt),
		CanceledAt:   timestampPointerOrNil(n.CanceledAt),
	}

	switch {
	case n.Email != nil:
		message.Target = &notifyv1.Notification_Email{
			Email: &notifyv1.EmailTarget{Address: *n.Email},
		}
	case n.WebhookEndpointID != nil:
		message.Target = &notifyv1.Notification_WebhookEndpointId{
			WebhookEndpointId: n.WebhookEndpointID.String(),
		}
	}

	return message, nil
}

func notificationPayloadToStruct(payload json.RawMessage) (*structpb.Struct, error) {
	if len(payload) == 0 {
		return nil, nil
	}

	var data map[string]any
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, fmt.Errorf("decode notification payload: %w", err)
	}
	if data == nil {
		return nil, nil
	}

	fields, err := structpb.NewStruct(data)
	if err != nil {
		return nil, fmt.Errorf("convert notification payload: %w", err)
	}
	return fields, nil
}

func notificationChannelToProto(channel notification.Channel) notifyv1.Channel {
	switch channel {
	case notification.ChannelEmail:
		return notifyv1.Channel_CHANNEL_EMAIL
	case notification.ChannelWebhook:
		return notifyv1.Channel_CHANNEL_WEBHOOK
	default:
		return notifyv1.Channel_CHANNEL_UNSPECIFIED
	}
}

func notificationStatusToProto(status notification.Status) notifyv1.Status {
	switch status {
	case notification.StatusPending:
		return notifyv1.Status_STATUS_PENDING
	case notification.StatusScheduled:
		return notifyv1.Status_STATUS_SCHEDULED
	case notification.StatusRetrying:
		return notifyv1.Status_STATUS_RETRYING
	case notification.StatusDelivered:
		return notifyv1.Status_STATUS_DELIVERED
	case notification.StatusFailed:
		return notifyv1.Status_STATUS_FAILED
	case notification.StatusDead:
		return notifyv1.Status_STATUS_DEAD
	case notification.StatusCanceled:
		return notifyv1.Status_STATUS_CANCELED
	default:
		return notifyv1.Status_STATUS_UNSPECIFIED
	}
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func timestampOrNil(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

func timestampPointerOrNil(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	return timestamppb.New(*value)
}
