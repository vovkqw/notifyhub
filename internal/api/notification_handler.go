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

// notificationHandler реализует методы gRPC-сервиса уведомлений, которые
// опираются на сервис уведомлений. Не реализованные методы уходят
// в встроенную заглушку.
type notificationHandler struct {
	notifyv1.UnimplementedNotificationServiceServer

	svc *notification.Service
}

func newNotificationHandler(svc *notification.Service) *notificationHandler {
	return &notificationHandler{svc: svc}
}

// CreateNotification превращает запрос во входную модель домена, а всю
// валидацию и сохранение отдаёт сервису уведомлений.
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

// GetNotification возвращает уведомление и историю его попыток доставки.
func (h *notificationHandler) GetNotification(
	ctx context.Context,
	req *notifyv1.GetNotificationRequest,
) (*notifyv1.GetNotificationResponse, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
	}

	result, err := h.svc.Get(ctx, id)
	if err != nil {
		return nil, notificationStatusError(err)
	}

	message, err := notificationToProto(result.Notification)
	if err != nil {
		return nil, statusError(codes.Internal, reasonInternal)
	}
	message.Attempts = attemptsToProto(result.Attempts)

	return &notifyv1.GetNotificationResponse{Notification: message}, nil
}

// ListNotifications возвращает страницу уведомлений без истории попыток.
func (h *notificationHandler) ListNotifications(
	ctx context.Context,
	req *notifyv1.ListNotificationsRequest,
) (*notifyv1.ListNotificationsResponse, error) {
	channel, err := notificationChannelFromProto(req.GetChannel())
	if err != nil {
		return nil, notificationStatusError(err)
	}

	status, err := notificationStatusFromProto(req.GetStatus())
	if err != nil {
		return nil, notificationStatusError(err)
	}

	result, err := h.svc.List(ctx, notification.ListFilter{
		Status:    status,
		Channel:   channel,
		PageToken: req.GetPageToken(),
		PageSize:  int(req.GetPageSize()),
	})
	if err != nil {
		return nil, notificationStatusError(err)
	}

	notifications := make([]*notifyv1.Notification, 0, len(result.Notifications))
	for _, item := range result.Notifications {
		message, err := notificationToProto(item)
		if err != nil {
			return nil, statusError(codes.Internal, reasonInternal)
		}
		notifications = append(notifications, message)
	}

	return &notifyv1.ListNotificationsResponse{
		Notifications: notifications,
		NextPageToken: result.NextPageToken,
	}, nil
}

// CancelNotification отменяет уведомление, которое ещё не доставлено.
func (h *notificationHandler) CancelNotification(
	ctx context.Context,
	req *notifyv1.CancelNotificationRequest,
) (*notifyv1.CancelNotificationResponse, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
	}

	canceled, err := h.svc.Cancel(ctx, id)
	if err != nil {
		return nil, notificationStatusError(err)
	}

	message, err := notificationToProto(canceled)
	if err != nil {
		return nil, statusError(codes.Internal, reasonInternal)
	}

	return &notifyv1.CancelNotificationResponse{Notification: message}, nil
}

// notificationStatusError отображает ошибки домена в публичный контракт
// gRPC-ошибок.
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
		AttemptCount: int32(n.Attempts), //nolint:gosec // число попыток помещается в диапазон proto-целого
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

func notificationChannelFromProto(channel notifyv1.Channel) (*notification.Channel, error) {
	switch channel {
	case notifyv1.Channel_CHANNEL_UNSPECIFIED:
		return nil, nil
	case notifyv1.Channel_CHANNEL_EMAIL:
		value := notification.ChannelEmail
		return &value, nil
	case notifyv1.Channel_CHANNEL_WEBHOOK:
		value := notification.ChannelWebhook
		return &value, nil
	default:
		return nil, fmt.Errorf("%w: unknown channel %d", notification.ErrInvalidArgument, channel)
	}
}

func notificationStatusFromProto(status notifyv1.Status) (*notification.Status, error) {
	switch status {
	case notifyv1.Status_STATUS_UNSPECIFIED:
		return nil, nil
	case notifyv1.Status_STATUS_PENDING:
		value := notification.StatusPending
		return &value, nil
	case notifyv1.Status_STATUS_SCHEDULED:
		value := notification.StatusScheduled
		return &value, nil
	case notifyv1.Status_STATUS_RETRYING:
		value := notification.StatusRetrying
		return &value, nil
	case notifyv1.Status_STATUS_DELIVERED:
		value := notification.StatusDelivered
		return &value, nil
	case notifyv1.Status_STATUS_FAILED:
		value := notification.StatusFailed
		return &value, nil
	case notifyv1.Status_STATUS_DEAD:
		value := notification.StatusDead
		return &value, nil
	case notifyv1.Status_STATUS_CANCELED:
		value := notification.StatusCanceled
		return &value, nil
	default:
		return nil, fmt.Errorf("%w: unknown status %d", notification.ErrInvalidArgument, status)
	}
}

func attemptsToProto(attempts []notification.Attempt) []*notifyv1.DeliveryAttempt {
	result := make([]*notifyv1.DeliveryAttempt, 0, len(attempts))
	for _, attempt := range attempts {
		result = append(result, &notifyv1.DeliveryAttempt{
			AttemptNo:      int32(attempt.AttemptNo), //nolint:gosec // номера попыток помещаются в proto-целое
			Outcome:        attemptOutcomeToProto(attempt.Outcome),
			ProviderStatus: int32Value(attempt.ProviderStatus),
			Error:          stringValue(attempt.Error),
			DurationMs:     int32Value(attempt.DurationMS),
			StartedAt:      timestampOrNil(attempt.StartedAt),
			FinishedAt:     timestampPointerOrNil(attempt.FinishedAt),
		})
	}

	return result
}

func attemptOutcomeToProto(outcome notification.Outcome) notifyv1.AttemptOutcome {
	switch outcome {
	case notification.OutcomeSuccess:
		return notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCESS
	case notification.OutcomeTransientError:
		return notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_TRANSIENT_ERROR
	case notification.OutcomePermanentError:
		return notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_PERMANENT_ERROR
	case notification.OutcomeCanceled:
		return notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_CANCELED
	default:
		return notifyv1.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED
	}
}

func int32Value(value *int32) int32 {
	if value == nil {
		return 0
	}
	return *value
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
