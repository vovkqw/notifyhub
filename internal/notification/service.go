package notification

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/vovkqw/notifyhub/internal/store"
)

const (
	minIdempotencyKeyLength = 8
	maxIdempotencyKeyLength = 128
	maxPayloadBytes         = 32768
	maxScheduleAhead        = 30 * 24 * time.Hour
	scheduledThreshold      = time.Second
	idempotencyTTL          = 24 * time.Hour
	uniqueViolationCode     = "23505"
)

// CreateInput is the validated domain input for creating a notification.
type CreateInput struct {
	IdempotencyKey    string
	Email             *string
	WebhookEndpointID *uuid.UUID
	TemplateSlug      string
	Data              map[string]any
	ScheduledAt       *time.Time
}

// Service implements notification creation and its idempotency contract.
type Service struct {
	store *store.Store
	now   func() time.Time
}

// NewService builds a Service backed by s.
func NewService(s *store.Store) *Service {
	return &Service{store: s, now: time.Now}
}

// Create validates the request, resolves its target, and atomically stores the
// notification, its idempotency key, and the initial delivery outbox event.
// A repeated key with the same request returns the original notification; the
// same key with a different request reports ErrIdempotencyConflict.
func (s *Service) Create(ctx context.Context, in CreateInput) (Notification, error) {
	now := s.now().UTC()

	plan, err := buildCreatePlan(in, now)
	if err != nil {
		return Notification{}, err
	}
	if err := s.validateTarget(ctx, plan); err != nil {
		return Notification{}, err
	}

	messageID := uuid.New()
	expiresAt := now.Add(idempotencyTTL)
	traceParent := traceParentFromContext(ctx)

	var created store.Notification
	err = s.store.WithTx(ctx, func(q *store.Queries) error {
		row, err := q.CreateNotification(ctx, store.CreateNotificationParams{
			Channel:           string(plan.channel),
			Email:             toPgText(plan.email),
			WebhookEndpointID: toPgUUIDPtr(plan.webhookEndpointID),
			TemplateSlug:      toPgText(plan.templateSlug),
			Payload:           plan.payload,
			Status:            string(plan.status),
			ScheduledAt:       toPgTimestamptz(plan.scheduledAt),
		})
		if err != nil {
			return err
		}
		created = row

		// CreateNotification assigns the row UUID through gen_random_uuid();
		// the key and outbox rows must reference that exact ID.
		notificationID := uuidFromPg(row.ID)

		if _, err := q.CreateIdempotencyKey(ctx, store.CreateIdempotencyKeyParams{
			Key:            in.IdempotencyKey,
			RequestHash:    plan.requestHash,
			NotificationID: row.ID,
			ExpiresAt:      toPgTimestamptz(expiresAt),
		}); err != nil {
			return err
		}

		outboxPayload, err := json.Marshal(deliveryPayload{
			Version:        1,
			MessageID:      messageID,
			NotificationID: notificationID,
			Channel:        plan.channel,
			Attempt:        1,
		})
		if err != nil {
			return fmt.Errorf("marshal outbox payload: %w", err)
		}

		if _, err := q.CreateOutboxEvent(ctx, store.CreateOutboxEventParams{
			MessageID:     toPgUUID(messageID),
			AggregateType: "notification",
			AggregateID:   row.ID,
			EventType:     "delivery",
			Payload:       outboxPayload,
			TraceParent:   optionalPgText(traceParent),
			AvailableAt:   toPgTimestamptz(plan.scheduledAt),
		}); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return s.resolveCreateError(ctx, in.IdempotencyKey, plan.requestHash, err)
	}

	return notificationFromStore(created), nil
}

// createPlan is the validated, normalized form of a CreateInput.
type createPlan struct {
	channel           Channel
	email             *string
	webhookEndpointID *uuid.UUID
	templateSlug      *string
	payload           []byte
	scheduledAt       time.Time
	status            Status
	requestHash       []byte
}

func buildCreatePlan(in CreateInput, now time.Time) (createPlan, error) {
	if len(in.IdempotencyKey) < minIdempotencyKeyLength || len(in.IdempotencyKey) > maxIdempotencyKeyLength {
		return createPlan{}, fmt.Errorf(
			"%w: idempotency key length must be between %d and %d",
			ErrInvalidArgument, minIdempotencyKeyLength, maxIdempotencyKeyLength,
		)
	}

	hasEmail := in.Email != nil
	hasEndpoint := in.WebhookEndpointID != nil
	if hasEmail == hasEndpoint {
		return createPlan{}, fmt.Errorf("%w: exactly one target is required", ErrInvalidArgument)
	}

	data := in.Data
	if data == nil {
		data = map[string]any{}
	}

	payload, err := json.Marshal(data)
	if err != nil {
		return createPlan{}, fmt.Errorf("%w: data must be JSON-serializable: %v", ErrInvalidArgument, err)
	}
	if len(payload) > maxPayloadBytes {
		return createPlan{}, fmt.Errorf(
			"%w: payload is %d bytes, limit is %d",
			ErrInvalidArgument, len(payload), maxPayloadBytes,
		)
	}

	scheduledAt := now
	if in.ScheduledAt != nil {
		scheduledAt = in.ScheduledAt.UTC()
		if scheduledAt.After(now.Add(maxScheduleAhead)) {
			return createPlan{}, fmt.Errorf(
				"%w: scheduled_at must be within %s",
				ErrInvalidArgument, maxScheduleAhead,
			)
		}
	}

	status := StatusPending
	if scheduledAt.After(now.Add(scheduledThreshold)) {
		status = StatusScheduled
	}

	plan := createPlan{
		payload:     payload,
		scheduledAt: scheduledAt,
		status:      status,
	}

	if hasEmail {
		email := strings.TrimSpace(*in.Email)
		if email == "" {
			return createPlan{}, fmt.Errorf("%w: email must not be empty", ErrInvalidArgument)
		}

		templateSlug := strings.TrimSpace(in.TemplateSlug)
		if templateSlug == "" {
			return createPlan{}, fmt.Errorf("%w: template must not be empty for email", ErrInvalidArgument)
		}

		hash, err := canonicalHash(ChannelEmail, email, templateSlug, data, in.ScheduledAt)
		if err != nil {
			return createPlan{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
		}

		plan.channel = ChannelEmail
		plan.email = &email
		plan.templateSlug = &templateSlug
		plan.requestHash = hash

		return plan, nil
	}

	if strings.TrimSpace(in.TemplateSlug) != "" {
		return createPlan{}, fmt.Errorf("%w: template must be empty for webhook", ErrInvalidArgument)
	}

	endpointID := *in.WebhookEndpointID
	hash, err := canonicalHash(ChannelWebhook, endpointID.String(), "", data, in.ScheduledAt)
	if err != nil {
		return createPlan{}, fmt.Errorf("%w: %v", ErrInvalidArgument, err)
	}

	plan.channel = ChannelWebhook
	plan.webhookEndpointID = &endpointID
	plan.requestHash = hash

	return plan, nil
}

// validateTarget verifies that the email template or webhook endpoint exists
// and that the webhook endpoint is enabled before any rows are written.
func (s *Service) validateTarget(ctx context.Context, plan createPlan) error {
	if plan.channel == ChannelEmail {
		if _, err := s.store.Queries().GetTemplate(ctx, *plan.templateSlug); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %q", ErrTemplateNotFound, *plan.templateSlug)
			}

			return fmt.Errorf("get template %q: %w", *plan.templateSlug, err)
		}

		return nil
	}

	endpoint, err := s.store.Queries().GetWebhookEndpoint(ctx, toPgUUID(*plan.webhookEndpointID))
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("%w: %s", ErrEndpointNotFound, *plan.webhookEndpointID)
	case err != nil:
		return fmt.Errorf("get webhook endpoint %s: %w", *plan.webhookEndpointID, err)
	case !endpoint.Enabled:
		return fmt.Errorf("%w: %s", ErrEndpointDisabled, *plan.webhookEndpointID)
	default:
		return nil
	}
}

// resolveCreateError turns a duplicate idempotency key into either the original
// notification or ErrIdempotencyConflict. WithTx has already rolled back the
// failed insert, so the existing key and notification are read outside it.
func (s *Service) resolveCreateError(ctx context.Context, key string, requestHash []byte, cause error) (Notification, error) {
	if !isUniqueViolation(cause) {
		return Notification{}, fmt.Errorf("create notification: %w", cause)
	}

	existing, err := s.store.Queries().GetIdempotencyKey(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		// The violation came from something other than the idempotency key.
		return Notification{}, fmt.Errorf("create notification: %w", cause)
	}
	if err != nil {
		return Notification{}, fmt.Errorf("get idempotency key after conflict: %w", err)
	}

	if !bytes.Equal(existing.RequestHash, requestHash) {
		return Notification{}, fmt.Errorf("create notification: %w", ErrIdempotencyConflict)
	}

	row, err := s.store.Queries().GetNotification(ctx, existing.NotificationID)
	if err != nil {
		return Notification{}, fmt.Errorf("get notification after idempotent replay: %w", err)
	}

	return notificationFromStore(row), nil
}

// canonicalRequest is the deterministic serialized form hashed for idempotency.
// encoding/json sorts map keys and the struct fields have fixed order.
type canonicalRequest struct {
	Channel     Channel        `json:"channel"`
	Target      string         `json:"target"`
	Template    string         `json:"template"`
	Data        map[string]any `json:"data"`
	ScheduledAt string         `json:"scheduled_at,omitempty"`
}

// canonicalHash hashes only request content, excluding the idempotency key.
// An omitted scheduled_at stays omitted rather than being replaced by now, so
// explicit and default scheduling produce distinct hashes.
func canonicalHash(channel Channel, target, template string, data map[string]any, scheduledAt *time.Time) ([]byte, error) {
	if data == nil {
		data = map[string]any{}
	}

	request := canonicalRequest{
		Channel:  channel,
		Target:   target,
		Template: template,
		Data:     data,
	}
	if scheduledAt != nil {
		request.ScheduledAt = scheduledAt.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
	}

	raw, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical request: %w", err)
	}

	hash := sha256.Sum256(raw)

	return hash[:], nil
}

// deliveryPayload is the initial outbox message body.
type deliveryPayload struct {
	Version        int       `json:"v"`
	MessageID      uuid.UUID `json:"message_id"`
	NotificationID uuid.UUID `json:"notification_id"`
	Channel        Channel   `json:"channel"`
	Attempt        int       `json:"attempt"`
}

func traceParentFromContext(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	return carrier["traceparent"]
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError

	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode
}

func notificationFromStore(row store.Notification) Notification {
	return Notification{
		ID:                uuidFromPg(row.ID),
		Channel:           Channel(row.Channel),
		Email:             textFromPg(row.Email),
		WebhookEndpointID: uuidPtrFromPg(row.WebhookEndpointID),
		TemplateSlug:      textFromPg(row.TemplateSlug),
		Payload:           json.RawMessage(row.Payload),
		Status:            Status(row.Status),
		ScheduledAt:       timestamptzFromPg(row.ScheduledAt),
		Attempts:          int(row.Attempts),
		LastError:         textFromPg(row.LastError),
		DeliveredAt:       timestamptzPtrFromPg(row.DeliveredAt),
		CanceledAt:        timestamptzPtrFromPg(row.CanceledAt),
		CreatedAt:         timestamptzFromPg(row.CreatedAt),
		UpdatedAt:         timestamptzFromPg(row.UpdatedAt),
	}
}

func toPgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}

func toPgUUIDPtr(id *uuid.UUID) pgtype.UUID {
	if id == nil {
		return pgtype.UUID{}
	}

	return toPgUUID(*id)
}

func uuidFromPg(id pgtype.UUID) uuid.UUID {
	if !id.Valid {
		return uuid.Nil
	}

	return uuid.UUID(id.Bytes)
}

func uuidPtrFromPg(id pgtype.UUID) *uuid.UUID {
	if !id.Valid {
		return nil
	}

	value := uuid.UUID(id.Bytes)

	return &value
}

func toPgText(value *string) pgtype.Text {
	if value == nil {
		return pgtype.Text{}
	}

	return pgtype.Text{String: *value, Valid: true}
}

func optionalPgText(value string) pgtype.Text {
	if value == "" {
		return pgtype.Text{}
	}

	return pgtype.Text{String: value, Valid: true}
}

func textFromPg(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}

	result := value.String

	return &result
}

func toPgTimestamptz(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value, Valid: true}
}

func timestamptzFromPg(value pgtype.Timestamptz) time.Time {
	if !value.Valid {
		return time.Time{}
	}

	return value.Time
}

func timestamptzPtrFromPg(value pgtype.Timestamptz) *time.Time {
	if !value.Valid {
		return nil
	}

	result := value.Time

	return &result
}
