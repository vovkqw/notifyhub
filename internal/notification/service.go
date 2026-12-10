package notification

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/store"
)

const (
	minIdempotencyKeyLength = 8
	maxIdempotencyKeyLength = 128
	maxPayloadBytes         = 32768
	maxScheduleAhead        = 30 * 24 * time.Hour
	scheduledThreshold      = time.Second
	defaultPageSize         = 20
	maxPageSize             = 100
	uniqueViolationCode     = "23505"
)

// defaultIdempotencyTTL - срок жизни ключа идемпотентности по умолчанию.
const defaultIdempotencyTTL = 24 * time.Hour

// tracerName - имя инструментария сервиса уведомлений.
const tracerName = "github.com/vovkqw/notifyhub/internal/notification"

// CreateInput - проверенный входной объект домена для создания уведомления.
type CreateInput struct {
	IdempotencyKey    string
	Email             *string
	WebhookEndpointID *uuid.UUID
	TemplateSlug      string
	Data              map[string]any
	ScheduledAt       *time.Time
}

// Service реализует создание уведомлений и правила идемпотентности.
type Service struct {
	store          *store.Store
	now            func() time.Time
	idempotencyTTL time.Duration
	metrics        *observability.Metrics
}

// Option настраивает Service при создании.
type Option func(*Service)

// WithIdempotencyTTL задаёт срок жизни ключа идемпотентности.
// Неположительное значение игнорируется.
func WithIdempotencyTTL(ttl time.Duration) Option {
	return func(s *Service) {
		if ttl > 0 {
			s.idempotencyTTL = ttl
		}
	}
}

// WithMetrics задаёт метрики создания уведомлений и идемпотентности.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(s *Service) {
		s.metrics = metrics
	}
}

// NewService собирает Service поверх s.
func NewService(s *store.Store, opts ...Option) *Service {
	service := &Service{
		store:          s,
		now:            time.Now,
		idempotencyTTL: defaultIdempotencyTTL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(service)
		}
	}
	return service
}

// Create валидирует запрос, определяет target и атомарно сохраняет уведомление,
// его idempotency key и первое outbox-событие delivery.
// Повтор ключа с тем же запросом возвращает исходное уведомление; тот же ключ
// с другим запросом даёт ErrIdempotencyConflict.
func (s *Service) Create(ctx context.Context, in CreateInput) (result Notification, err error) {
	ctx, span := otel.Tracer(tracerName).Start(
		ctx,
		"notification.create",
		trace.WithSpanKind(trace.SpanKindInternal),
	)
	defer func() {
		if result.ID != uuid.Nil {
			span.SetAttributes(attribute.String("notification.id", result.ID.String()))
		}
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	now := s.now().UTC()

	plan, err := buildCreatePlan(in, now)
	if err != nil {
		return Notification{}, err
	}
	span.SetAttributes(attribute.String("notification.channel", string(plan.channel)))
	if err := s.validateTarget(ctx, plan); err != nil {
		return Notification{}, err
	}

	messageID := uuid.New()
	expiresAt := now.Add(s.idempotencyTTL)
	traceParent := observability.TraceparentFromContext(ctx)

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

		// CreateNotification генерирует UUID строки через gen_random_uuid();
		// ключ и записи outbox должны ссылаться именно на этот ID.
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

	s.metrics.IncIdempotency("miss")
	s.metrics.IncNotificationCreated(string(plan.channel), string(plan.status))

	return notificationFromStore(created), nil
}

// GetResult - уведомление вместе с историей попыток.
type GetResult struct {
	Notification Notification
	Attempts     []Attempt
}

// ListFilter - фильтры и позиция для списка уведомлений.
type ListFilter struct {
	Status    *Status
	Channel   *Channel
	PageToken string
	PageSize  int
}

// ListResult - страница уведомлений и курсор следующей страницы.
type ListResult struct {
	Notifications []Notification
	NextPageToken string
}

// Get возвращает уведомление и его попытки в порядке attempt_no.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (GetResult, error) {
	row, err := s.store.Queries().GetNotification(ctx, toPgUUID(id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return GetResult{}, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return GetResult{}, fmt.Errorf("get notification %s: %w", id, err)
	}

	attempts, err := s.store.Queries().ListNotificationAttempts(ctx, toPgUUID(id))
	if err != nil {
		return GetResult{}, fmt.Errorf("list notification attempts %s: %w", id, err)
	}

	result := GetResult{
		Notification: notificationFromStore(row),
		Attempts:     make([]Attempt, 0, len(attempts)),
	}
	for _, attempt := range attempts {
		result.Attempts = append(result.Attempts, attemptFromStore(attempt))
	}

	return result, nil
}

// List отдаёт страницу уведомлений по курсору (created_at, id).
func (s *Service) List(ctx context.Context, filter ListFilter) (ListResult, error) {
	pageSize, err := normalizePageSize(filter.PageSize)
	if err != nil {
		return ListResult{}, err
	}
	if filter.Status != nil && !filter.Status.Valid() {
		return ListResult{}, fmt.Errorf("%w: unknown status %q", ErrInvalidArgument, *filter.Status)
	}
	if filter.Channel != nil && !filter.Channel.Valid() {
		return ListResult{}, fmt.Errorf("%w: unknown channel %q", ErrInvalidArgument, *filter.Channel)
	}

	params := store.ListNotificationsParams{
		PageSize: int32(pageSize + 1), //nolint:gosec // pageSize ограничен 100
	}
	if filter.Status != nil {
		params.Status = pgtype.Text{String: string(*filter.Status), Valid: true}
	}
	if filter.Channel != nil {
		params.Channel = pgtype.Text{String: string(*filter.Channel), Valid: true}
	}
	if filter.PageToken != "" {
		createdAt, id, err := decodeCursor(filter.PageToken)
		if err != nil {
			return ListResult{}, fmt.Errorf("%w: invalid page token", ErrInvalidArgument)
		}
		params.CursorCreatedAt = toPgTimestamptz(createdAt)
		params.CursorID = toPgUUID(id)
	}

	rows, err := s.store.Queries().ListNotifications(ctx, params)
	if err != nil {
		return ListResult{}, fmt.Errorf("list notifications: %w", err)
	}

	hasNext := len(rows) > pageSize
	if hasNext {
		rows = rows[:pageSize]
	}

	result := ListResult{
		Notifications: make([]Notification, 0, len(rows)),
	}
	for _, row := range rows {
		result.Notifications = append(result.Notifications, notificationFromStore(row))
	}
	if hasNext && len(result.Notifications) > 0 {
		result.NextPageToken = encodeCursor(result.Notifications[len(result.Notifications)-1])
	}

	return result, nil
}

// normalizePageSize проверяет размер страницы и подставляет значение по умолчанию.
func normalizePageSize(pageSize int) (int, error) {
	switch {
	case pageSize == 0:
		return defaultPageSize, nil
	case pageSize < 1 || pageSize > maxPageSize:
		return 0, fmt.Errorf("%w: page size must be between 1 and %d", ErrInvalidArgument, maxPageSize)
	default:
		return pageSize, nil
	}
}

// Cancel отменяет уведомление, если оно ещё не в терминальном статусе.
func (s *Service) Cancel(ctx context.Context, id uuid.UUID) (Notification, error) {
	row, err := s.store.Queries().CancelNotification(ctx, toPgUUID(id))
	if err == nil {
		return notificationFromStore(row), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, fmt.Errorf("cancel notification %s: %w", id, err)
	}

	existing, err := s.store.Queries().GetNotification(ctx, toPgUUID(id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Notification{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return Notification{}, fmt.Errorf("get notification %s after cancel: %w", id, err)
	}

	switch Status(existing.Status) {
	case StatusCanceled:
		return notificationFromStore(existing), nil
	case StatusDelivered, StatusFailed, StatusDead:
		return Notification{}, fmt.Errorf("%w: %s", ErrInvalidState, id)
	default:
		return Notification{}, fmt.Errorf("%w: %s", ErrInvalidState, id)
	}
}

// encodeCursor собирает base64url-курсор из created_at и id.
func encodeCursor(n Notification) string {
	raw := n.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + n.ID.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// decodeCursor разбирает base64url-курсор.
func decodeCursor(token string) (time.Time, uuid.UUID, error) {
	if token == "" {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: page token is empty", ErrInvalidArgument)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: decode page token: %v", ErrInvalidArgument, err)
	}
	parts := strings.SplitN(string(raw), "|", 2)
	if len(parts) != 2 {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: page token must contain time and id", ErrInvalidArgument)
	}
	createdAt, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: parse page token time: %v", ErrInvalidArgument, err)
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return time.Time{}, uuid.Nil, fmt.Errorf("%w: parse page token id: %v", ErrInvalidArgument, err)
	}
	return createdAt, id, nil
}

// createPlan описывает проверенную и нормализованную форму CreateInput.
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

// validateTarget проверяет, что шаблон email или webhook endpoint существует
// и что webhook endpoint включён, ещё до записи строк.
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

// resolveCreateError превращает дубликат ключа идемпотентности в исходное
// уведомление или ErrIdempotencyConflict. WithTx уже откатил неудачную вставку,
// поэтому idempotency key и уведомление читаются вне транзакции.
func (s *Service) resolveCreateError(ctx context.Context, key string, requestHash []byte, cause error) (Notification, error) {
	if !isUniqueViolation(cause) {
		return Notification{}, fmt.Errorf("create notification: %w", cause)
	}

	existing, err := s.store.Queries().GetIdempotencyKey(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		// Нарушение пришло не от ключа идемпотентности.
		return Notification{}, fmt.Errorf("create notification: %w", cause)
	}
	if err != nil {
		return Notification{}, fmt.Errorf("get idempotency key after conflict: %w", err)
	}

	if !bytes.Equal(existing.RequestHash, requestHash) {
		s.metrics.IncIdempotency("conflict")

		return Notification{}, fmt.Errorf("create notification: %w", ErrIdempotencyConflict)
	}

	row, err := s.store.Queries().GetNotification(ctx, existing.NotificationID)
	if err != nil {
		return Notification{}, fmt.Errorf("get notification after idempotent replay: %w", err)
	}

	s.metrics.IncIdempotency("hit")

	return notificationFromStore(row), nil
}

// canonicalRequest описывает детерминированную сериализованную форму для хеша
// идемпотентности. encoding/json сортирует ключи map, а поля структуры идут
// в фиксированном порядке.
type canonicalRequest struct {
	Channel     Channel        `json:"channel"`
	Target      string         `json:"target"`
	Template    string         `json:"template"`
	Data        map[string]any `json:"data"`
	ScheduledAt string         `json:"scheduled_at,omitempty"`
}

// canonicalHash хеширует только содержимое запроса, без ключа идемпотентности.
// Если scheduled_at не передан, он остаётся пустым, а не заменяется на now,
// поэтому явное и дефолтное планирование дают разные хеши.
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

// deliveryPayload описывает тело первого сообщения outbox.
type deliveryPayload struct {
	Version        int       `json:"v"`
	MessageID      uuid.UUID `json:"message_id"`
	NotificationID uuid.UUID `json:"notification_id"`
	Channel        Channel   `json:"channel"`
	Attempt        int       `json:"attempt"`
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

func attemptFromStore(row store.NotificationAttempt) Attempt {
	return Attempt{
		ID:             row.ID,
		NotificationID: uuidFromPg(row.NotificationID),
		AttemptNo:      int(row.AttemptNo),
		Outcome:        Outcome(row.Outcome),
		ProviderStatus: int4FromPg(row.ProviderStatus),
		Error:          textFromPg(row.Error),
		DurationMS:     int4FromPg(row.DurationMs),
		StartedAt:      timestamptzFromPg(row.StartedAt),
		FinishedAt:     timestamptzPtrFromPg(row.FinishedAt),
	}
}

func int4FromPg(value pgtype.Int4) *int32 {
	if !value.Valid {
		return nil
	}

	result := value.Int32

	return &result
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
