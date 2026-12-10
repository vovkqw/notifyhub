//go:build integration

package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/broker"
	"github.com/vovkqw/notifyhub/internal/notification"
	"github.com/vovkqw/notifyhub/internal/observability"
	"github.com/vovkqw/notifyhub/internal/provider/email"
	"github.com/vovkqw/notifyhub/internal/provider/webhook"
	"github.com/vovkqw/notifyhub/internal/secretbox"
	"github.com/vovkqw/notifyhub/internal/storage/postgres"
	"github.com/vovkqw/notifyhub/internal/store"
	"github.com/vovkqw/notifyhub/internal/worker"
)

const (
	integrationPollInterval = 20 * time.Millisecond
	integrationWaitTimeout  = 5 * time.Second
	integrationStopTimeout  = 5 * time.Second
)

var integrationRetryDelays = []time.Duration{
	100 * time.Millisecond,
	200 * time.Millisecond,
	300 * time.Millisecond,
	400 * time.Millisecond,
}

type workerFixture struct {
	dsn     string
	pool    *pgxpool.Pool
	store   *store.Store
	repo    *postgres.WorkerRepository
	metrics *observability.Metrics
}

func setupWorkerIntegration(t *testing.T) *workerFixture {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping integration test")
	}

	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database is unreachable: %v", err)
	}

	st := store.NewStore(pool)

	return &workerFixture{
		dsn:   dsn,
		pool:  pool,
		store: st,
		repo:  postgres.NewWorkerRepository(pool, st),
	}
}

type brokerFixture struct {
	conn      *broker.Connection
	raw       *amqp091.Channel
	publisher *broker.Publisher
}

func setupBrokerIntegration(t *testing.T) *brokerFixture {
	t.Helper()

	url := os.Getenv("RABBITMQ_URL")
	if url == "" {
		t.Skip("RABBITMQ_URL is not set; skipping RabbitMQ integration test")
	}

	conn, err := broker.Dial(url)
	if err != nil {
		t.Skipf("rabbitmq is unreachable: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close broker connection: %v", err)
		}
	})

	raw, err := conn.Channel()
	if err != nil {
		t.Fatalf("open raw channel: %v", err)
	}
	t.Cleanup(func() {
		if err := raw.Close(); err != nil && !errors.Is(err, amqp091.ErrClosed) {
			t.Errorf("close raw channel: %v", err)
		}
	})

	topology, err := broker.BuildTopology(integrationRetryDelays)
	if err != nil {
		t.Fatalf("build topology: %v", err)
	}
	if err := topology.Declare(raw); err != nil {
		t.Fatalf("declare topology: %v", err)
	}

	publisher, err := broker.NewPublisher(conn)
	if err != nil {
		t.Fatalf("create publisher: %v", err)
	}
	t.Cleanup(func() {
		if err := publisher.Close(); err != nil {
			t.Errorf("close publisher: %v", err)
		}
	})

	return &brokerFixture{conn: conn, raw: raw, publisher: publisher}
}

// purgeQueue опустошает очередь и возвращает число удалённых сообщений.
func purgeQueue(t *testing.T, channel *amqp091.Channel, queue string) int {
	t.Helper()

	purged, err := channel.QueuePurge(queue, false)
	if err != nil {
		t.Errorf("purge queue %q: %v", queue, err)
		return 0
	}

	return purged
}

func cleanupQueue(t *testing.T, channel *amqp091.Channel, queue string) {
	t.Helper()

	t.Cleanup(func() {
		purged := purgeQueue(t, channel, queue)
		t.Logf("purged %d message(s) from %s", purged, queue)
	})
}

// getQueueMessage забирает одно сообщение из очереди или падает по таймауту.
func getQueueMessage(t *testing.T, channel *amqp091.Channel, queue string, timeout time.Duration) amqp091.Delivery {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		delivery, ok, err := channel.Get(queue, true)
		if err != nil {
			t.Fatalf("get message from %q: %v", queue, err)
		}
		if ok {
			return delivery
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %q has no message after %s", queue, timeout)
		}
		time.Sleep(integrationPollInterval)
	}
}

type notificationSpec struct {
	status       notification.Status
	channel      notification.Channel
	email        string
	endpointID   *uuid.UUID
	templateSlug string
	payload      []byte
}

// createNotification создаёт уникальное уведомление и удаляет его в cleanup.
func createNotification(t *testing.T, fixture *workerFixture, spec notificationSpec) uuid.UUID {
	t.Helper()

	ctx := context.Background()

	if spec.status == "" {
		spec.status = notification.StatusPending
	}
	if spec.channel == "" {
		spec.channel = notification.ChannelEmail
	}
	if len(spec.payload) == 0 {
		spec.payload = []byte(`{"name":"Worker"}`)
	}

	params := store.CreateNotificationParams{
		Channel:     string(spec.channel),
		Payload:     spec.payload,
		Status:      string(spec.status),
		ScheduledAt: pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true},
	}

	switch spec.channel {
	case notification.ChannelEmail:
		if spec.email == "" {
			spec.email = "worker-it-" + uuid.NewString() + "@example.test"
		}
		if spec.templateSlug == "" {
			spec.templateSlug = "welcome"
		}
		params.Email = pgtype.Text{String: spec.email, Valid: true}
		params.TemplateSlug = pgtype.Text{String: spec.templateSlug, Valid: true}
	case notification.ChannelWebhook:
		if spec.endpointID == nil {
			t.Fatal("webhook notification requires endpoint ID")
		}
		params.WebhookEndpointID = pgtype.UUID{Bytes: *spec.endpointID, Valid: true}
	default:
		t.Fatalf("unsupported notification channel %q", spec.channel)
	}

	row, err := fixture.store.Queries().CreateNotification(ctx, params)
	if err != nil {
		t.Fatalf("create notification: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created notification has invalid ID")
	}

	id := uuid.UUID(row.ID.Bytes)
	t.Cleanup(func() { cleanupNotification(t, fixture.pool, id) })

	return id
}

func createDisabledEndpoint(t *testing.T, fixture *workerFixture) uuid.UUID {
	t.Helper()

	ctx := context.Background()

	row, err := fixture.store.Queries().CreateWebhookEndpoint(ctx, store.CreateWebhookEndpointParams{
		Url:              "https://example.test/hooks/" + uuid.NewString(),
		SecretNonce:      make([]byte, 12),
		SecretCiphertext: []byte("unused-disabled-endpoint-ciphertext"),
	})
	if err != nil {
		t.Fatalf("create webhook endpoint: %v", err)
	}
	if !row.ID.Valid {
		t.Fatal("created webhook endpoint has invalid ID")
	}

	id := uuid.UUID(row.ID.Bytes)
	t.Cleanup(func() {
		if _, err := fixture.pool.Exec(context.Background(),
			`DELETE FROM webhook_endpoints WHERE id = $1::uuid`,
			id.String(),
		); err != nil {
			t.Errorf("delete webhook endpoint %s: %v", id, err)
		}
	})

	if _, err := fixture.store.Queries().DisableWebhookEndpoint(ctx, row.ID); err != nil {
		t.Fatalf("disable webhook endpoint: %v", err)
	}

	return id
}

func cleanupNotification(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) {
	t.Helper()

	ctx := context.Background()

	if _, err := pool.Exec(ctx, `DELETE FROM outbox WHERE aggregate_id = $1::uuid`, id.String()); err != nil {
		t.Errorf("delete outbox rows for %s: %v", id, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM notifications WHERE id = $1::uuid`, id.String()); err != nil {
		t.Errorf("delete notification %s: %v", id, err)
	}
}

type notificationState struct {
	Status      notification.Status
	Attempts    int32
	AttemptRows int64
	DeliveredAt *time.Time
	CanceledAt  *time.Time
	LastError   *string
}

func readNotificationState(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) notificationState {
	t.Helper()

	var row struct {
		Status      string
		Attempts    int32
		AttemptRows int64
		DeliveredAt pgtype.Timestamptz
		CanceledAt  pgtype.Timestamptz
		LastError   pgtype.Text
	}

	err := pool.QueryRow(context.Background(), `
		SELECT n.status,
		       n.attempts,
		       (SELECT count(*) FROM notification_attempts a WHERE a.notification_id = n.id),
		       n.delivered_at,
		       n.canceled_at,
		       n.last_error
		FROM notifications n
		WHERE n.id = $1::uuid
	`, id.String()).Scan(
		&row.Status,
		&row.Attempts,
		&row.AttemptRows,
		&row.DeliveredAt,
		&row.CanceledAt,
		&row.LastError,
	)
	if err != nil {
		t.Fatalf("read notification %s: %v", id, err)
	}

	state := notificationState{
		Status:      notification.Status(row.Status),
		Attempts:    row.Attempts,
		AttemptRows: row.AttemptRows,
	}
	if row.DeliveredAt.Valid {
		state.DeliveredAt = &row.DeliveredAt.Time
	}
	if row.CanceledAt.Valid {
		state.CanceledAt = &row.CanceledAt.Time
	}
	if row.LastError.Valid {
		state.LastError = &row.LastError.String
	}

	return state
}

func waitNotificationStatus(
	t *testing.T,
	pool *pgxpool.Pool,
	id uuid.UUID,
	want notification.Status,
	timeout time.Duration,
) notificationState {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		state := readNotificationState(t, pool, id)
		if state.Status == want {
			return state
		}
		if time.Now().After(deadline) {
			t.Fatalf(
				"notification %s status = %q, want %q after %s (attempts=%d)",
				id,
				state.Status,
				want,
				timeout,
				state.Attempts,
			)
		}
		time.Sleep(integrationPollInterval)
	}
}

type attemptState struct {
	AttemptNo      int32
	Outcome        notification.Outcome
	ProviderStatus *int32
	Error          *string
}

func readAttempts(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) []attemptState {
	t.Helper()

	rows, err := pool.Query(context.Background(), `
		SELECT attempt_no,
		       outcome,
		       provider_status,
		       error
		FROM notification_attempts
		WHERE notification_id = $1::uuid
		ORDER BY attempt_no
	`, id.String())
	if err != nil {
		t.Fatalf("query notification attempts for %s: %v", id, err)
	}
	defer rows.Close()

	var attempts []attemptState
	for rows.Next() {
		var (
			attemptNo      int32
			outcome        string
			providerStatus pgtype.Int4
			errorText      pgtype.Text
		)
		if err := rows.Scan(&attemptNo, &outcome, &providerStatus, &errorText); err != nil {
			t.Fatalf("scan notification attempt for %s: %v", id, err)
		}

		attempt := attemptState{
			AttemptNo: attemptNo,
			Outcome:   notification.Outcome(outcome),
		}
		if providerStatus.Valid {
			value := providerStatus.Int32
			attempt.ProviderStatus = &value
		}
		if errorText.Valid {
			value := errorText.String
			attempt.Error = &value
		}
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate notification attempts for %s: %v", id, err)
	}

	return attempts
}

type recordingEmailSender struct {
	mu       sync.Mutex
	result   email.Result
	err      error
	messages []email.EmailMessage
}

func newRecordingEmailSender(result email.Result, err error) *recordingEmailSender {
	return &recordingEmailSender{result: result, err: err}
}

// concurrentEmailSender считает вызовы и удерживает advisory lock отправкой.
type concurrentEmailSender struct {
	calls atomic.Int32
	delay time.Duration
}

func (s *concurrentEmailSender) Send(
	ctx context.Context,
	_ email.EmailMessage,
) (email.Result, error) {
	s.calls.Add(1)
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return email.Result{}, ctx.Err()
		}
	}

	return email.Result{ProviderStatus: 250}, nil
}

func (s *recordingEmailSender) Send(
	_ context.Context,
	message email.EmailMessage,
) (email.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.messages = append(s.messages, message)

	return s.result, s.err
}

func (s *recordingEmailSender) snapshot() []email.EmailMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]email.EmailMessage, len(s.messages))
	copy(out, s.messages)

	return out
}

type recordingWebhookSender struct {
	mu       sync.Mutex
	err      error
	messages []webhook.WebhookMessage
}

func newRecordingWebhookSender() *recordingWebhookSender {
	return &recordingWebhookSender{}
}

func (s *recordingWebhookSender) Send(
	_ context.Context,
	message webhook.WebhookMessage,
) (webhook.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.messages = append(s.messages, message)

	return webhook.Result{}, s.err
}

func (s *recordingWebhookSender) snapshot() []webhook.WebhookMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]webhook.WebhookMessage, len(s.messages))
	copy(out, s.messages)

	return out
}

type publishedCall struct {
	exchange    string
	routingKey  string
	message     broker.Message
	traceparent string
	lastError   string
}

type recordingPublisher struct {
	mu    sync.Mutex
	calls []publishedCall
}

func newRecordingPublisher() *recordingPublisher {
	return &recordingPublisher{}
}

func (p *recordingPublisher) PublishMessage(
	_ context.Context,
	exchange, routingKey string,
	message broker.Message,
	traceparent, lastError string,
) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.calls = append(p.calls, publishedCall{
		exchange:    exchange,
		routingKey:  routingKey,
		message:     message,
		traceparent: traceparent,
		lastError:   lastError,
	})

	return nil
}

func (p *recordingPublisher) snapshot() []publishedCall {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]publishedCall, len(p.calls))
	copy(out, p.calls)

	return out
}

func newWorkerService(
	t *testing.T,
	fixture *workerFixture,
	emailSender worker.EmailSender,
	webhookSender worker.WebhookSender,
	publisher worker.Publisher,
) *worker.Service {
	t.Helper()

	if fixture.metrics == nil {
		fixture.metrics = observability.NewMetrics()
	}

	service, err := worker.NewService(fixture.repo, emailSender, webhookSender, publisher, worker.Config{
		DeliveryTimeout:  5 * time.Second,
		RetryDelays:      integrationRetryDelays,
		WebhookSecretKey: bytes.Repeat([]byte{0x42}, secretbox.KeySize),
		Metrics:          fixture.metrics,
	})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	return service
}

type workerConsumerRun struct {
	consumer *broker.Consumer
	cancel   context.CancelFunc
	done     chan error

	stopOnce sync.Once
	runErr   error
}

func startWorkerConsumer(
	t *testing.T,
	conn *broker.Connection,
	queue string,
	handler broker.ErrorHandler,
) *workerConsumerRun {
	t.Helper()

	consumer, err := broker.NewConsumerWithError(conn, queue, 1, handler, nil)
	if err != nil {
		t.Fatalf("NewConsumerWithError() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	run := &workerConsumerRun{
		consumer: consumer,
		cancel:   cancel,
		done:     make(chan error, 1),
	}

	go func() {
		run.done <- consumer.Run(ctx)
	}()

	t.Cleanup(func() { _ = run.stop(t) })

	return run
}

func (r *workerConsumerRun) stop(t *testing.T) error {
	t.Helper()

	r.stopOnce.Do(func() {
		r.cancel()

		if err := r.consumer.Close(); err != nil {
			t.Errorf("close consumer: %v", err)
		}

		select {
		case r.runErr = <-r.done:
		case <-time.After(integrationStopTimeout):
			t.Errorf("consumer Run did not return within %s", integrationStopTimeout)
			r.runErr = errors.New("consumer Run did not return")
		}
	})

	return r.runErr
}

func assertConsumerStopped(t *testing.T, run *workerConsumerRun) {
	t.Helper()

	err := run.stop(t)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, broker.ErrConsumerClosed) {
		t.Errorf("consumer Run() error = %v, want nil, context canceled or ErrConsumerClosed", err)
	}
}

func directDelivery(t *testing.T, message broker.Message) amqp091.Delivery {
	t.Helper()

	body, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("marshal delivery body: %v", err)
	}

	return amqp091.Delivery{
		MessageId: message.MessageID.String(),
		Headers:   message.Headers("", ""),
		Body:      body,
	}
}

func waitForHandled(t *testing.T, handled *atomic.Int32, want int32, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for handled.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("handled deliveries = %d, want at least %d after %s", handled.Load(), want, timeout)
		}
		time.Sleep(integrationPollInterval)
	}
}

// metricCounterValue возвращает сумму счётчика по значению метки.
func metricCounterValue(
	t *testing.T,
	metrics *observability.Metrics,
	name, labelName, labelValue string,
) float64 {
	t.Helper()

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

		var value float64
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == labelName && label.GetValue() == labelValue {
					value += metric.GetCounter().GetValue()
					break
				}
			}
		}

		return value
	}

	return 0
}

// waitMetricCounterDelta ждёт ожидаемого приращения счётчика по метке.
func waitMetricCounterDelta(
	t *testing.T,
	metrics *observability.Metrics,
	name, labelName, labelValue string,
	baseline, want float64,
	timeout time.Duration,
) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		delta := metricCounterValue(t, metrics, name, labelName, labelValue) - baseline
		if delta == want {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%s delta = %v, want %v after %s", name, delta, want, timeout)
			return
		}
		time.Sleep(integrationPollInterval)
	}
}

func TestWorkerIntegrationRabbitMQEmailSuccessAndDuplicate(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	rabbit := setupBrokerIntegration(t)
	ctx := context.Background()

	deliveryQueue := broker.DeliveryQueue(notification.ChannelEmail)
	purgeQueue(t, rabbit.raw, deliveryQueue)
	cleanupQueue(t, rabbit.raw, deliveryQueue)

	notificationID := createNotification(t, fixture, notificationSpec{})
	emailSender := newRecordingEmailSender(email.Result{ProviderStatus: 250}, nil)
	webhookSender := newRecordingWebhookSender()
	service := newWorkerService(t, fixture, emailSender, webhookSender, rabbit.publisher)

	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	var handled atomic.Int32
	handler := func(ctx context.Context, delivery amqp091.Delivery) (broker.Outcome, error) {
		handled.Add(1)
		return service.Handle(ctx, delivery)
	}
	run := startWorkerConsumer(t, rabbit.conn, deliveryQueue, handler)

	if err := rabbit.publisher.PublishMessage(
		ctx,
		broker.ExchangeDelivery,
		string(notification.ChannelEmail),
		message,
		"",
		"",
	); err != nil {
		t.Fatalf("publish delivery: %v", err)
	}

	state := waitNotificationStatus(t, fixture.pool, notificationID, notification.StatusDelivered, integrationWaitTimeout)
	if state.DeliveredAt == nil {
		t.Error("delivered_at is NULL after success")
	}
	if state.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", state.Attempts)
	}
	if state.AttemptRows != 1 {
		t.Errorf("notification_attempts rows = %d, want 1", state.AttemptRows)
	}
	if state.LastError != nil {
		t.Errorf("last_error = %q, want NULL", *state.LastError)
	}

	attempts := readAttempts(t, fixture.pool, notificationID)
	if len(attempts) != 1 {
		t.Fatalf("attempt rows = %d, want 1", len(attempts))
	}
	if attempts[0].AttemptNo != 1 {
		t.Errorf("attempt_no = %d, want 1", attempts[0].AttemptNo)
	}
	if attempts[0].Outcome != notification.OutcomeSuccess {
		t.Errorf("outcome = %q, want %q", attempts[0].Outcome, notification.OutcomeSuccess)
	}
	if attempts[0].ProviderStatus == nil || *attempts[0].ProviderStatus != 250 {
		t.Errorf("provider_status = %v, want 250", attempts[0].ProviderStatus)
	}

	emailMessages := emailSender.snapshot()
	if len(emailMessages) != 1 {
		t.Fatalf("email calls = %d, want 1", len(emailMessages))
	}
	if want := email.NewMessageID(message.MessageID); emailMessages[0].MessageID != want {
		t.Errorf("email Message-ID = %q, want %q", emailMessages[0].MessageID, want)
	}
	if emailMessages[0].NotificationID != notificationID {
		t.Errorf("email notification ID = %s, want %s", emailMessages[0].NotificationID, notificationID)
	}
	if webhookCalls := webhookSender.snapshot(); len(webhookCalls) != 0 {
		t.Errorf("webhook calls = %d, want 0", len(webhookCalls))
	}

	// Повторная доставка того же сообщения должна быть безопасно пропущена.
	if err := rabbit.publisher.PublishMessage(
		ctx,
		broker.ExchangeDelivery,
		string(notification.ChannelEmail),
		message,
		"",
		"",
	); err != nil {
		t.Fatalf("publish duplicate delivery: %v", err)
	}

	waitForHandled(t, &handled, 2, integrationWaitTimeout)
	time.Sleep(time.Second)

	state = readNotificationState(t, fixture.pool, notificationID)
	if state.Status != notification.StatusDelivered {
		t.Errorf("status after duplicate = %q, want %q", state.Status, notification.StatusDelivered)
	}
	if state.Attempts != 1 {
		t.Errorf("attempts after duplicate = %d, want 1", state.Attempts)
	}
	if state.AttemptRows != 1 {
		t.Errorf("notification_attempts rows after duplicate = %d, want 1", state.AttemptRows)
	}
	if emailCalls := emailSender.snapshot(); len(emailCalls) != 1 {
		t.Errorf("email calls after duplicate = %d, want 1", len(emailCalls))
	}

	assertConsumerStopped(t, run)
}

func TestWorkerIntegrationRabbitMQTransientRetryToDead(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	rabbit := setupBrokerIntegration(t)
	ctx := context.Background()

	deliveryQueue := broker.DeliveryQueue(notification.ChannelEmail)
	dlqQueue := broker.DLQ(notification.ChannelEmail)
	purgeQueue(t, rabbit.raw, deliveryQueue)
	for _, delay := range integrationRetryDelays {
		purgeQueue(t, rabbit.raw, broker.RetryQueue(notification.ChannelEmail, delay))
	}
	purgeQueue(t, rabbit.raw, dlqQueue)
	cleanupQueue(t, rabbit.raw, deliveryQueue)
	for _, delay := range integrationRetryDelays {
		cleanupQueue(t, rabbit.raw, broker.RetryQueue(notification.ChannelEmail, delay))
	}
	cleanupQueue(t, rabbit.raw, dlqQueue)

	notificationID := createNotification(t, fixture, notificationSpec{})
	emailSender := newRecordingEmailSender(
		email.Result{ProviderStatus: 451},
		&email.SendError{
			Class: email.ClassTransient,
			Code:  451,
			Err:   errors.New("temporary upstream failure"),
		},
	)
	webhookSender := newRecordingWebhookSender()
	service := newWorkerService(t, fixture, emailSender, webhookSender, rabbit.publisher)

	beforeRetry := metricCounterValue(
		t,
		fixture.metrics,
		"notifyhub_retry_scheduled_total",
		"channel",
		string(notification.ChannelEmail),
	)
	beforeDLQ := metricCounterValue(
		t,
		fixture.metrics,
		"notifyhub_dlq_total",
		"channel",
		string(notification.ChannelEmail),
	)

	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	run := startWorkerConsumer(t, rabbit.conn, deliveryQueue, service.Handle)

	if err := rabbit.publisher.PublishMessage(
		ctx,
		broker.ExchangeDelivery,
		string(notification.ChannelEmail),
		message,
		"",
		"",
	); err != nil {
		t.Fatalf("publish delivery: %v", err)
	}

	// Одно исходное сообщение должно пройти пять попыток и умереть.
	state := waitNotificationStatus(t, fixture.pool, notificationID, notification.StatusDead, 10*time.Second)
	if state.Attempts != 5 {
		t.Errorf("attempts = %d, want 5", state.Attempts)
	}
	if state.AttemptRows != 5 {
		t.Errorf("notification_attempts rows = %d, want 5", state.AttemptRows)
	}
	if state.DeliveredAt != nil {
		t.Errorf("delivered_at = %s, want NULL", *state.DeliveredAt)
	}
	if state.LastError == nil || strings.TrimSpace(*state.LastError) == "" {
		t.Errorf("last_error = %v, want nonempty", state.LastError)
	}

	attempts := readAttempts(t, fixture.pool, notificationID)
	if len(attempts) != 5 {
		t.Fatalf("attempt rows = %d, want 5", len(attempts))
	}
	for index, attempt := range attempts {
		wantAttemptNo := int32(index + 1) //nolint:gosec // в тесте ровно пять попыток
		if attempt.AttemptNo != wantAttemptNo {
			t.Errorf("attempt_no = %d, want %d", attempt.AttemptNo, wantAttemptNo)
		}
		if attempt.Outcome != notification.OutcomeTransientError {
			t.Errorf("attempt %d outcome = %q, want %q",
				attempt.AttemptNo, attempt.Outcome, notification.OutcomeTransientError)
		}
		if attempt.Error == nil || strings.TrimSpace(*attempt.Error) == "" {
			t.Errorf("attempt %d error = %v, want nonempty", attempt.AttemptNo, attempt.Error)
		}
		if attempt.ProviderStatus == nil || *attempt.ProviderStatus != 451 {
			t.Errorf("attempt %d provider_status = %v, want 451", attempt.AttemptNo, attempt.ProviderStatus)
		}
	}

	dlqDelivery := getQueueMessage(t, rabbit.raw, dlqQueue, integrationWaitTimeout)
	if dlqDelivery.Exchange != broker.ExchangeDLX {
		t.Errorf("dlq exchange = %q, want %q", dlqDelivery.Exchange, broker.ExchangeDLX)
	}
	if dlqDelivery.RoutingKey != string(notification.ChannelEmail) {
		t.Errorf("dlq routing key = %q, want %q", dlqDelivery.RoutingKey, notification.ChannelEmail)
	}
	if dlqDelivery.MessageId != message.MessageID.String() {
		t.Errorf("dlq MessageId = %q, want %q", dlqDelivery.MessageId, message.MessageID)
	}

	var dlqMessage broker.Message
	if err := json.Unmarshal(dlqDelivery.Body, &dlqMessage); err != nil {
		t.Fatalf("unmarshal dlq body: %v", err)
	}
	if dlqMessage.Version != broker.MessageVersion {
		t.Errorf("dlq version = %d, want %d", dlqMessage.Version, broker.MessageVersion)
	}
	if dlqMessage.MessageID != message.MessageID {
		t.Errorf("dlq message ID = %s, want %s", dlqMessage.MessageID, message.MessageID)
	}
	if dlqMessage.NotificationID != notificationID {
		t.Errorf("dlq notification ID = %s, want %s", dlqMessage.NotificationID, notificationID)
	}
	if dlqMessage.Channel != notification.ChannelEmail {
		t.Errorf("dlq channel = %q, want %q", dlqMessage.Channel, notification.ChannelEmail)
	}
	if dlqMessage.Attempt != 5 {
		t.Errorf("dlq attempt = %d, want 5", dlqMessage.Attempt)
	}

	headers := dlqDelivery.Headers
	lastError, _ := headers[broker.HeaderLastError].(string)
	if lastError == "" {
		t.Errorf("header %s is empty, want nonempty", broker.HeaderLastError)
	}
	if len(lastError) > 512 {
		t.Errorf("header %s length = %d, want at most 512", broker.HeaderLastError, len(lastError))
	}
	if got := headers[broker.HeaderAttempt]; got != int32(5) {
		t.Errorf("header %s = %v, want 5", broker.HeaderAttempt, got)
	}
	if got := headers[broker.HeaderMessageID]; got != message.MessageID.String() {
		t.Errorf("header %s = %v, want %s", broker.HeaderMessageID, got, message.MessageID)
	}
	if got := headers[broker.HeaderNotificationID]; got != notificationID.String() {
		t.Errorf("header %s = %v, want %s", broker.HeaderNotificationID, got, notificationID)
	}

	emailCalls := emailSender.snapshot()
	if len(emailCalls) != 5 {
		t.Errorf("email calls = %d, want 5", len(emailCalls))
	}
	for index, call := range emailCalls {
		if want := email.NewMessageID(message.MessageID); call.MessageID != want {
			t.Errorf("attempt %d email Message-ID = %q, want %q", index+1, call.MessageID, want)
		}
		if call.NotificationID != notificationID {
			t.Errorf("attempt %d email notification ID = %s, want %s",
				index+1, call.NotificationID, notificationID)
		}
	}

	waitMetricCounterDelta(
		t,
		fixture.metrics,
		"notifyhub_retry_scheduled_total",
		"channel",
		string(notification.ChannelEmail),
		beforeRetry,
		4,
		integrationWaitTimeout,
	)
	waitMetricCounterDelta(
		t,
		fixture.metrics,
		"notifyhub_dlq_total",
		"channel",
		string(notification.ChannelEmail),
		beforeDLQ,
		1,
		integrationWaitTimeout,
	)
	assertConsumerStopped(t, run)
}

func TestWorkerIntegrationDirectHandleDisabledWebhookAndCanceled(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	ctx := context.Background()

	emailSender := newRecordingEmailSender(email.Result{ProviderStatus: 250}, nil)
	webhookSender := newRecordingWebhookSender()
	publisher := newRecordingPublisher()
	service := newWorkerService(t, fixture, emailSender, webhookSender, publisher)

	endpointID := createDisabledEndpoint(t, fixture)
	webhookNotificationID := createNotification(t, fixture, notificationSpec{
		channel:    notification.ChannelWebhook,
		endpointID: &endpointID,
		payload:    []byte(`{"event":"worker-disabled"}`),
	})
	webhookMessage := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: webhookNotificationID,
		Channel:        notification.ChannelWebhook,
		Attempt:        1,
	}

	outcome, err := service.Handle(ctx, directDelivery(t, webhookMessage))
	if err != nil {
		t.Fatalf("Handle(disabled webhook) error = %v", err)
	}
	if outcome != broker.Ack {
		t.Errorf("Handle(disabled webhook) outcome = %v, want Ack", outcome)
	}
	if calls := webhookSender.snapshot(); len(calls) != 0 {
		t.Errorf("webhook calls = %d, want 0", len(calls))
	}

	state := readNotificationState(t, fixture.pool, webhookNotificationID)
	if state.Status != notification.StatusFailed {
		t.Errorf("webhook status = %q, want %q", state.Status, notification.StatusFailed)
	}
	if state.Attempts != 1 {
		t.Errorf("webhook attempts = %d, want 1", state.Attempts)
	}
	if state.AttemptRows != 1 {
		t.Errorf("webhook notification_attempts rows = %d, want 1", state.AttemptRows)
	}
	attempts := readAttempts(t, fixture.pool, webhookNotificationID)
	if len(attempts) != 1 {
		t.Fatalf("webhook attempt rows = %d, want 1", len(attempts))
	}
	if attempts[0].Outcome != notification.OutcomePermanentError {
		t.Errorf("webhook outcome = %q, want %q", attempts[0].Outcome, notification.OutcomePermanentError)
	}
	if attempts[0].Error == nil || !strings.Contains(*attempts[0].Error, "disabled") {
		t.Errorf("webhook attempt error = %v, want disabled endpoint error", attempts[0].Error)
	}
	disabledPublishes := publisher.snapshot()
	if len(disabledPublishes) != 1 {
		t.Fatalf("publisher calls after disabled webhook = %d, want 1 dlq publish", len(disabledPublishes))
	}
	disabledDLQ := disabledPublishes[0]
	if disabledDLQ.exchange != broker.ExchangeDLX {
		t.Errorf("disabled webhook dlq exchange = %q, want %q", disabledDLQ.exchange, broker.ExchangeDLX)
	}
	if disabledDLQ.routingKey != string(notification.ChannelWebhook) {
		t.Errorf("disabled webhook dlq routing key = %q, want %q",
			disabledDLQ.routingKey, notification.ChannelWebhook)
	}
	if disabledDLQ.message.Channel != notification.ChannelWebhook {
		t.Errorf("disabled webhook dlq channel = %q, want %q",
			disabledDLQ.message.Channel, notification.ChannelWebhook)
	}
	if disabledDLQ.message.NotificationID != webhookNotificationID {
		t.Errorf("disabled webhook dlq notification ID = %s, want %s",
			disabledDLQ.message.NotificationID, webhookNotificationID)
	}
	if disabledDLQ.message.Attempt != 1 {
		t.Errorf("disabled webhook dlq attempt = %d, want 1", disabledDLQ.message.Attempt)
	}
	if !strings.Contains(disabledDLQ.lastError, "disabled") {
		t.Errorf("disabled webhook dlq last error = %q, want disabled endpoint error", disabledDLQ.lastError)
	}

	canceledNotificationID := createNotification(t, fixture, notificationSpec{
		status: notification.StatusCanceled,
	})
	canceledMessage := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: canceledNotificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	outcome, err = service.Handle(ctx, directDelivery(t, canceledMessage))
	if err != nil {
		t.Fatalf("Handle(canceled email) error = %v", err)
	}
	if outcome != broker.Ack {
		t.Errorf("Handle(canceled email) outcome = %v, want Ack", outcome)
	}
	if calls := emailSender.snapshot(); len(calls) != 0 {
		t.Errorf("email calls after canceled notification = %d, want 0", len(calls))
	}

	state = readNotificationState(t, fixture.pool, canceledNotificationID)
	if state.Status != notification.StatusCanceled {
		t.Errorf("canceled status = %q, want %q", state.Status, notification.StatusCanceled)
	}
	if state.Attempts != 0 {
		t.Errorf("canceled attempts = %d, want 0", state.Attempts)
	}
	if state.AttemptRows != 0 {
		t.Errorf("canceled notification_attempts rows = %d, want 0", state.AttemptRows)
	}
	if calls := publisher.snapshot(); len(calls) != 1 {
		t.Errorf("publisher calls after canceled notification = %d, want 1 disabled webhook dlq", len(calls))
	}
}

func TestWorkerIntegrationConcurrentDuplicatesOneProviderCall(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notificationSpec{})
	emailSender := &concurrentEmailSender{delay: 100 * time.Millisecond}
	webhookSender := newRecordingWebhookSender()
	publisher := newRecordingPublisher()
	service := newWorkerService(t, fixture, emailSender, webhookSender, publisher)

	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	const duplicates = 10
	delivery := directDelivery(t, message)
	start := make(chan struct{})
	errCh := make(chan error, duplicates)
	outcomeCh := make(chan broker.Outcome, duplicates)

	var wg sync.WaitGroup
	for range duplicates {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			outcome, err := service.Handle(ctx, delivery)
			outcomeCh <- outcome
			errCh <- err
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)
	close(outcomeCh)

	for err := range errCh {
		if err != nil {
			t.Errorf("Handle() error = %v", err)
		}
	}
	for outcome := range outcomeCh {
		if outcome != broker.Ack {
			t.Errorf("Handle() outcome = %v, want Ack", outcome)
		}
	}

	if calls := emailSender.calls.Load(); calls != 1 {
		t.Errorf("email provider calls = %d, want 1", calls)
	}

	state := readNotificationState(t, fixture.pool, notificationID)
	if state.Status != notification.StatusDelivered {
		t.Errorf("status = %q, want %q", state.Status, notification.StatusDelivered)
	}
	if state.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", state.Attempts)
	}
	if state.AttemptRows != 1 {
		t.Errorf("notification_attempts rows = %d, want 1", state.AttemptRows)
	}
}

func TestWorkerIntegrationAdvisoryLockDuplicate(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notificationSpec{})
	emailSender := newRecordingEmailSender(email.Result{ProviderStatus: 250}, nil)
	webhookSender := newRecordingWebhookSender()
	publisher := newRecordingPublisher()
	service := newWorkerService(t, fixture, emailSender, webhookSender, publisher)

	lockConn, err := pgx.Connect(ctx, fixture.dsn)
	if err != nil {
		t.Fatalf("connect dedicated lock connection: %v", err)
	}
	t.Cleanup(func() { _ = lockConn.Close(context.Background()) })

	if _, err := lockConn.Exec(ctx,
		`SELECT pg_advisory_lock(hashtextextended($1::text, 0))`,
		notificationID.String(),
	); err != nil {
		t.Fatalf("acquire notification advisory lock: %v", err)
	}

	before := metricCounterValue(
		t,
		fixture.metrics,
		"notifyhub_worker_duplicate_total",
		"channel",
		string(notification.ChannelEmail),
	)

	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	outcome, err := service.Handle(ctx, directDelivery(t, message))
	if err != nil {
		t.Fatalf("Handle(locked notification) error = %v", err)
	}
	if outcome != broker.Ack {
		t.Errorf("Handle(locked notification) outcome = %v, want Ack", outcome)
	}
	if calls := emailSender.snapshot(); len(calls) != 0 {
		t.Errorf("email calls while lock is held = %d, want 0", len(calls))
	}
	if calls := webhookSender.snapshot(); len(calls) != 0 {
		t.Errorf("webhook calls while lock is held = %d, want 0", len(calls))
	}
	if calls := publisher.snapshot(); len(calls) != 0 {
		t.Errorf("publisher calls while lock is held = %d, want 0", len(calls))
	}

	state := readNotificationState(t, fixture.pool, notificationID)
	if state.Status != notification.StatusPending {
		t.Errorf("status while lock is held = %q, want %q", state.Status, notification.StatusPending)
	}
	if state.Attempts != 0 {
		t.Errorf("attempts while lock is held = %d, want 0", state.Attempts)
	}
	if state.AttemptRows != 0 {
		t.Errorf("notification_attempts rows while lock is held = %d, want 0", state.AttemptRows)
	}

	after := metricCounterValue(
		t,
		fixture.metrics,
		"notifyhub_worker_duplicate_total",
		"channel",
		string(notification.ChannelEmail),
	)
	if delta := after - before; delta != 1 {
		t.Errorf("notifyhub_worker_duplicate_total delta = %v, want 1", delta)
	}

	var unlocked bool
	if err := lockConn.QueryRow(ctx,
		`SELECT pg_advisory_unlock(hashtextextended($1::text, 0))`,
		notificationID.String(),
	).Scan(&unlocked); err != nil {
		t.Fatalf("release notification advisory lock: %v", err)
	}
	if !unlocked {
		t.Error("pg_advisory_unlock returned false, lock was not held")
	}
}

func TestWorkerIntegrationPermanentEmailError(t *testing.T) {
	fixture := setupWorkerIntegration(t)
	ctx := context.Background()

	notificationID := createNotification(t, fixture, notificationSpec{})
	emailSender := newRecordingEmailSender(
		email.Result{ProviderStatus: 550},
		&email.SendError{
			Class: email.ClassPermanent,
			Code:  550,
			Err:   errors.New("mailbox unavailable"),
		},
	)
	webhookSender := newRecordingWebhookSender()
	publisher := newRecordingPublisher()
	service := newWorkerService(t, fixture, emailSender, webhookSender, publisher)

	message := broker.Message{
		Version:        broker.MessageVersion,
		MessageID:      uuid.New(),
		NotificationID: notificationID,
		Channel:        notification.ChannelEmail,
		Attempt:        1,
	}

	outcome, err := service.Handle(ctx, directDelivery(t, message))
	if err != nil {
		t.Fatalf("Handle(permanent email error) error = %v", err)
	}
	if outcome != broker.Ack {
		t.Errorf("Handle(permanent email error) outcome = %v, want Ack", outcome)
	}

	state := readNotificationState(t, fixture.pool, notificationID)
	if state.Status != notification.StatusFailed {
		t.Errorf("status = %q, want %q", state.Status, notification.StatusFailed)
	}
	if state.Attempts != 1 {
		t.Errorf("attempts = %d, want 1", state.Attempts)
	}
	if state.AttemptRows != 1 {
		t.Errorf("notification_attempts rows = %d, want 1", state.AttemptRows)
	}
	if state.DeliveredAt != nil {
		t.Errorf("delivered_at = %s, want NULL", *state.DeliveredAt)
	}

	attempts := readAttempts(t, fixture.pool, notificationID)
	if len(attempts) != 1 {
		t.Fatalf("attempt rows = %d, want 1", len(attempts))
	}
	if attempts[0].Outcome != notification.OutcomePermanentError {
		t.Errorf("outcome = %q, want %q", attempts[0].Outcome, notification.OutcomePermanentError)
	}
	if attempts[0].ProviderStatus == nil || *attempts[0].ProviderStatus != 550 {
		t.Errorf("provider_status = %v, want 550", attempts[0].ProviderStatus)
	}
	if attempts[0].Error == nil || !strings.Contains(*attempts[0].Error, "mailbox unavailable") {
		t.Errorf("attempt error = %v, want permanent provider error", attempts[0].Error)
	}

	published := publisher.snapshot()
	if len(published) != 1 {
		t.Fatalf("publisher calls after permanent error = %d, want 1 dlq publish", len(published))
	}
	dlqCall := published[0]
	if dlqCall.exchange != broker.ExchangeDLX {
		t.Errorf("dlq exchange = %q, want %q", dlqCall.exchange, broker.ExchangeDLX)
	}
	if dlqCall.routingKey != string(notification.ChannelEmail) {
		t.Errorf("dlq routing key = %q, want %q", dlqCall.routingKey, notification.ChannelEmail)
	}
	if dlqCall.message.Channel != notification.ChannelEmail {
		t.Errorf("dlq channel = %q, want %q", dlqCall.message.Channel, notification.ChannelEmail)
	}
	if dlqCall.message.NotificationID != notificationID {
		t.Errorf("dlq notification ID = %s, want %s", dlqCall.message.NotificationID, notificationID)
	}
	if dlqCall.message.Attempt != 1 {
		t.Errorf("dlq attempt = %d, want 1", dlqCall.message.Attempt)
	}
	if !strings.Contains(dlqCall.lastError, "mailbox unavailable") {
		t.Errorf("dlq last error = %q, want mailbox unavailable", dlqCall.lastError)
	}
	if calls := emailSender.snapshot(); len(calls) != 1 {
		t.Errorf("email calls = %d, want 1", len(calls))
	}
}
