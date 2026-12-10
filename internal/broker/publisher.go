package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/observability"
)

const (
	// returnGrace - окно ожидания возврата после подтверждения.
	returnGrace = 10 * time.Millisecond
	// returnBuffer - размер буфера уведомлений о возвратах.
	returnBuffer = 16
	// jsonContentType - тип содержимого сообщений по умолчанию.
	jsonContentType = "application/json"
)

// Publisher - публикатор сообщений RabbitMQ с подтверждениями и учётом возвратов.
type Publisher struct {
	channel *amqp091.Channel
	metrics *observability.Metrics

	mu       sync.Mutex
	closed   bool
	closeErr error

	returnsMu    sync.Mutex
	returns      map[string]*UnroutableError
	returnCh     chan amqp091.Return
	returnNotify chan struct{}
	stopCh       chan struct{}
	doneCh       chan struct{}
}

// UnroutableError - сообщение, которое брокер не смог маршрутизировать.
type UnroutableError struct {
	Exchange   string
	RoutingKey string
	MessageID  string
	ReplyCode  uint16
	ReplyText  string
}

// Error возвращает описание ошибки маршрутизации.
func (e *UnroutableError) Error() string {
	return fmt.Sprintf(
		"%s: exchange %q routing key %q message %q: %d %s",
		ErrUnroutable,
		e.Exchange,
		e.RoutingKey,
		e.MessageID,
		e.ReplyCode,
		e.ReplyText,
	)
}

// Is сообщает, что ошибка соответствует ErrUnroutable.
func (e *UnroutableError) Is(target error) bool {
	return target == ErrUnroutable
}

// NewPublisher создаёт публикатор с одним каналом в режиме подтверждений.
func NewPublisher(conn *Connection) (*Publisher, error) {
	return NewPublisherWithMetrics(conn, nil)
}

// NewPublisherWithMetrics создаёт публикатор с учётом метрик.
func NewPublisherWithMetrics(
	conn *Connection,
	metrics *observability.Metrics,
) (*Publisher, error) {
	if conn == nil || conn.IsClosed() {
		return nil, fmt.Errorf("%w: connection is closed", ErrBrokerUnavailable)
	}

	channel, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("%w: open channel: %w", ErrBrokerUnavailable, err)
	}

	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		return nil, fmt.Errorf("%w: enable confirm mode: %w", ErrBrokerUnavailable, err)
	}

	publisher := &Publisher{
		channel:      channel,
		metrics:      metrics,
		returns:      make(map[string]*UnroutableError),
		returnCh:     make(chan amqp091.Return, returnBuffer),
		returnNotify: make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	publisher.returnCh = channel.NotifyReturn(publisher.returnCh)
	go publisher.drainReturns()

	return publisher, nil
}

// Publish публикует сообщение и ждёт подтверждения брокера.
func (p *Publisher) Publish(ctx context.Context, exchange, routingKey string, publishing amqp091.Publishing) error {
	if p == nil {
		return fmt.Errorf("%w: publisher is nil", ErrBrokerUnavailable)
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed || p.channel == nil {
		p.metrics.ObserveBrokerPublish("error")
		return fmt.Errorf("%w: publisher is closed", ErrBrokerUnavailable)
	}

	publishing.DeliveryMode = amqp091.Persistent
	if publishing.ContentType == "" {
		publishing.ContentType = jsonContentType
	}
	messageID := ensureMessageID(&publishing)

	confirmation, err := p.channel.PublishWithDeferredConfirmWithContext(
		ctx,
		exchange,
		routingKey,
		true,
		false,
		publishing,
	)
	if err != nil {
		p.metrics.ObserveBrokerPublish("error")
		return fmt.Errorf(
			"%w: publish to exchange %q with routing key %q: %w",
			ErrBrokerUnavailable,
			exchange,
			routingKey,
			err,
		)
	}
	if confirmation == nil {
		p.metrics.ObserveBrokerPublish("error")
		return fmt.Errorf("%w: publisher confirmations are disabled", ErrBrokerUnavailable)
	}

	return p.waitConfirmation(ctx, confirmation, messageID, exchange, routingKey)
}

// PublishMessage публикует сообщение доставки в формате JSON.
func (p *Publisher) PublishMessage(
	ctx context.Context,
	exchange, routingKey string,
	message Message,
	traceparent, lastError string,
) error {
	body, err := json.Marshal(message)
	if err != nil {
		p.metrics.ObserveBrokerPublish("error")
		return fmt.Errorf("%w: marshal message: %w", ErrInvalidArgument, err)
	}

	return p.Publish(ctx, exchange, routingKey, amqp091.Publishing{
		ContentType: jsonContentType,
		MessageId:   message.MessageID.String(),
		Headers:     message.Headers(traceparent, lastError),
		Body:        body,
	})
}

// Close закрывает публикатор. Повторные вызовы безопасны.
func (p *Publisher) Close() error {
	if p == nil {
		return nil
	}

	deadline := time.Now().Add(CloseTimeout)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return p.closeErr
	}
	p.closed = true

	if p.stopCh != nil {
		close(p.stopCh)
	}
	if p.doneCh != nil && !waitUntil(p.doneCh, deadline) {
		p.closeErr = ErrCloseTimeout
		return p.closeErr
	}

	if p.channel == nil || p.channel.IsClosed() {
		return nil
	}

	closed := make(chan error, 1)
	go func() {
		closed <- p.channel.Close()
	}()

	remaining := time.Until(deadline)
	if remaining <= 0 {
		p.closeErr = ErrCloseTimeout
		return p.closeErr
	}

	timer := time.NewTimer(remaining)
	defer timer.Stop()

	select {
	case err := <-closed:
		if err != nil {
			p.closeErr = fmt.Errorf("%w: close channel: %w", ErrBrokerUnavailable, err)
			return p.closeErr
		}
		return nil
	case <-timer.C:
		p.closeErr = ErrCloseTimeout
		return p.closeErr
	}
}

// waitConfirmation ждёт подтверждения, возврата или истечения таймаута.
func (p *Publisher) waitConfirmation(
	ctx context.Context,
	confirmation *amqp091.DeferredConfirmation,
	messageID, exchange, routingKey string,
) error {
	timer := time.NewTimer(ConfirmTimeout)
	defer timer.Stop()

	for {
		if unroutable := p.takeReturn(messageID); unroutable != nil {
			p.metrics.ObserveBrokerPublish("unroutable")
			return unroutable
		}

		select {
		case <-confirmation.Done():
			if !confirmation.Acked() {
				if unroutable := p.takeReturn(messageID); unroutable != nil {
					p.metrics.ObserveBrokerPublish("unroutable")
					return unroutable
				}
				p.metrics.ObserveBrokerPublish("nack")
				return fmt.Errorf(
					"%w: exchange %q routing key %q message %q",
					ErrNotConfirmed,
					exchange,
					routingKey,
					messageID,
				)
			}
			return p.waitReturnGrace(messageID)
		case <-ctx.Done():
			p.metrics.ObserveBrokerPublish("error")
			return fmt.Errorf(
				"publish to exchange %q with routing key %q: %w",
				exchange,
				routingKey,
				ctx.Err(),
			)
		case <-timer.C:
			if unroutable := p.takeReturn(messageID); unroutable != nil {
				p.metrics.ObserveBrokerPublish("unroutable")
				return unroutable
			}
			p.metrics.ObserveBrokerPublish("timeout")
			return fmt.Errorf(
				"%w: exchange %q routing key %q message %q",
				ErrConfirmTimeout,
				exchange,
				routingKey,
				messageID,
			)
		case <-p.returnNotify:
			// Возврат пришёл, проверяем карту на следующей итерации.
		}
	}
}

// waitReturnGrace даёт короткое окно для возврата после подтверждения.
func (p *Publisher) waitReturnGrace(messageID string) error {
	if unroutable := p.takeReturn(messageID); unroutable != nil {
		p.metrics.ObserveBrokerPublish("unroutable")
		return unroutable
	}

	timer := time.NewTimer(returnGrace)
	defer timer.Stop()

	for {
		select {
		case <-p.returnNotify:
			if unroutable := p.takeReturn(messageID); unroutable != nil {
				p.metrics.ObserveBrokerPublish("unroutable")
				return unroutable
			}
		case <-timer.C:
			p.metrics.ObserveBrokerPublish("success")
			return nil
		}
	}
}

// drainReturns переносит возвраты брокера в карту до остановки публикатора.
func (p *Publisher) drainReturns() {
	defer close(p.doneCh)

	for {
		select {
		case <-p.stopCh:
			return
		case returned, ok := <-p.returnCh:
			if !ok {
				return
			}
			p.storeReturn(returned)
		}
	}
}

// storeReturn сохраняет возврат по идентификатору сообщения и будит ожидающего.
func (p *Publisher) storeReturn(returned amqp091.Return) {
	messageID := returned.MessageId
	if messageID == "" {
		messageID, _ = returned.Headers[HeaderMessageID].(string)
	}
	if messageID == "" {
		return
	}

	p.returnsMu.Lock()
	p.returns[messageID] = &UnroutableError{
		Exchange:   returned.Exchange,
		RoutingKey: returned.RoutingKey,
		MessageID:  messageID,
		ReplyCode:  returned.ReplyCode,
		ReplyText:  returned.ReplyText,
	}
	p.returnsMu.Unlock()

	select {
	case p.returnNotify <- struct{}{}:
	default:
	}
}

// takeReturn забирает возврат по идентификатору сообщения.
func (p *Publisher) takeReturn(messageID string) *UnroutableError {
	p.returnsMu.Lock()
	defer p.returnsMu.Unlock()

	returned, ok := p.returns[messageID]
	if !ok {
		return nil
	}
	delete(p.returns, messageID)
	return returned
}

// ensureMessageID возвращает идентификатор сообщения, заполняя MessageId.
func ensureMessageID(publishing *amqp091.Publishing) string {
	if publishing.MessageId != "" {
		return publishing.MessageId
	}
	if messageID, ok := publishing.Headers[HeaderMessageID].(string); ok && messageID != "" {
		publishing.MessageId = messageID
		return messageID
	}
	publishing.MessageId = uuid.NewString()
	return publishing.MessageId
}

// waitUntil ждёт закрытия канала до указанного срока.
func waitUntil(done <-chan struct{}, deadline time.Time) bool {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false
	}

	timer := time.NewTimer(remaining)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
