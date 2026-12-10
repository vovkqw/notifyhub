package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/observability"
)

// ErrConsumerClosed - потребитель остановлен вызовом Close.
var ErrConsumerClosed = errors.New("consumer closed")

// Outcome - результат обработки доставки.
type Outcome uint8

const (
	// Ack - доставку нужно подтвердить.
	Ack Outcome = iota
	// NackDrop - доставку нужно отклонить без повторной постановки.
	NackDrop
)

// String возвращает строковое имя результата.
func (o Outcome) String() string {
	switch o {
	case Ack:
		return "ack"
	case NackDrop:
		return "nack_drop"
	default:
		return "unknown"
	}
}

// Handler - функция обработки одной доставки.
type Handler func(ctx context.Context, d amqp091.Delivery) Outcome

// ErrorHandler - функция обработки одной доставки с возвратом ошибки.
// При ошибке доставка не подтверждается и остаётся необработанной.
type ErrorHandler func(ctx context.Context, d amqp091.Delivery) (Outcome, error)

// ConsumerOption настраивает потребителя.
type ConsumerOption func(*consumerOptions)

// consumerOptions - необязательные параметры потребителя.
type consumerOptions struct {
	metrics *observability.Metrics
}

// WithConsumerMetrics передаёт потребителю общие метрики приложения.
func WithConsumerMetrics(metrics *observability.Metrics) ConsumerOption {
	return func(options *consumerOptions) {
		options.metrics = metrics
	}
}

// Consumer - потребитель одной очереди со своим каналом и prefetch.
// Экземпляр рассчитан на один канал и один вызов Run.
type Consumer struct {
	channel      *amqp091.Channel
	handler      Handler
	errorHandler ErrorHandler
	logger       *slog.Logger
	metrics      *observability.Metrics
	tag          string
	deliveries   <-chan amqp091.Delivery
	cancels      <-chan string
	closes       <-chan *amqp091.Error

	stop       chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	closeOnce  sync.Once
	closeErr   error
	runStarted atomic.Bool

	channelCloseOnce   sync.Once
	channelCloseResult chan error
}

// NewConsumer создаёт потребителя, открывая для него отдельный канал.
func NewConsumer(
	conn *Connection,
	queue string,
	prefetch int,
	handler Handler,
	logger *slog.Logger,
	opts ...ConsumerOption,
) (*Consumer, error) {
	return newConsumer(conn, queue, prefetch, handler, nil, logger, opts...)
}

// NewConsumerWithError создаёт потребителя с обработчиком, возвращающим ошибку.
func NewConsumerWithError(
	conn *Connection,
	queue string,
	prefetch int,
	handler ErrorHandler,
	logger *slog.Logger,
	opts ...ConsumerOption,
) (*Consumer, error) {
	return newConsumer(conn, queue, prefetch, nil, handler, logger, opts...)
}

// newConsumer создаёт потребителя с одним из обработчиков.
func newConsumer(
	conn *Connection,
	queue string,
	prefetch int,
	handler Handler,
	errorHandler ErrorHandler,
	logger *slog.Logger,
	opts ...ConsumerOption,
) (*Consumer, error) {
	options := consumerOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}

	if conn == nil {
		return nil, fmt.Errorf("%w: connection is nil", ErrInvalidArgument)
	}
	if queue == "" {
		return nil, fmt.Errorf("%w: queue is empty", ErrInvalidArgument)
	}
	if prefetch < 1 || prefetch > math.MaxUint16 {
		return nil, fmt.Errorf(
			"%w: prefetch must be between 1 and %d",
			ErrInvalidArgument,
			math.MaxUint16,
		)
	}
	if handler == nil && errorHandler == nil {
		return nil, fmt.Errorf("%w: handler is nil", ErrInvalidArgument)
	}
	if conn.IsClosed() {
		return nil, fmt.Errorf("%w: connection is closed", ErrBrokerUnavailable)
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	channel, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("%w: open consumer channel: %w", ErrBrokerUnavailable, err)
	}

	closeOnSetupError := func(setupErr error) (*Consumer, error) {
		_ = channel.Close()
		return nil, fmt.Errorf("%w: %w", ErrBrokerUnavailable, setupErr)
	}

	if err := channel.Qos(prefetch, 0, false); err != nil {
		return closeOnSetupError(fmt.Errorf("qos: %w", err))
	}

	tag := "notifyhub-" + uuid.NewString()
	deliveries, err := channel.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		return closeOnSetupError(fmt.Errorf("consume %q: %w", queue, err))
	}

	return &Consumer{
		channel:      channel,
		handler:      handler,
		errorHandler: errorHandler,
		logger:       logger,
		metrics:      options.metrics,
		tag:          tag,
		deliveries:   deliveries,
		cancels:      channel.NotifyCancel(make(chan string, 1)),
		closes:       channel.NotifyClose(make(chan *amqp091.Error, 1)),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}, nil
}

// Run последовательно обрабатывает доставки до отмены контекста или Close.
func (c *Consumer) Run(ctx context.Context) error {
	if !c.runStarted.CompareAndSwap(false, true) {
		return fmt.Errorf("consumer %q: run already started", c.tag)
	}
	defer close(c.done)

	for {
		select {
		case <-c.stop:
			return ErrConsumerClosed
		default:
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stop:
			return ErrConsumerClosed
		case tag, ok := <-c.cancels:
			if !ok {
				return fmt.Errorf("%w: cancel channel closed", ErrBrokerUnavailable)
			}
			if tag == "" {
				tag = c.tag
			}
			return fmt.Errorf("%w: %s", ErrConsumerCanceled, tag)
		case amqpErr, ok := <-c.closes:
			if !ok {
				return fmt.Errorf("%w: channel closed", ErrBrokerUnavailable)
			}
			if amqpErr != nil {
				return fmt.Errorf("%w: channel closed: %v", ErrBrokerUnavailable, amqpErr)
			}
			return fmt.Errorf("%w: channel closed", ErrBrokerUnavailable)
		case delivery, ok := <-c.deliveries:
			if !ok {
				return fmt.Errorf("%w: deliveries closed", ErrBrokerUnavailable)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			select {
			case <-c.stop:
				return ErrConsumerClosed
			default:
			}
			if err := c.process(ctx, delivery); err != nil {
				return err
			}
		}
	}
}

// Close останавливает приём доставок и закрывает канал потребителя.
func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}

	c.closeOnce.Do(func() {
		deadline := time.Now().Add(CloseTimeout)
		c.stopOnce.Do(func() {
			close(c.stop)
		})

		if !c.runStarted.Load() {
			c.closeErr = c.closeChannelWithin(time.Until(deadline))
			return
		}

		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()

		select {
		case <-c.done:
		case <-timer.C:
			c.startChannelClose()
			c.closeErr = ErrCloseTimeout
			return
		}

		c.closeErr = c.closeChannelWithin(time.Until(deadline))
	})

	return c.closeErr
}

// process обрабатывает доставку и подтверждает её без requeue.
func (c *Consumer) process(ctx context.Context, delivery amqp091.Delivery) error {
	started := time.Now()
	var (
		outcome    Outcome
		handlerErr error
	)
	if c.errorHandler != nil {
		outcome, handlerErr = c.invokeErrorHandler(ctx, delivery)
		if handlerErr != nil {
			c.metrics.ObserveBrokerConsume("error")
			c.logHandlerError(ctx, delivery, handlerErr)
			return handlerErr
		}
	} else {
		outcome = c.invokeHandler(ctx, delivery)
	}
	if outcome != Ack && outcome != NackDrop {
		c.logger.WarnContext(ctx, "consumer invalid handler outcome",
			slog.Int("outcome", int(outcome)),
		)
		outcome = NackDrop
	}

	var processErr error
	if c.channel == nil || c.channel.IsClosed() {
		c.metrics.ObserveBrokerConsume("error")
		processErr = fmt.Errorf("%w: channel closed before %s", ErrBrokerUnavailable, outcome)
	} else {
		switch outcome {
		case Ack:
			if err := delivery.Ack(false); err != nil {
				c.metrics.ObserveBrokerConsume("error")
				processErr = fmt.Errorf("%w: ack: %w", ErrBrokerUnavailable, err)
			} else {
				c.metrics.ObserveBrokerConsume("ack")
			}
		case NackDrop:
			if err := delivery.Nack(false, false); err != nil {
				c.metrics.ObserveBrokerConsume("error")
				processErr = fmt.Errorf("%w: nack: %w", ErrBrokerUnavailable, err)
			} else {
				c.metrics.ObserveBrokerConsume("nack")
			}
		}
	}

	c.logDelivery(ctx, delivery, outcome, time.Since(started))
	return processErr
}

// invokeHandler вызывает обработчик, превращая панику в NackDrop.
func (c *Consumer) invokeHandler(ctx context.Context, delivery amqp091.Delivery) (outcome Outcome) {
	defer func() {
		if recovered := recover(); recovered != nil {
			c.logRecoveredPanic(ctx, delivery, recovered)
			outcome = NackDrop
		}
	}()

	return c.handler(ctx, delivery)
}

// invokeErrorHandler вызывает обработчик ошибок, превращая панику в NackDrop.
func (c *Consumer) invokeErrorHandler(
	ctx context.Context,
	delivery amqp091.Delivery,
) (outcome Outcome, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			c.logRecoveredPanic(ctx, delivery, recovered)
			outcome = NackDrop
			err = nil
		}
	}()

	return c.errorHandler(ctx, delivery)
}

// logRecoveredPanic пишет метаданные и тип паники без значения.
func (c *Consumer) logRecoveredPanic(
	ctx context.Context,
	delivery amqp091.Delivery,
	recovered any,
) {
	logger := c.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	metadata := deliveryMetadataFrom(delivery)
	logger.ErrorContext(ctx, "consumer panic recovered",
		slog.String("message_id", metadata.messageID),
		slog.String("notification_id", metadata.notificationID),
		slog.String("channel", metadata.channel),
		slog.Int("attempt", metadata.attempt),
		slog.String("panic_type", fmt.Sprintf("%T", recovered)),
	)
}

// logHandlerError пишет метаданные и текст ошибки обработчика без тела.
func (c *Consumer) logHandlerError(
	ctx context.Context,
	delivery amqp091.Delivery,
	handlerErr error,
) {
	logger := c.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	metadata := deliveryMetadataFrom(delivery)
	logger.ErrorContext(ctx, "consumer handler error",
		slog.String("message_id", metadata.messageID),
		slog.String("notification_id", metadata.notificationID),
		slog.String("channel", metadata.channel),
		slog.Int("attempt", metadata.attempt),
		slog.String("error", handlerErr.Error()),
	)
}

// logDelivery пишет метаданные доставки без тела и карты заголовков.
func (c *Consumer) logDelivery(
	ctx context.Context,
	delivery amqp091.Delivery,
	outcome Outcome,
	duration time.Duration,
) {
	metadata := deliveryMetadataFrom(delivery)
	logger := c.logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	attrs := []any{
		slog.String("message_id", metadata.messageID),
		slog.String("notification_id", metadata.notificationID),
		slog.String("channel", metadata.channel),
		slog.Int("attempt", metadata.attempt),
		slog.String("outcome", outcome.String()),
		slog.Int64("duration_ms", duration.Milliseconds()),
	}

	if outcome == Ack {
		logger.InfoContext(ctx, "consumer delivery processed", attrs...)
		return
	}
	logger.WarnContext(ctx, "consumer delivery processed", attrs...)
}

// startChannelClose однократно запускает закрытие канала в горутине.
func (c *Consumer) startChannelClose() <-chan error {
	c.channelCloseOnce.Do(func() {
		result := make(chan error, 1)
		c.channelCloseResult = result
		go func() {
			result <- c.closeChannel()
		}()
	})
	return c.channelCloseResult
}

// closeChannelWithin закрывает канал в пределах оставшегося бюджета Close.
func (c *Consumer) closeChannelWithin(timeout time.Duration) error {
	result := c.startChannelClose()
	if timeout <= 0 {
		return ErrCloseTimeout
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case err := <-result:
		return err
	case <-timer.C:
		return ErrCloseTimeout
	}
}

// closeChannel закрывает канал потребителя, не трогая общее соединение.
func (c *Consumer) closeChannel() error {
	if c.channel == nil || c.channel.IsClosed() {
		return nil
	}
	if err := c.channel.Close(); err != nil {
		return fmt.Errorf("%w: close consumer channel: %w", ErrBrokerUnavailable, err)
	}
	return nil
}

// deliveryMetadata - поля доставки, безопасные для логирования.
type deliveryMetadata struct {
	messageID      string
	notificationID string
	channel        string
	attempt        int
}

// deliveryMetadataFrom извлекает метаданные из заголовков с запасными значениями.
func deliveryMetadataFrom(delivery amqp091.Delivery) deliveryMetadata {
	metadata := deliveryMetadata{
		messageID:      delivery.MessageId,
		notificationID: headerString(delivery.Headers, HeaderNotificationID),
		channel:        headerString(delivery.Headers, HeaderChannel),
		attempt:        headerInt(delivery.Headers, HeaderAttempt),
	}
	if messageID := headerString(delivery.Headers, HeaderMessageID); messageID != "" {
		metadata.messageID = messageID
	}
	return metadata
}

// headerString возвращает строковое значение заголовка или пустую строку.
func headerString(headers amqp091.Table, key string) string {
	value, ok := headers[key].(string)
	if !ok {
		return ""
	}
	return value
}

// headerInt возвращает целочисленное значение заголовка или ноль.
func headerInt(headers amqp091.Table, key string) int {
	switch value := headers[key].(type) {
	case int:
		return value
	case int32:
		return int(value)
	case int64:
		if value < math.MinInt || value > math.MaxInt {
			return 0
		}
		return int(value)
	default:
		return 0
	}
}
