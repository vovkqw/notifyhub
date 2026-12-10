package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/observability"
)

const (
	defaultReconnectMinBackoff         = time.Second
	defaultReconnectMaxBackoff         = 30 * time.Second
	defaultReconnectHandlerStopTimeout = 15 * time.Second
)

// errHandlerReturned - обработчик завершился без ошибки при живом контексте.
var errHandlerReturned = errors.New("connection handler returned without error")

// ConnectionHandler обрабатывает одно соединение до его потери или отмены контекста.
type ConnectionHandler func(ctx context.Context, conn *Connection) error

// ManagerConfig настраивает переподключение к брокеру.
type ManagerConfig struct {
	URL         string
	RetryDelays []time.Duration
	Logger      *slog.Logger
	Metrics     *observability.Metrics

	// MinBackoff - начальная задержка повтора. Ноль означает 1s.
	MinBackoff time.Duration
	// MaxBackoff - предельная задержка повтора. Ноль означает 30s.
	MaxBackoff time.Duration
	// Jitter изменяет базовую задержку перед сном. Ноль означает случайное
	// значение в диапазоне [d/2, d], то есть 50-100% от задержки.
	Jitter func(time.Duration) time.Duration
	// HandlerStopTimeout - время ожидания остановки обработчика. Ноль означает 15s.
	HandlerStopTimeout time.Duration
}

// Manager переподключается к брокеру и перезапускает обработчик соединения.
type Manager struct {
	url                string
	topology           Topology
	logger             *slog.Logger
	metrics            *observability.Metrics
	minBackoff         time.Duration
	maxBackoff         time.Duration
	jitter             func(time.Duration) time.Duration
	handlerStopTimeout time.Duration
	dial               func(url string) (*Connection, error)
}

// NewManager собирает менеджер переподключения и применяет значения по умолчанию.
func NewManager(cfg ManagerConfig) (*Manager, error) {
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("%w: URL is empty", ErrInvalidArgument)
	}

	topology, err := BuildTopology(cfg.RetryDelays)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}

	minBackoff := cfg.MinBackoff
	if minBackoff < 0 {
		return nil, fmt.Errorf("%w: min backoff must not be negative", ErrInvalidArgument)
	}
	if minBackoff == 0 {
		minBackoff = defaultReconnectMinBackoff
	}

	maxBackoff := cfg.MaxBackoff
	if maxBackoff < 0 {
		return nil, fmt.Errorf("%w: max backoff must not be negative", ErrInvalidArgument)
	}
	if maxBackoff == 0 {
		maxBackoff = defaultReconnectMaxBackoff
	}
	if maxBackoff < minBackoff {
		return nil, fmt.Errorf(
			"%w: max backoff %s is less than min backoff %s",
			ErrInvalidArgument,
			maxBackoff,
			minBackoff,
		)
	}

	handlerStopTimeout := cfg.HandlerStopTimeout
	if handlerStopTimeout < 0 {
		return nil, fmt.Errorf("%w: handler stop timeout must not be negative", ErrInvalidArgument)
	}
	if handlerStopTimeout == 0 {
		handlerStopTimeout = defaultReconnectHandlerStopTimeout
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	jitter := cfg.Jitter
	if jitter == nil {
		jitter = defaultReconnectJitter
	}

	return &Manager{
		url:                cfg.URL,
		topology:           topology,
		logger:             logger,
		metrics:            cfg.Metrics,
		minBackoff:         minBackoff,
		maxBackoff:         maxBackoff,
		jitter:             jitter,
		handlerStopTimeout: handlerStopTimeout,
		dial:               Dial,
	}, nil
}

// Run подключается к брокеру и перезапускает обработчик до отмены контекста.
func (m *Manager) Run(ctx context.Context, handler ConnectionHandler) error {
	if handler == nil {
		return fmt.Errorf("%w: handler is nil", ErrInvalidArgument)
	}

	attempt := 1
	firstConnection := true
	delayBeforeDial := false
	var lastErr error

	for {
		if ctx.Err() != nil {
			return nil
		}

		if delayBeforeDial {
			if lastErr == nil {
				lastErr = errHandlerReturned
			}
			delay := m.backoff(attempt)
			m.logger.WarnContext(ctx, "broker reconnect backoff",
				slog.Int("attempt", attempt),
				slog.Int64("backoff_ms", delay.Milliseconds()),
				slog.String("error", lastErr.Error()),
			)
			if !sleepContext(ctx, delay) {
				return nil
			}
			attempt++
		}

		conn, err := m.dial(m.url)
		if err == nil && conn == nil {
			err = errors.New("dial returned nil connection")
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			lastErr = err
			delayBeforeDial = true
			continue
		}

		if err := m.declare(conn); err != nil {
			lastErr = err
			if closeErr := conn.Close(); closeErr != nil {
				m.logger.WarnContext(ctx, "broker connection close failed",
					slog.String("error", closeErr.Error()),
				)
			}
			if ctx.Err() != nil {
				return nil
			}
			delayBeforeDial = true
			continue
		}

		if !firstConnection {
			m.metrics.IncBrokerReconnect()
		}
		firstConnection = false

		m.logger.InfoContext(ctx, "broker connection established")

		serveErr := m.serve(ctx, conn, handler)
		if ctx.Err() != nil {
			return nil
		}

		lastErr = serveErr
		if lastErr == nil {
			lastErr = errHandlerReturned
		}
		m.logger.WarnContext(ctx, "broker connection lost",
			slog.String("error", lastErr.Error()),
		)

		attempt = 1
		delayBeforeDial = true
	}
}

// declare объявляет сохранённую топологию в отдельном канале соединения.
func (m *Manager) declare(conn *Connection) error {
	channel, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open declaration channel: %w", err)
	}

	declareErr := m.topology.Declare(channel)
	closeErr := channel.Close()
	if declareErr != nil {
		return fmt.Errorf("declare topology: %w", declareErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close declaration channel: %w", closeErr)
	}

	return nil
}

// serve запускает обработчик и ждёт потери соединения, его остановки или отмены ctx.
func (m *Manager) serve(
	ctx context.Context,
	conn *Connection,
	handler ConnectionHandler,
) error {
	handlerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	closes := conn.NotifyClose(make(chan *amqp091.Error, 1))
	handlerDone := make(chan struct{})
	var handlerErr error
	go func() {
		defer close(handlerDone)
		handlerErr = invokeConnectionHandler(handlerCtx, conn, handler)
	}()

	var cause error
	select {
	case <-ctx.Done():
		cause = ctx.Err()
	case amqpErr, ok := <-closes:
		cause = connectionClosedError(amqpErr, ok)
	case <-handlerDone:
		if ctx.Err() != nil {
			cause = ctx.Err()
		} else if handlerErr != nil {
			cause = fmt.Errorf("connection handler: %w", handlerErr)
		} else {
			cause = errHandlerReturned
		}
	}

	cancel()
	if !m.waitHandler(handlerDone) {
		// Закрытие соединения разблокирует обработчик, который ждёт брокер.
		if closeErr := conn.Close(); closeErr != nil {
			m.logger.WarnContext(ctx, "broker connection close failed",
				slog.String("error", closeErr.Error()),
			)
		}
		if !m.waitHandler(handlerDone) {
			m.logger.ErrorContext(ctx, "broker connection handler did not stop")
		}
	}
	if closeErr := conn.Close(); closeErr != nil {
		m.logger.WarnContext(ctx, "broker connection close failed",
			slog.String("error", closeErr.Error()),
		)
	}

	if ctx.Err() != nil {
		return nil
	}
	if cause == nil {
		cause = errHandlerReturned
	}

	return cause
}

// waitHandler ждёт остановки обработчика в пределах HandlerStopTimeout.
func (m *Manager) waitHandler(done <-chan struct{}) bool {
	timer := time.NewTimer(m.handlerStopTimeout)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// backoff возвращает задержку повтора с экспоненциальным ростом и джиттером.
func (m *Manager) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	delay := m.minBackoff
	for i := 1; i < attempt; i++ {
		if delay >= m.maxBackoff {
			break
		}
		if delay > m.maxBackoff/2 {
			delay = m.maxBackoff
			break
		}
		delay *= 2
	}
	if delay > m.maxBackoff {
		delay = m.maxBackoff
	}

	delay = m.jitter(delay)
	if delay < 0 {
		return 0
	}
	if delay > m.maxBackoff {
		return m.maxBackoff
	}

	return delay
}

// invokeConnectionHandler вызывает обработчик, превращая панику в ошибку.
func invokeConnectionHandler(
	ctx context.Context,
	conn *Connection,
	handler ConnectionHandler,
) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("connection handler panic: %T", recovered)
		}
	}()

	return handler(ctx, conn)
}

// connectionClosedError описывает причину закрытия соединения.
func connectionClosedError(amqpErr *amqp091.Error, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: connection closed", ErrBrokerUnavailable)
	}
	if amqpErr != nil {
		return fmt.Errorf("%w: connection closed: %v", ErrBrokerUnavailable, amqpErr)
	}

	return fmt.Errorf("%w: connection closed", ErrBrokerUnavailable)
}

// sleepContext ждёт delay или отмены контекста. false означает отмену.
func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// defaultReconnectJitter возвращает случайную задержку в диапазоне [d/2, d].
func defaultReconnectJitter(delay time.Duration) time.Duration {
	if delay <= 0 {
		return 0
	}

	half := delay / 2
	//nolint:gosec // джиттер не требует криптостойкости
	return half + time.Duration(rand.Int64N(int64(delay-half)+1))
}
