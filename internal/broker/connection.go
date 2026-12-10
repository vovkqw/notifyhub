package broker

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rabbitmq/amqp091-go"
)

// Connection - обёртка над соединением RabbitMQ с учётом состояния закрытия.
type Connection struct {
	mu        sync.Mutex
	conn      *amqp091.Connection
	closed    bool
	closeOnce sync.Once
	closeErr  error
}

// Dial открывает соединение с брокером по URL.
func Dial(url string) (*Connection, error) {
	if strings.TrimSpace(url) == "" {
		return nil, ErrInvalidArgument
	}

	conn, err := amqp091.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("%w: dial: %w", ErrBrokerUnavailable, err)
	}

	return &Connection{conn: conn}, nil
}

// Channel открывает новый канал в соединении.
func (c *Connection) Channel() (*amqp091.Channel, error) {
	conn := c.activeConnection()
	if conn == nil {
		return nil, fmt.Errorf("%w: connection is closed", ErrBrokerUnavailable)
	}

	channel, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("%w: open channel: %w", ErrBrokerUnavailable, err)
	}

	return channel, nil
}

// NotifyClose подписывается на уведомления о закрытии соединения.
func (c *Connection) NotifyClose(receiver chan *amqp091.Error) chan *amqp091.Error {
	if receiver == nil {
		receiver = make(chan *amqp091.Error, 1)
	}

	conn := c.activeConnection()
	if conn == nil {
		close(receiver)
		return receiver
	}

	return conn.NotifyClose(receiver)
}

// Close закрывает соединение, повторные вызовы безопасны.
func (c *Connection) Close() error {
	if c == nil {
		return nil
	}

	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		conn := c.conn
		c.mu.Unlock()

		if conn == nil || conn.IsClosed() {
			return
		}

		deadline := time.Now().Add(CloseTimeout)
		err := conn.CloseDeadline(deadline)
		if err == nil {
			return
		}
		if !time.Now().Before(deadline) {
			c.closeErr = ErrCloseTimeout
			return
		}
		if errors.Is(err, amqp091.ErrClosed) {
			return
		}
		c.closeErr = fmt.Errorf("%w: close: %w", ErrBrokerUnavailable, err)
	})

	return c.closeErr
}

// IsClosed сообщает, что соединение закрыто или отсутствует.
func (c *Connection) IsClosed() bool {
	return c.activeConnection() == nil
}

// activeConnection возвращает открытое соединение или nil.
func (c *Connection) activeConnection() *amqp091.Connection {
	if c == nil {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed || c.conn == nil || c.conn.IsClosed() {
		return nil
	}

	return c.conn
}
