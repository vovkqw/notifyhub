package broker

import (
	"errors"
	"time"
)

// Таймауты подтверждения публикации и закрытия соединения.
const (
	ConfirmTimeout = 5 * time.Second
	CloseTimeout   = 10 * time.Second
)

// Ошибки брокера.
var (
	ErrBrokerUnavailable = errors.New("broker unavailable")
	ErrNotConfirmed      = errors.New("publish not confirmed")
	ErrUnroutable        = errors.New("message unroutable")
	ErrConfirmTimeout    = errors.New("publish confirm timeout")
	ErrConsumerCanceled  = errors.New("consumer canceled")
	ErrCloseTimeout      = errors.New("close timeout")
	ErrInvalidArgument   = errors.New("invalid argument")
)
