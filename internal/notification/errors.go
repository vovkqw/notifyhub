package notification

import "errors"

// Ошибки домена, которые возвращают сервисы и репозитории.
var (
	ErrNotFound            = errors.New("not found")
	ErrConflict            = errors.New("conflict")
	ErrInvalidState        = errors.New("invalid state")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrEndpointDisabled    = errors.New("endpoint disabled")
	ErrInvalidArgument     = errors.New("invalid argument")
	ErrTemplateNotFound    = errors.New("template not found")
	ErrEndpointNotFound    = errors.New("endpoint not found")
	ErrEndpointLimit       = errors.New("endpoint limit")
)
