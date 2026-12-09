package notification

import "errors"

// Domain errors returned by services and repositories.
var (
	ErrNotFound            = errors.New("not found")
	ErrConflict            = errors.New("conflict")
	ErrInvalidState        = errors.New("invalid state")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrEndpointDisabled    = errors.New("endpoint disabled")
	ErrInvalidArgument     = errors.New("invalid argument")
	ErrTemplateNotFound    = errors.New("template not found")
	ErrEndpointNotFound    = errors.New("endpoint not found")
)
