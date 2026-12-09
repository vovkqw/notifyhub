package notification

import "errors"

// Domain errors returned by repositories.
var (
	ErrNotFound            = errors.New("not found")
	ErrConflict            = errors.New("conflict")
	ErrInvalidState        = errors.New("invalid state")
	ErrIdempotencyConflict = errors.New("idempotency conflict")
	ErrEndpointDisabled    = errors.New("endpoint disabled")
)
