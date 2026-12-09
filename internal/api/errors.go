// Package api implements the gRPC server, its unary interceptors, and the
// machine-readable error contract exposed to clients.
package api

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	errorDomain = "notifyhub"

	reasonUnauthenticated = "UNAUTHENTICATED"
	reasonInvalidArgument = "INVALID_ARGUMENT"
	reasonInternal        = "INTERNAL"
)

// statusError builds a gRPC status carrying a machine-readable ErrorInfo
// detail. If attaching the detail fails, the plain status is returned.
func statusError(code codes.Code, reason string) error {
	st := status.New(code, reason)
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{
		Reason: reason,
		Domain: errorDomain,
	})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}
