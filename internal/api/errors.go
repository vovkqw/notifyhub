// Package api реализует gRPC-сервер, его unary-интерсепторы и машиночитаемый
// контракт ошибок для клиентов.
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

// statusError собирает gRPC-статус с машиночитаемой деталью ErrorInfo.
// Если прикрепить деталь не удалось, возвращается обычный статус.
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
