package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const problemTypeBase = "https://notifyhub.dev/errors/"

// problem is the machine-readable error envelope returned for every gateway
// failure, including routing, middleware, and gRPC errors.
type problem struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Detail    string `json:"detail"`
	Reason    string `json:"reason"`
	RequestID string `json:"request_id"`
}

// problemErrorHandler converts gRPC status errors into problem+json.
func problemErrorHandler(
	ctx context.Context,
	_ *runtime.ServeMux,
	_ runtime.Marshaler,
	w http.ResponseWriter,
	_ *http.Request,
	err error,
) {
	var httpErr *runtime.HTTPStatusError
	if errors.As(err, &httpErr) {
		httpStatus, reason, title := routingProblem(httpErr.HTTPStatus)
		detail := httpErr.Err.Error()
		if detail == "" {
			detail = title
		}
		writeProblem(ctx, w, httpStatus, reason, title, detail)
		return
	}

	st := status.Convert(err)
	httpStatus := httpStatusFromGRPCCode(st.Code())
	writeProblem(ctx, w, httpStatus, errorInfoReason(st), http.StatusText(httpStatus), st.Message())
}

// problemRoutingErrorHandler converts grpc-gateway routing failures (bad
// path, unknown path, wrong method) into the same problem+json envelope.
func problemRoutingErrorHandler(
	ctx context.Context,
	_ *runtime.ServeMux,
	_ runtime.Marshaler,
	w http.ResponseWriter,
	_ *http.Request,
	httpStatus int,
) {
	statusCode, reason, title := routingProblem(httpStatus)
	var detail string
	switch httpStatus {
	case http.StatusBadRequest:
		detail = "malformed request path"
	case http.StatusNotFound:
		detail = "the requested resource was not found"
	case http.StatusMethodNotAllowed:
		detail = "the request method is not allowed for this resource"
	default:
		detail = "unexpected routing error"
	}
	writeProblem(ctx, w, statusCode, reason, title, detail)
}

func routingProblem(httpStatus int) (statusCode int, reason, title string) {
	switch httpStatus {
	case http.StatusBadRequest:
		return http.StatusBadRequest, "INVALID_ARGUMENT", http.StatusText(http.StatusBadRequest)
	case http.StatusNotFound:
		return http.StatusNotFound, "NOT_FOUND", http.StatusText(http.StatusNotFound)
	case http.StatusMethodNotAllowed:
		return http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", http.StatusText(http.StatusMethodNotAllowed)
	case http.StatusRequestEntityTooLarge:
		return http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", http.StatusText(http.StatusRequestEntityTooLarge)
	default:
		return http.StatusInternalServerError, "INTERNAL", http.StatusText(http.StatusInternalServerError)
	}
}

func writeProblem(
	ctx context.Context,
	w http.ResponseWriter,
	statusCode int,
	reason, title, detail string,
) {
	body, err := json.Marshal(problem{
		Type:      problemTypeBase + strings.ToLower(reason),
		Title:     title,
		Status:    statusCode,
		Detail:    detail,
		Reason:    reason,
		RequestID: requestIDFromContext(ctx),
	})
	if err != nil {
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(statusCode)
	_, _ = w.Write(body)
}

func httpStatusFromGRPCCode(code codes.Code) int {
	switch code {
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists:
		return http.StatusConflict
	case codes.FailedPrecondition:
		return http.StatusPreconditionFailed
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Internal, codes.Unknown:
		return http.StatusInternalServerError
	default:
		return http.StatusInternalServerError
	}
}

// errorInfoReason prefers the machine-readable reason attached by the gRPC
// service and falls back to the uppercase gRPC code name.
func errorInfoReason(st *status.Status) string {
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() != "" {
			return info.GetReason()
		}
	}
	return camelToUpperSnake(st.Code().String())
}

func camelToUpperSnake(name string) string {
	var b strings.Builder
	for i, r := range name {
		if i > 0 && unicode.IsUpper(r) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}
