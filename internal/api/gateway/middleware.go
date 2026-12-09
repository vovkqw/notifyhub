package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const maxBodyBytes int64 = 1 << 20

type requestIDContextKey struct{}

func requestIDFromContext(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDContextKey{}).(string)
	return requestID
}

// requestIDMiddleware reuses an incoming X-Request-ID or generates a UUID,
// stores it in the request context, and echoes it on the response.
func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = uuid.NewString()
		}

		w.Header().Set("X-Request-ID", requestID)
		// Forward the generated ID to gRPC as well; otherwise the gRPC
		// interceptor generates a second ID for the same request.
		r.Header.Set("X-Request-ID", requestID)
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// loggingMiddleware emits exactly one structured line per HTTP request. It
// never logs bodies, API keys, email addresses, or metadata.
func loggingMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		logger.InfoContext(r.Context(), "http request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", status),
			slog.Int64("duration_ms", time.Since(started).Milliseconds()),
			slog.String("request_id", requestIDFromContext(r.Context())),
		)
	})
}

// recoveryMiddleware converts panics into problem+json 500 responses and logs
// only the recovered value's type.
func recoveryMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(r.Context(), "http panic recovered",
					slog.String("panic_type", fmt.Sprintf("%T", recovered)),
					slog.String("request_id", requestIDFromContext(r.Context())),
				)
				writeProblem(r.Context(), w,
					http.StatusInternalServerError,
					"INTERNAL",
					http.StatusText(http.StatusInternalServerError),
					"internal server error",
				)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// bodyLimitMiddleware rejects declared bodies over 1 MiB and caps streamed
// bodies with http.MaxBytesReader.
func bodyLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > maxBodyBytes {
			writeProblem(r.Context(), w,
				http.StatusRequestEntityTooLarge,
				"PAYLOAD_TOO_LARGE",
				http.StatusText(http.StatusRequestEntityTooLarge),
				"request body exceeds the 1 MiB limit",
			)
			return
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		}
		next.ServeHTTP(w, r)
	})
}

// rateLimitMiddleware limits only /v1/ API traffic. Health, readiness,
// metrics, and unknown non-API paths are never rate limited.
func rateLimitMiddleware(limiter *keyedRateLimiter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1/") {
			next.ServeHTTP(w, r)
			return
		}

		allowed, retryAfter := limiter.allow(r.Header.Get("X-API-Key"), time.Now())
		if !allowed {
			seconds := int(math.Ceil(retryAfter.Seconds()))
			if seconds < 1 {
				seconds = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(seconds))
			writeProblem(r.Context(), w,
				http.StatusTooManyRequests,
				"RATE_LIMITED",
				http.StatusText(http.StatusTooManyRequests),
				"request rate limit exceeded",
			)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(body []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(body)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
