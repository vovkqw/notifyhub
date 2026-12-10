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
	"github.com/vovkqw/notifyhub/internal/observability"
)

const maxBodyBytes int64 = 1 << 20

type requestIDContextKey struct{}

func requestIDFromContext(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDContextKey{}).(string)
	return requestID
}

// requestIDMiddleware переиспользует входящий X-Request-ID или генерирует UUID,
// кладёт его в контекст запроса и возвращает в ответе.
func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = uuid.NewString()
		}

		w.Header().Set("X-Request-ID", requestID)
		// Передаём сгенерированный ID и в gRPC, иначе интерсептор gRPC
		// сгенерирует для того же запроса второй ID.
		r.Header.Set("X-Request-ID", requestID)
		ctx := context.WithValue(r.Context(), requestIDContextKey{}, requestID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// metricsMiddleware фиксирует метод, код ответа и длительность HTTP-запроса.
// Метки содержат только метод и код, без пути, маршрута и ID.
func metricsMiddleware(metrics *observability.Metrics, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(recorder, r)

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}
		metrics.ObserveHTTP(r.Method, strconv.Itoa(status), time.Since(started))
	})
}

// loggingMiddleware пишет ровно одну структурированную строку на HTTP-запрос.
// Тела, API-ключи, email-адреса и метаданные в лог не попадают.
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

// recoveryMiddleware превращает паники в ответы problem+json с кодом 500
// и логирует только тип восстановленного значения.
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

// bodyLimitMiddleware отклоняет объявленные тела больше 1 МиБ и ограничивает
// потоковые тела через http.MaxBytesReader.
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

// rateLimitMiddleware ограничивает только трафик /v1/. Health, readiness,
// metrics и неизвестные не-API пути не лимитируются.
func rateLimitMiddleware(
	limiter *keyedRateLimiter,
	metrics *observability.Metrics,
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1/") {
			next.ServeHTTP(w, r)
			return
		}

		allowed, retryAfter := limiter.allow(r.Header.Get("X-API-Key"), time.Now())
		if !allowed {
			metrics.IncRateLimited()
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
