package gateway

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const readinessTimeout = 500 * time.Millisecond

// HealthHandler сообщает, что процесс жив.
func HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, `{"status":"ok"}`)
	})
}

// ReadyHandler проверяет готовность зависимостей: пингует PostgreSQL
// с бюджетом 500 мс.
func ReadyHandler(pool *pgxpool.Pool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
		defer cancel()

		if pool == nil || pool.Ping(ctx) != nil {
			writeJSON(w, http.StatusServiceUnavailable,
				`{"status":"unavailable","checks":{"postgres":"down"}}`)
			return
		}
		writeJSON(w, http.StatusOK, `{"status":"ok"}`)
	})
}

// MetricsHandler отдаёт метрики Prometheus из реестра по умолчанию.
func MetricsHandler() http.Handler {
	return promhttp.Handler()
}

func writeJSON(w http.ResponseWriter, statusCode int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = io.WriteString(w, body)
}
