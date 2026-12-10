// Package healthcheck реализует HTTP healthcheck для контейнеров.
package healthcheck

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	defaultTimeout = 2 * time.Second
	maxBodyBytes   = 4096
)

// Handler отвечает 200, пока процесс обслуживает HTTP-порт.
func Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
}

// WithMetrics собирает mux с metrics и healthz.
func WithMetrics(metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics)
	mux.Handle("GET /healthz", Handler())
	return mux
}

// MaybeRun выполняет одиночный healthcheck, если передан флаг -healthcheck.
func MaybeRun(args []string, addrEnv, path string) (bool, error) {
	if len(args) != 1 || args[0] != "-healthcheck" {
		return false, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()

	return true, Check(ctx, os.Getenv(addrEnv), path)
}

// Check запрашивает health endpoint по адресу из конфигурации.
func Check(ctx context.Context, addr, path string) error {
	target, err := targetURL(addr, path)
	if err != nil {
		return err
	}

	// Адрес локальный и приходит из конфигурации процесса, не из запроса.
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil) //nolint:gosec // локальный healthcheck
	if err != nil {
		return fmt.Errorf("build healthcheck request: %w", err)
	}

	client := &http.Client{Timeout: defaultTimeout}
	response, err := client.Do(request) //nolint:gosec // локальный healthcheck
	if err != nil {
		return fmt.Errorf("healthcheck request: %w", err)
	}
	defer func() {
		_ = response.Body.Close()
	}()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxBodyBytes))

	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck status %d", response.StatusCode)
	}

	return nil
}

// targetURL нормализует адрес прослушивания в URL для локального запроса.
func targetURL(addr, path string) (string, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", fmt.Errorf("healthcheck address is empty")
	}
	if !strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("healthcheck path %q must start with /", path)
	}

	switch {
	case strings.HasPrefix(addr, ":"):
		addr = "127.0.0.1" + addr
	case strings.HasPrefix(addr, "0.0.0.0:"):
		addr = "127.0.0.1:" + strings.TrimPrefix(addr, "0.0.0.0:")
	case strings.HasPrefix(addr, "[::]:"):
		addr = "127.0.0.1:" + strings.TrimPrefix(addr, "[::]:")
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return "", fmt.Errorf("healthcheck address %q: %w", addr, err)
	}

	return "http://" + addr + path, nil
}
