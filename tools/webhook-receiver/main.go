// Command webhook-receiver запускает демо-приёмник вебхуков NotifyHub.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

const shutdownTimeout = 5 * time.Second

type config struct {
	port   string
	secret string
	status int
	delay  time.Duration
	dedup  bool
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	mux := http.NewServeMux()
	mux.Handle("/", newHandler([]byte(cfg.secret), cfg.status, cfg.delay, cfg.dedup, logger))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{
		Addr:              ":" + cfg.port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	logger.Info(
		"webhook receiver started",
		"port", cfg.port,
		"status", cfg.status,
		"delay", cfg.delay.String(),
		"dedup", cfg.dedup,
	)

	select {
	case err := <-errCh:
		return fmt.Errorf("serve http: %w", err)
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("shutdown http server: %w", err)
	}

	logger.Info("webhook receiver stopped")
	return nil
}

func loadConfig() (config, error) {
	cfg := config{
		port:   "8088",
		status: http.StatusOK,
		dedup:  true,
	}

	if port := os.Getenv("PORT"); port != "" {
		cfg.port = port
	}

	cfg.secret = os.Getenv("SECRET")
	if cfg.secret == "" {
		return config{}, errors.New("secret must not be empty")
	}

	if raw := os.Getenv("STATUS"); raw != "" {
		status, err := strconv.Atoi(raw)
		if err != nil {
			return config{}, fmt.Errorf("parse status: %w", err)
		}
		if status < 100 || status > 599 {
			return config{}, fmt.Errorf("status must be between 100 and 599, got %d", status)
		}
		cfg.status = status
	}

	if raw := os.Getenv("DELAY"); raw != "" {
		delay, err := time.ParseDuration(raw)
		if err != nil {
			return config{}, fmt.Errorf("parse delay: %w", err)
		}
		if delay < 0 {
			return config{}, fmt.Errorf("delay must be non-negative, got %s", delay)
		}
		cfg.delay = delay
	}

	if raw := os.Getenv("DEDUP"); raw != "" {
		dedup, err := strconv.ParseBool(raw)
		if err != nil {
			return config{}, fmt.Errorf("parse dedup: %w", err)
		}
		cfg.dedup = dedup
	}

	return cfg, nil
}
