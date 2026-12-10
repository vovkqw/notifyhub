package broker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vovkqw/notifyhub/internal/notification"
)

func TestNewManagerValidation(t *testing.T) {
	delays := []time.Duration{time.Second}

	tests := []struct {
		name string
		cfg  ManagerConfig
	}{
		{
			name: "empty url",
			cfg:  ManagerConfig{RetryDelays: delays},
		},
		{
			name: "blank url",
			cfg:  ManagerConfig{URL: "   ", RetryDelays: delays},
		},
		{
			name: "no retry delays",
			cfg:  ManagerConfig{URL: "amqp://localhost:5672/"},
		},
		{
			name: "zero retry delay",
			cfg: ManagerConfig{
				URL:         "amqp://localhost:5672/",
				RetryDelays: []time.Duration{0},
			},
		},
		{
			name: "unordered retry delays",
			cfg: ManagerConfig{
				URL:         "amqp://localhost:5672/",
				RetryDelays: []time.Duration{2 * time.Second, time.Second},
			},
		},
		{
			name: "negative min backoff",
			cfg: ManagerConfig{
				URL:         "amqp://localhost:5672/",
				RetryDelays: delays,
				MinBackoff:  -time.Second,
			},
		},
		{
			name: "negative max backoff",
			cfg: ManagerConfig{
				URL:         "amqp://localhost:5672/",
				RetryDelays: delays,
				MaxBackoff:  -time.Second,
			},
		},
		{
			name: "max backoff less than min backoff",
			cfg: ManagerConfig{
				URL:         "amqp://localhost:5672/",
				RetryDelays: delays,
				MinBackoff:  2 * time.Second,
				MaxBackoff:  time.Second,
			},
		},
		{
			name: "negative handler stop timeout",
			cfg: ManagerConfig{
				URL:                "amqp://localhost:5672/",
				RetryDelays:        delays,
				HandlerStopTimeout: -time.Second,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			manager, err := NewManager(test.cfg)
			if err == nil {
				t.Fatalf("NewManager() = %v, want error", manager)
			}
			if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("NewManager() error = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

func TestNewManagerDefaultsAndTopology(t *testing.T) {
	delays := []time.Duration{time.Second}
	manager, err := NewManager(ManagerConfig{
		URL:         "amqp://localhost:5672/",
		RetryDelays: delays,
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	if manager.minBackoff != defaultReconnectMinBackoff {
		t.Errorf("minBackoff = %s, want %s", manager.minBackoff, defaultReconnectMinBackoff)
	}
	if manager.maxBackoff != defaultReconnectMaxBackoff {
		t.Errorf("maxBackoff = %s, want %s", manager.maxBackoff, defaultReconnectMaxBackoff)
	}
	if manager.handlerStopTimeout != defaultReconnectHandlerStopTimeout {
		t.Errorf(
			"handlerStopTimeout = %s, want %s",
			manager.handlerStopTimeout,
			defaultReconnectHandlerStopTimeout,
		)
	}
	if manager.logger == nil {
		t.Error("logger is nil")
	}
	if manager.jitter == nil {
		t.Error("jitter is nil")
	}
	if manager.dial == nil {
		t.Error("dial is nil")
	}

	retryQueue := RetryQueue(notification.ChannelEmail, time.Second)
	if !topologyHasQueue(manager.topology, retryQueue) {
		t.Errorf("topology does not contain retry queue %q", retryQueue)
	}

	delays[0] = 2 * time.Second
	if !topologyHasQueue(manager.topology, retryQueue) {
		t.Errorf("topology lost queue %q after source delays changed", retryQueue)
	}
	if topologyHasQueue(manager.topology, RetryQueue(notification.ChannelEmail, 2*time.Second)) {
		t.Error("topology depends on the source delays slice")
	}
}

func TestManagerBackoffSequence(t *testing.T) {
	manager, err := NewManager(ManagerConfig{
		URL:         "amqp://localhost:5672/",
		RetryDelays: []time.Duration{time.Second},
		MinBackoff:  time.Second,
		MaxBackoff:  30 * time.Second,
		Jitter: func(delay time.Duration) time.Duration {
			return delay
		},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	want := []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, expected := range want {
		attempt := i + 1
		if got := manager.backoff(attempt); got != expected {
			t.Errorf("backoff(%d) = %s, want %s", attempt, got, expected)
		}
	}
}

func TestManagerBackoffUsesCustomJitter(t *testing.T) {
	var calls atomic.Int32
	manager, err := NewManager(ManagerConfig{
		URL:         "amqp://localhost:5672/",
		RetryDelays: []time.Duration{time.Second},
		MinBackoff:  time.Second,
		MaxBackoff:  30 * time.Second,
		Jitter: func(delay time.Duration) time.Duration {
			calls.Add(1)
			return delay / 2
		},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	if got := manager.backoff(3); got != 2*time.Second {
		t.Errorf("backoff(3) = %s, want %s", got, 2*time.Second)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("jitter calls = %d, want 1", got)
	}
}

func TestDefaultReconnectJitterRange(t *testing.T) {
	for _, delay := range []time.Duration{time.Nanosecond, time.Second, 30 * time.Second} {
		for i := 0; i < 100; i++ {
			got := defaultReconnectJitter(delay)
			if got < delay/2 || got > delay {
				t.Fatalf("defaultReconnectJitter(%s) = %s, want [%s, %s]", delay, got, delay/2, delay)
			}
		}
	}
}

func TestManagerRunRejectsNilHandler(t *testing.T) {
	manager, err := NewManager(ManagerConfig{
		URL:         "amqp://localhost:5672/",
		RetryDelays: []time.Duration{time.Second},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	err = manager.Run(context.Background(), nil)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Run() error = %v, want ErrInvalidArgument", err)
	}
}

func TestManagerRunReturnsNilOnCanceledContext(t *testing.T) {
	manager, err := NewManager(ManagerConfig{
		URL:         "amqp://localhost:5672/",
		RetryDelays: []time.Duration{time.Second},
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	var dials atomic.Int32
	manager.dial = func(string) (*Connection, error) {
		dials.Add(1)
		return nil, errors.New("unexpected dial")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = manager.Run(ctx, func(context.Context, *Connection) error {
		return nil
	})
	if err != nil {
		t.Errorf("Run() error = %v, want nil", err)
	}
	if got := dials.Load(); got != 0 {
		t.Errorf("dial calls = %d, want 0", got)
	}
}

func topologyHasQueue(topology Topology, name string) bool {
	for _, queue := range topology.Queues {
		if queue.Name == name {
			return true
		}
	}

	return false
}
