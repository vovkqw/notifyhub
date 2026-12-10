package broker

import (
	"slices"
	"testing"

	"github.com/rabbitmq/amqp091-go"
)

func TestAMQPCarrier(t *testing.T) {
	headers := amqp091.Table{
		HeaderTraceparent: "00-trace",
		"non-string":      int32(7),
	}
	carrier := AMQPCarrier(headers)

	if got := carrier.Get(HeaderTraceparent); got != "00-trace" {
		t.Fatalf("Get() = %q, want 00-trace", got)
	}
	if got := carrier.Get("non-string"); got != "" {
		t.Fatalf("Get(non-string) = %q, want empty", got)
	}
	if got := carrier.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q, want empty", got)
	}

	carrier.Set("new-key", "new-value")
	if got := headers["new-key"]; got != "new-value" {
		t.Fatalf("Set() stored %v, want new-value", got)
	}

	keys := carrier.Keys()
	if !slices.Contains(keys, HeaderTraceparent) || !slices.Contains(keys, "non-string") {
		t.Fatalf("Keys() = %v, want existing keys", keys)
	}
}
