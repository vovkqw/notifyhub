package broker

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/rabbitmq/amqp091-go"

	"github.com/vovkqw/notifyhub/internal/notification"
)

func testMessage() Message {
	return Message{
		Version:        MessageVersion,
		MessageID:      uuid.MustParse("3f2504e0-4f89-41d3-9a0c-0305e82c3301"),
		NotificationID: uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8"),
		Channel:        notification.ChannelEmail,
		Attempt:        3,
	}
}

func TestMessageJSON(t *testing.T) {
	message := testMessage()

	raw, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	want := `{"v":1,"message_id":"3f2504e0-4f89-41d3-9a0c-0305e82c3301","notification_id":"6ba7b810-9dad-11d1-80b4-00c04fd430c8","channel":"email","attempt":3}`
	if string(raw) != want {
		t.Errorf("JSON = %s, want %s", raw, want)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal() error = %v", err)
	}
	wantKeys := []string{"v", "message_id", "notification_id", "channel", "attempt"}
	if len(decoded) != len(wantKeys) {
		t.Errorf("JSON keys = %d, want %d", len(decoded), len(wantKeys))
	}
	for _, key := range wantKeys {
		if _, ok := decoded[key]; !ok {
			t.Errorf("JSON key %q is missing", key)
		}
	}
}

func TestMessageHeaders(t *testing.T) {
	message := testMessage()

	headers := message.Headers("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "smtp timeout")
	want := amqp091.Table{
		HeaderMessageID:      "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
		HeaderNotificationID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
		HeaderChannel:        "email",
		HeaderAttempt:        int32(3),
		HeaderTraceparent:    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		HeaderLastError:      "smtp timeout",
	}
	if !reflect.DeepEqual(headers, want) {
		t.Errorf("headers = %#v, want %#v", headers, want)
	}
}

func TestMessageHeadersOmitEmptyOptional(t *testing.T) {
	message := testMessage()

	headers := message.Headers("", "")
	want := amqp091.Table{
		HeaderMessageID:      "3f2504e0-4f89-41d3-9a0c-0305e82c3301",
		HeaderNotificationID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
		HeaderChannel:        "email",
		HeaderAttempt:        int32(3),
	}
	if !reflect.DeepEqual(headers, want) {
		t.Errorf("headers = %#v, want %#v", headers, want)
	}

	if _, ok := headers[HeaderTraceparent]; ok {
		t.Errorf("header %q must be omitted", HeaderTraceparent)
	}
	if _, ok := headers[HeaderLastError]; ok {
		t.Errorf("header %q must be omitted", HeaderLastError)
	}
}
