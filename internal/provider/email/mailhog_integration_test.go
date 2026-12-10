//go:build integration

package email_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/quotedprintable"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/vovkqw/notifyhub/internal/provider/email"
)

const (
	mailHogDefaultAPIURL = "http://localhost:8025"
	mailHogPollInterval  = 100 * time.Millisecond
	mailHogPollTimeout   = 5 * time.Second
	mailHogMessageLimit  = 50
)

var mailHogHTTPClient = &http.Client{Timeout: 2 * time.Second}

// mailHogMessages - ответ MailHog API /api/v2/messages.
// Реальные поля ответа: total, count, start, items.
type mailHogMessages struct {
	Total int           `json:"total"`
	Count int           `json:"count"`
	Start int           `json:"start"`
	Items []mailHogItem `json:"items"`
}

// mailHogItem - элемент items. Нас интересуют To (массив адресов)
// и Content.Headers/Content.Body.
type mailHogItem struct {
	ID      string           `json:"ID"`
	From    mailHogAddress   `json:"From"`
	To      []mailHogAddress `json:"To"`
	Content mailHogContent   `json:"Content"`
	Created time.Time        `json:"Created"`
}

type mailHogAddress struct {
	Mailbox string `json:"Mailbox"`
	Domain  string `json:"Domain"`
}

type mailHogContent struct {
	Headers map[string][]string `json:"Headers"`
	Body    string              `json:"Body"`
	Size    int64               `json:"Size"`
}

func TestMailHogSendAndVerify(t *testing.T) {
	addr := strings.TrimSpace(os.Getenv("SMTP_ADDR"))
	if addr == "" {
		t.Skip("SMTP_ADDR is not set; skipping MailHog integration test")
	}

	from := strings.TrimSpace(os.Getenv("SMTP_FROM"))
	if from == "" {
		from = "notifyhub@example.test"
	}

	apiURL := strings.TrimSpace(os.Getenv("MAILHOG_API_URL"))
	if apiURL == "" {
		apiURL = mailHogDefaultAPIURL
	}

	probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, probeErr := fetchMailHogMessages(probeCtx, apiURL, 1)
	probeCancel()
	if probeErr != nil {
		t.Skipf("MailHog API %s is unreachable: %v", apiURL, probeErr)
	}

	notificationID := uuid.New()
	messageID := email.NewMessageID(notificationID)
	recipient := "stage14-" + notificationID.String() + "@example.test"
	subject := "stage14-" + notificationID.String() + " subject"
	bodyMarker := "stage14-" + notificationID.String() + "-body-marker"

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	sender, err := email.NewSender(email.Config{
		Addr:    addr,
		From:    from,
		TLS:     "none",
		Timeout: 5 * time.Second,
		Logger:  logger,
	})
	if err != nil {
		t.Fatalf("NewSender() error = %v", err)
	}

	message := email.EmailMessage{
		To:        recipient,
		Subject:   subject,
		TextBody:  bodyMarker + "\nsecond line of the stage 14 body",
		MessageID: messageID,
	}

	sendCtx, sendCancel := context.WithTimeout(context.Background(), 10*time.Second)
	result, err := sender.Send(sendCtx, message)
	sendCancel()
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if result.ProviderStatus != 250 {
		t.Fatalf("ProviderStatus = %d, want 250", result.ProviderStatus)
	}

	assertSafeMailHogLogs(t, logs.String(), messageID, subject, bodyMarker)

	pollCtx, pollCancel := context.WithTimeout(context.Background(), mailHogPollTimeout)
	items := waitForMailHog(pollCtx, t, apiURL, func(items []mailHogItem) bool {
		return countMessagesWithID(items, messageID) >= 1
	})
	pollCancel()

	delivered, ok := findMessageWithID(items, messageID)
	if !ok {
		t.Fatalf("MailHog returned no message with Message-ID %q", messageID)
	}

	if got := messageSubject(t, delivered); got != subject {
		t.Fatalf("MailHog Subject = %q, want %q", got, subject)
	}
	if body := delivered.Content.Body; !bodyHasMarker(body, bodyMarker) {
		t.Fatalf("MailHog body does not contain %q:\n%s", bodyMarker, body)
	}
	if recipients := messageRecipients(delivered); !containsFold(recipients, recipient) {
		t.Fatalf("MailHog To = %v, want recipient %q", recipients, recipient)
	}

	secondRecipient := "stage14-" + notificationID.String() + "-second@example.test"
	secondSubject := "stage14-" + notificationID.String() + " second subject"
	secondMessage := email.EmailMessage{
		To:        secondRecipient,
		Subject:   secondSubject,
		TextBody:  bodyMarker + "-second",
		MessageID: messageID,
	}

	sendCtx, sendCancel = context.WithTimeout(context.Background(), 10*time.Second)
	secondResult, err := sender.Send(sendCtx, secondMessage)
	sendCancel()
	if err != nil {
		t.Fatalf("second Send() with the same Message-ID error = %v", err)
	}
	if secondResult.ProviderStatus != 250 {
		t.Fatalf("second ProviderStatus = %d, want 250", secondResult.ProviderStatus)
	}

	pollCtx, pollCancel = context.WithTimeout(context.Background(), mailHogPollTimeout)
	items = waitForMailHog(pollCtx, t, apiURL, func(items []mailHogItem) bool {
		return countMessagesWithID(items, messageID) >= 2
	})
	pollCancel()

	if got := countMessagesWithID(items, messageID); got != 2 {
		t.Fatalf("MailHog messages with Message-ID %q = %d, want 2", messageID, got)
	}
	for _, item := range items {
		if !itemHasMessageID(item, messageID) {
			continue
		}
		if got := messageSubject(t, item); got != subject && got != secondSubject {
			t.Fatalf("MailHog repeated Message-ID item Subject = %q, want %q or %q", got, subject, secondSubject)
		}
	}
}

// TestMailHogHeaderHelpers проверяет стабильность разбора заголовков MailHog
// без обращения к внешнему сервису.
func TestMailHogHeaderHelpers(t *testing.T) {
	headers := map[string][]string{
		"Message-Id": {"<one@notifyhub.local>"},
		"message-id": {"<two@notifyhub.local>"},
		"Subject":    {"=?utf-8?q?stage14_subject?="},
	}

	values := headerValues(headers, "MESSAGE-ID")
	slices.Sort(values)
	wantValues := []string{"<one@notifyhub.local>", "<two@notifyhub.local>"}
	if !slices.Equal(values, wantValues) {
		t.Fatalf("headerValues() = %v, want %v", values, wantValues)
	}

	decoded, err := new(mime.WordDecoder).DecodeHeader(headerValues(headers, "Subject")[0])
	if err != nil {
		t.Fatalf("DecodeHeader() error = %v", err)
	}
	if decoded != "stage14 subject" {
		t.Fatalf("DecodeHeader() = %q, want %q", decoded, "stage14 subject")
	}

	const encoded = "stage14=2Dmarker"
	if !bodyHasMarker(encoded, "stage14-marker") {
		t.Fatalf("bodyHasMarker() did not decode quoted-printable body %q", encoded)
	}
}

func fetchMailHogMessages(ctx context.Context, apiURL string, limit int) (mailHogMessages, error) {
	var payload mailHogMessages

	endpoint := strings.TrimRight(apiURL, "/") + "/api/v2/messages"
	query := url.Values{}
	query.Set("limit", strconv.Itoa(limit))

	// #nosec G704 -- MailHog URL comes from the test configuration, not user input.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return payload, fmt.Errorf("build MailHog request: %w", err)
	}

	// #nosec G704 -- MailHog URL comes from the test configuration, not user input.
	resp, err := mailHogHTTPClient.Do(req)
	if err != nil {
		return payload, fmt.Errorf("GET %s: %w", endpoint, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return payload, fmt.Errorf(
			"GET %s: status %s: %s",
			endpoint,
			resp.Status,
			strings.TrimSpace(string(body)),
		)
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return payload, fmt.Errorf("decode MailHog response: %w", err)
	}
	return payload, nil
}

func waitForMailHog(
	ctx context.Context,
	t *testing.T,
	apiURL string,
	match func([]mailHogItem) bool,
) []mailHogItem {
	t.Helper()

	ticker := time.NewTicker(mailHogPollInterval)
	defer ticker.Stop()

	var lastErr error
	for {
		payload, err := fetchMailHogMessages(ctx, apiURL, mailHogMessageLimit)
		if err != nil {
			lastErr = err
		} else if match(payload.Items) {
			return payload.Items
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				t.Fatalf("wait for MailHog message: %v (last API error: %v)", ctx.Err(), lastErr)
			}
			t.Fatalf("wait for MailHog message: %v (condition not met)", ctx.Err())
		case <-ticker.C:
		}
	}
}

func assertSafeMailHogLogs(
	t *testing.T,
	logText string,
	messageID string,
	subject string,
	bodyMarker string,
) {
	t.Helper()

	if strings.TrimSpace(logText) == "" {
		t.Fatal("logs are empty, want a send event")
	}
	for _, key := range []string{`"message_id"`, `"provider_status"`} {
		if !strings.Contains(logText, key) {
			t.Fatalf("logs do not contain %s:\n%s", key, logText)
		}
	}

	line := strings.TrimSpace(logText)
	if idx := strings.LastIndexByte(line, '\n'); idx >= 0 {
		line = line[idx+1:]
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decode log record: %v\n%s", err, logText)
	}
	if got := record["message_id"]; got != messageID {
		t.Fatalf("log message_id = %v, want %s", got, messageID)
	}
	if got := record["provider_status"]; got != float64(250) {
		t.Fatalf("log provider_status = %v, want 250", got)
	}
	if strings.Contains(logText, subject) {
		t.Fatalf("logs contain subject %q:\n%s", subject, logText)
	}
	if strings.Contains(logText, bodyMarker) {
		t.Fatalf("logs contain body marker %q:\n%s", bodyMarker, logText)
	}
}

func headerValues(headers map[string][]string, name string) []string {
	var values []string
	for key, headerValues := range headers {
		if strings.EqualFold(key, name) {
			values = append(values, headerValues...)
		}
	}
	return values
}

func itemHasMessageID(item mailHogItem, messageID string) bool {
	for _, value := range headerValues(item.Content.Headers, "Message-ID") {
		if strings.TrimSpace(value) == strings.TrimSpace(messageID) {
			return true
		}
	}
	return false
}

func countMessagesWithID(items []mailHogItem, messageID string) int {
	count := 0
	for _, item := range items {
		if itemHasMessageID(item, messageID) {
			count++
		}
	}
	return count
}

func findMessageWithID(items []mailHogItem, messageID string) (mailHogItem, bool) {
	for _, item := range items {
		if itemHasMessageID(item, messageID) {
			return item, true
		}
	}
	return mailHogItem{}, false
}

func messageSubject(t *testing.T, item mailHogItem) string {
	t.Helper()

	values := headerValues(item.Content.Headers, "Subject")
	if len(values) == 0 {
		t.Fatal("MailHog item has no Subject header")
	}
	decoded, err := new(mime.WordDecoder).DecodeHeader(values[0])
	if err != nil {
		t.Fatalf("decode Subject %q: %v", values[0], err)
	}
	return strings.TrimSpace(decoded)
}

func messageRecipients(item mailHogItem) []string {
	recipients := make([]string, 0, len(item.To))
	for _, address := range item.To {
		recipients = append(recipients, address.Mailbox+"@"+address.Domain)
	}
	return recipients
}

func containsFold(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(value, want) {
			return true
		}
	}
	return false
}

func bodyHasMarker(body string, marker string) bool {
	if strings.Contains(body, marker) {
		return true
	}
	decoded, err := io.ReadAll(quotedprintable.NewReader(strings.NewReader(body)))
	if err != nil {
		return false
	}
	return strings.Contains(string(decoded), marker)
}
