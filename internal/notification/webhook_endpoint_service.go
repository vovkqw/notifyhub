package notification

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/vovkqw/notifyhub/internal/secretbox"
	webhookguard "github.com/vovkqw/notifyhub/internal/webhook"
)

const (
	// webhookEndpointLimit задаёт максимальное число webhook endpoint'ов.
	webhookEndpointLimit = 100
	// webhookEndpointSecretSize задаёт длину секрета подписи в байтах.
	webhookEndpointSecretSize = 32
	// minWebhookEndpointURLLength задаёт минимальную длину URL в символах.
	minWebhookEndpointURLLength = 8
	// maxWebhookEndpointURLLength задаёт максимальную длину URL в символах.
	maxWebhookEndpointURLLength = 2048
)

// WebhookEndpointRepository хранит webhook endpoint'ы и их зашифрованные секреты.
type WebhookEndpointRepository interface {
	Create(ctx context.Context, endpoint WebhookEndpoint, nonce, ciphertext []byte, limit int) (WebhookEndpoint, error)
	List(ctx context.Context) ([]WebhookEndpoint, error)
	Disable(ctx context.Context, id uuid.UUID) (WebhookEndpoint, error)
}

// CreateWebhookEndpointResult содержит endpoint и открытый секрет.
// Секрет возвращается только один раз, при создании.
type CreateWebhookEndpointResult struct {
	Endpoint WebhookEndpoint
	Secret   string
}

// WebhookEndpointService управляет webhook endpoint'ами и их секретами.
type WebhookEndpointService struct {
	repo   WebhookEndpointRepository
	key    []byte
	random io.Reader
	guard  *webhookguard.Guard
}

// WebhookEndpointOption настраивает WebhookEndpointService.
type WebhookEndpointOption func(*WebhookEndpointService)

// WithWebhookGuard задаёт guard для проверки адресов webhook endpoint'ов.
func WithWebhookGuard(guard *webhookguard.Guard) WebhookEndpointOption {
	return func(service *WebhookEndpointService) {
		if guard != nil {
			service.guard = guard
		}
	}
}

// NewWebhookEndpointService собирает сервис поверх репозитория и ключа шифрования.
func NewWebhookEndpointService(
	repo WebhookEndpointRepository,
	key []byte,
	options ...WebhookEndpointOption,
) (*WebhookEndpointService, error) {
	if repo == nil {
		return nil, errors.New("notification: webhook endpoint repository is nil")
	}
	if len(key) != secretbox.KeySize {
		return nil, fmt.Errorf(
			"notification: webhook endpoint key length %d, want %d",
			len(key), secretbox.KeySize,
		)
	}

	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)

	service := &WebhookEndpointService{
		repo:   repo,
		key:    keyCopy,
		random: rand.Reader,
		guard:  webhookguard.NewGuard(false, nil, slog.New(slog.DiscardHandler)),
	}
	for _, option := range options {
		if option != nil {
			option(service)
		}
	}

	return service, nil
}

// Create проверяет URL, генерирует секрет подписи и сохраняет endpoint.
// Открытый секрет возвращается только в результате этого вызова.
func (s *WebhookEndpointService) Create(ctx context.Context, rawURL string) (CreateWebhookEndpointResult, error) {
	normalizedURL, err := normalizeWebhookEndpointURL(rawURL)
	if err != nil {
		return CreateWebhookEndpointResult{}, err
	}
	if err := s.guard.ValidateURL(normalizedURL); err != nil {
		return CreateWebhookEndpointResult{}, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}

	secretBytes := make([]byte, webhookEndpointSecretSize)
	if _, err := io.ReadFull(s.random, secretBytes); err != nil {
		return CreateWebhookEndpointResult{}, fmt.Errorf("generate webhook endpoint secret: %w", err)
	}

	secret := base64.RawURLEncoding.EncodeToString(secretBytes)
	id := uuid.New()

	nonce, ciphertext, err := secretbox.Seal(s.key, secretBytes, id[:])
	if err != nil {
		return CreateWebhookEndpointResult{}, fmt.Errorf("seal webhook endpoint secret: %w", err)
	}

	endpoint := WebhookEndpoint{
		ID:      id,
		URL:     normalizedURL,
		Enabled: true,
	}

	created, err := s.repo.Create(ctx, endpoint, nonce, ciphertext, webhookEndpointLimit)
	if err != nil {
		return CreateWebhookEndpointResult{}, fmt.Errorf("create webhook endpoint: %w", err)
	}

	return CreateWebhookEndpointResult{
		Endpoint: created,
		Secret:   secret,
	}, nil
}

// List возвращает все webhook endpoint'ы.
func (s *WebhookEndpointService) List(ctx context.Context) ([]WebhookEndpoint, error) {
	endpoints, err := s.repo.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", err)
	}

	return endpoints, nil
}

// Disable выключает webhook endpoint по ID.
func (s *WebhookEndpointService) Disable(ctx context.Context, id uuid.UUID) (WebhookEndpoint, error) {
	endpoint, err := s.repo.Disable(ctx, id)
	if err != nil {
		return WebhookEndpoint{}, fmt.Errorf("disable webhook endpoint %s: %w", id, err)
	}

	return endpoint, nil
}

// normalizeWebhookEndpointURL проверяет и приводит URL к канонической форме.
// Схема и хост переводятся в нижний регистр, fragment удаляется,
// путь, query и порт сохраняются.
func normalizeWebhookEndpointURL(rawURL string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)

	length := utf8.RuneCountInString(trimmed)
	if length < minWebhookEndpointURLLength || length > maxWebhookEndpointURLLength {
		return "", fmt.Errorf(
			"%w: url length must be between %d and %d characters",
			ErrInvalidArgument, minWebhookEndpointURLLength, maxWebhookEndpointURLLength,
		)
	}

	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: parse url: %v", ErrInvalidArgument, err)
	}

	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("%w: url scheme must be http or https", ErrInvalidArgument)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("%w: url must not contain userinfo", ErrInvalidArgument)
	}
	if parsed.Hostname() == "" {
		return "", fmt.Errorf("%w: url host must not be empty", ErrInvalidArgument)
	}
	if !isASCII(parsed.Hostname()) {
		return "", fmt.Errorf("%w: url host must be ASCII", ErrInvalidArgument)
	}

	parsed.Scheme = scheme
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Fragment = ""
	parsed.RawFragment = ""

	return parsed.String(), nil
}

// isASCII сообщает, содержит ли строка только ASCII-символы.
func isASCII(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] > 0x7f {
			return false
		}
	}

	return true
}
