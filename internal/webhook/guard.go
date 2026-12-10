// Package webhook защищает исходящие webhook-запросы от SSRF: проверяет URL,
// блокирует private, loopback и link-local адреса, а также резолвит хост
// заново на каждом dial.
package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrBlockedAddress - адрес webhook заблокирован SSRF-защитой.
	ErrBlockedAddress = errors.New("webhook address blocked")
	// ErrInvalidURL - некорректный URL webhook.
	ErrInvalidURL = errors.New("invalid webhook url")
)

// Resolver разрешает имя хоста в набор IP-адресов.
type Resolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// blockedIPv4 и blockedIPv6 разбираются один раз при инициализации пакета.
var (
	blockedIPv4 = mustCIDRs(
		"0.0.0.0/8",
		"10.0.0.0/8",
		"100.64.0.0/10",
		"127.0.0.0/8",
		"169.254.0.0/16",
		"172.16.0.0/12",
		"192.0.0.0/24",
		"192.0.2.0/24",
		"192.168.0.0/16",
		"198.18.0.0/15",
		"198.51.100.0/24",
		"203.0.113.0/24",
		"224.0.0.0/4",
		"240.0.0.0/4",
	)
	blockedIPv6 = mustCIDRs(
		"::/128",
		"::1/128",
		"::ffff:0:0/96",
		"64:ff9b::/96",
		"100::/64",
		"2001:db8::/32",
		"fc00::/7",
		"fe80::/10",
		"ff00::/8",
	)
)

// IsBlocked проверяет IP по списку запрещённых диапазонов.
// nil и пустой IP считаются заблокированными.
func IsBlocked(ip net.IP) bool {
	if len(ip) == 0 {
		return true
	}

	if v4 := ip.To4(); v4 != nil {
		return containsIP(blockedIPv4, v4)
	}
	return containsIP(blockedIPv6, ip)
}

// ValidateURL проверяет URL без DNS-запросов и запрещает private-адреса.
func ValidateURL(rawURL string) error {
	return validateURL(rawURL, false)
}

// Guard проверяет URL и адреса на каждом dial, защищая от SSRF и DNS rebinding.
type Guard struct {
	allowPrivate bool
	resolver     Resolver
	logger       *slog.Logger
	dialer       contextDialer
}

// contextDialer позволяет подменить dialer в тестах пакета.
type contextDialer interface {
	DialContext(ctx context.Context, network, address string) (net.Conn, error)
}

// NewGuard создаёт SSRF-guard. Nil resolver заменяется на net.DefaultResolver,
// nil logger - на discard-логгер. При allowPrivate пишется одно предупреждение.
func NewGuard(allowPrivate bool, resolver Resolver, logger *slog.Logger) *Guard {
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if allowPrivate {
		logger.Warn("webhook guard: private addresses are allowed")
	}

	return &Guard{
		allowPrivate: allowPrivate,
		resolver:     resolver,
		logger:       logger,
		dialer:       &net.Dialer{},
	}
}

// ValidateURL проверяет URL с учётом настройки allowPrivate.
func (g *Guard) ValidateURL(rawURL string) error {
	return validateURL(rawURL, g.allowPrivate)
}

// IsBlocked проверяет IP с учётом настройки allowPrivate.
func (g *Guard) IsBlocked(ip net.IP) bool {
	if g.allowPrivate {
		return false
	}
	return IsBlocked(ip)
}

// DialContext резолвит хост на каждом вызове и соединяется только с
// разрешёнными IP-адресами. Готовое имя хоста в dialer не передаётся.
func (g *Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("webhook guard: split address %q: %w", address, err)
	}

	if ip := parseIPLiteral(host); ip != nil {
		if g.IsBlocked(ip) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedAddress, host)
		}
		return g.dialer.DialContext(ctx, network, address)
	}

	addresses, err := g.resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("webhook guard: resolve %q: %w", host, err)
	}

	var lastErr error
	allowed := 0
	for _, resolved := range addresses {
		if len(resolved.IP) == 0 || g.IsBlocked(resolved.IP) {
			continue
		}
		allowed++

		conn, dialErr := g.dialer.DialContext(ctx, network, net.JoinHostPort(resolved.IP.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}

	if allowed == 0 {
		return nil, fmt.Errorf("%w: %s", ErrBlockedAddress, host)
	}
	return nil, lastErr
}

// Transport возвращает новый транспорт без прокси и с safe dialer.
func (g *Guard) Transport() *http.Transport {
	return &http.Transport{
		Proxy:               nil,
		DialContext:         g.DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        100,
	}
}

func validateURL(rawURL string, allowPrivate bool) error {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return fmt.Errorf("%w: url is empty", ErrInvalidURL)
	}

	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: parse: %v", ErrInvalidURL, err)
	}

	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
	default:
		return fmt.Errorf("%w: unsupported scheme %q", ErrInvalidURL, parsed.Scheme)
	}

	if parsed.User != nil {
		return fmt.Errorf("%w: userinfo is not allowed", ErrInvalidURL)
	}

	host := parsed.Hostname()
	if host == "" {
		return fmt.Errorf("%w: host is empty", ErrInvalidURL)
	}

	if err := validatePort(parsed); err != nil {
		return err
	}

	if ip := parseIPLiteral(host); ip != nil && !allowPrivate && IsBlocked(ip) {
		return fmt.Errorf("%w: %s", ErrBlockedAddress, host)
	}
	return nil
}

// parseIPLiteral разбирает IP-литерал и отбрасывает IPv6 zone.
func parseIPLiteral(host string) net.IP {
	if index := strings.LastIndexByte(host, '%'); index >= 0 {
		host = host[:index]
	}
	return net.ParseIP(host)
}

func validatePort(parsed *url.URL) error {
	port := parsed.Port()
	if port == "" {
		if strings.HasSuffix(parsed.Host, ":") {
			return fmt.Errorf("%w: port is empty", ErrInvalidURL)
		}
		return nil
	}

	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return fmt.Errorf("%w: port %q is out of range", ErrInvalidURL, port)
	}
	return nil
}

func mustCIDRs(cidrs ...string) []*net.IPNet {
	networks := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, network, err := net.ParseCIDR(cidr)
		if err != nil {
			panic("webhook guard: invalid CIDR " + cidr)
		}
		networks = append(networks, network)
	}
	return networks
}

func containsIP(networks []*net.IPNet, ip net.IP) bool {
	for _, network := range networks {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}
