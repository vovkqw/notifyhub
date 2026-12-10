package webhook

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestIsBlocked(t *testing.T) {
	tests := []struct {
		address string
		want    bool
	}{
		// Границы заблокированных IPv4-диапазонов.
		{address: "0.0.0.0", want: true},
		{address: "0.255.255.255", want: true},
		{address: "10.0.0.0", want: true},
		{address: "10.255.255.255", want: true},
		{address: "100.64.0.0", want: true},
		{address: "100.127.255.255", want: true},
		{address: "127.0.0.0", want: true},
		{address: "127.0.0.1", want: true},
		{address: "127.255.255.255", want: true},
		{address: "169.254.0.0", want: true},
		{address: "169.254.169.254", want: true},
		{address: "169.254.255.255", want: true},
		{address: "172.16.0.0", want: true},
		{address: "172.31.255.255", want: true},
		{address: "192.0.0.0", want: true},
		{address: "192.0.0.255", want: true},
		{address: "192.0.2.0", want: true},
		{address: "192.0.2.255", want: true},
		{address: "192.168.0.0", want: true},
		{address: "192.168.1.1", want: true},
		{address: "192.168.255.255", want: true},
		{address: "198.18.0.0", want: true},
		{address: "198.19.255.255", want: true},
		{address: "198.51.100.0", want: true},
		{address: "198.51.100.255", want: true},
		{address: "203.0.113.0", want: true},
		{address: "203.0.113.255", want: true},
		{address: "224.0.0.0", want: true},
		{address: "239.255.255.255", want: true},
		{address: "240.0.0.0", want: true},
		{address: "255.255.255.255", want: true},

		// Публичные IPv4 и границы рядом с запрещёнными сетями.
		{address: "8.8.8.8", want: false},
		{address: "1.1.1.1", want: false},
		{address: "203.0.114.1", want: false},
		{address: "100.63.255.255", want: false},
		{address: "100.128.0.0", want: false},
		{address: "172.15.255.255", want: false},
		{address: "172.32.0.0", want: false},
		{address: "192.0.1.1", want: false},
		{address: "198.17.255.255", want: false},
		{address: "198.20.0.0", want: false},
		{address: "223.255.255.255", want: false},

		// Заблокированные IPv6 и IPv4-mapped адреса.
		{address: "::", want: true},
		{address: "::1", want: true},
		{address: "::ffff:0:0", want: true},
		{address: "::ffff:127.0.0.1", want: true},
		{address: "::ffff:10.0.0.1", want: true},
		{address: "::ffff:192.168.1.1", want: true},
		{address: "64:ff9b::", want: true},
		{address: "64:ff9b::7f00:1", want: true},
		{address: "64:ff9b::ffff:ffff", want: true},
		{address: "100::", want: true},
		{address: "100::1", want: true},
		{address: "100::ffff:ffff:ffff:ffff", want: true},
		{address: "2001:db8::", want: true},
		{address: "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff", want: true},
		{address: "fc00::", want: true},
		{address: "fdff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", want: true},
		{address: "fe80::", want: true},
		{address: "fe80::1", want: true},
		{address: "febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff", want: true},
		{address: "ff00::", want: true},
		{address: "ff02::1", want: true},
		{address: "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", want: true},

		// Публичные IPv6 и границы рядом с запрещёнными сетями.
		{address: "2001:4860:4860::8888", want: false},
		{address: "2606:4700::1111", want: false},
		{address: "::ffff:8.8.8.8", want: false},
		{address: "64:ff9c::1", want: false},
		{address: "2001:db9::1", want: false},
		{address: "fec0::1", want: false},
		{address: "fe00::1", want: false},
		{address: "100:0:0:1::", want: false},
	}

	for _, tt := range tests {
		name := tt.address
		if name == "" {
			name = "nil"
		}
		t.Run(name, func(t *testing.T) {
			var ip net.IP
			if tt.address != "" {
				ip = net.ParseIP(tt.address)
				if ip == nil {
					t.Fatalf("не удалось разобрать тестовый адрес %q", tt.address)
				}
			}

			if got := IsBlocked(ip); got != tt.want {
				t.Fatalf("IsBlocked(%q) = %v, want %v", tt.address, got, tt.want)
			}
		})
	}

	if !IsBlocked(nil) {
		t.Fatal("IsBlocked(nil) = false, want true")
	}
	if !IsBlocked(net.IP{}) {
		t.Fatal("IsBlocked(empty) = false, want true")
	}
}

func TestGuardIsBlocked(t *testing.T) {
	strict := NewGuard(false, nil, nil)
	if !strict.IsBlocked(net.ParseIP("127.0.0.1")) {
		t.Fatal("strict guard does not block loopback")
	}
	if !strict.IsBlocked(nil) {
		t.Fatal("strict guard does not block nil")
	}

	permissive := NewGuard(true, nil, nil)
	if permissive.IsBlocked(net.ParseIP("127.0.0.1")) {
		t.Fatal("permissive guard blocks loopback")
	}
	if permissive.IsBlocked(nil) {
		t.Fatal("permissive guard blocks nil")
	}
}

func TestValidateURL(t *testing.T) {
	permissive := NewGuard(true, nil, nil)

	tests := []struct {
		name         string
		rawURL       string
		allowPrivate bool
		want         error
	}{
		{name: "http hostname", rawURL: "http://example.com/hook"},
		{name: "https port", rawURL: "https://example.com:8443/hook?x=1"},
		{name: "uppercase scheme", rawURL: "HTTP://Example.COM/hook"},
		{name: "trim spaces", rawURL: "  https://example.com/hook  "},
		{name: "public ipv4", rawURL: "http://8.8.8.8/hook"},
		{name: "public ipv4 port", rawURL: "http://203.0.114.1:8080/hook"},
		{name: "public ipv6", rawURL: "https://[2001:4860:4860::8888]:443/hook"},
		{name: "min port", rawURL: "https://example.test:1/hook"},
		{name: "max port", rawURL: "https://example.test:65535/hook"},

		{name: "empty", rawURL: "", want: ErrInvalidURL},
		{name: "spaces", rawURL: "   ", want: ErrInvalidURL},
		{name: "missing scheme", rawURL: "example.com/hook", want: ErrInvalidURL},
		{name: "file scheme", rawURL: "file:///etc/passwd", want: ErrInvalidURL},
		{name: "ftp scheme", rawURL: "ftp://example.com/file", want: ErrInvalidURL},
		{name: "empty host", rawURL: "http://", want: ErrInvalidURL},
		{name: "empty path host", rawURL: "http:///path", want: ErrInvalidURL},
		{name: "userinfo", rawURL: "http://user:pass@example.com/hook", want: ErrInvalidURL}, //nolint:gosec // тестовый URL с userinfo
		{name: "username only", rawURL: "http://user@example.com/hook", want: ErrInvalidURL},
		{name: "zero port", rawURL: "http://example.com:0/hook", want: ErrInvalidURL},
		{name: "large port", rawURL: "http://example.com:65536/hook", want: ErrInvalidURL},
		{name: "text port", rawURL: "http://example.com:abc/hook", want: ErrInvalidURL},
		{name: "empty port", rawURL: "http://example.com:/hook", want: ErrInvalidURL},
		{name: "broken ipv6", rawURL: "http://[::1", want: ErrInvalidURL},

		{name: "loopback", rawURL: "http://127.0.0.1/hook", want: ErrBlockedAddress},
		{name: "loopback port", rawURL: "http://127.1.2.3:8080/hook", want: ErrBlockedAddress},
		{name: "private ipv4", rawURL: "http://10.0.0.1/hook", want: ErrBlockedAddress},
		{name: "metadata", rawURL: "http://169.254.169.254/latest/meta-data", want: ErrBlockedAddress},
		{name: "private network", rawURL: "http://192.168.1.1/hook", want: ErrBlockedAddress},
		{name: "unspecified", rawURL: "http://0.0.0.0/hook", want: ErrBlockedAddress},
		{name: "ipv6 loopback", rawURL: "http://[::1]/hook", want: ErrBlockedAddress},
		{name: "ipv6 loopback port", rawURL: "http://[::1]:8080/hook", want: ErrBlockedAddress},
		{name: "mapped loopback", rawURL: "http://[::ffff:127.0.0.1]/hook", want: ErrBlockedAddress},
		{name: "link local", rawURL: "http://[fe80::1]/hook", want: ErrBlockedAddress},
		{name: "link local zone", rawURL: "http://[fe80::1%25eth0]/hook", want: ErrBlockedAddress},

		{name: "allowed loopback", rawURL: "http://127.0.0.1:8080/hook", allowPrivate: true},
		{name: "allowed private ipv4", rawURL: "http://10.0.0.1/hook", allowPrivate: true},
		{name: "allowed metadata", rawURL: "http://169.254.169.254/latest/meta-data", allowPrivate: true},
		{name: "allowed ipv6 loopback", rawURL: "http://[::1]:8080/hook", allowPrivate: true},
		{name: "allowed mapped loopback", rawURL: "http://[::ffff:127.0.0.1]/hook", allowPrivate: true},
		{name: "allowed link local", rawURL: "http://[fe80::1]/hook", allowPrivate: true},
		{name: "allowed link local zone", rawURL: "http://[fe80::1%25eth0]/hook", allowPrivate: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			if tt.allowPrivate {
				err = permissive.ValidateURL(tt.rawURL)
			} else {
				err = ValidateURL(tt.rawURL)
			}

			switch {
			case tt.want == nil && err != nil:
				t.Fatalf("ValidateURL(%q) = %v, want nil", tt.rawURL, err)
			case tt.want != nil && !errors.Is(err, tt.want):
				t.Fatalf("ValidateURL(%q) = %v, want %v", tt.rawURL, err, tt.want)
			}
		})
	}
}

func TestValidateURLDoesNotResolve(t *testing.T) {
	resolver := &fakeResolver{err: errors.New("resolver must not be called")}
	guard := NewGuard(false, resolver, nil)

	if err := guard.ValidateURL("http://example.test/hook"); err != nil {
		t.Fatalf("ValidateURL() = %v, want nil", err)
	}
	if got := resolver.callCount(); got != 0 {
		t.Fatalf("resolver calls = %d, want 0", got)
	}
	if err := ValidateURL("http://example.test/hook"); err != nil {
		t.Fatalf("package ValidateURL() = %v, want nil", err)
	}
}

func TestNewGuardWarning(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	guard := NewGuard(true, nil, logger)
	if guard == nil {
		t.Fatal("NewGuard() = nil")
	}
	if err := guard.ValidateURL("http://127.0.0.1/hook"); err != nil {
		t.Fatalf("ValidateURL() = %v, want nil", err)
	}

	output := buf.String()
	if got := strings.Count(output, "level=WARN"); got != 1 {
		t.Fatalf("warning count = %d, want 1; output: %s", got, output)
	}
	if got := strings.Count(output, "private addresses are allowed"); got != 1 {
		t.Fatalf("warning message count = %d, want 1; output: %s", got, output)
	}
}

func TestNewGuardNoWarning(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	guard := NewGuard(false, nil, logger)
	if guard == nil {
		t.Fatal("NewGuard() = nil")
	}
	if buf.Len() != 0 {
		t.Fatalf("unexpected log output: %s", buf.String())
	}
}

func TestNewGuardNilDefaults(t *testing.T) {
	guard := NewGuard(true, nil, nil)
	if guard.resolver == nil {
		t.Fatal("resolver is nil")
	}
	if guard.logger == nil {
		t.Fatal("logger is nil")
	}
	if guard.dialer == nil {
		t.Fatal("dialer is nil")
	}
}

func TestGuardDialContextHostname(t *testing.T) {
	tests := []struct {
		name      string
		address   string
		addresses []string
		want      string
	}{
		{
			name:      "ipv4",
			address:   "example.test:8443",
			addresses: []string{"93.184.216.34"},
			want:      "93.184.216.34:8443",
		},
		{
			name:      "ipv6",
			address:   "example.test:443",
			addresses: []string{"2606:4700::1111"},
			want:      "[2606:4700::1111]:443",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resolver := &fakeResolver{results: [][]net.IPAddr{testIPAddrs(tt.addresses...)}}
			dialer := &fakeDialer{}
			guard := NewGuard(false, resolver, nil)
			guard.dialer = dialer

			conn, err := guard.DialContext(context.Background(), "tcp", tt.address)
			if err != nil {
				t.Fatalf("DialContext() = %v", err)
			}
			if conn == nil {
				t.Fatal("DialContext() returned nil conn")
			}

			assertStrings(t, "dial addresses", dialer.calls(), []string{tt.want})
			assertStrings(t, "resolver hosts", resolver.hostCalls(), []string{"example.test"})
		})
	}
}

func TestGuardDialContextBlocksResolvedPrivate(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{
		testIPAddrs("127.0.0.1", "::1", "169.254.169.254"),
	}}
	dialer := &fakeDialer{}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "internal.test:443")
	if conn != nil {
		t.Fatal("DialContext() returned conn for blocked address")
	}
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("DialContext() = %v, want ErrBlockedAddress", err)
	}
	if got := len(dialer.calls()); got != 0 {
		t.Fatalf("dialer calls = %d, want 0", got)
	}
	if got := resolver.callCount(); got != 1 {
		t.Fatalf("resolver calls = %d, want 1", got)
	}
}

func TestGuardDialContextBlocksLocalhost(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{
		testIPAddrs("127.0.0.1", "::1"),
	}}
	dialer := &fakeDialer{}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "localhost:18088")
	if conn != nil {
		t.Fatal("DialContext() returned conn for localhost")
	}
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("DialContext() = %v, want ErrBlockedAddress", err)
	}
	if got := len(dialer.calls()); got != 0 {
		t.Fatalf("dialer calls = %d, want 0", got)
	}
}

func TestGuardDialContextFiltersMixedAddresses(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{
		testIPAddrs("127.0.0.1", "8.8.8.8", "10.0.0.1", "1.1.1.1"),
	}}
	firstErr := errors.New("first allowed address failed")
	dialer := &fakeDialer{errors: map[string]error{"8.8.8.8:443": firstErr}}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "example.test:443")
	if err != nil {
		t.Fatalf("DialContext() = %v", err)
	}
	if conn == nil {
		t.Fatal("DialContext() returned nil conn")
	}

	assertStrings(t, "dial addresses", dialer.calls(), []string{"8.8.8.8:443", "1.1.1.1:443"})
}

func TestGuardDialContextReturnsLastError(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{
		testIPAddrs("8.8.8.8", "1.1.1.1"),
	}}
	firstErr := errors.New("first failed")
	lastErr := errors.New("last failed")
	dialer := &fakeDialer{errors: map[string]error{
		"8.8.8.8:443": firstErr,
		"1.1.1.1:443": lastErr,
	}}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "example.test:443")
	if conn != nil {
		t.Fatal("DialContext() returned conn on failure")
	}
	if !errors.Is(err, lastErr) {
		t.Fatalf("DialContext() = %v, want last error %v", err, lastErr)
	}

	assertStrings(t, "dial addresses", dialer.calls(), []string{"8.8.8.8:443", "1.1.1.1:443"})
}

func TestGuardDialContextLiteralIP(t *testing.T) {
	t.Run("blocked", func(t *testing.T) {
		for _, address := range []string{"127.0.0.1:80", "[::1]:443", "[::ffff:127.0.0.1]:443", "[fe80::1%eth0]:80"} {
			t.Run(address, func(t *testing.T) {
				resolver := &fakeResolver{err: errors.New("resolver must not be called")}
				dialer := &fakeDialer{}
				guard := NewGuard(false, resolver, nil)
				guard.dialer = dialer

				conn, err := guard.DialContext(context.Background(), "tcp", address)
				if conn != nil {
					t.Fatal("DialContext() returned conn for blocked literal")
				}
				if !errors.Is(err, ErrBlockedAddress) {
					t.Fatalf("DialContext() = %v, want ErrBlockedAddress", err)
				}
				if got := resolver.callCount(); got != 0 {
					t.Fatalf("resolver calls = %d, want 0", got)
				}
				if got := len(dialer.calls()); got != 0 {
					t.Fatalf("dialer calls = %d, want 0", got)
				}
			})
		}
	})

	t.Run("allowed", func(t *testing.T) {
		tests := []struct {
			address string
			want    string
		}{
			{address: "8.8.8.8:80", want: "8.8.8.8:80"},
			{address: "[2001:4860:4860::8888]:443", want: "[2001:4860:4860::8888]:443"},
		}

		for _, tt := range tests {
			t.Run(tt.address, func(t *testing.T) {
				resolver := &fakeResolver{err: errors.New("resolver must not be called")}
				dialer := &fakeDialer{}
				guard := NewGuard(false, resolver, nil)
				guard.dialer = dialer

				conn, err := guard.DialContext(context.Background(), "tcp", tt.address)
				if err != nil {
					t.Fatalf("DialContext() = %v", err)
				}
				if conn == nil {
					t.Fatal("DialContext() returned nil conn")
				}
				if got := resolver.callCount(); got != 0 {
					t.Fatalf("resolver calls = %d, want 0", got)
				}
				assertStrings(t, "dial addresses", dialer.calls(), []string{tt.want})
			})
		}
	})
}

func TestGuardDialContextAllowPrivate(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{testIPAddrs("127.0.0.1")}}
	dialer := &fakeDialer{}
	guard := NewGuard(true, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "internal.test:8080")
	if err != nil {
		t.Fatalf("DialContext() = %v", err)
	}
	if conn == nil {
		t.Fatal("DialContext() returned nil conn")
	}

	conn, err = guard.DialContext(context.Background(), "tcp", "127.0.0.1:8080")
	if err != nil {
		t.Fatalf("literal DialContext() = %v", err)
	}
	if conn == nil {
		t.Fatal("literal DialContext() returned nil conn")
	}

	assertStrings(t, "dial addresses", dialer.calls(), []string{"127.0.0.1:8080", "127.0.0.1:8080"})
	assertStrings(t, "resolver hosts", resolver.hostCalls(), []string{"internal.test"})
}

func TestGuardDialContextResolverError(t *testing.T) {
	resolveErr := errors.New("dns failed")
	resolver := &fakeResolver{err: resolveErr}
	dialer := &fakeDialer{}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "example.test:443")
	if conn != nil {
		t.Fatal("DialContext() returned conn on resolver error")
	}
	if !errors.Is(err, resolveErr) {
		t.Fatalf("DialContext() = %v, want resolver error", err)
	}
	if errors.Is(err, ErrBlockedAddress) {
		t.Fatal("DialContext() classified resolver error as blocked")
	}
	if got := len(dialer.calls()); got != 0 {
		t.Fatalf("dialer calls = %d, want 0", got)
	}
}

func TestGuardDialContextEmptyResolution(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{{}}}
	dialer := &fakeDialer{}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "example.test:443")
	if conn != nil {
		t.Fatal("DialContext() returned conn for empty resolution")
	}
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("DialContext() = %v, want ErrBlockedAddress", err)
	}
	if got := len(dialer.calls()); got != 0 {
		t.Fatalf("dialer calls = %d, want 0", got)
	}
}

func TestGuardDialContextBlocksDNSRebinding(t *testing.T) {
	resolver := &fakeResolver{results: [][]net.IPAddr{
		testIPAddrs("1.1.1.1"),
		testIPAddrs("127.0.0.1"),
	}}
	dialer := &fakeDialer{}
	guard := NewGuard(false, resolver, nil)
	guard.dialer = dialer

	conn, err := guard.DialContext(context.Background(), "tcp", "rebind.test:443")
	if err != nil {
		t.Fatalf("first DialContext() = %v", err)
	}
	if conn == nil {
		t.Fatal("first DialContext() returned nil conn")
	}

	conn, err = guard.DialContext(context.Background(), "tcp", "rebind.test:443")
	if conn != nil {
		t.Fatal("second DialContext() returned conn for rebound private address")
	}
	if !errors.Is(err, ErrBlockedAddress) {
		t.Fatalf("second DialContext() = %v, want ErrBlockedAddress", err)
	}
	if got := resolver.callCount(); got != 2 {
		t.Fatalf("resolver calls = %d, want 2", got)
	}
	assertStrings(t, "dial addresses", dialer.calls(), []string{"1.1.1.1:443"})
}

func TestGuardTransport(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:3128")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:3128")
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:1080")

	guard := NewGuard(false, nil, nil)
	transport := guard.Transport()
	if transport == nil {
		t.Fatal("Transport() = nil")
	}
	if transport.Proxy != nil {
		t.Fatal("Transport().Proxy != nil")
	}
	if transport.DialContext == nil {
		t.Fatal("Transport().DialContext = nil")
	}
	if transport.TLSHandshakeTimeout != 10*time.Second {
		t.Fatalf("TLSHandshakeTimeout = %v, want 10s", transport.TLSHandshakeTimeout)
	}
	if transport.IdleConnTimeout != 90*time.Second {
		t.Fatalf("IdleConnTimeout = %v, want 90s", transport.IdleConnTimeout)
	}
	if !transport.ForceAttemptHTTP2 {
		t.Fatal("ForceAttemptHTTP2 = false, want true")
	}
	if transport.MaxIdleConns != 100 {
		t.Fatalf("MaxIdleConns = %d, want 100", transport.MaxIdleConns)
	}
}

func TestGuardTransportTLSSNI(t *testing.T) {
	var mu sync.Mutex
	var serverName string

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	server.TLS = &tls.Config{
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			mu.Lock()
			if hello.ServerName != "" {
				serverName = hello.ServerName
			}
			mu.Unlock()
			return nil, nil
		},
	}
	server.StartTLS()
	defer server.Close()

	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort() = %v", err)
	}

	resolver := &fakeResolver{results: [][]net.IPAddr{testIPAddrs("127.0.0.1")}}
	guard := NewGuard(true, resolver, nil)
	transport := guard.Transport()
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // самоподписанный сертификат тестового сервера

	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	response, err := client.Get("https://example.test:" + port + "/hook")
	if err != nil {
		t.Fatalf("GET = %v", err)
	}
	defer func() {
		_ = response.Body.Close()
	}()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("ReadAll() = %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusOK)
	}
	if string(body) != "ok" {
		t.Fatalf("body = %q, want %q", string(body), "ok")
	}

	mu.Lock()
	got := serverName
	mu.Unlock()
	if got != "example.test" {
		t.Fatalf("TLS SNI = %q, want %q", got, "example.test")
	}
	if call := resolver.hostCalls(); len(call) != 1 || call[0] != "example.test" {
		t.Fatalf("resolver hosts = %v, want [example.test]", call)
	}
}

type fakeResolver struct {
	mu      sync.Mutex
	results [][]net.IPAddr
	err     error
	calls   int
	hosts   []string
}

func (r *fakeResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls++
	r.hosts = append(r.hosts, host)
	if r.err != nil {
		return nil, r.err
	}

	index := r.calls - 1
	if index >= len(r.results) {
		index = len(r.results) - 1
	}
	if index < 0 {
		return nil, nil
	}
	return r.results[index], nil
}

func (r *fakeResolver) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *fakeResolver) hostCalls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.hosts...)
}

type fakeDialer struct {
	mu      sync.Mutex
	address []string
	errors  map[string]error
}

func (d *fakeDialer) DialContext(_ context.Context, _ string, address string) (net.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.address = append(d.address, address)
	if err, ok := d.errors[address]; ok {
		return nil, err
	}
	return fakeConn{}, nil
}

func (d *fakeDialer) calls() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.address...)
}

type fakeConn struct{}

func (fakeConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (fakeConn) Write(p []byte) (int, error)      { return len(p), nil }
func (fakeConn) Close() error                     { return nil }
func (fakeConn) LocalAddr() net.Addr              { return nil }
func (fakeConn) RemoteAddr() net.Addr             { return nil }
func (fakeConn) SetDeadline(time.Time) error      { return nil }
func (fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (fakeConn) SetWriteDeadline(time.Time) error { return nil }

func testIPAddrs(addresses ...string) []net.IPAddr {
	result := make([]net.IPAddr, 0, len(addresses))
	for _, address := range addresses {
		ip := net.ParseIP(address)
		if ip == nil {
			panic("webhook test: invalid IP " + address)
		}
		result = append(result, net.IPAddr{IP: ip})
	}
	return result
}

func assertStrings(t *testing.T, name string, got, want []string) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s = %v, want %v", name, got, want)
		}
	}
}
