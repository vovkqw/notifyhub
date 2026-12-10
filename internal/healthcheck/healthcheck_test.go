package healthcheck

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHandler(t *testing.T) {
	recorder := httptest.NewRecorder()
	Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if !strings.Contains(recorder.Body.String(), `"status":"ok"`) {
		t.Fatalf("body = %q, want status ok", recorder.Body.String())
	}
}

func TestCheck(t *testing.T) {
	server := httptest.NewServer(Handler())
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := Check(ctx, addr, "/healthz"); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}

func TestCheckNon200(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	addr := strings.TrimPrefix(server.URL, "http://")
	err := Check(context.Background(), addr, "/healthz")
	if err == nil {
		t.Fatal("Check() error = nil, want non-200 error")
	}
}

func TestTargetURLNormalizesListenAddress(t *testing.T) {
	tests := []struct {
		addr string
		want string
	}{
		{addr: ":8081", want: "http://127.0.0.1:8081/healthz"},
		{addr: "0.0.0.0:9192", want: "http://127.0.0.1:9192/healthz"},
		{addr: "[::]:9193", want: "http://127.0.0.1:9193/healthz"},
		{addr: "127.0.0.1:50051", want: "http://127.0.0.1:50051/healthz"},
	}

	for _, test := range tests {
		t.Run(test.addr, func(t *testing.T) {
			got, err := targetURL(test.addr, "/healthz")
			if err != nil {
				t.Fatalf("targetURL() error = %v", err)
			}
			if got != test.want {
				t.Fatalf("targetURL() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestTargetURLValidation(t *testing.T) {
	if _, err := targetURL("", "/healthz"); err == nil {
		t.Fatal("targetURL() error = nil for empty address")
	}
	if _, err := targetURL(":8081", "healthz"); err == nil {
		t.Fatal("targetURL() error = nil for invalid path")
	}
	if _, err := targetURL("not-an-address", "/healthz"); err == nil {
		t.Fatal("targetURL() error = nil for invalid address")
	}
}

func TestWithMetrics(t *testing.T) {
	handler := WithMetrics(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("metrics"))
	}))

	tests := []struct {
		path string
		want string
	}{
		{path: "/metrics", want: "metrics"},
		{path: "/healthz", want: `{"status":"ok"}`},
	}
	for _, test := range tests {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, test.path, nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("%s status = %d, want 200", test.path, recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), test.want) {
			t.Fatalf("%s body = %q, want %q", test.path, recorder.Body.String(), test.want)
		}
	}
}

func TestMaybeRun(t *testing.T) {
	t.Setenv("TEST_HEALTHCHECK_ADDR", "")
	handled, err := MaybeRun([]string{"-healthcheck"}, "TEST_HEALTHCHECK_ADDR", "/healthz")
	if !handled {
		t.Fatal("MaybeRun() handled = false, want true")
	}
	if err == nil {
		t.Fatal("MaybeRun() error = nil, want empty address error")
	}

	handled, err = MaybeRun(nil, "TEST_HEALTHCHECK_ADDR", "/healthz")
	if handled || err != nil {
		t.Fatalf("MaybeRun() = %v/%v, want false/nil", handled, err)
	}
}
