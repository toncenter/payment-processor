package httpserver_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/toncenter/payment-processor/internal/httpserver"
	"github.com/toncenter/payment-processor/internal/metrics"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// everything except POST /webhook on the public listener is 404.
func TestPublicOnlyServesWebhook(t *testing.T) {
	called := 0
	h := httpserver.Public(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called++
		w.WriteHeader(http.StatusNoContent)
	}))

	notFound := []struct{ method, path string }{
		{"GET", "/healthz"},
		{"GET", "/readyz"},
		{"GET", "/metrics"},
		{"GET", "/v1/status"},
		{"GET", "/v1/payments"},
		{"POST", "/v1/deposit-addresses"},
		{"GET", "/webhook"},
		{"PUT", "/webhook"},
		{"HEAD", "/webhook"},
		{"OPTIONS", "/webhook"},
		{"POST", "/webhook/"},
		{"POST", "/Webhook"},
		{"GET", "/"},
		{"POST", "/debug/pprof/"},
	}
	for _, c := range notFound {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s %s = %d, want 404", c.method, c.path, rec.Code)
		}
	}
	if called != 0 {
		t.Fatalf("webhook handler called %d times for other requests", called)
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/webhook", strings.NewReader("{}")))
	if rec.Code != http.StatusNoContent || called != 1 {
		t.Fatalf("POST /webhook = %d, handler called %d times", rec.Code, called)
	}
}

type fakePinger struct{ err error }

func (p *fakePinger) Ping(context.Context) error { return p.err }

func TestPrivateEndpoints(t *testing.T) {
	db := &fakePinger{}
	h := httpserver.Private(db, metrics.Handler(metrics.NewRegistry("test-version")), nil, nil, discard)

	get := func(path string) (int, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		return rec.Code, rec.Body.String()
	}

	if code, _ := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz = %d", code)
	}
	if code, _ := get("/readyz"); code != http.StatusOK {
		t.Errorf("/readyz with DB = %d", code)
	}
	db.err = errors.New("connection refused")
	if code, _ := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz without DB = %d, want 503", code)
	}
	if code, _ := get("/healthz"); code != http.StatusOK {
		t.Errorf("/healthz without DB = %d; liveness must not depend on the DB", code)
	}
	db.err = nil
	if code, _ := get("/readyz"); code != http.StatusOK {
		t.Errorf("/readyz after DB returned = %d", code)
	}

	code, body := get("/metrics")
	if code != http.StatusOK || !strings.Contains(body, `payment_processor_build_info{version="test-version"} 1`) {
		t.Errorf("/metrics = %d:\n%s", code, body)
	}
	if code, _ := get("/webhook"); code != http.StatusNotFound {
		t.Errorf("private GET /webhook = %d, want 404", code)
	}
}
