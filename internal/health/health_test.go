package health

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func newTestServer(t *testing.T, pinger func(context.Context) error) *httptest.Server {
	t.Helper()
	reg := prometheus.NewRegistry()
	// Register one tiny metric so /metrics has something to say.
	g := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "test_gauge",
		Help: "for health_test",
	})
	reg.MustRegister(g)
	g.Set(1)

	var registerer prometheus.Registerer = reg
	h := &Handler{Pinger: pinger, Registry: &registerer}
	srv := httptest.NewServer(h.Routes())
	t.Cleanup(srv.Close)
	return srv
}

func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestHealthzAlwaysOK(t *testing.T) {
	srv := newTestServer(t, nil)
	code, body := httpGet(t, srv.URL+"/healthz")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if !strings.Contains(body, "ok") {
		t.Fatalf("body = %q, want to contain 'ok'", body)
	}
}

func TestReadyzOKWhenPingerSucceeds(t *testing.T) {
	srv := newTestServer(t, func(context.Context) error { return nil })
	code, body := httpGet(t, srv.URL+"/readyz")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%q)", code, body)
	}
}

func TestReadyz503WhenPingerFails(t *testing.T) {
	srv := newTestServer(t, func(context.Context) error {
		return errors.New("database is down")
	})
	code, body := httpGet(t, srv.URL+"/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body=%q)", code, body)
	}
	if !strings.Contains(body, "database is down") {
		t.Fatalf("body = %q, want it to mention the pinger error", body)
	}
}

func TestMetricsEndpointExposesRegistry(t *testing.T) {
	srv := newTestServer(t, nil)
	code, body := httpGet(t, srv.URL+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if !strings.Contains(body, "test_gauge") {
		t.Fatalf("body does not contain test_gauge; got:\n%s", body)
	}
}

func TestUnknownPathReturns404(t *testing.T) {
	srv := newTestServer(t, nil)
	code, _ := httpGet(t, srv.URL+"/nope")
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
}
