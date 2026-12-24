package relay

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testMux() *http.ServeMux {
	mux := http.NewServeMux()
	srv := Server{
		Endpoints:    map[string]Endpoint{"demo": {URL: "https://example.com/hook", Secret: "s"}},
		AdminToken:   "secret-token",
		IngestSecret: "ingest-secret",
	}
	srv.Routes(mux)
	return mux
}

func TestLiveAndSecurityHeaders(t *testing.T) {
	mux := testMux()
	req := httptest.NewRequest(http.MethodGet, "/live", nil)
	req.Header.Set("X-Request-Id", "req-42")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-Request-Id"); got != "req-42" {
		t.Fatalf("expected echoed request id, got %q", got)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header")
	}
	if rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatalf("missing X-Frame-Options header")
	}
	if rec.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("missing Referrer-Policy header")
	}
}

func TestRequestIDReplacesInvalidInput(t *testing.T) {
	mux := testMux()
	req := httptest.NewRequest(http.MethodGet, "/live", nil)
	req.Header.Set("X-Request-Id", "bad\r\nheader value!")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	got := rec.Header().Get("X-Request-Id")
	if got == "" || strings.ContainsAny(got, " \r\n!") {
		t.Fatalf("expected sanitized generated request id, got %q", got)
	}
}

func TestOperatorAuthEnforcement(t *testing.T) {
	mux := testMux()
	for _, path := range []string{"/api/events", "/api/stats", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s without token: expected 401, got %d", path, rec.Code)
		}
		req = httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer wrong")
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s wrong token: expected 401, got %d", path, rec.Code)
		}
	}
}

func TestListValidationErrors(t *testing.T) {
	mux := testMux()
	cases := []string{
		"/api/events?status=bogus",
		"/api/events?before=0",
		"/api/events?before=abc",
		"/api/events?limit=0",
		"/api/events?limit=101",
		"/api/events?q=" + strings.Repeat("a", 101),
	}
	for _, url := range cases {
		req := httptest.NewRequest(http.MethodGet, url, nil)
		req.Header.Set("Authorization", "Bearer secret-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got %d", url, rec.Code)
		}
	}
}

func TestCreateValidationErrors(t *testing.T) {
	mux := testMux()
	cases := []struct {
		name string
		body string
	}{
		{"invalid json", "{"},
		{"invalid identifier", `{"source":"bad source","event_id":"1","kind":"k","destination":"demo","payload":{}}`},
		{"unknown destination", `{"source":"s","event_id":"1","kind":"k","destination":"missing","payload":{}}`},
		{"invalid payload", `{"source":"s","event_id":"1","kind":"k","destination":"demo","payload":notjson}`},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer secret-token")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: expected 400, got %d (%s)", tc.name, rec.Code, rec.Body.String())
		}
	}
}

func TestPublicAddressFiltering(t *testing.T) {
	cases := []struct {
		ip   string
		want bool
	}{
		{"93.184.216.34", true},
		{"127.0.0.1", false},
		{"10.0.0.1", false},
		{"172.16.0.1", false},
		{"192.168.1.1", false},
		{"169.254.169.254", false},
		{"0.0.0.0", false},
		{"224.0.0.1", false},
		{"::1", false},
		{"fc00::1", false},
		{"fe80::1", false},
		{"2001:db8::1", true},
	}
	for _, tc := range cases {
		got := publicAddress(net.ParseIP(tc.ip))
		if got != tc.want {
			t.Fatalf("publicAddress(%s) = %v, want %v", tc.ip, got, tc.want)
		}
	}
}
