package relay

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func TestSignature(t *testing.T) {
	payload := []byte(`{"action":"closed"}`)
	sig := Signature("secret", payload)
	if !Verify("secret", sig, payload) || Verify("wrong", sig, payload) || Verify("secret", sig, []byte("{}")) {
		t.Fatal("HMAC verification mismatch")
	}
}

func TestDelivery(t *testing.T) {
	var redirected bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !Verify("secret", r.Header.Get("X-TraceRelay-Signature"), []byte("{}")) {
			t.Error("missing valid signature")
		}
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(204)
		case "/retry":
			w.WriteHeader(503)
		case "/limited":
			w.Header().Set("Retry-After", "30")
			w.WriteHeader(429)
		case "/bad":
			w.WriteHeader(400)
		case "/redirect":
			http.Redirect(w, r, "/unexpected", 302)
		case "/unexpected":
			redirected = true
		}
	}))
	defer srv.Close()
	cases := []struct {
		path, state string
		code        int
	}{
		{"/ok", "delivered", 204}, {"/retry", "retryable", 503}, {"/limited", "retryable", 429}, {"/bad", "failed", 400}, {"/redirect", "failed", 302},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			a := Deliver(context.Background(), Event{Source: "test", EventID: "test", Payload: "{}", Attempts: 1}, Endpoint{URL: srv.URL + tc.path, Secret: "secret", AllowLocal: true})
			if a.Status != tc.state || a.HTTPCode != tc.code {
				t.Fatalf("got %#v", a)
			}
			if tc.path == "/limited" && a.retryAfter != 30*time.Second {
				t.Fatalf("Retry-After: %s", a.retryAfter)
			}
		})
	}
	if redirected {
		t.Fatal("redirect followed")
	}
	a := Deliver(context.Background(), Event{Payload: "{}"}, Endpoint{URL: srv.URL, Secret: "secret"})
	if a.Status != "failed" {
		t.Fatal("non-HTTPS URL accepted")
	}
}

func TestBackoff(t *testing.T) {
	for n, want := range []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 60 * time.Second, 60 * time.Second} {
		if got := Backoff(n + 1); got != want {
			t.Fatalf("attempt %d: %s != %s", n+1, got, want)
		}
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		header string
		want   time.Duration
	}{
		{"45", 45 * time.Second},
		{"999999999999", maxRetryAfter},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute},
		{now.Add(-time.Minute).Format(http.TimeFormat), 0},
		{"invalid", 0},
	} {
		if got := retryAfter(tc.header, now); got != tc.want {
			t.Errorf("Retry-After %q: got %s, want %s", tc.header, got, tc.want)
		}
	}
	if got := retryDelay(1, 45*time.Second); got != 45*time.Second {
		t.Fatalf("computed delay ignores receiver: %s", got)
	}
}

func TestMariaDBEventPagination(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("page-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source) })
	put := func(name string) int64 {
		t.Helper()
		event, _, err := s.Enqueue(ctx, Event{Source: source, EventID: name, Kind: "test", Payload: `{"sample":true}`, Destination: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		return event.ID
	}
	first, second := put("first"), put("second")
	mux := http.NewServeMux()
	Server{Store: s, AdminToken: "operator"}.Routes(mux)
	list := func(args string, want int64) string {
		t.Helper()
		r := httptest.NewRequest("GET", "/api/events?limit=1&status=pending&q="+strings.ToUpper(source)+args, nil)
		r.Header.Set("Authorization", "Bearer operator")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var events []Event
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &events) != nil || len(events) != 1 || events[0].ID != want || events[0].Payload != "" {
			t.Fatalf("unexpected page: %d %s", w.Code, w.Body.String())
		}
		return w.Header().Get("X-Next-Cursor")
	}
	cursor := list("", second)
	if cursor != fmt.Sprint(second) {
		t.Fatalf("unexpected cursor: %q", cursor)
	}
	put("arrived-after-first-page")
	if list("&before="+cursor, first) != "" {
		t.Fatal("last page advertised another cursor")
	}
}

func TestMariaDBQueueMetrics(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("metrics-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source) })
	now := time.Date(2020, time.March, 12, 13, 0, 0, 0, time.UTC)
	for _, fixture := range []struct {
		name, status string
		due          time.Time
		lease        *time.Time
	}{
		{"ready", "pending", now.Add(-90 * time.Second), nil},
		{"scheduled", "retrying", now.Add(time.Minute), nil},
		{"finished", "delivered", now.Add(-2 * time.Minute), nil},
		{"expired", "delivering", now.Add(-time.Minute), &now},
	} {
		e, _, err := s.Enqueue(ctx, Event{Source: source, EventID: fixture.name, Kind: "test", Payload: "{}", Destination: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.DB.ExecContext(ctx, "UPDATE events SET status=?,due_at=?,lease_until=? WHERE id=?", fixture.status, fixture.due, fixture.lease, e.ID); err != nil {
			t.Fatal(err)
		}
	}
	metrics, err := s.queueMetrics(ctx, now)
	if err != nil || metrics != (queueMetrics{Ready: 1, OldestReadySeconds: 90, ExpiredLeases: 1}) {
		t.Fatalf("queue metrics: %+v, %v", metrics, err)
	}
	mux := http.NewServeMux()
	Server{Store: s, AdminToken: "operator"}.Routes(mux)
	request := func(path string) []byte {
		t.Helper()
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer operator")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status %d", path, w.Code)
		}
		return w.Body.Bytes()
	}
	var legacy map[string]int
	if err := json.Unmarshal(request("/api/stats"), &legacy); err != nil || legacy["pending"] < 1 {
		t.Fatalf("legacy status counts: %v, %v", legacy, err)
	}
	var snapshot struct {
		Counts map[string]int `json:"counts"`
		Queue  queueMetrics   `json:"queue"`
	}
	if err := json.Unmarshal(request("/api/stats?include=queue"), &snapshot); err != nil || snapshot.Counts["pending"] != legacy["pending"] || snapshot.Queue.Ready < 1 {
		t.Fatalf("dashboard queue snapshot: %+v, %v", snapshot, err)
	}
}

func integrationStore(t *testing.T) Store {
	t.Helper()
	dsn := os.Getenv("TRACERELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("set TRACERELAY_TEST_DSN to an isolated, disposable MariaDB database")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	s := Store{DB: db}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Only remove rows created by this test run.
	return s
}

func TestMariaDBDeliveryLifecycle(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("test-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if _, err := s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source); err != nil {
			t.Error(err)
		}
	})
	input := Event{Source: source, EventID: "event1", Kind: "payment", Payload: "{}", Destination: "demo"}
	e, created, err := s.Enqueue(ctx, input)
	if err != nil || !created {
		t.Fatalf("enqueue: %v %v", created, err)
	}
	same, created, err := s.Enqueue(ctx, input)
	if err != nil || created || same.ID != e.ID {
		t.Fatalf("dedupe: %v %#v %v", created, same, err)
	}
	input.Payload = `{"other":true}`
	if _, _, err := s.Enqueue(ctx, input); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflict: %v", err)
	}
	// Competing workers should acquire the same event at most once.
	var wg sync.WaitGroup
	claims := make(chan Event, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e, ok, err := s.Claim(ctx, time.Now().UTC(), 30*time.Second)
			if err != nil {
				t.Errorf("claim: %v", err)
			}
			if ok {
				claims <- e
			}
		}()
	}
	wg.Wait()
	close(claims)
	var acquired []Event
	for e := range claims {
		acquired = append(acquired, e)
	}
	if len(acquired) != 1 || acquired[0].ID != e.ID {
		t.Fatalf("concurrent claims %#v", acquired)
	}
	e = acquired[0]
	if err := s.Finish(ctx, e, Attempt{Status: "retryable", HTTPCode: 503, Error: "temporary failure"}, time.Now().UTC(), time.Second); err != nil {
		t.Fatal(err)
	}
	state, err := s.Get(ctx, e.ID)
	if err != nil || state.Status != "retrying" {
		t.Fatalf("retry state: %#v %v", state, err)
	}
	if _, ok, err := s.Claim(ctx, time.Now().UTC(), time.Second); ok || err != nil {
		t.Fatalf("early claim: %v %v", ok, err)
	}
	retry, ok, err := s.Claim(ctx, time.Now().UTC().Add(2*time.Second), time.Second)
	if err != nil || !ok || retry.Attempts != 2 {
		t.Fatalf("retry: %#v %v %v", retry, ok, err)
	}
	if err := s.Finish(ctx, e, Attempt{Status: "delivered"}, time.Now().UTC(), 0); !errors.Is(err, ErrState) {
		t.Fatalf("stale worker finish: %v", err)
	}
	// Simulate a crash. The next claimant must invalidate the old attempt.
	reclaimed, ok, err := s.Claim(ctx, time.Now().UTC().Add(4*time.Second), time.Second)
	if err != nil || !ok || reclaimed.Attempts != 3 {
		t.Fatalf("reclaim: %#v %v %v", reclaimed, ok, err)
	}
	if err := s.Finish(ctx, reclaimed, Attempt{Status: "delivered", HTTPCode: 204}, time.Now().UTC().Add(4*time.Second), 0); err != nil {
		t.Fatal(err)
	}
	state, err = s.Get(ctx, e.ID)
	if err != nil || state.Status != "delivered" {
		t.Fatalf("final: %#v %v", state, err)
	}
	history, err := s.Attempts(ctx, e.ID)
	if err != nil || len(history) != 3 || history[1].Status != "interrupted" || history[2].HTTPCode != 503 {
		t.Fatalf("history %#v %v", history, err)
	}
}

func TestMariaDBDeadLetter(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("test-dead-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source) })
	e, _, err := s.Enqueue(ctx, Event{Source: source, EventID: "event", Kind: "payment", Payload: "{}", Destination: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= MaxAttempts; i++ {
		claim, ok, err := s.Claim(ctx, time.Now().UTC().Add(time.Second), time.Minute)
		if err != nil || !ok || claim.ID != e.ID || claim.Attempts != i {
			t.Fatalf("claim %d %#v %v %v", i, claim, ok, err)
		}
		if err := s.Finish(ctx, claim, Attempt{Status: "retryable"}, time.Now().UTC(), time.Duration(0)); err != nil {
			t.Fatal(err)
		}
	}
	dead, err := s.Get(ctx, e.ID)
	if err != nil || dead.Status != "dead" {
		t.Fatalf("dead %#v %v", dead, err)
	}
	if err := s.Retry(ctx, e.ID); err != nil {
		t.Fatal(err)
	}
	requeued, err := s.Get(ctx, e.ID)
	if err != nil || requeued.Status != "pending" || requeued.Limit != 2*MaxAttempts {
		t.Fatalf("manual retry %#v %v", requeued, err)
	}
}

func TestMariaDBConcurrentClaimAndFinish(t *testing.T) {
	s := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source := fmt.Sprintf("contention-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(context.Background(), "DELETE FROM events WHERE source=?", source) })
	for i := 0; i < 48; i++ {
		if _, _, err := s.Enqueue(ctx, Event{Source: source, EventID: fmt.Sprint(i), Kind: "test", Payload: "{}", Destination: "demo"}); err != nil {
			t.Fatal(err)
		}
	}
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				event, ok, err := s.Claim(ctx, time.Now().UTC(), time.Minute)
				if err != nil {
					t.Errorf("claim under contention: %v", err)
					return
				}
				if !ok {
					return
				}
				if err := s.Finish(ctx, event, Attempt{Status: "delivered", HTTPCode: 204}, time.Now().UTC(), 0); err != nil {
					t.Errorf("finish under contention: %v", err)
					return
				}
			}
		}()
	}
	workers.Wait()
	var delivered int
	err := s.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM events WHERE source=? AND status='delivered' AND attempts=1", source).Scan(&delivered)
	if err != nil || delivered != 48 {
		t.Fatalf("delivered %d of 48 events: %v", delivered, err)
	}
}

func TestMariaDBExpiresFinalAttempt(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("final-lease-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source) })
	event, _, err := s.Enqueue(ctx, Event{Source: source, EventID: "final", Kind: "test", Payload: "{}", Destination: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.ExecContext(ctx, "UPDATE events SET max_attempts=1 WHERE id=?", event.ID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if claim, ok, err := s.Claim(ctx, now, time.Second); err != nil || !ok || claim.ID != event.ID {
		t.Fatalf("final claim: %#v, %v, %v", claim, ok, err)
	}
	if _, ok, err := s.Claim(ctx, now.Add(2*time.Second), time.Second); err != nil || ok {
		t.Fatalf("exhausted event was claimed: %v, %v", ok, err)
	}
	updated, err := s.Get(ctx, event.ID)
	if err != nil || updated.Status != "dead" {
		t.Fatalf("expired event: %#v, %v", updated, err)
	}
	attempts, err := s.Attempts(ctx, event.ID)
	if err != nil || len(attempts) != 1 || attempts[0].Status != "interrupted" || attempts[0].Ended == nil {
		t.Fatalf("expired attempt: %#v, %v", attempts, err)
	}
}

func TestMariaDBSignedIngestToWorker(t *testing.T) {
	s := integrationStore(t)
	ctx := context.Background()
	source := fmt.Sprintf("test-e2e-%d", time.Now().UnixNano())
	t.Cleanup(func() { s.DB.ExecContext(ctx, "DELETE FROM events WHERE source=?", source) })
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-TraceRelay-Event") != source+"/delivery" {
			t.Error("incorrect delivery identifier")
		}
		if !Verify("delivery-secret", r.Header.Get("X-TraceRelay-Signature"), []byte("{}")) {
			t.Error("invalid outgoing signature")
		}
		if r.Header.Get("X-TraceRelay-Attempt") == "1" {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	}))
	defer receiver.Close()
	endpoints := map[string]Endpoint{"demo": {URL: receiver.URL, Secret: "delivery-secret", AllowLocal: true}}
	mux := http.NewServeMux()
	Server{Store: s, Endpoints: endpoints, AdminToken: "operator", IngestSecret: "sender-secret"}.Routes(mux)
	api := httptest.NewServer(mux)
	defer api.Close()
	ingest := func(sig string) int {
		t.Helper()
		req, err := http.NewRequest("POST", api.URL+"/api/ingest/"+source+"/demo", strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Hub-Signature-256", sig)
		req.Header.Set("X-GitHub-Delivery", "delivery")
		req.Header.Set("X-GitHub-Event", "push")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := ingest("invalid"); status != 401 {
		t.Fatalf("signature status %d", status)
	}
	sig := Signature("sender-secret", []byte("{}"))
	if status := ingest(sig); status != 202 {
		t.Fatalf("receipt %d", status)
	}
	if status := ingest(sig); status != 200 {
		t.Fatalf("duplicate %d", status)
	}
	response, err := http.Get(api.URL + "/api/events")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 401 {
		t.Fatalf("unauthenticated list %d", response.StatusCode)
	}
	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); Work(workerCtx, s, endpoints) }()
	defer func() { cancel(); <-done }()
	var event Event
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		event, err = scanEvent(s.DB.QueryRowContext(ctx, "SELECT "+eventColumns+" FROM events WHERE source=?", source))
		if err != nil {
			t.Fatal(err)
		}
		if event.Status == "delivered" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if event.Status != "delivered" || event.Attempts != 2 {
		t.Fatalf("event did not recover: %#v", event)
	}
	history, err := s.Attempts(ctx, event.ID)
	if err != nil || len(history) != 2 || history[0].HTTPCode != 204 || history[1].HTTPCode != 503 {
		t.Fatalf("attempts: %#v %v", history, err)
	}
}
