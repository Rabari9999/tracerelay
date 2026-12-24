package relay

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Server struct {
	Store        Store
	Endpoints    map[string]Endpoint
	AdminToken   string
	IngestSecret string
	SampleID     int64
}

var identifier = regexp.MustCompile("^[a-zA-Z0-9_.:-]{1,100}$")

func requestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func (s Server) withHeaders(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Request-Id"))
		if !identifier.MatchString(id) {
			id = requestID()
		}
		h := w.Header()
		h.Set("X-Request-Id", id)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		next(w, r)
	}
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, e string) {
	reply(w, status, map[string]string{"error": e})
}

func (s Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		expected := "Bearer " + s.AdminToken
		if s.AdminToken == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(expected)) != 1 {
			fail(w, http.StatusUnauthorized, "valid API token required")
			return
		}
		next(w, r)
	}
}

func (s Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /live", s.withHeaders(func(w http.ResponseWriter, r *http.Request) {
		reply(w, 200, map[string]string{"status": "ok"})
	}))
	mux.HandleFunc("GET /health", s.withHeaders(func(w http.ResponseWriter, r *http.Request) {
		if err := s.Store.Check(r.Context()); err != nil {
			fail(w, 503, "database unavailable")
			return
		}
		reply(w, 200, map[string]string{"status": "ok"})
	}))
	mux.HandleFunc("POST /api/ingest/{source}/{destination}", s.withHeaders(s.ingest))
	mux.HandleFunc("POST /api/events", s.withHeaders(s.auth(s.create)))
	mux.HandleFunc("GET /api/events", s.withHeaders(s.auth(s.list)))
	mux.HandleFunc("GET /api/events/{id}", s.withHeaders(s.auth(s.detail)))
	if s.SampleID > 0 {
		mux.HandleFunc("GET /api/sample", s.withHeaders(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			s.eventDetail(w, r, s.SampleID)
		}))
	}
	mux.HandleFunc("POST /api/events/{id}/retry", s.withHeaders(s.auth(s.retry)))
	mux.HandleFunc("GET /api/stats", s.withHeaders(s.auth(func(w http.ResponseWriter, r *http.Request) {
		stats, err := s.Store.Stats(r.Context())
		if err != nil {
			fail(w, 500, "database unavailable")
			return
		}
		if r.URL.Query().Get("include") == "queue" {
			queue, err := s.Store.queueMetrics(r.Context(), time.Now().UTC())
			if err != nil {
				fail(w, 500, "database unavailable")
				return
			}
			reply(w, 200, map[string]any{"counts": stats, "queue": queue})
			return
		}
		reply(w, 200, stats)
	})))
	mux.HandleFunc("GET /metrics", s.withHeaders(s.auth(func(w http.ResponseWriter, r *http.Request) {
		stats, err := s.Store.Stats(r.Context())
		if err != nil {
			http.Error(w, "database unavailable", 503)
			return
		}
		queue, err := s.Store.queueMetrics(r.Context(), time.Now().UTC())
		if err != nil {
			http.Error(w, "database unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintln(w, "# HELP tracerelay_events Number of events in each current delivery state.")
		fmt.Fprintln(w, "# TYPE tracerelay_events gauge")
		for _, status := range []string{"pending", "delivering", "retrying", "delivered", "dead"} {
			fmt.Fprintf(w, "tracerelay_events{status=%q} %d\n", status, stats[status])
		}
		fmt.Fprintf(w, "# HELP tracerelay_queue_ready Events currently eligible for a worker claim.\n# TYPE tracerelay_queue_ready gauge\ntracerelay_queue_ready %d\n", queue.Ready)
		fmt.Fprintf(w, "# HELP tracerelay_queue_oldest_ready_seconds Seconds since the oldest ready event became eligible.\n# TYPE tracerelay_queue_oldest_ready_seconds gauge\ntracerelay_queue_oldest_ready_seconds %d\n", queue.OldestReadySeconds)
		fmt.Fprintf(w, "# HELP tracerelay_queue_expired_leases Delivering events past their worker lease.\n# TYPE tracerelay_queue_expired_leases gauge\ntracerelay_queue_expired_leases %d\n", queue.ExpiredLeases)
	})))
}

func body(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	return io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
}
func (s Server) enqueue(w http.ResponseWriter, r *http.Request, e Event) {
	if len(e.Source) > 80 || !identifier.MatchString(e.Source) || !identifier.MatchString(e.EventID) || !identifier.MatchString(e.Kind) {
		fail(w, 400, "source, event_id and kind must be short identifiers")
		return
	}
	if _, ok := s.Endpoints[e.Destination]; !ok {
		fail(w, 400, "unknown destination")
		return
	}
	if !json.Valid([]byte(e.Payload)) {
		fail(w, 400, "payload must be JSON")
		return
	}
	stored, created, err := s.Store.Enqueue(r.Context(), e)
	if errors.Is(err, ErrConflict) {
		fail(w, 409, err.Error())
		return
	}
	if err != nil {
		fail(w, 500, "could not persist event")
		return
	}
	if created {
		reply(w, 202, stored)
		return
	}
	reply(w, 200, stored)
}

func (s Server) ingest(w http.ResponseWriter, r *http.Request) {
	raw, err := body(w, r)
	if err != nil {
		fail(w, 413, "payload too large or unreadable")
		return
	}
	if s.IngestSecret == "" || !Verify(s.IngestSecret, r.Header.Get("X-Hub-Signature-256"), raw) {
		fail(w, 401, "invalid webhook signature")
		return
	}
	eventID := r.Header.Get("X-GitHub-Delivery")
	kind := r.Header.Get("X-GitHub-Event")
	s.enqueue(w, r, Event{Source: r.PathValue("source"), Destination: r.PathValue("destination"), EventID: eventID, Kind: kind, Payload: string(raw)})
}

func (s Server) create(w http.ResponseWriter, r *http.Request) {
	raw, err := body(w, r)
	if err != nil {
		fail(w, 413, "payload too large or unreadable")
		return
	}
	var input struct {
		Source      string          `json:"source"`
		EventID     string          `json:"event_id"`
		Kind        string          `json:"kind"`
		Destination string          `json:"destination"`
		Payload     json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(raw, &input); err != nil {
		fail(w, 400, "invalid JSON")
		return
	}
	s.enqueue(w, r, Event{Source: input.Source, EventID: input.EventID, Kind: input.Kind, Destination: input.Destination, Payload: string(input.Payload)})
}

func (s Server) list(w http.ResponseWriter, r *http.Request) {
	params := r.URL.Query()
	filter := eventQuery{Status: params.Get("status"), Search: strings.TrimSpace(params.Get("q")), Limit: 100}
	switch filter.Status {
	case "", "pending", "delivering", "retrying", "delivered", "dead":
	default:
		fail(w, 400, "unknown status")
		return
	}
	if len(filter.Search) > 100 {
		fail(w, 400, "search must contain at most 100 bytes")
		return
	}
	if raw := params.Get("before"); raw != "" {
		before, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || before < 1 {
			fail(w, 400, "invalid cursor")
			return
		}
		filter.Before = before
	}
	if raw := params.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 100 {
			fail(w, 400, "limit must be between 1 and 100")
			return
		}
		filter.Limit = limit
	}
	events, next, err := s.Store.List(r.Context(), filter)
	if err != nil {
		fail(w, 500, "database unavailable")
		return
	}
	if next > 0 {
		w.Header().Set("X-Next-Cursor", strconv.FormatInt(next, 10))
	}
	reply(w, 200, events)
}
func (s Server) detail(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		fail(w, 400, "invalid id")
		return
	}
	s.eventDetail(w, r, id)
}

func (s Server) eventDetail(w http.ResponseWriter, r *http.Request, id int64) {
	e, err := s.Store.Get(r.Context(), id)
	if errors.Is(err, ErrNotFound) {
		fail(w, 404, err.Error())
		return
	}
	if err != nil {
		fail(w, 500, "database unavailable")
		return
	}
	attempts, err := s.Store.Attempts(r.Context(), id)
	if err != nil {
		fail(w, 500, "database unavailable")
		return
	}
	reply(w, 200, map[string]any{"event": e, "attempts": attempts})
}
func (s Server) retry(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		fail(w, 400, "invalid id")
		return
	}
	err = s.Store.Retry(r.Context(), id)
	if errors.Is(err, ErrState) {
		fail(w, 409, err.Error())
		return
	}
	if err != nil {
		fail(w, 500, "database unavailable")
		return
	}
	reply(w, 202, map[string]string{"status": "pending"})
}
