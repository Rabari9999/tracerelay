package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/Rabari9999/tracerelay/internal/relay"
	_ "github.com/go-sql-driver/mysql"
)

func get(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func main() {
	secret := os.Getenv("TRACERELAY_ADMIN_TOKEN")
	ingest := os.Getenv("TRACERELAY_INGEST_SECRET")
	if len(secret) < 24 || len(ingest) < 24 {
		slog.Error("set distinct admin and ingest tokens of at least 24 characters")
		os.Exit(1)
	}
	if secret == ingest {
		slog.Error("admin and ingest tokens must be distinct")
		os.Exit(1)
	}
	db, err := sql.Open("mysql", os.Getenv("TRACERELAY_DSN"))
	if err != nil {
		slog.Error("database config", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(6)
	db.SetConnMaxLifetime(5 * time.Minute)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	store := relay.Store{DB: db}
	for i := 0; i < 30; i++ {
		check, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = store.Check(check)
		if err == nil {
			err = store.Migrate(check)
		}
		cancel()
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
	if err != nil {
		slog.Error("database initialization failed", "error", err)
		os.Exit(1)
	}

	endpoints := map[string]relay.Endpoint{}
	if target := os.Getenv("TRACERELAY_DESTINATION_URL"); target != "" {
		e := relay.Endpoint{URL: target, Secret: os.Getenv("TRACERELAY_DELIVERY_SECRET")}
		if len(e.Secret) < 24 {
			slog.Error("set a delivery secret of at least 24 characters")
			os.Exit(1)
		}
		endpoints["primary"] = e
	}
	demoSecret := get("TRACERELAY_DEMO_SECRET", "local-demo-only-secret-please-replace")
	demoPort := get("TRACERELAY_DEMO_PORT", "9090")
	demo := get("TRACERELAY_DEMO", "true") == "true"
	var fixture *http.Server
	if demo {
		endpoints["demo"] = relay.Endpoint{URL: "http://127.0.0.1:" + demoPort, Secret: demoSecret, AllowLocal: true}
		fixture = &http.Server{Addr: "127.0.0.1:" + demoPort, ReadHeaderTimeout: 3 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
			var input struct {
				Failures int `json:"failures"`
			}
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
				http.Error(w, "invalid fixture", 400)
				return
			}
			attempt, _ := strconv.Atoi(r.Header.Get("X-TraceRelay-Attempt"))
			if attempt <= input.Failures {
				http.Error(w, "simulated temporary outage", 503)
				return
			}
			w.WriteHeader(204)
		})}
		listener, err := net.Listen("tcp", fixture.Addr)
		if err != nil {
			slog.Error("bind demo receiver", "error", err)
			os.Exit(1)
		}
		go func() {
			if err := fixture.Serve(listener); err != nil && err != http.ErrServerClosed {
				slog.Error("fixture", "error", err)
			}
		}()
	}
	if len(endpoints) == 0 {
		slog.Error("no destination configured")
		os.Exit(1)
	}
	var sampleID int64
	if os.Getenv("TRACERELAY_PUBLIC_SAMPLE") == "true" {
		if !demo {
			slog.Error("public sample requires the loopback demo receiver")
			os.Exit(1)
		}
		sample, _, err := store.Enqueue(ctx, relay.Event{
			Source: "tracerelay-demo", EventID: "receiver-recovery-v1", Kind: "order.created",
			Destination: "demo", Payload: `{"failures":2,"reference":"receiver-recovery"}`,
		})
		if err != nil {
			slog.Error("initialize public sample", "error", err)
			os.Exit(1)
		}
		sampleID = sample.ID
	}
	mux := http.NewServeMux()
	relay.Server{Store: store, Endpoints: endpoints, AdminToken: secret, IngestSecret: ingest, SampleID: sampleID}.Routes(mux)
	mux.Handle("/", http.FileServer(http.Dir(get("TRACERELAY_WEB_DIR", "web"))))
	srv := &http.Server{Addr: get("TRACERELAY_ADDR", ":8080"), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'")
		mux.ServeHTTP(w, r)
	}), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		slog.Error("bind service", "error", err)
		os.Exit(1)
	}
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func() { defer workers.Done(); relay.Work(ctx, store, endpoints) }()
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	slog.Info("TraceRelay listening", "address", listener.Addr(), "workers", 4)
	failed := false
	select {
	case <-ctx.Done():
	case err := <-done:
		if err != nil && err != http.ErrServerClosed {
			slog.Error("serve HTTP", "error", err)
			failed = true
		}
		stop()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	workers.Wait()
	if fixture != nil {
		_ = fixture.Shutdown(shutdown)
	}
	if failed {
		os.Exit(1)
	}
}
