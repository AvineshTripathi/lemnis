// cmd/server/main.go — Control Plane REST API server
//
// Exposes the time-travel HTTP API:
//
//	POST /runs              — start agent run
//	GET  /runs/{id}/timeline — inspect steps + forks
//	POST /runs/{id}/rewind  — trigger time-travel
//	POST /runs/{id}/signal  — inject arbitrary signal
//	POST /runs/{id}/pause   — pause execution
//	POST /runs/{id}/resume  — resume execution
//
// Run: go run cmd/server/main.go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/AvineshTripathi/lemnis/internal/api"
	"github.com/AvineshTripathi/lemnis/internal/checkpoint"
	"github.com/AvineshTripathi/lemnis/internal/timetravel"
)

func main() {
	// ── Config ────────────────────────────────────────────────────────────────
	temporalAddr := envOrDefault("TEMPORAL_ADDRESS", "localhost:7233")
	postgressDSN := envOrDefault("POSTGRES_DSN", "postgres://temporal:temporal@localhost:5432/temporal")
	listenAddr := envOrDefault("LISTEN_ADDR", ":8090")
	workDir := envOrDefault("WORK_DIR", ".")
	namespace := envOrDefault("TEMPORAL_NAMESPACE", "default")

	// ── Temporal client ───────────────────────────────────────────────────────
	tc, err := client.Dial(client.Options{HostPort: temporalAddr})
	if err != nil {
		log.Fatalf("failed to connect to Temporal: %v", err)
	}
	defer tc.Close()

	// ── Checkpoint store ──────────────────────────────────────────────────────
	store, err := checkpoint.New(context.Background(), postgressDSN)
	if err != nil {
		log.Fatalf("failed to connect to Postgres: %v", err)
	}
	defer store.Close()

	// ── Time-travel engine ────────────────────────────────────────────────────
	engine := timetravel.New(tc, store, workDir, namespace)

	// ── HTTP server ───────────────────────────────────────────────────────────
	srv := api.New(tc, engine, store)

	httpServer := &http.Server{
		Addr:         listenAddr,
		Handler:      srv.Handler(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("⏳ time-traveler API server listening on %s", listenAddr)
		log.Printf("   Temporal: %s | Namespace: %s", temporalAddr, namespace)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down API server...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
