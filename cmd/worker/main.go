// cmd/worker/main.go — Temporal Worker process
//
// The worker polls Temporal's task queue and executes:
//   - AgentWorkflow (the durable ReAct loop)
//   - LLMActivity   (THINK: calls OpenAI)
//   - ActionActivity (ACT: code, file, API, git)
//   - CheckpointActivity (snapshot after each step)
//
// Run: go run cmd/worker/main.go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/AvineshTripathi/lemnis/internal/activities"
	"github.com/AvineshTripathi/lemnis/internal/checkpoint"
	wf "github.com/AvineshTripathi/lemnis/internal/workflow"
)

func main() {
	// ── Config from env ───────────────────────────────────────────────────────
	temporalAddr := envOrDefault("TEMPORAL_ADDRESS", "localhost:7233")
	openaiKey := envOrDefault("OPENAI_API_KEY", "") // Can be empty for Ollama
	postgressDSN := envOrDefault("POSTGRES_DSN", "postgres://temporal:temporal@localhost:5432/temporal")
	workDir := envOrDefault("WORK_DIR", ".")
	llmModel := envOrDefault("LLM_MODEL", "llama3.2")                       // Defaults to llama3.2 since we are using local Ollama
	llmBaseURL := envOrDefault("LLM_BASE_URL", "http://localhost:11434/v1") // Default to Ollama's local OpenAI-compatible endpoint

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

	// ── Activity instances (dependency injection) ─────────────────────────────
	// For Ollama to work without errors, we pass a dummy string for the API key if it's empty
	if openaiKey == "" {
		openaiKey = "ollama"
	}
	llmActs := activities.NewLLMActivities(openaiKey, llmBaseURL, llmModel, store)
	actionActs := activities.NewActionActivities(store, workDir)
	checkActs := activities.NewCheckpointActivities(store, workDir, tc)

	// ── Worker ────────────────────────────────────────────────────────────────
	w := worker.New(tc, wf.TaskQueue, worker.Options{})

	// Register Workflow
	w.RegisterWorkflow(wf.AgentWorkflow)

	// Register Activities (method-style registration binds the receiver)
	w.RegisterActivity(llmActs.LLMActivity)
	w.RegisterActivity(actionActs.ActionActivity)
	w.RegisterActivity(checkActs.CheckpointActivity)

	// ── Start + graceful shutdown ─────────────────────────────────────────────
	log.Printf("⏳ time-traveler worker starting — polling queue: %s", wf.TaskQueue)
	log.Printf("   Temporal: %s | LLM: %s | WorkDir: %s", temporalAddr, llmModel, workDir)

	if err := w.Start(); err != nil {
		log.Fatalf("worker failed to start: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutting down worker...")
	w.Stop()
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("required env var %s is not set", key)
	}
	return v
}
