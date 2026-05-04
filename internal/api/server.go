// Package api provides the REST Control Plane for the Lemnis.
//
// Endpoints:
//
//	POST /runs                     — start a new agent workflow
//	GET  /runs                     — list all runs
//	GET  /runs/{id}/timeline       — get step history + forks
//	POST /runs/{id}/rewind         — time-travel to a prior event
//	POST /runs/{id}/signal         — inject an arbitrary signal
//	POST /runs/{id}/pause          — pause execution
//	POST /runs/{id}/resume         — resume paused execution
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.temporal.io/sdk/client"

	"github.com/AvineshTripathi/lemnis/internal/timetravel"
	"github.com/AvineshTripathi/lemnis/internal/workflow"
	"github.com/AvineshTripathi/lemnis/pkg/types"
)

// Server is the HTTP control plane for the Lemnis.
type Server struct {
	router         *chi.Mux
	temporalClient client.Client
	ttEngine       *timetravel.Engine
	store          types.CheckpointStore
}

// New creates and wires a new Server.
func New(tc client.Client, engine *timetravel.Engine, store types.CheckpointStore) *Server {
	s := &Server{
		router:         chi.NewRouter(),
		temporalClient: tc,
		ttEngine:       engine,
		store:          store,
	}
	s.routes()
	return s
}

// Handler returns the underlying http.Handler for use with net/http.
func (s *Server) Handler() http.Handler { return s.router }

// routes wires all HTTP endpoints.
func (s *Server) routes() {
	r := s.router
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(jsonContentType)

	r.Post("/runs", s.startRun)
	r.Get("/runs", s.listRuns)

	r.Route("/runs/{id}", func(r chi.Router) {
		r.Get("/timeline", s.getTimeline)
		r.Post("/rewind", s.rewind)
		r.Post("/signal", s.sendSignal)
		r.Post("/pause", s.pause)
		r.Post("/resume", s.resume)
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// Handlers
// ─────────────────────────────────────────────────────────────────────────────

// startRunRequest is the JSON body for POST /runs.
type startRunRequest struct {
	AgentID  string         `json:"agent_id"`
	Task     string         `json:"task"`
	MaxSteps int            `json:"max_steps"`
	Config   map[string]any `json:"config"`
}

// startRun starts a new agent workflow execution.
//
//	POST /runs
//	Body: {"agent_id":"...", "task":"...", "max_steps":20}
func (s *Server) startRun(w http.ResponseWriter, r *http.Request) {
	var req startRunRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if req.Task == "" {
		writeError(w, http.StatusBadRequest, "task is required")
		return
	}
	if req.AgentID == "" {
		req.AgentID = "default-agent"
	}

	input := types.AgentWorkflowInput{
		AgentID:  req.AgentID,
		Task:     req.Task,
		MaxSteps: req.MaxSteps,
		Config:   req.Config,
	}

	opts := client.StartWorkflowOptions{
		TaskQueue: workflow.TaskQueue,
	}

	we, err := s.temporalClient.ExecuteWorkflow(r.Context(), opts, workflow.AgentWorkflow, input)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to start workflow: "+err.Error())
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{
		"workflow_id": we.GetID(),
		"run_id":      we.GetRunID(),
		"status":      "RUNNING",
	})
}

// listRuns returns a list of recent workflow runs.
// In production this would query Temporal's visibility store.
//
//	GET /runs
func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	// TODO: query Temporal visibility API for run list
	// For now, returns a stub response documenting the expected shape
	writeJSON(w, http.StatusOK, map[string]any{
		"runs": []map[string]any{},
		"note": "integrate with Temporal visibility API or a runs registry",
	})
}

// getTimeline returns the full step history and fork list for a workflow.
//
//	GET /runs/{id}/timeline
//
// Strategy:
//   - If the workflow is still RUNNING, we use Temporal's Query mechanism
//     to get the live in-memory state from the worker.
//   - If the workflow is COMPLETED (or no longer queryable), we fall back to
//     the checkpoint DB, which persisted state after every step. This is the
//     key reason we checkpoint — so completed runs remain fully inspectable.
func (s *Server) getTimeline(w http.ResponseWriter, r *http.Request) {
	workflowID := chi.URLParam(r, "id")
	runID := r.URL.Query().Get("run_id") // optional: target a specific run

	// Describe the workflow to get its status
	desc, err := s.temporalClient.DescribeWorkflowExecution(r.Context(), workflowID, runID)
	if err != nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("workflow %s not found: %v", workflowID, err))
		return
	}

	actualRunID := desc.WorkflowExecutionInfo.Execution.RunId
	status := desc.WorkflowExecutionInfo.Status.String()

	var steps []types.AgentStep
	source := "temporal_query"

	// Try a live Temporal Query first (only works while the workflow is running)
	if queryResp, queryErr := s.temporalClient.QueryWorkflow(r.Context(),
		workflowID, actualRunID, types.QueryGetTimeline); queryErr == nil {
		if decodeErr := queryResp.Get(&steps); decodeErr != nil {
			writeError(w, http.StatusInternalServerError, "failed to decode live timeline: "+decodeErr.Error())
			return
		}
	} else {
		// Workflow is COMPLETED, FAILED, CANCELLED, or otherwise not queryable.
		// Fall back to the checkpoint DB — this is why we checkpoint every step.
		source = "checkpoint_db"
		cp, dbErr := s.store.Latest(workflowID)
		if dbErr != nil {
			writeError(w, http.StatusInternalServerError, "checkpoint DB lookup failed: "+dbErr.Error())
			return
		}
		if cp != nil {
			steps = cp.AgentSteps
		}
	}

	// Always augment with fork history from the DB
	forks, _ := s.store.ListForks(workflowID)

	writeJSON(w, http.StatusOK, map[string]any{
		"workflow_id": workflowID,
		"run_id":      actualRunID,
		"status":      status,
		"source":      source, // tells the caller where the data came from
		"steps":       steps,
		"forks":       forks,
	})
}

// rewindRequest is the JSON body for POST /runs/{id}/rewind.
type rewindRequest struct {
	RunID         string `json:"run_id"`          // optional: target a specific run; defaults to latest
	TargetEventID int64  `json:"target_event_id"` // the last-good event to rewind to
	Correction    string `json:"correction"`      // what the agent should do instead
	Reason        string `json:"reason"`          // why we are rewinding
	Operator      string `json:"operator"`        // who triggered the rewind
}

// rewind triggers the full time-travel sequence: reset → sync → inject.
//
//	POST /runs/{id}/rewind
//	Body: {"target_event_id":43, "correction":"use staging DB", "operator":"alice"}
//
// Works on BOTH running AND completed workflows.
//
// When rewinding a completed workflow:
//   - Temporal's ResetWorkflowExecution API creates a brand-new run starting
//     from target_event_id, even if the original run has status=COMPLETED.
//   - Our checkpoint DB retains all step history after completion, so the
//     git state sync and action cache still work exactly the same way.
//   - You MUST supply run_id if the workflow has been rewound before (multiple
//     runs on the same workflow_id), otherwise we default to the latest run.
func (s *Server) rewind(w http.ResponseWriter, r *http.Request) {
	workflowID := chi.URLParam(r, "id")

	var req rewindRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}
	if req.TargetEventID == 0 {
		writeError(w, http.StatusBadRequest, "target_event_id is required")
		return
	}
	if req.Correction == "" {
		writeError(w, http.StatusBadRequest, "correction is required")
		return
	}

	// Resolve the run ID.
	// If the caller supplied a specific run_id, use it (precise targeting).
	// Otherwise, fall back to DescribeWorkflowExecution (returns the latest run).
	// DescribeWorkflowExecution works on COMPLETED workflows — Temporal keeps
	// the execution record in its visibility store even after completion.
	runID := req.RunID
	if runID == "" {
		var err error
		runID, err = s.getCurrentRunID(r.Context(), workflowID)
		if err != nil {
			writeError(w, http.StatusNotFound, "workflow not found: "+err.Error())
			return
		}
	}

	correction := types.HumanCorrection{
		TargetEventID: req.TargetEventID,
		CorrectedStep: req.Correction,
		Operator:      req.Operator,
		Reason:        req.Reason,
	}

	fork, err := s.ttEngine.Rewind(workflowID, runID, req.TargetEventID, correction)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "rewind failed: "+err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":        "rewound",
		"fork":          fork,
		"new_run_id":    fork.NewRunID,
		"branched_from": fork.BranchedFromEventID,
	})
}

// sendSignal injects an arbitrary Temporal signal into a running workflow.
//
//	POST /runs/{id}/signal
//	Body: {"signal":"human_correction", "payload":{...}}
func (s *Server) sendSignal(w http.ResponseWriter, r *http.Request) {
	workflowID := chi.URLParam(r, "id")

	var req struct {
		Signal  string `json:"signal"`
		Payload any    `json:"payload"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	err := s.temporalClient.SignalWorkflow(r.Context(), workflowID, "", req.Signal, req.Payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "signal failed: "+err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "signal_sent", "signal": req.Signal})
}

// pause sends the pause signal to halt execution at the next step boundary.
//
//	POST /runs/{id}/pause
func (s *Server) pause(w http.ResponseWriter, r *http.Request) {
	workflowID := chi.URLParam(r, "id")
	if err := s.temporalClient.SignalWorkflow(r.Context(), workflowID, "", types.SignalPause, nil); err != nil {
		writeError(w, http.StatusInternalServerError, "pause signal failed: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "pausing", "workflow_id": workflowID})
}

// resume sends the resume signal to continue a paused workflow.
//
//	POST /runs/{id}/resume
func (s *Server) resume(w http.ResponseWriter, r *http.Request) {
	workflowID := chi.URLParam(r, "id")
	if err := s.temporalClient.SignalWorkflow(r.Context(), workflowID, "", types.SignalResume, nil); err != nil {
		writeError(w, http.StatusInternalServerError, "resume signal failed: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "resumed", "workflow_id": workflowID})
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

// getCurrentRunID fetches the most recent run ID for a workflow.
// Works for both RUNNING and COMPLETED workflows — Temporal's DescribeWorkflowExecution
// returns the execution record from the visibility store regardless of status.
func (s *Server) getCurrentRunID(ctx context.Context, workflowID string) (string, error) {
	resp, err := s.temporalClient.DescribeWorkflowExecution(ctx, workflowID, "" /* latest run */)
	if err != nil {
		return "", fmt.Errorf("DescribeWorkflowExecution failed (workflow may not exist): %w", err)
	}
	return resp.WorkflowExecutionInfo.Execution.RunId, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func jsonContentType(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		next.ServeHTTP(w, r)
	})
}
