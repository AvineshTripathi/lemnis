# Lemnis: Active Agentic Control Plane

> **Git for AI Execution.** Treat your agent's lifecycle as a branching, version-controlled state machine.

Lemnis is a durable execution control plane for AI agents built on top of [Temporal](https://temporal.io/). It solves the "black box" penalty of AI agents by providing active observability, deterministic replay with zero redundant LLM calls, and real-time Human-in-the-Loop (HITL) overrides.

If your agent hallucinates at step 4 of 10, you don't have to restart from scratch. You can **pause, rewind to step 3, inject a correction, and fork a new reality**.

## Architecture Overview

- **Agent Brain (Workflow)**: The ReAct loop runs inside a durable Temporal Workflow. It is fully decoupled from actual side effects. It emits *Intents*.
- **Interception (Activities)**: Intents are routed through generic Temporal Activities (e.g., `code_exec`, `file_write`, `api_call`).
- **State Checkpoints**: Every step is check-pointed in PostgreSQL. File system operations are backed by Git snapshots tied to Temporal Event IDs.
- **Time-Travel Engine**: Reset a workflow to a past Event ID, sync the file system (`git checkout`), and replay history deterministically using the Activity Cache.

---

## Prerequisites

- [Go](https://golang.org/doc/install) 1.22+
- [Docker & Docker Compose](https://docs.docker.com/compose/install/) (for Temporal and PostgreSQL)
- OpenAI API Key

---

## Getting Started

### 1. Start Infrastructure

Start the local Temporal Server, Temporal Web UI, and PostgreSQL database:

```bash
make up
```

- **Temporal UI**: http://localhost:8080

### 2. Start the Control Plane

You need two terminal windows to run the Worker and the API Server.

**Terminal 1: Start the Temporal Worker**
This process runs the agent workflows and executes activities (including calling the LLM). By default, it uses a local Ollama instance running `llama3.2`.

```bash
# Ensure Ollama is running: ollama run llama3.2
make run-worker
```

**Terminal 2: Start the REST API Server**
This exposes the HTTP endpoints to interact with the control plane and time-travel engine.

```bash
make run-server
```

---

## API Usage Guide

The Control Plane exposes a REST API at `http://localhost:8090`.

### 1. Start a New Agent Run

Trigger a new ReAct agent workflow:

```bash
curl -X POST http://localhost:8090/runs \
  -H "Content-Type: application/json" \
  -d '{
    "agent_id": "demo-agent-1",
    "task": "Write a python script that calculates the fibonacci sequence and save it to fib.py",
    "max_steps": 10
  }'
```

**Response:**
```json
{
  "run_id": "abc123xx-...",
  "status": "RUNNING",
  "workflow_id": "..."
}
```

### 2. View the Agent's Timeline

See exactly what the agent has done, including its thought process and tool execution results. Note down the `event_id` if you want to rewind.

```bash
http://localhost:8090/runs/e74568bf-06c9-412f-ba44-755fdd063ea7/timeline
# Replace {workflow_id} with the ID returned from the start command
curl http://localhost:8090/runs/{workflow_id}/timeline
```

### 3. Rewind & Inject a Correction (Time-Travel)

If you notice a hallucination or mistake (e.g., at event ID 12), you can rewind to the last good state (e.g., event ID 10) and steer the agent.

```bash
curl -X POST http://localhost:8090/runs/{workflow_id}/rewind \
  -H "Content-Type: application/json" \
  -d '{
    "target_event_id": 10,
    "correction": "Wait, use Go instead of Python for this task.",
    "reason": "performance constraints",
    "operator": "alice"
  }'
```

**What happens under the hood:**
1. The engine kills the current run.
2. It resets the Temporal Workflow to event 10.
3. It syncs the filesystem to match event 10 using git.
4. It injects a Human Correction signal into the agent's context window.
5. The agent resumes from event 10, bypassing the previous mistake, with **0 redundant LLM calls** for steps 1-10.

### 4. Pause / Resume Execution

```bash
# Pause the workflow before the next step
curl -X POST http://localhost:8090/runs/{workflow_id}/pause

# Resume the workflow
curl -X POST http://localhost:8090/runs/{workflow_id}/resume
```

---

## Clean Up

To stop all services and remove the databases:

```bash
make down
```

To remove generated binaries:

```bash
make clean
```