# 🕒 Lemnis Demo Hacks

This directory contains a set of helper scripts to demonstrate the core features of the Lemnis Control Plane.

## 🚀 Getting Started

1.  **Start the Infrastructure**:
    ```bash
    make up
    ```

2.  **Run the Worker**: (Requires `OPENAI_API_KEY`)
    ```bash
    make run-worker
    ```

3.  **Run the Control Plane Server**:
    ```bash
    make run-server
    ```

## 🛠 Available Scripts

| Script | Description | Usage |
| :--- | :--- | :--- |
| `run.sh` | Starts a new agent run | `./hacks/run.sh "Task description"` |
| `timeline.sh` | Shows the step history & forks | `./hacks/timeline.sh [workflow_id]` |
| `pause.sh` | Halts execution at next step | `./hacks/pause.sh [workflow_id]` |
| `resume.sh` | Continues a paused run | `./hacks/resume.sh [workflow_id]` |
| `rewind.sh` | Time-travel to a prior event | `./hacks/rewind.sh [wid] [eid] "Correction"` |
| `signal.sh` | Send custom signals | `./hacks/signal.sh [wid] [name] [payload]` |
| `demo.sh` | **Full end-to-end walkthrough** | `./hacks/demo.sh` |

## 🕹 Example Flow

1.  **Start a run**:
    ```bash
    ./hacks/run.sh "Write a script to fetch weather for Tokyo"
    ```
    This stores the Workflow ID in `.latest_workflow_id`.

2.  **View the timeline**:
    ```bash
    ./hacks/timeline.sh
    ```

3.  **Time-Travel**:
    If the agent starts going down the wrong path, rewind it:
    ```bash
    ./hacks/rewind.sh "" 5 "Use the OpenWeather API instead of scraping"
    ```
    *Note: Leaving workflow ID empty uses the latest run.*

## 📋 Requirements

- `curl`
- `jq` (optional, for pretty-printing timeline)
- `make`
