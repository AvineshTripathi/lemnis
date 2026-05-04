#!/bin/bash
# hacks/run.sh - Start a new agent run

set -e
source "$(dirname "$0")/utils.sh"

TASK=${1:-"Research the latest Go release and write a summary to go_summary.md"}
AGENT_ID=${2:-"demo-agent"}

check_server

log "Starting new run for task: '$TASK'..."

RESPONSE=$(curl -s -X POST "$API_URL/runs" \
    -H "Content-Type: application/json" \
    -d "{
        \"agent_id\": \"$AGENT_ID\",
        \"task\": \"$TASK\",
        \"max_steps\": 10
    }")

if command -v jq >/dev/null 2>&1; then
    WORKFLOW_ID=$(echo "$RESPONSE" | jq -r '.workflow_id')
    RUN_ID=$(echo "$RESPONSE" | jq -r '.run_id')
else
    WORKFLOW_ID=$(echo "$RESPONSE" | grep -o '"workflow_id":"[^"]*' | cut -d'"' -f4)
    RUN_ID=$(echo "$RESPONSE" | grep -o '"run_id":"[^"]*' | cut -d'"' -f4)
fi

if [ -n "$WORKFLOW_ID" ]; then
    log "Run started successfully!"
    echo "----------------------------------------"
    echo "Workflow ID: $WORKFLOW_ID"
    echo "Run ID:      $RUN_ID"
    echo "----------------------------------------"
    echo "$WORKFLOW_ID" > "$(dirname "$0")/.latest_workflow_id"
    echo "Stored Workflow ID in .latest_workflow_id"
else
    error "Failed to start run: $RESPONSE"
fi
