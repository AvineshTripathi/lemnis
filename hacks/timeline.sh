#!/bin/bash
# hacks/timeline.sh - Fetch the timeline for a run

set -e
source "$(dirname "$0")/utils.sh"

WORKFLOW_ID=${1:-$(cat "$(dirname "$0")/.latest_workflow_id" 2>/dev/null)}

if [ -z "$WORKFLOW_ID" ]; then
    error "No Workflow ID provided and no .latest_workflow_id found."
    exit 1
fi

check_server

log "Fetching timeline for $WORKFLOW_ID..."

# Fetch and format with jq if available, otherwise raw
if command -v jq >/dev/null 2>&1; then
    curl -s "$API_URL/runs/$WORKFLOW_ID/timeline" | jq -r '
        "Status: \(.status) (Source: \(.source))\n",
        ((.steps // [])[] | "[\(.timestamp | sub("\\..*"; "Z"))] \(.step_type) (ID: \(.event_id)): \(.content)"),
        (if (.forks // []) | length > 0 then "\nForks:\n" + (.forks[] | "  -> Forked to \(.new_run_id) at event \(.branched_from_event_id)") else empty end)
    '
else
    curl -s "$API_URL/runs/$WORKFLOW_ID/timeline"
fi
