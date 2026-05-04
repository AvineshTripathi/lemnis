#!/bin/bash
# hacks/rewind.sh - Time-travel back to a specific event

set -e
source "$(dirname "$0")/utils.sh"

WORKFLOW_ID=${1:-$(cat "$(dirname "$0")/.latest_workflow_id" 2>/dev/null)}
EVENT_ID=$2
CORRECTION=$3

if [ -z "$WORKFLOW_ID" ] || [ -z "$EVENT_ID" ] || [ -z "$CORRECTION" ]; then
    echo "Usage: $0 [workflow_id] [event_id] [correction_text]"
    echo "Example: $0 my-workflow 5 'Actually, use the staging environment'"
    exit 1
fi

check_server

log "Rewinding $WORKFLOW_ID to event $EVENT_ID..."
log "Correction: '$CORRECTION'"

RESPONSE=$(curl -s -X POST "$API_URL/runs/$WORKFLOW_ID/rewind" \
    -H "Content-Type: application/json" \
    -d "{
        \"target_event_id\": $EVENT_ID,
        \"correction\": \"$CORRECTION\",
        \"operator\": \"$(whoami)\",
        \"reason\": \"Manual intervention via hack script\"
    }")

if echo "$RESPONSE" | grep -q '"status":"rewound"'; then
    if command -v jq >/dev/null 2>&1; then
        NEW_RUN_ID=$(echo "$RESPONSE" | jq -r '.new_run_id')
    else
        NEW_RUN_ID=$(echo "$RESPONSE" | grep -o '"new_run_id":"[^"]*' | cut -d'"' -f4)
    fi
    log "Time-travel successful!"
    echo "----------------------------------------"
    echo "New Run ID: $NEW_RUN_ID"
    echo "----------------------------------------"
else
    error "Rewind failed: $RESPONSE"
fi
