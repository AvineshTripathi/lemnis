#!/bin/bash
# hacks/pause.sh - Pause a running workflow

set -e
source "$(dirname "$0")/utils.sh"

WORKFLOW_ID=${1:-$(cat "$(dirname "$0")/.latest_workflow_id" 2>/dev/null)}

if [ -z "$WORKFLOW_ID" ]; then
    error "No Workflow ID provided."
    exit 1
fi

check_server

log "Pausing $WORKFLOW_ID..."
curl -s -X POST "$API_URL/runs/$WORKFLOW_ID/pause"
echo -e "\n"
log "Workflow will pause at the next step boundary."
