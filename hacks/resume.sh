#!/bin/bash
# hacks/resume.sh - Resume a paused workflow

set -e
source "$(dirname "$0")/utils.sh"

WORKFLOW_ID=${1:-$(cat "$(dirname "$0")/.latest_workflow_id" 2>/dev/null)}

if [ -z "$WORKFLOW_ID" ]; then
    error "No Workflow ID provided."
    exit 1
fi

check_server

log "Resuming $WORKFLOW_ID..."
curl -s -X POST "$API_URL/runs/$WORKFLOW_ID/resume"
echo -e "\n"
log "Workflow resumed."
