#!/bin/bash
# hacks/signal.sh - Send a custom signal to a workflow

set -e
source "$(dirname "$0")/utils.sh"

WORKFLOW_ID=${1:-$(cat "$(dirname "$0")/.latest_workflow_id" 2>/dev/null)}
SIGNAL=$2
PAYLOAD=$3

if [ -z "$WORKFLOW_ID" ] || [ -z "$SIGNAL" ]; then
    echo "Usage: $0 [workflow_id] [signal_name] [json_payload]"
    echo "Example: $0 my-workflow human_correction '{\"correction\": \"stop now\"}'"
    exit 1
fi

check_server

log "Sending signal '$SIGNAL' to $WORKFLOW_ID..."
curl -s -X POST "$API_URL/runs/$WORKFLOW_ID/signal" \
    -H "Content-Type: application/json" \
    -d "{
        \"signal\": \"$SIGNAL\",
        \"payload\": ${PAYLOAD:-"{}"}
    }"
echo -e "\n"
log "Signal sent."
