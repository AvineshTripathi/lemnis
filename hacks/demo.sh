#!/bin/bash
# hacks/demo.sh - A full walkthrough of Time-Traveler features

set -e
source "$(dirname "$0")/utils.sh"

check_server

log "Starting the Time-Traveler Demo..."

# 1. Start a run
log "STEP 1: Starting a new agent task"
./hacks/run.sh "Calculate the 10th Fibonacci number and write it to fib.py"
WID=$(cat "$(dirname "$0")/.latest_workflow_id")

# 2. Wait and check timeline
log "STEP 2: Waiting for agent to finish the first step..."
MAX_RETRIES=10
RETRY_COUNT=0
while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    ./hacks/timeline.sh "$WID" > .timeline_output
    if grep -q "ID: " .timeline_output; then
        log "First step detected!"
        break
    fi
    log "Waiting... ($RETRY_COUNT/$MAX_RETRIES)"
    sleep 5
    RETRY_COUNT=$((RETRY_COUNT+1))
done

if [ $RETRY_COUNT -eq $MAX_RETRIES ]; then
    error "Agent is too slow. Demo timed out."
    exit 1
fi

# 3. Pause
log "STEP 3: Pausing execution mid-flight"
./hacks/pause.sh "$WID"
sleep 2

# 4. Resume
log "STEP 4: Resuming execution"
./hacks/resume.sh "$WID"
sleep 5

# 5. Get timeline again
log "STEP 5: Checking progress after resume"
./hacks/timeline.sh "$WID" > .timeline_output
cat .timeline_output

# 6. Rewind
log "STEP 6: Uh oh, let's time-travel!"
# We rewind to our app-level event_id=1 (the initial checkpoint saved at
# workflow start). The engine now looks up the real Temporal
# WorkflowTaskCompleted event ID from the checkpoint record and passes
# that to Temporal's ResetWorkflowExecution API.
#
# If you want to rewind to a mid-run checkpoint, use any event_id that
# appears in the timeline output (e.g. event 6 for the checkpoint after
# the first OBSERVE step).
log "Rewinding to initial checkpoint (event 1) with a language correction"
./hacks/rewind.sh "$WID" 1 "Actually, write the Fibonacci logic in Go instead of Python, and name it fib.go"

log "Demo complete! You can now check the timeline of the NEW run ID printed above."
rm -f .timeline_output

