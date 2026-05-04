#!/bin/bash
# hacks/demo-repo.sh - A demo of git-integrated time travel
set -e
source "$(dirname "$0")/utils.sh"

check_server

log "Starting the GitHub Repo Time-Travel Demo..."

# 1. Start a run that involves multiple git steps
log "STEP 1: Starting a task to build a small repo"
./hacks/run.sh "Create a file named app.go with a hello world main function inside ~/script/testing(create the dir if not exists), then git init, then git add it, and finally git commit it with message 'initial version'"
WID=$(cat "$(dirname "$0")/.latest_workflow_id")

# 2. Wait for the agent to perform the initial steps
log "STEP 2: Waiting for the agent to reach the git steps..."
MAX_RETRIES=15
RETRY_COUNT=0
while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    ./hacks/timeline.sh "$WID" > .timeline_output
    if grep -q "git_commit" .timeline_output; then
        log "Agent is about to commit or has just committed!"
        break
    fi
    log "Waiting... ($RETRY_COUNT/$MAX_RETRIES)"
    sleep 5
    RETRY_COUNT=$((RETRY_COUNT+1))
done

log "Current Timeline:"
cat .timeline_output

# 3. Identify the rewind target
# We want to rewind to just BEFORE the git_commit.
# Looking at the timeline, find the Event ID of the OBSERVE step for 'git add' 
# or the THINK step just before 'git_commit'.
TARGET_ID=$(grep -B 2 "git_commit" .timeline_output | grep "ID: " | head -n 1 | awk -F'ID: ' '{print $2}' | cut -d')' -f1)

if [ -z "$TARGET_ID" ]; then
    log "Could not find git_commit in timeline. Rewinding to event 5 (standard start of ReAct loop)."
    TARGET_ID=5
fi

log "STEP 3: Rewinding to event $TARGET_ID (before the commit)"
log "We will tell the agent to add a README before it finishes the commit."

./hacks/rewind.sh "$WID" "$TARGET_ID" "Wait! Before you commit, please also create a README.md file with a project description, add it, and then commit BOTH files together."

log "Demo complete! The agent has been rewound."
log "Use './hacks/timeline.sh $WID' to see it now create the README and include it in the commit."
# rm -f .timeline_output
