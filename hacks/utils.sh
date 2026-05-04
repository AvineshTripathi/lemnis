#!/bin/bash
# hacks/utils.sh - Common utilities for demo scripts

API_URL=${LISTEN_ADDR:-"http://localhost:8090"}

function log() {
    echo -e "\033[1;32m[LEMNIS]\033[0m $1"
}

function error() {
    echo -e "\033[1;31m[ERROR]\033[0m $1"
}

function check_server() {
    if ! curl -s "$API_URL/runs" > /dev/null; then
        error "Server not found at $API_URL. Is 'make run-server' running?"
        exit 1
    fi
}
