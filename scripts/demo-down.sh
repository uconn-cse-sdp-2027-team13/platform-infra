#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=demo-session.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/demo-session.sh"

case "${1:-}" in
    -h|--help)
        printf '%s\n' 'Usage: demo-down.sh' 'Stop the interactive demo, its workload Jobs, and its Compose services and volumes.'
        exit 0
        ;;
    '')
        ;;
    *)
        error "Unknown option: $1"
        exit 2
        ;;
esac

lock_demo
trap 'rmdir -- "$DEMO_LOCK"' EXIT
if [ ! -d "$DEMO_STATE" ]; then
    info "No interactive demo to stop."
    exit 0
fi
teardown_demo
info "Interactive demo stopped."
