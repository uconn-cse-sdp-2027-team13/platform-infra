# shellcheck shell=bash
# Runtime state shared by the interactive launcher and its teardown.

# shellcheck source=demo-common.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/demo-common.sh"

DEMO_STATE="$REPO_ROOT/target/interactive-demo"
DEMO_LOCK="$DEMO_STATE.lock"
DEMO_SOCKET="orchestrator-demo-$(printf '%s' "$REPO_ROOT" | cksum | awk '{print $1}')"
WORKLOAD_SELECTOR='job_id,attempt'

info() { printf '%s\n' "$*"; }
success() { info "$@"; }
error() { printf '%s\n' "$*" >&2; }

demo_tmux() {
    tmux -L "$DEMO_SOCKET" -f /dev/null "$@"
}

lock_demo() {
    mkdir -p "$REPO_ROOT/target"
    if ! mkdir "$DEMO_LOCK" 2>/dev/null; then
        error "A demo start or teardown is already in progress ($DEMO_LOCK)."
        exit 1
    fi
}

is_demo_java() {
    local pid=$1 command
    command=$(ps -ww -p "$pid" -o args= 2>/dev/null) || return 1
    [[ "$command" == *" -Dlocal.demo.run=${DEMO_RUN_ID} -jar "* ]]
}

stop_demo_java() {
    local service pid attempt
    local pids=()
    DEMO_RUN_ID=$(cat "$DEMO_STATE/run-id") || return 1
    for service in consumer api status-tracker; do
        if [ -s "$DEMO_STATE/$service.pid" ] &&
            read -r pid < "$DEMO_STATE/$service.pid" &&
            [[ "$pid" =~ ^[1-9][0-9]*$ ]] && is_demo_java "$pid"; then
            kill -TERM "$pid" 2>/dev/null || true
            pids+=("$pid")
        fi
    done
    for pid in ${pids[@]+"${pids[@]}"}; do
        for ((attempt = 0; attempt < 10; attempt++)); do
            is_demo_java "$pid" || break
            sleep 1
        done
        if is_demo_java "$pid"; then
            kill -KILL "$pid" 2>/dev/null || ! is_demo_java "$pid" || return 1
        fi
    done
}

teardown_demo() {
    local failed=0 namespace project
    [ -d "$DEMO_STATE" ] || return 0

    # Stop dispatch and submissions before deleting workload Jobs.
    if [ -s "$DEMO_STATE/run-id" ]; then
        stop_demo_java || failed=1
    fi
    if command -v tmux >/dev/null && demo_tmux has-session -t live 2>/dev/null; then
        demo_tmux kill-server || failed=1
    fi

    if [ -s "$DEMO_STATE/namespace" ]; then
        namespace=$(cat "$DEMO_STATE/namespace")
        if kubectl --kubeconfig "$DEMO_STATE/kubeconfig" --namespace "$namespace" \
            delete jobs.batch --selector "$WORKLOAD_SELECTOR" --ignore-not-found \
            --cascade=foreground --timeout=60s --request-timeout=60s; then
            rm -f "$DEMO_STATE/namespace"
        else
            failed=1
        fi
    fi

    if [ -s "$DEMO_STATE/compose-project" ]; then
        project=$(cat "$DEMO_STATE/compose-project")
        if COMPOSE_PROJECT_NAME="$project" "$SCRIPT_DIR/local-dev-down.sh" --volumes; then
            rm -f "$DEMO_STATE/compose-project"
        else
            failed=1
        fi
    fi

    if [ "$failed" -ne 0 ]; then
        error "Demo cleanup was incomplete. Run $SCRIPT_DIR/demo-down.sh again to retry."
        return 1
    fi
    rm -rf -- "$DEMO_STATE"
}
