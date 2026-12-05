#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=demo-session.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/demo-session.sh"

usage() {
    cat <<'USAGE'
Usage: demo-interactive.sh [--skip-build] [--detach]

Start the local stack and open the interactive tmux dashboard.
  --skip-build   Use the existing orchestrator JARs and batch-workload:local image
  --detach       Start the dashboard and print its tmux attach command
  --help         Show this help
USAGE
}

SKIP_BUILD=false
DETACH=false
for option in "$@"; do
    case "$option" in
        --skip-build) SKIP_BUILD=true ;;
        --detach) DETACH=true ;;
        -h|--help) usage; exit 0 ;;
        *) error "Unknown option: $option"; usage >&2; exit 2 ;;
    esac
done

for command in tmux curl jq; do
    if ! command -v "$command" >/dev/null; then
        error "Install $command before running the interactive demo."
        exit 1
    fi
done
if [ "$DETACH" = false ] && [ ! -t 0 ]; then
    error "Run from a terminal or pass --detach."
    exit 1
fi

K8S_NAMESPACE="${K8S_NAMESPACE:-orchestrator-demo}"
API_PORT="${API_PORT:-8080}"
if [[ ! "$K8S_NAMESPACE" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]] || [ "${#K8S_NAMESPACE}" -gt 63 ]; then
    error "K8S_NAMESPACE must be a valid Kubernetes namespace name."
    exit 2
fi
if [[ ! "$API_PORT" =~ ^[1-9][0-9]{0,4}$ ]] || [ "$API_PORT" -gt 65535 ]; then
    error "API_PORT must be between 1 and 65535."
    exit 2
fi
export API_HOST=127.0.0.1 API_PORT K8S_NAMESPACE
export DEMO_API_URL="http://$API_HOST:$API_PORT"
lock_demo
trap 'rmdir -- "$DEMO_LOCK"' EXIT
if [ -e "$DEMO_STATE" ] || demo_tmux has-session -t live 2>/dev/null; then
    error "A demo already exists. Attach with tmux -L $DEMO_SOCKET attach -t live or run demo-down.sh."
    exit 1
fi
if curl --noproxy '*' --silent --max-time 1 --output /dev/null "$DEMO_API_URL/health"; then
    error "An HTTP service is already listening on $API_HOST:$API_PORT. Set API_PORT to a free port."
    exit 1
fi
mkdir -m 700 "$DEMO_STATE"
finish_setup() {
    local status=$?
    if [ "$status" -ne 0 ]; then
        error "Demo startup failed. Cleaning up resources started by this launch."
        teardown_demo || true
    fi
    rmdir -- "$DEMO_LOCK"
}
trap finish_setup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

DEMO_RUN_ID="$(date +%s)-$$"
export DEMO_STATE DEMO_RUN_ID
printf '%s\n' "$DEMO_RUN_ID" > "$DEMO_STATE/run-id"

mkdir -p "$LOG_DIR"
check_demo_dependencies
check_demo_java

# Read the same credentials Compose uses, including values from the project's .env.
select_demo_compose_project
compose_config=$(demo_compose config --format json)
export COMPOSE_PROJECT_NAME
COMPOSE_PROJECT_NAME=$(jq -er '.name' <<< "$compose_config")
DB_NAME=$(jq -er '.services.mysql.environment.MYSQL_DATABASE' <<< "$compose_config")
export DB_USER DB_PASSWORD S3_ACCESS_KEY S3_SECRET_KEY
DB_USER=$(jq -er '.services.mysql.environment.MYSQL_USER' <<< "$compose_config")
DB_PASSWORD=$(jq -er '.services.mysql.environment.MYSQL_PASSWORD' <<< "$compose_config")
S3_ACCESS_KEY=${S3_ACCESS_KEY:-$(jq -er '.services.rustfs.environment.RUSTFS_ACCESS_KEY' <<< "$compose_config")}
S3_SECRET_KEY=${S3_SECRET_KEY:-$(jq -er '.services.rustfs.environment.RUSTFS_SECRET_KEY' <<< "$compose_config")}
unset compose_config

DB_HOST=127.0.0.1
DB_PORT=3306
export JDBC_URL="jdbc:mysql://${DB_HOST}:${DB_PORT}/${DB_NAME}"
export REDIS_HOST=127.0.0.1 REDIS_PORT=6379 REDIS_URI=redis://127.0.0.1:6379
export STATS_CONSUMER_GROUP="${REDIS_GROUP:-${REDIS_CONSUMER_GROUP:-orchestrator-consumers}}"
export S3_ENDPOINT="${S3_ENDPOINT:-http://127.0.0.1:9000}"
export S3_BUCKET="${S3_BUCKET:-job-files}" S3_REGION="${S3_REGION:-us-east-1}"

# Pin the Kubernetes target for Java clients, panes, and a later teardown.
K8S_CONTEXT=$(kubectl config current-context)
(umask 077; kubectl --context "$K8S_CONTEXT" config view --minify --flatten --raw > "$DEMO_STATE/kubeconfig")
export KUBECONFIG="$DEMO_STATE/kubeconfig"
configure_demo_cluster
export WORKLOAD_JDBC_URL WORKLOAD_S3_ENDPOINT
export WORKLOAD_IMAGE=batch-workload:local

build_demo_artifacts
check_demo_jars consumer status-tracker api
load_demo_image

printf '%s\n' "$COMPOSE_PROJECT_NAME" > "$DEMO_STATE/compose-project"
start_demo_backing
migrate_demo_database

namespace_resource=$(kubectl get namespace "$K8S_NAMESPACE" --ignore-not-found -o name --request-timeout=10s)
if [ -z "$namespace_resource" ]; then
    kubectl create namespace "$K8S_NAMESPACE" --request-timeout=10s
fi
printf '%s\n' "$K8S_NAMESPACE" > "$DEMO_STATE/namespace"

export JAVA_CMD ORCH_DIR WORKLOAD_SELECTOR
pane_script="$SCRIPT_DIR/demo-panes.sh"
demo_tmux new-session -d -x 180 -y 54 -s live -n Demo "$BASH" --noprofile --norc
demo_tmux set-option -w -t live remain-on-exit on
demo_tmux set-option -w -t live pane-border-status top
demo_tmux set-option -w -t live pane-border-format '#{pane_title}#{?pane_dead, (exited),}'
demo_tmux set-option -g mouse on
demo_tmux respawn-pane -k -t live "$BASH" "$pane_script" cluster

for role in consumer status-tracker api telemetry control; do
    pane=$(demo_tmux split-window -d -P -F '#{pane_id}' -t live "$BASH" "$pane_script" "$role" "${consumer_pane:-}")
    case "$role" in
        consumer) consumer_pane=$pane ;;
        api) api_pane=$pane ;;
        control) control_pane=$pane ;;
    esac
    demo_tmux select-layout -t live tiled >/dev/null
done
demo_tmux select-pane -t "$control_pane"

for ((attempt = 0; attempt < 30; attempt++)); do
    if curl --noproxy '*' --fail --silent --max-time 1 "$DEMO_API_URL/health" >/dev/null; then
        break
    fi
    if [ "$(demo_tmux display-message -p -t "$api_pane" '#{pane_dead}')" = 1 ]; then
        demo_tmux capture-pane -p -t "$api_pane" >&2
        error "The demo API exited during startup."
        exit 1
    fi
    sleep 1
done
if [ "$attempt" -eq 30 ]; then
    error "Timed out waiting for the demo API at $DEMO_API_URL."
    demo_tmux capture-pane -p -t "$api_pane" >&2
    exit 1
fi
if [[ "$(demo_tmux list-panes -t live -F '#{pane_dead}')" == *1* ]]; then
    error "A dashboard pane exited during startup. Capturing its output."
    for pane in $(demo_tmux list-panes -t live -F '#{pane_id}'); do
        if [ "$(demo_tmux display-message -p -t "$pane" '#{pane_dead}')" = 1 ]; then
            demo_tmux capture-pane -p -t "$pane" >&2
        fi
    done
    exit 1
fi

rmdir -- "$DEMO_LOCK"
trap - EXIT HUP INT TERM
if [ "$DETACH" = true ]; then
    info "Attach with tmux -L $DEMO_SOCKET attach -t live"
else
    TMUX='' demo_tmux attach -t live
fi
