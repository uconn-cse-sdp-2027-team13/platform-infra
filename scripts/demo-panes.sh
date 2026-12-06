#!/usr/bin/env bash
set -euo pipefail

api_request() {
    local path=$1
    shift
    curl --noproxy '*' --fail --silent --show-error --max-time 30 "$@" "$DEMO_API_URL/api/v1/$path"
}

# These are the labels the scheduler puts on workload Jobs and their pods.
cluster_pane() {
    printf 'Watching workload pods in %s\n' "$K8S_NAMESPACE"
    while true; do
        kubectl --namespace "$K8S_NAMESPACE" get pods --selector "$WORKLOAD_SELECTOR" --watch || true
        sleep 2
    done
}

telemetry_pane() {
    local consumer_pane=$1 stats job_id capacity
    while true; do
        if stats=$(api_request stats); then
            capacity=$(jq -r '.concurrency | "\(.usedSlots)/\(.maxConcurrentJobs) slots used"' <<< "$stats")
            tmux select-pane -t "$consumer_pane" -T "Consumer & Scheduler ($capacity)" || true
            jq -r '
                "[\(.observedAt)] queue backlog=\(.redis.backlog // "unknown") pending=\(.redis.pending // "unknown") DLQ=\(.redis.dlqDepth)",
                "  MySQL jobs: queued=\(.jobs.QUEUED) dispatched=\(.jobs.DISPATCHED) running=\(.jobs.RUNNING) succeeded=\(.jobs.SUCCEEDED) retry=\(.jobs.RETRY_WAIT) dead-lettered=\(.jobs.DEAD_LETTERED)",
                "  Dispatch capacity: \(.concurrency.usedSlots)/\(.concurrency.maxConcurrentJobs) slots used"
            ' <<< "$stats"
            if [ -s "$DEMO_STATE/last-job" ] && read -r job_id < "$DEMO_STATE/last-job"; then
                api_request "jobs/$job_id" | jq -r '
                    "  Latest submission: \(.jobId) \(.state) attempt=\(.attemptCount // 0)",
                    (.fileProgress[] | "    \(.step) read=\(.recordsRead) inserted=\(.recordsInserted) failed=\(.recordsFailed)")
                ' || true
            fi
        fi
        sleep 3
    done
}

show_commands() {
    cat <<'MENU'
1k                 Submit 1,000 synthetic rows
10k                Submit 10,000 synthetic rows
1m                 Submit 1,000,000 synthetic rows
jobs               List recent jobs
status [job-id]    Show state and file progress
attempts [job-id]  Show attempt history
events [job-id]    Show pod events
kill [job-id]      Delete the running pod to demonstrate retry
stats              Show queue and capacity statistics
help               Show commands

Omit the job ID to use your most recent submission.
Ctrl-b d detaches. Run demo-down.sh from another terminal to stop.
MENU
}

submit_job() {
    local count=$1 response job_id
    response=$(api_request jobs -H 'Content-Type: application/json' --data "{\"recordCount\":$count}") || return 1
    job_id=$(jq -er '.jobId' <<< "$response") || return 1
    printf '%s\n' "$job_id" > "$DEMO_STATE/last-job.tmp"
    mv -f "$DEMO_STATE/last-job.tmp" "$DEMO_STATE/last-job"
    jq . <<< "$response"
}

kill_workload_pod() {
    local job_id=$1 pod attempt
    for ((attempt = 0; attempt < 20; attempt++)); do
        pod=$(kubectl --namespace "$K8S_NAMESPACE" get pods \
            --selector "$WORKLOAD_SELECTOR,job_id=$job_id" --field-selector status.phase=Running \
            --request-timeout=5s -o json | jq -r '.items[0].metadata.name // empty') || return 1
        [ -z "$pod" ] || break
        sleep 0.5
    done
    if [ -z "$pod" ]; then
        printf 'No running pod for %s. Check status or try during a larger job.\n' "$job_id"
        return 0
    fi
    kubectl --namespace "$K8S_NAMESPACE" delete pod "$pod" --wait=false --request-timeout=10s
}

control_pane() {
    local action job_id extra path
    show_commands
    while read -r -p 'demo> ' action job_id extra; do
        case "$action" in
            1k) submit_job 1000 || true ;;
            10k) submit_job 10000 || true ;;
            1m) submit_job 1000000 || true ;;
            jobs) api_request 'jobs?size=10' | jq -r '.jobs[] | [.jobId, .state, .fileName] | @tsv' || true ;;
            stats) api_request stats | jq . || true ;;
            help) show_commands ;;
            status|attempts|events|kill)
                if [ -z "$job_id" ] && [ -s "$DEMO_STATE/last-job" ]; then
                    read -r job_id < "$DEMO_STATE/last-job" || true
                fi
                if [[ ! "$job_id" =~ ^[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}$ ]] || [ -n "$extra" ]; then
                    printf 'Use %s <job-id> or submit a job first.\n' "$action"
                    continue
                fi
                case "$action" in
                    kill) kill_workload_pod "$job_id" || true ;;
                    status) api_request "jobs/$job_id" | jq . || true ;;
                    *)
                        path="jobs/$job_id/$action"
                        api_request "$path" | jq . || true
                        ;;
                esac
                ;;
            '') ;;
            *) printf 'Unknown command. Type help for the menu.\n' ;;
        esac
    done
}

case "$1" in
    cluster)
        tmux select-pane -t "$TMUX_PANE" -T 'Kubernetes Cluster'
        cluster_pane
        ;;
    consumer|status-tracker|api)
        case "$1" in
            consumer) title='Consumer & Scheduler' ;;
            status-tracker) title='Status Tracker' ;;
            api) title='HTTP API & Producer' ;;
        esac
        tmux select-pane -t "$TMUX_PANE" -T "$title"
        printf '%s\n' "$$" > "$DEMO_STATE/$1.pid"
        exec "$JAVA_CMD" "-Dlocal.demo.run=$DEMO_RUN_ID" -jar "$ORCH_DIR/$1/target/$1.jar"
        ;;
    telemetry)
        tmux select-pane -t "$TMUX_PANE" -T 'Telemetry & MySQL Progress'
        telemetry_pane "$2"
        ;;
    control)
        tmux select-pane -t "$TMUX_PANE" -T 'Demo Control'
        control_pane
        ;;
esac
