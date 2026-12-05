#!/usr/bin/env bash
# ==============================================================================
# demo-walking-skeleton.sh
#
# End-to-End Walking Skeleton Demonstration Script (INFRA-3)
#
# Orchestrates and validates the entire Phase 1 queue-based batch processing flow:
#   1. Pre-flight verification (Docker, Kubernetes, Java 17+, Maven).
#   2. Backing infrastructure readiness (MySQL 8, Redis 7, RustFS S3).
#   3. Database schema migration verification.
#   4. Workload container image build (batch-workload:local).
#   5. Orchestrator service fat JAR builds (consumer, producer, status-tracker).
#   6. Background service activation (status-tracker & consumer).
#   7. One-shot synthetic CSV generation and S3 upload via producer.
#   8. Real-time Kubernetes job execution, pod lifecycle tracking, and DB assertions.
# ==============================================================================

set -euo pipefail

# ------------------------------------------------------------------------------
# Colors & Formatting
# ------------------------------------------------------------------------------
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m' # No Color

info()    { echo -e "${CYAN}[INFO]${NC} $*"; }
success() { echo -e "${GREEN}[SUCCESS]${NC} $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC} $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; }
header()  {
    echo -e "\n${BOLD}${BLUE}====================================================================${NC}"
    echo -e "${BOLD}${BLUE} $*${NC}"
    echo -e "${BOLD}${BLUE}====================================================================${NC}"
}

# ------------------------------------------------------------------------------
# Configuration & Arguments
# ------------------------------------------------------------------------------
# shellcheck source=demo-common.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/demo-common.sh"

# Defaults
RECORD_COUNT=1000
COMPARE_RECORDS=""
TIMEOUT_SECONDS=120
SKIP_BUILD=false
KEEP_SERVICES=false
K8S_NAMESPACE="${K8S_NAMESPACE:-default}"

# MySQL / Redis / S3 settings
DB_HOST="${DB_HOST:-127.0.0.1}"
DB_PORT="${DB_PORT:-3306}"
DB_USER="${DB_USER:-app}"
DB_PASSWORD="${DB_PASSWORD:-local-app-password}"
DB_NAME="${DB_NAME:-app}"
JDBC_URL="jdbc:mysql://${DB_HOST}:${DB_PORT}/${DB_NAME}"

REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_DLQ_STREAM="${REDIS_DLQ_STREAM:-jobs:dlq}"

S3_ENDPOINT="${S3_ENDPOINT:-http://127.0.0.1:9000}"
S3_BUCKET="${S3_BUCKET:-job-files}"
S3_ACCESS_KEY="${S3_ACCESS_KEY:-local-rustfs}"
S3_SECRET_KEY="${S3_SECRET_KEY:-local-rustfs-password}"
S3_REGION="${S3_REGION:-us-east-1}"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

End-to-End Walking Skeleton Demonstration Script (INFRA-3)

Options:
  --records <num>       Number of synthetic records to generate (default: 1000)
  --compare-records <num>
                        Run a larger CSV next and check the M4 memory target
  --timeout <seconds>   Maximum seconds to wait for job completion (default: 120)
  --skip-build          Skip Maven builds and Docker image build if already built
  --keep-services       Keep consumer and status-tracker running after demo finishes
  -h, --help            Show this help message and exit
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --records)
            RECORD_COUNT="$2"
            shift 2
            ;;
        --compare-records)
            COMPARE_RECORDS="$2"
            shift 2
            ;;
        --timeout)
            TIMEOUT_SECONDS="$2"
            shift 2
            ;;
        --skip-build)
            SKIP_BUILD=true
            shift
            ;;
        --keep-services)
            KEEP_SERVICES=true
            shift
            ;;
        -h|--help)
            usage
            ;;
        *)
            error "Unknown argument: $1"
            usage
            ;;
    esac
done

if [[ ! "$RECORD_COUNT" =~ ^[1-9][0-9]*$ ]]; then
    error "--records must be a positive integer."
    exit 1
fi
RECORD_COUNTS=("$RECORD_COUNT")
if [ -n "$COMPARE_RECORDS" ]; then
    if [[ ! "$COMPARE_RECORDS" =~ ^[1-9][0-9]*$ ]] || [ "$COMPARE_RECORDS" -le "$RECORD_COUNT" ]; then
        error "--compare-records must be larger than --records."
        exit 1
    fi
    RECORD_COUNTS+=("$COMPARE_RECORDS")
fi

# Background PIDs for cleanup
TRACKER_PID=""
CONSUMER_PID=""

cleanup() {
    local exit_code=$?
    if [ "$KEEP_SERVICES" = false ]; then
        if [ -n "$CONSUMER_PID" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
            info "Stopping background consumer (PID $CONSUMER_PID)..."
            kill "$CONSUMER_PID" 2>/dev/null || true
        fi
        if [ -n "$TRACKER_PID" ] && kill -0 "$TRACKER_PID" 2>/dev/null; then
            info "Stopping background status tracker (PID $TRACKER_PID)..."
            kill "$TRACKER_PID" 2>/dev/null || true
        fi
    else
        warn "Background services left running as requested (--keep-services)."
        [ -n "$CONSUMER_PID" ] && info "Consumer PID: $CONSUMER_PID (log: $LOG_DIR/consumer.log)"
        [ -n "$TRACKER_PID" ] && info "Status Tracker PID: $TRACKER_PID (log: $LOG_DIR/status-tracker.log)"
    fi

    if [ $exit_code -ne 0 ]; then
        error "Demo failed with exit code $exit_code. Inspect logs in $LOG_DIR"
    fi
}
trap cleanup EXIT INT TERM

# ------------------------------------------------------------------------------
# 1. Pre-Flight Verification
# ------------------------------------------------------------------------------
header "Step 1: Pre-Flight Verification"

mkdir -p "$LOG_DIR"

check_demo_dependencies
K8S_CONTEXT=$(kubectl config current-context)
configure_demo_cluster
if [ -n "$COMPARE_RECORDS" ] && ! kubectl --context "$K8S_CONTEXT" get --raw \
        "/apis/metrics.k8s.io/v1beta1/namespaces/$K8S_NAMESPACE/pods" >/dev/null; then
    error "The M4 comparison requires access to the Kubernetes Pod Metrics API."
    exit 1
fi
check_demo_java

header "Step 2: Starting Backing Services (MySQL, Redis, RustFS)"
select_demo_compose_project
start_demo_backing
migrate_demo_database

header "Step 3: Building Applications & Container Images"
build_demo_artifacts
check_demo_jars consumer producer status-tracker
load_demo_image

# ------------------------------------------------------------------------------
# 4. Activate Background Services (Status Tracker & Consumer)
# ------------------------------------------------------------------------------
header "Step 4: Activating Consumer & Status Tracker"

info "Starting status tracker in background..."
JDBC_URL="$JDBC_URL" \
DB_USER="$DB_USER" \
DB_PASSWORD="$DB_PASSWORD" \
REDIS_HOST="$REDIS_HOST" \
REDIS_PORT="$REDIS_PORT" \
REDIS_DLQ_STREAM="$REDIS_DLQ_STREAM" \
K8S_NAMESPACE="$K8S_NAMESPACE" \
"$JAVA_CMD" -jar "$ORCH_DIR/status-tracker/target/status-tracker.jar" > "$LOG_DIR/status-tracker.log" 2>&1 &
TRACKER_PID=$!
info "Status tracker started (PID $TRACKER_PID)."

info "Starting consumer service in background..."
JDBC_URL="$JDBC_URL" \
DB_USER="$DB_USER" \
DB_PASSWORD="$DB_PASSWORD" \
REDIS_HOST="$REDIS_HOST" \
REDIS_PORT="$REDIS_PORT" \
REDIS_DLQ_STREAM="$REDIS_DLQ_STREAM" \
WORKLOAD_JDBC_URL="$WORKLOAD_JDBC_URL" \
WORKLOAD_S3_ENDPOINT="$WORKLOAD_S3_ENDPOINT" \
S3_ENDPOINT="$S3_ENDPOINT" \
S3_BUCKET="$S3_BUCKET" \
S3_ACCESS_KEY="$S3_ACCESS_KEY" \
S3_SECRET_KEY="$S3_SECRET_KEY" \
S3_REGION="$S3_REGION" \
K8S_NAMESPACE="$K8S_NAMESPACE" \
"$JAVA_CMD" -jar "$ORCH_DIR/consumer/target/consumer.jar" > "$LOG_DIR/consumer.log" 2>&1 &
CONSUMER_PID=$!
info "Consumer service started (PID $CONSUMER_PID)."

sleep 2
if ! kill -0 "$TRACKER_PID" 2>/dev/null; then
    error "Status tracker died unexpectedly. Check $LOG_DIR/status-tracker.log"
    tail -n 60 "$LOG_DIR/status-tracker.log" >&2
    exit 1
fi
if ! kill -0 "$CONSUMER_PID" 2>/dev/null; then
    error "Consumer service died unexpectedly. Check $LOG_DIR/consumer.log"
    tail -n 60 "$LOG_DIR/consumer.log" >&2
    exit 1
fi
success "Both orchestrator services running."

mysql_query() {
    demo_mysql -NBe "$1"
}

record_memory_benchmark() {
    local summary peak_bytes duration_ms pod_name attempt sample_count limit limit_bytes samples_file
    summary=$(mysql_query "SELECT peak_memory_bytes, execution_duration_ms, pod_name, attempt_number
        FROM job_attempt WHERE job_id = '$JOB_ID' AND exit_code = 0
        ORDER BY attempt_number DESC LIMIT 1")
    read -r peak_bytes duration_ms pod_name attempt <<< "$summary"
    samples_file="$LOG_DIR/pod-resource-samples-$JOB_ID.tsv"
    if [ -n "$pod_name" ] && [ "$pod_name" != NULL ]; then
        {
            printf 'sampled_at_utc\tcpu_nanocores\tmemory_bytes\n'
            mysql_query "SELECT sampled_at, cpu_nanocores, memory_bytes FROM pod_resource_sample
                WHERE job_id = '$JOB_ID' AND attempt_number = $attempt AND pod_name = '$pod_name'
                ORDER BY sampled_at"
        } > "$samples_file"
    else
        error "No successful attempt summary for $JOB_ID."
        return 1
    fi

    sample_count=$(awk 'END { print NR - 1 }' "$samples_file")
    if [[ ! "$peak_bytes" =~ ^[1-9][0-9]*$ || ! "$duration_ms" =~ ^[0-9]+$ ]] || [ "$sample_count" -lt 2 ]; then
        error "Job $JOB_ID needs at least two resource samples and a complete attempt summary. Use a longer run or check Metrics Server."
        return 1
    fi

    limit=$(kubectl get pod "$pod_name" -n "$K8S_NAMESPACE" \
        -o jsonpath='{.spec.containers[?(@.name=="workload")].resources.limits.memory}')
    # The API returns canonical Kubernetes quantities, including decimal, binary, and exponent forms.
    limit_bytes=$(awk -v quantity="$limit" 'BEGIN {
        multiplier["Ki"] = 1024; multiplier["Mi"] = 1024^2; multiplier["Gi"] = 1024^3
        multiplier["Ti"] = 1024^4; multiplier["Pi"] = 1024^5; multiplier["Ei"] = 1024^6
        multiplier["n"] = 1e-9; multiplier["u"] = 1e-6; multiplier["m"] = 1e-3
        multiplier["k"] = 1e3; multiplier["M"] = 1e6; multiplier["G"] = 1e9
        multiplier["T"] = 1e12; multiplier["P"] = 1e15; multiplier["E"] = 1e18
        if (quantity ~ /^[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?$/) {
            printf "%.0f", quantity
        } else if (match(quantity, /[A-Za-z]+$/) && substr(quantity, RSTART) in multiplier) {
            printf "%.0f", substr(quantity, 1, RSTART - 1) * multiplier[substr(quantity, RSTART)]
        } else {
            exit 1
        }
    }')
    awk -v rows="$RECORD_COUNT" -v peak="$peak_bytes" -v limit="$limit_bytes" \
        -v duration="$duration_ms" -v samples="$sample_count" 'BEGIN {
        printf "%d rows: peak %.2f MB / %.2f MB limit, %d ms execution, %d CPU and memory samples\n",
            rows, peak / 1e6, limit / 1e6, duration, samples
        exit !(peak <= limit && limit > 0)
    }' || {
        error "Measured peak exceeded the workload memory limit for $JOB_ID."
        return 1
    }
    PEAKS+=("$peak_bytes")
}

PEAKS=()
for RECORD_COUNT in "${RECORD_COUNTS[@]}"; do
    # ------------------------------------------------------------------------------
    # 5. One-Shot Synthetic Job Generation
    # ------------------------------------------------------------------------------
    header "Step 5: Generating Synthetic Job via Producer"
    PRODUCER_LOG="$LOG_DIR/producer.log"
    if [ -n "$COMPARE_RECORDS" ]; then
        PRODUCER_LOG="$LOG_DIR/producer-$RECORD_COUNT.log"
    fi

    info "Executing producer in one-shot mode (RECORD_COUNT=${RECORD_COUNT})..."
    if ! JDBC_URL="$JDBC_URL" \
    DB_USER="$DB_USER" \
    DB_PASSWORD="$DB_PASSWORD" \
    REDIS_HOST="$REDIS_HOST" \
    REDIS_PORT="$REDIS_PORT" \
    S3_ENDPOINT="$S3_ENDPOINT" \
    S3_BUCKET="$S3_BUCKET" \
    S3_ACCESS_KEY="$S3_ACCESS_KEY" \
    S3_SECRET_KEY="$S3_SECRET_KEY" \
    S3_REGION="$S3_REGION" \
    ONE_SHOT="true" \
    RECORD_COUNT="$RECORD_COUNT" \
    "$JAVA_CMD" -jar "$ORCH_DIR/producer/target/producer.jar" > "$PRODUCER_LOG" 2>&1; then
        error "Producer failed. Check $PRODUCER_LOG."
        tail -n 60 "$PRODUCER_LOG" >&2
        exit 1
    fi

    JOB_ID=$(grep -oE "jobId=[a-f0-9\-]+" "$PRODUCER_LOG" | head -n 1 | cut -d'=' -f2 || true)
    if [ -z "$JOB_ID" ]; then
        error "Failed to retrieve generated jobId from $PRODUCER_LOG."
        cat "$PRODUCER_LOG"
        exit 1
    fi
    success "Job successfully published! Job ID: ${BOLD}${JOB_ID}${NC}"

    # ------------------------------------------------------------------------------
    # 6. Monitor Lifecycle & Await Completion
    # ------------------------------------------------------------------------------
    header "Step 6: Monitoring Job Execution on Kubernetes"

    info "Awaiting completion of job ${JOB_ID} (timeout: ${TIMEOUT_SECONDS}s)..."
    START_TIME=$(date +%s)
    CURRENT_STATE=""

    while true; do
        NOW=$(date +%s)
        ELAPSED=$((NOW - START_TIME))
        if [ "$ELAPSED" -ge "$TIMEOUT_SECONDS" ]; then
            error "Timed out after ${TIMEOUT_SECONDS}s waiting for job to complete."
            break
        fi

        STATE=$(docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" exec -T mysql \
            mysql -u "$DB_USER" -p"$DB_PASSWORD" "$DB_NAME" -Nse "SELECT state FROM job WHERE job_id = '${JOB_ID}';" 2>/dev/null || echo "")

        if [ -n "$STATE" ] && [ "$STATE" != "$CURRENT_STATE" ]; then
            CURRENT_STATE="$STATE"
            info "Job state transition: ${BOLD}${CURRENT_STATE}${NC} (elapsed: ${ELAPSED}s)"
        fi

        if [ "$CURRENT_STATE" = "SUCCEEDED" ]; then
            success "Job reached SUCCEEDED state!"
            break
        elif [ "$CURRENT_STATE" = "DEAD_LETTERED" ] || [ "$CURRENT_STATE" = "CANCELLED" ]; then
            error "Job ended in failed state: $CURRENT_STATE"
            LAST_ERR=$(docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" exec -T mysql \
                mysql -u "$DB_USER" -p"$DB_PASSWORD" "$DB_NAME" -Nse "SELECT last_error FROM job WHERE job_id = '${JOB_ID}';" 2>/dev/null || echo "")
            error "Last error: $LAST_ERR"
            exit 1
        fi

        sleep 2
    done

    if [ "$CURRENT_STATE" != "SUCCEEDED" ]; then
        error "Walking skeleton demonstration did not reach SUCCEEDED."
        info "Kubernetes Pod status:"
        kubectl get pods -n "$K8S_NAMESPACE" -l "job_id=$JOB_ID" || true
        exit 1
    fi

    # ------------------------------------------------------------------------------
    # 7. End-to-End Assertions
    # ------------------------------------------------------------------------------
    header "Step 7: Asserting Database Results & Data Integrity"

    TOTAL_PAYMENTS=$(docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" exec -T mysql \
        mysql -u "$DB_USER" -p"$DB_PASSWORD" "$DB_NAME" -Nse "SELECT COUNT(*) FROM account_payment WHERE job_id = '${JOB_ID}';" 2>/dev/null || echo "0")

    RECORDS_INSERTED=$(docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" exec -T mysql \
        mysql -u "$DB_USER" -p"$DB_PASSWORD" "$DB_NAME" -Nse "SELECT records_inserted FROM file_progress WHERE job_id = '${JOB_ID}' AND step = 'LOAD';" 2>/dev/null || echo "0")

    POD_EVENTS_COUNT=$(docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" exec -T mysql \
        mysql -u "$DB_USER" -p"$DB_PASSWORD" "$DB_NAME" -Nse "SELECT COUNT(*) FROM pod_event WHERE job_id = '${JOB_ID}';" 2>/dev/null || echo "0")

    echo -e "\n${BOLD}Execution Verification Metrics:${NC}"
    echo -e "  - Target Job ID:              ${CYAN}${JOB_ID}${NC}"
    echo -e "  - Requested Record Count:     ${RECORD_COUNT}"
    echo -e "  - Payments Inserted (MySQL):  ${TOTAL_PAYMENTS}"
    echo -e "  - File Progress (LOAD step):  ${RECORDS_INSERTED}"
    echo -e "  - Pod Lifecycle Events:       ${POD_EVENTS_COUNT}"

    if [ "$TOTAL_PAYMENTS" -ne "$RECORD_COUNT" ]; then
        error "Payment count assertion failed! Expected $RECORD_COUNT rows in account_payment, found $TOTAL_PAYMENTS."
        exit 1
    fi

    if [ "$RECORDS_INSERTED" -ne "$RECORD_COUNT" ]; then
        error "File progress assertion failed! Expected $RECORD_COUNT records_inserted in file_progress, found $RECORDS_INSERTED."
        exit 1
    fi

    if [ "$POD_EVENTS_COUNT" -eq 0 ]; then
        error "No pod lifecycle events were recorded for job $JOB_ID."
        exit 1
    fi
    success "All database assertions passed exactly ($TOTAL_PAYMENTS rows inserted and verified)!"

    if [ -n "$COMPARE_RECORDS" ]; then
        record_memory_benchmark
    fi
done

if [ -n "$COMPARE_RECORDS" ]; then
    awk -v small="${PEAKS[0]}" -v large="${PEAKS[1]}" 'BEGIN {
        difference = large - small
        if (difference < 0) difference = -difference
        printf "M4 peak memory difference: %.2f%% (target <10%%)\n", 100 * difference / small
        exit !(difference * 10 < small)
    }' || {
        error "M4 peak memory difference must be under 10% of the small CSV peak."
        exit 1
    }
    success "M4 peak memory comparison passed."
fi

header "Walking Skeleton Demonstration Completed Successfully!"
info "Detailed logs are available at: ${LOG_DIR}"
