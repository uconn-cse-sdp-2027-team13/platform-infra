#!/usr/bin/env bash
set -euo pipefail

# shellcheck source=demo-common.sh
source "$(dirname -- "${BASH_SOURCE[0]}")/demo-common.sh"

usage() {
    cat <<'USAGE'
Usage: test-e2e-suite.sh [--skip-build]

Run TEST-1 on the current Docker Desktop or kind Kubernetes context.
Requires Docker Compose, Metrics Server, a JDK, Python 3, jq and curl with AWS SigV4.
  --skip-build   Reuse the existing orchestrator JARs and batch-workload:local image
  --help         Show this help
USAGE
}

info() { printf '%s\n' "$*"; }
success() { info "$@"; }
error() { printf '%s\n' "$*" >&2; }

SKIP_BUILD=false
for option in "$@"; do
    case "$option" in
        --skip-build) SKIP_BUILD=true ;;
        -h|--help) usage; exit 0 ;;
        *) error "Unknown option: $option"; usage >&2; exit 2 ;;
    esac
done

for command in python3 jq curl; do
    if ! command -v "$command" >/dev/null; then
        error "Install $command before running TEST-1."
        exit 1
    fi
done
if [[ $(curl --help all) != *--aws-sigv4* ]]; then
    error "TEST-1 requires curl with --aws-sigv4 (7.75 or later)."
    exit 1
fi

umask 077
mkdir -p "$REPO_ROOT/target/e2e"
LOG_DIR=$(mktemp -d "$REPO_ROOT/target/e2e/run.XXXXXXXX")
run_id="$(date +%s)-$$"
K8S_NAMESPACE="orchestrator-e2e-$run_id"
DB_NAME="e2e${run_id//-/}"
DB_PORT=3306
DB_HOST=127.0.0.1
namespace_created=false
database_created=false
DB_USER="$DB_NAME"
DB_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')

root_mysql() {
    demo_compose exec -T mysql sh -c \
        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --user=root --batch "$@"' mysql "$@"
}

cleanup() {
    local status=$?
    trap - EXIT
    if [ "$namespace_created" = true ]; then
        if ! kubectl delete namespace "$K8S_NAMESPACE" --wait=true --timeout=60s; then
            error "Cleanup failed for namespace $K8S_NAMESPACE."
            status=1
        fi
    fi
    if [ "$database_created" = true ]; then
        if ! root_mysql -e "DROP DATABASE IF EXISTS $DB_NAME; DROP USER IF EXISTS '$DB_USER'@'%';"; then
            error "Cleanup failed for test database $DB_NAME."
            status=1
        fi
    fi
    rm -f -- "$LOG_DIR/kubeconfig"
    if [ "$status" -ne 0 ] && [ ! -f "$LOG_DIR/summary.txt" ]; then
        error "FAIL TEST-1 setup (exit $status)"
        printf 'FAIL TEST-1 setup (exit %s)\n' "$status" > "$LOG_DIR/summary.txt"
    fi
    info "TEST-1 evidence is in $LOG_DIR"
    exit "$status"
}
trap cleanup EXIT

check_demo_dependencies
check_demo_java
K8S_CONTEXT=$(kubectl config current-context)
case "$K8S_CONTEXT" in
    docker-desktop|kind-*) ;;
    *) error "Select a Docker Desktop or kind Kubernetes context before running TEST-1."; exit 1 ;;
esac
kubectl --context "$K8S_CONTEXT" config view --minify --flatten --raw > "$LOG_DIR/kubeconfig"
export KUBECONFIG="$LOG_DIR/kubeconfig"
# Keep these endpoints and the backing services on the local stack.
S3_ENDPOINT=http://127.0.0.1:9000
REDIS_HOST=127.0.0.1
REDIS_PORT=6379
unset WORKLOAD_JDBC_URL WORKLOAD_S3_ENDPOINT DATA_HOST_PATH DATA_DIR
configure_demo_cluster
kubectl wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=45s
select_demo_compose_project
build_demo_artifacts
check_demo_jars api consumer status-tracker
load_demo_image

# Compose startup checks use the regular app account. The suite then creates its own account/schema.
compose_config=$(demo_compose config --format json)
db_user=$DB_USER
db_password=$DB_PASSWORD
db_name=$DB_NAME
DB_USER=$(jq -er '.services.mysql.environment.MYSQL_USER' <<< "$compose_config")
DB_PASSWORD=$(jq -er '.services.mysql.environment.MYSQL_PASSWORD' <<< "$compose_config")
DB_NAME=$(jq -er '.services.mysql.environment.MYSQL_DATABASE' <<< "$compose_config")
S3_ACCESS_KEY=$(jq -er '.services.rustfs.environment.RUSTFS_ACCESS_KEY' <<< "$compose_config")
S3_SECRET_KEY=$(jq -er '.services.rustfs.environment.RUSTFS_SECRET_KEY' <<< "$compose_config")
unset compose_config
start_demo_backing
DB_USER=$db_user
DB_PASSWORD=$db_password
DB_NAME=$db_name

root_mysql -e "CREATE DATABASE $DB_NAME;"
database_created=true
printf "CREATE USER '%s'@'%%' IDENTIFIED BY '%s'; GRANT ALL ON %s.* TO '%s'@'%%';\n" \
    "$DB_USER" "$DB_PASSWORD" "$DB_NAME" "$DB_USER" | root_mysql
for migration in "$REPO_ROOT"/migrations/V*.sql; do
    root_mysql "$DB_NAME" < "$migration"
done

kubectl create namespace "$K8S_NAMESPACE" --request-timeout=10s
namespace_created=true
kubectl get --raw "/apis/metrics.k8s.io/v1beta1/namespaces/$K8S_NAMESPACE/pods" >/dev/null

# configure_demo_cluster initially uses the isolated database name. Export the same name to the clients.
export LOG_DIR ORCH_DIR JAVA_CMD K8S_NAMESPACE DB_NAME DB_USER DB_PASSWORD
export JDBC_URL="jdbc:mysql://$DB_HOST:$DB_PORT/$DB_NAME"
export WORKLOAD_JDBC_URL WORKLOAD_S3_ENDPOINT
MYSQL_CONTAINER=$(demo_compose ps -q mysql)
REDIS_CONTAINER=$(demo_compose ps -q redis)
export MYSQL_CONTAINER REDIS_CONTAINER
export S3_ENDPOINT S3_ACCESS_KEY S3_SECRET_KEY S3_BUCKET="$K8S_NAMESPACE" S3_REGION=us-east-1
export REDIS_URI="redis://$REDIS_HOST:$REDIS_PORT" REDIS_STREAM="jobs:stream:$run_id"
export REDIS_DLQ_STREAM="jobs:dlq:$run_id" REDIS_GROUP="orchestrator-consumers"
export WORKLOAD_DB_USER="$DB_USER" WORKLOAD_DB_PASSWORD="$DB_PASSWORD"
export WORKLOAD_S3_ACCESS_KEY="$S3_ACCESS_KEY" WORKLOAD_S3_SECRET_KEY="$S3_SECRET_KEY"
export WORKLOAD_S3_BUCKET="$S3_BUCKET" WORKLOAD_S3_REGION="$S3_REGION"
export WORKLOAD_IMAGE=batch-workload:local WORKLOAD_BATCH_SIZE=1000
export WORKLOAD_MEMORY_REQUEST=128Mi WORKLOAD_MEMORY_LIMIT=512Mi
export WORKLOAD_CPU_REQUEST=100m WORKLOAD_CPU_LIMIT=500m
export WORKLOAD_JAVA_TOOL_OPTIONS="-Xms96m -Xmx96m -XX:+AlwaysPreTouch"
export MAX_ATTEMPTS=3 NON_RETRIABLE_EXIT_CODES=20
export WORKLOAD_METRICS_INTERVAL_SECONDS=2 RETRY_INITIAL_DELAY_SECONDS=12 JANITOR_INTERVAL_SECONDS=1
python3 -u "$SCRIPT_DIR/test-e2e-suite.py" | tee "$LOG_DIR/summary.txt"
