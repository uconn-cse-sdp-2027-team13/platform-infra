# shellcheck shell=bash
# Shared bootstrap for the walking-skeleton and interactive demos.

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
WORKSPACE_ROOT="$(cd -- "$REPO_ROOT/.." && pwd)"
ORCH_DIR="$WORKSPACE_ROOT/job-orchestrator"
WORKLOAD_DIR="$WORKSPACE_ROOT/batch-workload"
COMPOSE_FILE="$REPO_ROOT/compose/docker-compose.yml"
LOG_DIR="$REPO_ROOT/target/demo-logs"
export PLATFORM_INFRA_MIGRATIONS_DIR="$REPO_ROOT/migrations"

JAVA_CMD=java
JAVAC_CMD=javac
if [ -n "${JAVA_HOME:-}" ]; then
    JAVA_CMD="$JAVA_HOME/bin/java"
    JAVAC_CMD="$JAVA_HOME/bin/javac"
fi

demo_compose() {
    docker compose --project-directory "$REPO_ROOT" --file "$COMPOSE_FILE" "$@"
}

check_demo_dependencies() {
    for cmd in docker kubectl "$JAVA_CMD"; do
        if ! command -v "$cmd" &>/dev/null; then
            error "Required command '$cmd' is not installed or not in PATH."
            exit 1
        fi
    done

    info "Checking Docker daemon status..."
    if ! docker info >/dev/null 2>&1; then
        error "Docker daemon is not running. Please start Docker Desktop and ensure Kubernetes is enabled."
        exit 1
    fi
    success "Docker daemon is running."
}

configure_demo_cluster() {
    info "Checking Kubernetes cluster connectivity..."
    if ! kubectl --context "$K8S_CONTEXT" cluster-info --request-timeout=10s; then
        error "Kubernetes cluster is unreachable. Please ensure Kubernetes is enabled in Docker Desktop (or local cluster is active)."
        exit 1
    fi
    success "Kubernetes cluster is reachable: $K8S_CONTEXT"
    kubectl --context "$K8S_CONTEXT" wait --for=condition=Ready nodes --all --timeout=90s

    KIND_CLUSTER_NAME=""
    WORKLOAD_HOST=host.docker.internal
    if [[ "$K8S_CONTEXT" == kind-* ]]; then
        if ! command -v kind >/dev/null; then
            error "The current context is kind, but the kind command is not installed."
            exit 1
        fi
        KIND_CLUSTER_NAME="${K8S_CONTEXT#kind-}"
        KIND_NODE=$(kind get nodes --name "$KIND_CLUSTER_NAME" | sed -n '1p')
        if [ -z "$KIND_NODE" ]; then
            error "No nodes found for kind cluster '$KIND_CLUSTER_NAME'."
            exit 1
        fi
        if ! docker exec "$KIND_NODE" getent ahostsv4 host.docker.internal >/dev/null 2>&1; then
            WORKLOAD_HOST=$(docker exec "$KIND_NODE" ip -4 route show default | awk '{print $3; exit}')
            if [ -z "$WORKLOAD_HOST" ]; then
                error "Could not determine the host address reachable from kind."
                exit 1
            fi
        fi
    fi
    WORKLOAD_S3_ENDPOINT="${WORKLOAD_S3_ENDPOINT:-http://${WORKLOAD_HOST}:9000}"
    WORKLOAD_JDBC_URL="${WORKLOAD_JDBC_URL:-jdbc:mysql://${WORKLOAD_HOST}:${DB_PORT}/${DB_NAME}?rewriteBatchedStatements=true}"
}

check_demo_java() {
    info "Checking Java environment..."
    JAVA_VER=$("$JAVA_CMD" -version 2>&1)
    info "Using Java: $JAVA_VER"
    if [ "$SKIP_BUILD" = false ]; then
        if ! command -v "$JAVAC_CMD" >/dev/null; then
            error "A full JDK 17+ is required to build the applications. Install a JDK and check JAVA_HOME (Ubuntu: sudo apt install openjdk-21-jdk-headless)."
            exit 1
        fi
        JAVA_CHECK_DIR=$(mktemp -d "$LOG_DIR/java-check.XXXXXX")
        printf 'class DemoJavaCheck {}\n' > "$JAVA_CHECK_DIR/DemoJavaCheck.java"
        if ! "$JAVAC_CMD" --release 17 -d "$JAVA_CHECK_DIR" "$JAVA_CHECK_DIR/DemoJavaCheck.java"; then
            rm -rf "$JAVA_CHECK_DIR"
            error "The selected JDK cannot compile for Java 17. Check JAVA_HOME and install the full JDK, including lib/ct.sym."
            exit 1
        fi
        rm -rf "$JAVA_CHECK_DIR"
        success "JDK can compile for Java 17."
    fi
}

select_demo_compose_project() {
    if [ -z "${COMPOSE_PROJECT_NAME:-}" ]; then
        EXISTING_PROJECT=$(docker ps \
            --filter "label=com.docker.compose.project.config_files=$COMPOSE_FILE" \
            --format '{{.Label "com.docker.compose.project"}}' | sort -u)
        if [[ "$EXISTING_PROJECT" == *$'\n'* ]]; then
            error "Multiple Compose projects use $COMPOSE_FILE. Set COMPOSE_PROJECT_NAME to the project to reuse."
            exit 1
        fi
        if [ -n "$EXISTING_PROJECT" ]; then
            export COMPOSE_PROJECT_NAME="$EXISTING_PROJECT"
            info "Reusing running Compose project: $COMPOSE_PROJECT_NAME"
        fi
    fi
}

start_demo_backing() {
    info "Starting docker compose stack in $REPO_ROOT..."
    demo_compose up --detach

    info "Waiting for MySQL at ${DB_HOST}:${DB_PORT} to accept connections..."
    local ATTEMPTS=0 MAX_ATTEMPTS=120
    until demo_compose exec -T mysql mysql --host=127.0.0.1 --user="$DB_USER" \
            --password="$DB_PASSWORD" "$DB_NAME" -Nse 'SELECT 1' >/dev/null 2>&1; do
        ATTEMPTS=$((ATTEMPTS + 1))
        if [ $ATTEMPTS -ge $MAX_ATTEMPTS ]; then
            error "Timed out waiting for MySQL to start."
            exit 1
        fi
        sleep 1
    done
    success "MySQL is healthy and ready."

    info "Waiting for Redis at ${REDIS_HOST}:${REDIS_PORT}..."
    ATTEMPTS=0
    until demo_compose exec -T redis redis-cli ping 2>/dev/null | grep -q "PONG"; do
        ATTEMPTS=$((ATTEMPTS + 1))
        if [ $ATTEMPTS -ge $MAX_ATTEMPTS ]; then
            error "Timed out waiting for Redis to start."
            exit 1
        fi
        sleep 1
    done
    success "Redis is healthy and ready."
}

demo_mysql() {
    demo_compose exec -T -e MYSQL_PWD="$DB_PASSWORD" mysql mysql --user="$DB_USER" "$DB_NAME" "$@"
}

apply_demo_migration() {
    local file=$1 query=$2 count
    count=$(demo_mysql -Nse "$query")
    if [ "$count" -eq 0 ]; then
        info "Applying $file..."
        demo_mysql < "$REPO_ROOT/migrations/$file"
    fi
}

migrate_demo_database() {
    info "Verifying database schema in MySQL '$DB_NAME'..."
    apply_demo_migration V1__initial_schema.sql \
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='job'"
    apply_demo_migration V2__job_submission_outbox.sql \
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='job_submission_outbox'"
    apply_demo_migration V3__add_retry_at.sql \
        "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='job' AND column_name='retry_at'"
    apply_demo_migration V4__job_dead_letter_outbox.sql \
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='job_dead_letter_outbox'"
    apply_demo_migration V5__workload_resource_metrics.sql \
        "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='job_attempt' AND column_name='execution_duration_ms'"
    success "Database schema is up to date."
}

build_demo_artifacts() {
    if [ "$SKIP_BUILD" = true ]; then
        info "Skipping build steps (--skip-build specified)."
    else
        info "Building batch workload (batch-workload:local)..."
        if ! (
            cd "$WORKLOAD_DIR" &&
            ./mvnw -B clean package -DskipTests &&
            docker build -t batch-workload:local .
        ) > "$LOG_DIR/build-workload.log" 2>&1; then
            error "Workload build failed. Last lines of $LOG_DIR/build-workload.log:"
            tail -n 60 "$LOG_DIR/build-workload.log" >&2
            exit 1
        fi
        success "Workload container built: batch-workload:local"

        info "Building job orchestrator fat JARs..."
        if ! (
            cd "$ORCH_DIR" &&
            ./mvnw -B clean package -DskipTests
        ) > "$LOG_DIR/build-orchestrator.log" 2>&1; then
            error "Orchestrator build failed. Last lines of $LOG_DIR/build-orchestrator.log:"
            tail -n 60 "$LOG_DIR/build-orchestrator.log" >&2
            exit 1
        fi
        success "Job orchestrator modules packaged."
    fi
}

check_demo_jars() {
    local service jar
    for service in "$@"; do
        jar="$ORCH_DIR/$service/target/$service.jar"
        if [ ! -f "$jar" ]; then
            error "Required JAR not found: $jar. Build the sibling job-orchestrator checkout."
            exit 1
        fi
    done
}

load_demo_image() {
    if [ -n "$KIND_CLUSTER_NAME" ]; then
        info "Loading batch-workload:local into kind cluster '$KIND_CLUSTER_NAME'..."
        kind load docker-image batch-workload:local --name "$KIND_CLUSTER_NAME"
    fi
    info "Workload S3 endpoint: $WORKLOAD_S3_ENDPOINT"
}
