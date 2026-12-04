# Platform Infrastructure (`platform-infra`)

Infrastructure definitions, backing services, database schemas, and local demonstration automation for the Queue-Based Job Orchestrator.

## Overview

This repository provides:
- **Local Dev Stack** via Docker Compose (`compose/docker-compose.yml`):
  - **MySQL 8.0**: Database for job state, attempt history, pod events, and payment records (`3306`).
  - **Redis 7**: Stream broker for job scheduling and consumer groups (`6379`).
  - **RustFS**: High-performance S3-compatible object storage for CSV inputs and reports (`9000` API, `9001` Web Console).
- **Database Migrations** (`migrations/`):
  - Flyway-style SQL schema migrations (`V1__initial_schema.sql` through `V5__workload_resource_metrics.sql`), auto-mounted into `/docker-entrypoint-initdb.d`. `scripts/demo-walking-skeleton.sh` applies any that an existing database is missing.
- **Demonstration Automation** (`scripts/demo-walking-skeleton.sh`):
  - Automated single-command walking skeleton test validating the full end-to-end pipeline across `job-orchestrator`, `batch-workload`, and Kubernetes.

---

## Prerequisites

1. **Docker and a local Kubernetes cluster**:
   - On Linux with Docker Engine, create a kind cluster: `kind create cluster --name kind`.
   - With Docker Desktop, enable Kubernetes in **Settings > Kubernetes > Enable Kubernetes**.
   - Verify the cluster: `kubectl wait --for=condition=Ready nodes --all --timeout=90s`.
2. **Java JDK 17+**:
   - A full JDK is required; verify both `java -version` and `javac -version`.
   - On Ubuntu, install it with `sudo apt install openjdk-21-jdk-headless`.
3. **Command-Line Tools**:
   - `docker`, `docker compose`, `kubectl`, and `kind` when using a kind cluster.
4. **Sibling repositories**:
   - Clone `job-orchestrator` and `batch-workload` alongside `platform-infra` in the same parent directory.

Allow several gigabytes of free disk space for Maven dependencies and Docker builds.

---

## Quick Start

### 1. Start Backing Infrastructure

```bash
# Start MySQL, Redis, and RustFS in the background
./scripts/local-dev-up.sh

# Stop backing services
./scripts/local-dev-down.sh
```

### 2. Run the End-to-End Walking Skeleton Demo

The walking skeleton script (`scripts/demo-walking-skeleton.sh`) executes the complete flow:
1. Validates Docker and Kubernetes cluster connectivity.
2. Ensures MySQL, Redis, and RustFS are ready with the initialized schema.
3. Builds the `batch-workload:local` Docker container and the orchestrator fat JARs.
4. Starts `status-tracker` and `consumer` background services.
5. Runs `producer` in one-shot mode to generate synthetic records and upload to RustFS.
6. Watches the Kubernetes Job and pod lifecycle transitions in MySQL until `SUCCEEDED`.
7. Asserts row counts in `account_payment` and `file_progress`.

```bash
# Run the walking skeleton demo (default 1000 records)
./scripts/demo-walking-skeleton.sh

# Run with custom parameters
./scripts/demo-walking-skeleton.sh --records 2500 --timeout 180

# Fast re-runs skipping rebuilds:
./scripts/demo-walking-skeleton.sh --skip-build
```

The demo reuses an already running Compose project from this repository's Compose file. Set `COMPOSE_PROJECT_NAME` explicitly to select a project yourself.

For kind clusters, the demo loads `batch-workload:local` into the cluster and uses the node's Docker gateway to reach host services when `host.docker.internal` is unavailable. Set `WORKLOAD_S3_ENDPOINT` and `WORKLOAD_JDBC_URL` to override the addresses used by workload pods.

### 3. Verify flat memory usage (design document §13.1, M4)

Run against an idle local cluster with Metrics Server available. The tracker identity needs
`list` permission on `pods` in the `metrics.k8s.io` API group for the workload namespace.
`WORKLOAD_METRICS_INTERVAL_SECONDS` controls how often the tracker polls and defaults to 5 seconds.
The actual sampling resolution depends on Metrics Server. See the [Metrics Server setup](https://github.com/kubernetes-sigs/metrics-server#requirements).

```bash
WORKLOAD_CPU_LIMIT=500m WORKLOAD_METRICS_INTERVAL_SECONDS=2 \
  WORKLOAD_JAVA_TOOL_OPTIONS="-Xms96m -Xmx96m -XX:+AlwaysPreTouch" \
  ./scripts/demo-walking-skeleton.sh \
  --records 500000 --compare-records 2000000 --timeout 900
```

The demo verifies loaded row counts and requires at least two CPU and memory samples per run.
The example holds the workload JVM's heap size constant across the comparison.
It checks both sampled peaks against their pod memory limits and divides the absolute peak difference
by the smaller CSV's peak. M4 passes when the result is strictly below 10%.
The demo reports memory in decimal MB and exports the raw samples to
`target/demo-logs/pod-resource-samples-<job-id>.tsv`.

MySQL keeps CPU nanocores and memory working-set bytes in `pod_resource_sample`. Each completed
attempt has `peak_memory_bytes` and `execution_duration_ms` when the underlying measurements exist.
Short jobs may finish between Metrics Server scrapes and have a null peak.

---

## Service Endpoints & Configuration

Copy `.env.example` to `.env` to customize settings:

| Service | Port | Internal Pod Endpoint | Default Credentials |
| :--- | :--- | :--- | :--- |
| **MySQL** | `3306` | `host.docker.internal:3306` | User: `app`, Pass: `local-app-password`, DB: `app` |
| **Redis** | `6379` | `host.docker.internal:6379` | Stream: `jobs:stream`, Group: `orchestrator-consumers` |
| **RustFS (S3)** | `9000` | `http://host.docker.internal:9000` | Key: `local-rustfs`, Secret: `local-rustfs-password`, Bucket: `job-files` |
| **RustFS Console**| `9001` | N/A | Web UI: `http://localhost:9001` |
