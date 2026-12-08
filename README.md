# Platform Infrastructure (`platform-infra`)

Infrastructure definitions, backing services, database schemas, and local demonstration automation for the Queue-Based Job Orchestrator.

## Overview

This repository provides:
- **Local Dev Stack** via Docker Compose (`compose/docker-compose.yml`):
  - **MySQL 8.0**: Database for job state, attempt history, pod events, and payment records (`3306`).
  - **Redis 7**: Stream broker for job scheduling and consumer groups (`6379`).
  - **RustFS**: High-performance S3-compatible object storage for CSV inputs and reports (`9000` API, `9001` Web Console).
- **Database Migrations** (`migrations/`):
  - Flyway-style SQL schema migrations (`V1__initial_schema.sql` through `V5__workload_resource_metrics.sql`), auto-mounted into `/docker-entrypoint-initdb.d`. Both demo launchers apply migrations that an existing database is missing.
- **Demonstration Automation** (`scripts/demo-walking-skeleton.sh`):
  - Automated end-to-end walking skeleton test and an interactive tmux dashboard for live demos.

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

### 4. Run the Interactive Demo

Install `tmux`, `curl`, and `jq` in addition to the prerequisites above. Use a
`job-orchestrator` checkout with API-1, RESIL-1, and OBS-1 merged. With Docker
running and your local Kubernetes context selected, run:

```bash
./scripts/demo-interactive.sh
```

The launcher builds the apps, starts MySQL, Redis, and RustFS, and opens live
panes for the consumer and scheduler, Kubernetes pods, status tracker, HTTP
API, telemetry, and demo controls. The control prompt opens selected. Enter
`1k` or `10k` to generate and submit a synthetic CSV through the API. Use
`status`, `attempts`, and `events` to inspect your last submission, or give
one of those commands a job ID. The telemetry pane shows Redis backlog,
MySQL job counts and file progress, and used dispatch slots.

To demonstrate retry, enter `kill` while the submitted job's pod is running.
Use the 10k-row job for a longer window, then watch for a new pod and check
`attempts`. Use `Ctrl-b` and an arrow key to move between panes, `Ctrl-b z`
to zoom a pane, and `Ctrl-b d` to detach. `--skip-build` reuses existing
JARs and the workload image. `--detach` starts the session and prints the
attach command for use from a separate terminal.

From another terminal, run:

```bash
./scripts/demo-down.sh
```

Teardown stops the demo's Java services and tmux session, deletes the
scheduler's batch Jobs in the launch namespace, and removes the Compose
services and volumes so each new demo starts with clean MySQL history,
Redis queues, and object storage. The demo reuses this checkout's running
Compose services when available.
The default namespace is `orchestrator-demo`, and the API listens on
`127.0.0.1:8080`. Set `K8S_NAMESPACE` or `API_PORT` before launch to override
these defaults. Use a namespace dedicated to the demo because teardown
deletes Jobs with the scheduler's `job_id` and `attempt` labels there.

### 5. Run the TEST-1 E2E Suite

Enable Kubernetes in Docker Desktop and select the `docker-desktop` context. The suite also
supports a local `kind-*` context. Start with an idle cluster and Metrics Server available.
The tracker must be able to list `pods` in `metrics.k8s.io`. [Metrics Server setup](https://github.com/kubernetes-sigs/metrics-server#requirements)

Install Python 3.8+, `jq`, and `curl` 7.75+ in addition to the local stack prerequisites.
The sibling checkouts need API-1, RESIL-1, RESIL-2, WORK-5, and the workload resource metrics changes.

```bash
./scripts/test-e2e-suite.sh
# Reuse built JARs and the local workload image
./scripts/test-e2e-suite.sh --skip-build
```

The suite starts or reuses Compose and launches its own API, consumer, and tracker. Each run uses
an isolated Kubernetes namespace, MySQL schema and account, RustFS bucket, and Redis streams
whose names start with `jobs:stream:` and `jobs:dlq:`. The suite deletes those test resources when
it exits and leaves Compose running for subsequent runs.

- **M1, M2, M7** verify FIFO start order from MySQL attempt history with one slot, then enqueue
  six 100,000-row jobs with two slots. The Kubernetes watch counts pending and running workload
  pods. The suite compares every loaded field against the CSV fixture and checks for duplicates.
- **M3, M5** measure idle enqueue-to-start p95 against 30 seconds and compare API state with
  pod state within 10 seconds.
- **M4** checks sampled peaks and the 512 MiB limit during the concurrent run, then compares the
  peaks for 500,000 and 2,000,000 rows. Both comparison runs use the same 200 millicore CPU
  limit to give Metrics Server time to collect at least two samples. Their peaks must differ
  by less than 10%.
- **M6, M8, DLQ** delete a pod after its first committed batch, verify a janitor retry resumes
  from the saved checkpoint, restart the tracker after pods finish during its outage, and check
  one-time quarantine of an invalid CSV and a malformed Redis message.

Allow several minutes for the load and failure scenarios, plus build time on a clean checkout.
Leave disk space for the generated CSVs and several million MySQL records until the run ends.
The suite prints a pass/fail/skip summary and exits nonzero if a scenario fails. Each run saves
`summary.txt`, the pod watch, MySQL attempts and memory samples, Redis entries, and service logs in
`target/e2e/run.*` for DEMO-1 evidence.

---

## Service Endpoints & Configuration

Copy `.env.example` to `.env` to customize settings:

| Service | Port | Internal Pod Endpoint | Default Credentials |
| :--- | :--- | :--- | :--- |
| **MySQL** | `3306` | `host.docker.internal:3306` | User: `app`, Pass: `local-app-password`, DB: `app` |
| **Redis** | `6379` | `host.docker.internal:6379` | Stream: `jobs:stream`, Group: `orchestrator-consumers` |
| **RustFS (S3)** | `9000` | `http://host.docker.internal:9000` | Key: `local-rustfs`, Secret: `local-rustfs-password`, Bucket: `job-files` |
| **RustFS Console**| `9001` | N/A | Web UI: `http://localhost:9001` |
