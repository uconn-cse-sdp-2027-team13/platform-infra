"""TEST-1 scenarios for the local Kubernetes and Compose stack."""

import json
import math
import os
import re
import signal
import subprocess
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

LOG = Path(os.environ["LOG_DIR"])
NAMESPACE = os.environ["K8S_NAMESPACE"]
STREAM = os.environ["REDIS_STREAM"]
DLQ = os.environ["REDIS_DLQ_STREAM"]
GROUP = os.environ["REDIS_GROUP"]
KUBECTL = ["kubectl", "--namespace", NAMESPACE]
TIMEOUT = 180
CAPACITY = 2
LIMIT_BYTES = 512 * 1024 * 1024
POOL_JOBS = 6
POOL_ROWS = 100_000
FAILURE_ROWS = 10_000
CHECKPOINT = 1_000


def require(condition, failure):
    if not condition:
        raise RuntimeError(failure)


def command(args, *, stdin=None, env=None, timeout=15):
    try:
        result = subprocess.run(
            args, input=stdin, capture_output=True, text=True, env=env, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"{args[0]} timed out after {timeout}s") from None
    if result.returncode:
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {result.stderr.strip()}")
    return result.stdout.strip()


def wait_for(description, check, timeout=TIMEOUT, interval=0.35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(interval)
    raise RuntimeError(f"Timed out after {timeout}s waiting for {description}")


def mysql(sql, *, root=False):
    container = os.environ["MYSQL_CONTAINER"]
    database = os.environ["DB_NAME"]
    if root:
        args = ["docker", "exec", "-i", container, "sh", "-c",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -NB --user=root "$1"',
                "mysql", database]
        return command(args, stdin=sql)
    args = ["docker", "exec", "-i", "-e", "MYSQL_PWD", container, "mysql", "-NB",
            "--user=" + os.environ["DB_USER"], database]
    return command(args, stdin=sql, env={**os.environ, "MYSQL_PWD": os.environ["DB_PASSWORD"]})


def redis(*args, output="--raw"):
    result = command(["docker", "exec", os.environ["REDIS_CONTAINER"], "redis-cli", output, *args])
    return json.loads(result) if output == "--json" else result


def stream_entries(stream):
    # Redis stream records are [entry ID, [field, value, ...]] in redis-cli JSON output.
    for entry_id, fields in redis("XRANGE", stream, "-", "+", output="--json"):
        yield entry_id, dict(zip(fields[::2], fields[1::2]))


def kube(*args, timeout=12):
    return command([*KUBECTL, f"--request-timeout={timeout}s", *args], timeout=timeout + 2)


def stop_process(process, *, force=False):
    if process.poll() is None:
        process.kill() if force else process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def workload_state(pod):
    for container in pod.get("status", {}).get("containerStatuses", []):
        if container["name"] == "workload":
            return container["state"]
    return {}


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


class PodWatch:
    """Use one ordered Kubernetes watch, starting at the pre-dispatch list resourceVersion."""

    def __init__(self, job_ids):
        self.job_ids = job_ids
        self.active = set()
        self.terminal_jobs = set()
        self.peak = 0
        self.problem = None

    def __enter__(self):
        selector = "job_id in (" + ",".join(self.job_ids) + "),attempt"
        endpoint = f"/api/v1/namespaces/{NAMESPACE}/pods?"
        query = {"labelSelector": selector}
        snapshot = json.loads(kube("get", "--raw", endpoint + urlencode(query)))
        require(not snapshot["items"], "Concurrency watch was started after pod creation")
        query.update(watch="true", resourceVersion=snapshot["metadata"]["resourceVersion"])
        self.log = (LOG / "concurrency-pods.tsv").open("w", buffering=1)
        self.log.write("event\tjob_id\tpod\tphase\tactive_pods\n")
        self.stderr = (LOG / "concurrency-watch.log").open("w")
        self.process = subprocess.Popen(
            [*KUBECTL, "get", "--raw", endpoint + urlencode(query)],
            stdout=subprocess.PIPE, stderr=self.stderr, text=True,
        )
        self.thread = threading.Thread(target=self.observe, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        stop_process(self.process)
        self.thread.join()
        self.process.stdout.close()
        self.log.close()
        self.stderr.close()

    def observe(self):
        try:
            for line in self.process.stdout:
                event = json.loads(line)
                kind, pod = event["type"], event["object"]
                require(kind in {"ADDED", "MODIFIED", "DELETED"}, f"Pod watch returned {event}")
                metadata = pod["metadata"]
                job_id = metadata["labels"]["job_id"]
                uid = metadata["uid"]
                phase = pod.get("status", {}).get("phase", "Pending")
                if kind == "DELETED" or phase in {"Succeeded", "Failed"}:
                    self.active.discard(uid)
                else:
                    self.active.add(uid)
                self.peak = max(self.peak, len(self.active))
                self.log.write(f"{kind}\t{job_id}\t{metadata['name']}\t{phase}\t{len(self.active)}\n")
                if phase in {"Succeeded", "Failed"}:
                    self.terminal_jobs.add(job_id)
        except (ValueError, KeyError, RuntimeError) as exc:
            self.problem = str(exc)

    def check(self):
        require(self.problem is None, f"Concurrency watch failed: {self.problem}")
        require(self.process.poll() is None, "Concurrency watch exited before the final pod event")
        require(self.peak <= CAPACITY, f"Observed {self.peak} active pods with capacity {CAPACITY}")


class Suite:
    def __init__(self):
        self.services = {}
        # Requests only go to the localhost API, independent of proxy settings.
        self.http = build_opener(ProxyHandler({}))
        self.bucket_created = False
        self.objects = set()
        self.fixtures = {}

    def start(self, service, *, log_name=None, **overrides):
        require(service not in self.services, f"{service} is already running")
        jar = Path(os.environ["ORCH_DIR"]) / service / "target" / f"{service}.jar"
        log_path = LOG / f"{log_name or service}.log"
        with log_path.open("w") as log:
            self.services[service] = subprocess.Popen(
                [os.environ["JAVA_CMD"], "-jar", str(jar)],
                stdout=log, stderr=subprocess.STDOUT, env={**os.environ, **overrides},
            )
        return log_path

    def stop(self, service, *, force=False):
        stop_process(self.services.pop(service), force=force)

    def api_ready(self, log):
        self.check_services()
        match = re.search(r"HTTP API server listening on port (\d+)", log.read_text())
        return match.group(1) if match else None

    def check_services(self):
        for name, process in self.services.items():
            require(process.poll() is None, f"{name} exited; see its log in {LOG}")

    def setup(self):
        self.s3("PUT")
        self.bucket_created = True
        api_log = self.start("api", API_HOST="127.0.0.1", API_PORT="0")
        port = wait_for("HTTP API to listen", lambda: self.api_ready(api_log), timeout=30)
        self.api_url = f"http://127.0.0.1:{port}"
        require(self.api("/health")["status"] == "UP", "HTTP API health check failed")
        tracker_log = self.start("status-tracker")
        wait_for("tracker pod watch", lambda: "Watching pods from resourceVersion" in tracker_log.read_text(),
                 timeout=30)

    def s3(self, method, key="", path=None):
        url = f"{os.environ['S3_ENDPOINT']}/{os.environ['S3_BUCKET']}/{key}"
        credentials = f"{os.environ['S3_ACCESS_KEY']}:{os.environ['S3_SECRET_KEY']}"
        args = ["curl", "--noproxy", "*", "--fail", "--silent", "--show-error", "--max-time", "120",
                "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", credentials, "-X", method, url]
        if path:
            args.extend(["--upload-file", str(path)])
        command(args, timeout=125)

    def fixture(self, rows):
        if rows in self.fixtures:
            return self.fixtures[rows]
        key = f"payments-{rows}.csv" if rows else "invalid-header.csv"
        path = LOG / key
        try:
            with path.open("w") as csv:
                if rows:
                    csv.write("account_number,email,payment_due_date,payment_amount\n")
                    for line in range(1, rows + 1):
                        csv.write(f"e2e-{line},p{line}@example.test,2026-01-02,{line}.25\n")
                else:
                    csv.write("unexpected,header\n1,2\n")
            self.s3("PUT", key, path)
            self.objects.add(key)
        finally:
            path.unlink(missing_ok=True)
        self.fixtures[rows] = key
        return key

    def api(self, path, body=None):
        request = Request(self.api_url + path)
        if body is not None:
            request.data = json.dumps(body).encode()
            request.add_header("Content-Type", "application/json")
        response = self.http.open(request, timeout=10)
        with response:
            if body is not None:
                require(response.status == 201, f"Unexpected submission status {response.status}")
            return json.load(response)

    def submit(self, name, rows):
        response = self.api("/api/v1/jobs", {"fileName": f"{name}.csv", "filePath": self.fixture(rows)})
        job = str(uuid.UUID(response["jobId"]))
        require(response["state"] == "QUEUED" and response["messageId"],
                f"{name} was not published to Redis by the API")
        with (LOG / "submissions.tsv").open("a") as record:
            record.write(f"{name}\t{job}\t{response['messageId']}\t{rows}\n")
        return job, response["messageId"]

    def status(self, job):
        self.check_services()
        return self.api(f"/api/v1/jobs/{job}")

    def wait_state(self, job, expected, timeout=TIMEOUT):
        def check():
            status = self.status(job)
            state = status["state"]
            if state == expected:
                return status
            require(state not in {"SUCCEEDED", "DEAD_LETTERED", "CANCELLED"},
                    f"Job {job} reached {state} while waiting for {expected}: {status['lastError']}")
            return None

        return wait_for(f"{job} to reach {expected}", check, timeout=timeout)

    def pod(self, job, attempt=1):
        selector = f"job_id={job},attempt={attempt}"
        pods = json.loads(kube("get", "pods", "--selector", selector, "-o", "json"))["items"]
        require(len(pods) <= 1, f"Multiple pods exist for {job} attempt {attempt}")
        return next(iter(pods), None)

    def started_pod(self, job):
        pod = self.pod(job)
        state = workload_state(pod or {})
        if "running" in state or "terminated" in state:
            return pod
        return None

    def verify_rows(self, job, rows):
        actual = mysql(f"""
            SELECT COUNT(*), COUNT(DISTINCT line_number), COUNT(DISTINCT account_number),
                   COALESCE(SUM(NOT (account_number <=> CONCAT('e2e-', line_number)
                      AND email <=> CONCAT('p', line_number, '@example.test')
                      AND payment_due_date <=> '2026-01-02'
                      AND payment_amount <=> line_number + 0.25
                      AND line_number BETWEEN 1 AND {rows})), 0)
            FROM account_payment WHERE job_id = '{job}';
        """)
        require(actual.split("\t") == [str(rows), str(rows), str(rows), "0"],
                f"{job} expected {rows} source rows without duplicates or mismatches, got {actual!r}")
        progress = mysql(f"""
            SELECT records_read, records_inserted, records_failed, checkpoint_offset
            FROM file_progress WHERE job_id = '{job}' AND step = 'LOAD';
        """)
        require(progress.split("\t") == [str(rows), str(rows), "0", str(rows)],
                f"{job} has unexpected final LOAD progress {progress!r}")

    def memory(self, job, minimum_samples):
        stats = mysql(f"""
            SELECT COUNT(DISTINCT sampled_at), COALESCE(MAX(memory_bytes), 0)
            FROM pod_resource_sample WHERE job_id = '{job}' AND attempt_number = 1;
        """)
        samples, peak = map(int, stats.split("\t"))
        persisted = mysql(f"SELECT peak_memory_bytes FROM job_attempt WHERE job_id = '{job}' AND exit_code = 0;")
        require(samples >= minimum_samples and 0 < peak <= LIMIT_BYTES and persisted == str(peak),
                f"{job} memory evidence invalid: {samples} samples, sampled peak {peak} bytes,"
                f" attempt peak {persisted} bytes, limit {LIMIT_BYTES} bytes")
        pod = self.pod(job)
        limit = pod["spec"]["containers"][0]["resources"]["limits"]["memory"]
        require(limit == "512Mi", f"{job} was scheduled with unexpected pod memory limit {limit}")
        return peak

    def fifo(self):
        jobs = [self.submit(f"fifo-{number:02d}", 1000)[0] for number in range(1, 6)]
        queued = [fields["jobId"] for _, fields in stream_entries(STREAM)]
        require(queued == jobs, "Numbered jobs were not all queued in order before dispatch")
        self.start("consumer", log_name="consumer-fifo", MAX_CONCURRENT_JOBS="1")
        for job in jobs:
            self.wait_state(job, "SUCCEEDED")
        actual = mysql("""
            SELECT a.job_id FROM job_attempt a JOIN job j ON a.job_id = j.job_id
            WHERE j.file_name LIKE 'fifo-%' ORDER BY a.started_at, a.attempt_id;
        """).splitlines()
        require(actual == jobs, f"Expected FIFO {jobs}, observed start order {actual}")
        return f"{len(jobs)}/{len(jobs)} numbered jobs dispatched in order (MySQL attempt history)"

    def prompt_start(self):
        latencies = []
        for number in range(1, 6):
            job, entry = self.submit(f"idle-{number:02d}", 1000)
            pod = wait_for(f"workload container for {job} to start", lambda: self.started_pod(job), timeout=35)
            state = workload_state(pod)
            started = (state.get("running") or state["terminated"])["startedAt"]
            latency = timestamp(started) - int(entry.split("-")[0]) / 1000
            # Kubernetes uses second precision while Redis uses milliseconds.
            require(latency >= -1, f"Redis and Kubernetes clocks disagree for {job}: {latency:.3f}s")
            latencies.append(max(0, latency))
            self.wait_state(job, "SUCCEEDED")
        p95 = sorted(latencies)[math.ceil(0.95 * len(latencies)) - 1]
        require(p95 <= 30, f"Idle-cluster p95 {p95:.2f}s exceeded 30s")
        return f"idle enqueue-to-container-start p95 {p95:.2f}s (5 trials, target <=30s)"

    def gate(self, seconds):
        # Delay the start of batch two in the isolated database so the test can act after batch one commits.
        mysql(f"""
            CREATE TRIGGER e2e_pause_second_batch BEFORE INSERT ON account_payment FOR EACH ROW
            SET @e2e_gate = IF(NEW.line_number = {CHECKPOINT + 1}, SLEEP({seconds}), 0);
        """, root=True)

    def clear_gate(self):
        mysql("DROP TRIGGER IF EXISTS e2e_pause_second_batch;", root=True)

    def concurrency(self):
        self.stop("consumer")
        self.fixture(POOL_ROWS)
        self.gate(18)
        try:
            jobs = [self.submit(f"concurrent-{number:02d}", POOL_ROWS)[0] for number in range(1, POOL_JOBS + 1)]
            with PodWatch(jobs) as watch:
                self.start("consumer", MAX_CONCURRENT_JOBS=str(CAPACITY))
                for job in jobs:
                    self.wait_state(job, "SUCCEEDED")
                    watch.check()

                def watch_complete():
                    watch.check()
                    return watch.terminal_jobs.issuperset(jobs)

                wait_for("all terminal pod events to reach the concurrency watch", watch_complete, timeout=10)
                require(watch.peak == CAPACITY, f"Load never exercised both slots (peak {watch.peak})")
        finally:
            self.clear_gate()
        for job in jobs:
            self.verify_rows(job, POOL_ROWS)
        peaks = [self.memory(job, 1) for job in jobs]
        return (f"{len(jobs)} jobs x {POOL_ROWS:,} rows, zero duplicates or mismatches; "
                f"peak active pods {watch.peak}/{CAPACITY}, peak memory {max(peaks) / 2**20:.1f}/512 MiB")

    def flat_memory(self):
        # Keep both runs long enough for repeated Metrics Server scrapes without pausing the loader.
        self.stop("consumer")
        self.start("consumer", log_name="consumer-memory", MAX_CONCURRENT_JOBS=str(CAPACITY),
                   WORKLOAD_CPU_LIMIT="200m")
        sizes = (500_000, 2_000_000)
        peaks = []
        for rows in sizes:
            job, _ = self.submit(f"memory-{rows}", rows)
            self.wait_state(job, "SUCCEEDED", timeout=900)
            self.verify_rows(job, rows)
            peaks.append(self.memory(job, 2))
        difference = abs(peaks[1] - peaks[0]) / peaks[0] * 100
        require(difference < 10, f"Memory peaks differed by {difference:.2f}%: {peaks} bytes")
        return (f"{sizes[0]:,} vs {sizes[1]:,} rows, peaks {peaks[0] / 2**20:.1f} and "
                f"{peaks[1] / 2**20:.1f} MiB ({difference:.2f}% difference, target <10%)")

    def checkpoint(self, job):
        return int(mysql(f"""
            SELECT COALESCE(MAX(checkpoint_offset), 0)
            FROM file_progress WHERE job_id = '{job}' AND step = 'LOAD';
        """))

    def running_at_checkpoint(self, job):
        def check():
            status = self.status(job)
            offset = self.checkpoint(job)
            require(offset <= CHECKPOINT and status["state"] != "SUCCEEDED",
                    f"Missed the first committed checkpoint for {job}: {offset}")
            pod = self.started_pod(job)
            if offset == CHECKPOINT and status["state"] == "RUNNING" and pod:
                require("running" in workload_state(pod), f"{job} is no longer running")
                return pod
            return None

        return wait_for(f"{job} to be RUNNING at checkpoint {CHECKPOINT}", check, timeout=45)

    def api_accuracy(self):
        self.gate(5)
        try:
            job, _ = self.submit("api-state", FAILURE_ROWS)
            pod = wait_for(f"pod for {job} to start", lambda: self.started_pod(job), timeout=35)
            require("running" in workload_state(pod), f"Missed the Running phase for {job}")
            running_at = timestamp(workload_state(pod)["running"]["startedAt"])
            self.wait_state(job, "RUNNING", timeout=10)
            running_lag = time.time() - running_at
            self.wait_state(job, "SUCCEEDED")
            pod = self.pod(job)
            require(pod["status"]["phase"] == "Succeeded", "API success disagrees with Kubernetes pod phase")
            terminal_lag = time.time() - timestamp(workload_state(pod)["terminated"]["finishedAt"])
            require(0 <= running_lag <= 10 and 0 <= terminal_lag <= 10,
                    f"API agreement exceeded 10s (running {running_lag:.2f}s, succeeded {terminal_lag:.2f}s)")
        finally:
            self.clear_gate()
        return f"API matched pod RUNNING in {running_lag:.2f}s and SUCCEEDED in {terminal_lag:.2f}s"

    def pod_kill(self):
        self.gate(10)
        try:
            job, _ = self.submit("pod-kill", FAILURE_ROWS)
            pod = self.running_at_checkpoint(job)
            first_pod = pod["metadata"]["name"]
            kube("delete", "pod", first_pod, "--grace-period=1", "--wait=false")
            retry = self.wait_state(job, "RETRY_WAIT", timeout=45)
            require(retry["attemptCount"] == 1, "RETRY_WAIT was not recorded for attempt one")
            retry_at = mysql(f"SELECT UNIX_TIMESTAMP(retry_at) FROM job WHERE job_id = '{job}';")
            require(retry_at and retry_at != "NULL", "Tracker did not persist a retry deadline")
            require(self.checkpoint(job) == CHECKPOINT,
                    "Checkpoint did not survive deletion of the first pod")
        finally:
            self.clear_gate()
        self.wait_state(job, "SUCCEEDED")
        attempts = [line.split("\t") for line in mysql(f"""
            SELECT attempt_number, pod_name, COALESCE(exit_code, -1), COALESCE(failure_reason, '')
            FROM job_attempt WHERE job_id = '{job}' ORDER BY attempt_number;
        """).splitlines()]
        require(len(attempts) == 2 and attempts[0][:2] == ["1", first_pod]
                and attempts[0][2] != "0" and attempts[0][3]
                and attempts[1][0] == "2" and attempts[1][1] not in {first_pod, "NULL"}
                and attempts[1][2] == "0", f"Expected two attempts on different pods, got {attempts}")
        entries = [(entry, fields["attempt"]) for entry, fields in stream_entries(STREAM)
                   if fields.get("jobId") == job]
        require([attempt for _, attempt in entries] == ["1", "2"]
                and int(entries[1][0].split("-")[0]) / 1000 >= float(retry_at) - 0.001,
                f"Expected exactly one Redis requeue at or after {retry_at}, got {entries}")
        # The worker uses plain INSERT with a (job_id, line_number) primary key.
        # A successful second attempt with that committed prefix still present proves it resumed.
        prefix = int(mysql(f"""
            SELECT COUNT(*) FROM account_payment p JOIN job_attempt a ON p.job_id = a.job_id
            WHERE p.job_id = '{job}' AND p.line_number <= {CHECKPOINT}
              AND a.attempt_number = 2 AND p.loaded_at < a.started_at;
        """))
        require(prefix == CHECKPOINT, f"Retry did not preserve all {CHECKPOINT} previously committed rows")
        self.verify_rows(job, FAILURE_ROWS)
        return (f"pod {first_pod} deleted at row {CHECKPOINT}; RETRY_WAIT, janitor requeue, "
                f"attempt 2 on {attempts[1][1]}, {FAILURE_ROWS:,} matched rows")

    def tracker_restart(self):
        self.gate(15)
        try:
            jobs = [self.submit(f"tracker-restart-{number}", FAILURE_ROWS)[0] for number in (1, 2)]
            for job in jobs:
                self.running_at_checkpoint(job)
            self.stop("status-tracker", force=True)

            def pod_succeeded(job):
                pod = self.pod(job)
                phase = (pod or {}).get("status", {}).get("phase")
                require(phase != "Failed", f"Workload {job} failed while tracker was down")
                return phase == "Succeeded"

            for job in jobs:
                wait_for(f"pod for {job} to finish with tracker stopped", lambda: pod_succeeded(job), timeout=45)
                stale = mysql(f"SELECT state FROM job WHERE job_id = '{job}';")
                require(stale == "RUNNING", f"Expected stale RUNNING for {job} with tracker down, got {stale}")
        finally:
            self.clear_gate()
        started = time.monotonic()
        log = self.start("status-tracker", log_name="status-tracker-restart")

        def reconciled():
            return all(self.status(job)["state"] == "SUCCEEDED" for job in jobs)

        wait_for("both stale MySQL jobs to reach SUCCEEDED", reconciled, timeout=60)
        elapsed = time.monotonic() - started
        require(elapsed <= 60, f"Tracker took {elapsed:.2f}s to repair the MySQL jobs")
        wait_for("startup reconciliation to report both repaired transitions",
                 lambda: re.search(r"Reconciled \d+ pods: 2 job transitions", log.read_text()), timeout=5)
        for job in jobs:
            require(mysql(f"SELECT COUNT(*) FROM job_attempt WHERE job_id = '{job}' AND exit_code = 0;") == "1",
                    f"Tracker restart did not record exactly one successful attempt for {job}")
            self.verify_rows(job, FAILURE_ROWS)
        return f"reconciled two stale MySQL jobs from RUNNING to SUCCEEDED in {elapsed:.2f}s (target <=60s)"

    def dead_letters(self):
        invalid, _ = self.submit("invalid-csv", 0)
        malformed = str(uuid.uuid4())
        mysql(f"""
            INSERT INTO job (job_id, file_name, file_path)
            VALUES ('{malformed}', 'malformed-message.csv', 'malformed-message.csv');
        """)
        original = redis("XADD", STREAM, "*", "jobId", malformed, "schemaVersion", "bogus", "attempt", "1")
        require(re.fullmatch(r"\d+-\d+", original), f"Redis did not accept malformed fixture: {original}")
        self.wait_state(malformed, "DEAD_LETTERED", timeout=30)
        self.wait_state(invalid, "DEAD_LETTERED", timeout=45)

        def dlq_and_ack():
            records = [fields for _, fields in stream_entries(DLQ)
                       if fields.get("jobId") in {invalid, malformed}]
            pending = redis("XPENDING", STREAM, GROUP, output="--json")[0]
            return records if len(records) >= 2 and pending == 0 else None

        records = wait_for("two correlated DLQ entries and no pending Redis messages",
                           dlq_and_ack, timeout=10)
        require(len(records) == 2, f"Expected two DLQ records, got {records}")
        by_job = {record["jobId"]: record for record in records}
        bad_file, bad_message = by_job[invalid], by_job[malformed]
        require(bad_file.get("source") == "status-tracker" and bad_file.get("attempt") == "1"
                and bad_file.get("exitCode") == "20" and bad_file.get("reason"),
                f"Invalid CSV did not dead-letter on its first non-retriable exit: {bad_file}")
        require(bad_message.get("source") == "consumer" and bad_message.get("originalEntryId") == original
                and bad_message.get("payload.schemaVersion") == "bogus" and bad_message.get("reason"),
                f"Malformed Redis message was not quarantined with its original payload: {bad_message}")
        require(mysql(f"""
            SELECT COUNT(*) FROM job
            WHERE job_id IN ('{invalid}', '{malformed}') AND state = 'DEAD_LETTERED' AND retry_at IS NULL;
        """) == "2", "A permanent failure entered the retry path")
        require(mysql(f"""
            SELECT job_id, attempt_number, exit_code FROM job_attempt
            WHERE job_id IN ('{invalid}', '{malformed}');
        """) == f"{invalid}\t1\t20", "Permanent failures created unexpected workload attempts")
        require(not self.pod(malformed), "Malformed message unexpectedly created a Kubernetes pod")
        for job in (invalid, malformed):
            entries = [entry for entry, fields in stream_entries(STREAM) if fields.get("jobId") == job]
            require(len(entries) == 1, f"Permanent failure {job} was requeued")
        return f"invalid CSV {invalid} and malformed message {original} quarantined once and acknowledged"

    def evidence(self):
        for name, sql in {
            "jobs": "SELECT file_name, job_id, state, attempt_count, retry_at, last_error FROM job ORDER BY created_at;",
            "attempts": ("SELECT job_id, attempt_number, pod_name, started_at, ended_at, exit_code, peak_memory_bytes "
                         "FROM job_attempt ORDER BY attempt_id;"),
            "memory-samples": ("SELECT job_id, attempt_number, pod_name, sampled_at, cpu_nanocores, memory_bytes "
                               "FROM pod_resource_sample ORDER BY job_id, attempt_number, sampled_at;"),
        }.items():
            (LOG / f"{name}.tsv").write_text(mysql(sql) + "\n")
        for name, key in (("queue", STREAM), ("dead-letters", DLQ)):
            (LOG / f"{name}.json").write_text(json.dumps(dict(stream_entries(key)), indent=2) + "\n")
        (LOG / "kubernetes.txt").write_text(kube("get", "pods,jobs") + "\n")

    def cleanup(self):
        for service in list(self.services):
            self.stop(service)
        failures = []
        try:
            redis("DEL", STREAM, STREAM + ":submission-receipts", DLQ, DLQ + ":receipts")
        except (RuntimeError, subprocess.SubprocessError) as exc:
            failures.append(str(exc))
        if self.bucket_created:
            for key in sorted(self.objects):
                try:
                    self.s3("DELETE", key)
                except (RuntimeError, subprocess.SubprocessError) as exc:
                    failures.append(str(exc))
            try:
                self.s3("DELETE")
            except (RuntimeError, subprocess.SubprocessError) as exc:
                failures.append(str(exc))
        return failures


def main():
    suite = Suite()
    cases = [
        ("M2  FIFO dispatch", suite.fifo),
        ("M3  Prompt start", suite.prompt_start),
        ("M1/M7  Concurrent data integrity and pod ceiling", suite.concurrency),
        ("M5  API status accuracy", suite.api_accuracy),
        ("M6  Pod kill and checkpoint resume", suite.pod_kill),
        ("M8  Tracker restart recovery", suite.tracker_restart),
        ("DLQ  Permanent failure quarantine", suite.dead_letters),
        ("M4  Flat memory", suite.flat_memory),
    ]
    passed = failed = skipped = 0
    try:
        suite.setup()
        for label, scenario in cases:
            if failed:
                print(f"SKIP {label} — preceding scenario failed")
                skipped += 1
                continue
            print(f"RUN  {label}")
            try:
                detail = scenario()
            except Exception as exc:
                print(f"FAIL {label} — {exc}")
                failed += 1
            else:
                print(f"PASS {label} — {detail}")
                passed += 1
    except Exception as exc:
        print(f"FAIL suite setup — {exc}")
        failed += 1
        skipped = len(cases) - passed
    finally:
        try:
            suite.evidence()
        except Exception as exc:
            print(f"FAIL evidence collection — {exc}")
            failed += 1
        for failure in suite.cleanup():
            print(f"FAIL cleanup — {failure}")
            failed += 1
    print(f"\nTEST-1 summary — {passed} passed, {failed} failed, {skipped} skipped")
    return int(bool(failed))


def interrupted(signum, _):
    raise KeyboardInterrupt(signal.Signals(signum).name)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    raise SystemExit(main())
