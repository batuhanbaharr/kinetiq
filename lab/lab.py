#!/usr/bin/env python3
"""Run local workload and recovery experiments in a private Compose project."""

import argparse
import json
import os
import secrets
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "out" / "lab"
WORKER_COUNTS = (1, 2, 4)
JOB_PORT = 18080
REPORTING_PORT = 18081
GRAFANA_PORT = 13000
PROMETHEUS_PORT = 19091
GROUP = "kinetiq-reporting-v1"


def load_credentials():
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / "session.json"
    if path.exists():
        return json.loads(path.read_text())

    credentials = {"id": uuid.uuid4().hex, "password": secrets.token_hex(24)}
    with open(path, "w", encoding="utf-8") as file:
        json.dump(credentials, file)
    os.chmod(path, 0o600)
    return credentials


@dataclass(frozen=True)
class LabSession:
    tenant: uuid.UUID
    project: str
    env: dict[str, str] = field(repr=False)


@cache
def session():
    credentials = load_credentials()
    tenant = uuid.UUID(hex=credentials["id"])
    project = f"kinetiq-lab-{tenant.hex[:10]}"
    env = {
        **os.environ,
        "KINETIQ_DB_PASSWORD": credentials["password"],
        "KINETIQ_REPORTING_DB_PASSWORD": credentials["password"],
        "KINETIQ_TENANT_ID": str(tenant),
        "KINETIQ_DB_PORT": "15432",
        "KINETIQ_REPORTING_DB_PORT": "15433",
        "KINETIQ_KAFKA_PORT": "19092",
        "KINETIQ_HTTP_PORT": str(JOB_PORT),
        "KINETIQ_REPORTING_HTTP_PORT": str(REPORTING_PORT),
        "KINETIQ_GRAFANA_PORT": str(GRAFANA_PORT),
        "KINETIQ_PROMETHEUS_PORT": str(PROMETHEUS_PORT),
        "COMPOSE_PROFILES": "monitoring",
        "KINETIQ_CACHE_ENABLED": "false",
    }
    return LabSession(tenant, project, env)


def dc(*args, capture=False, timeout=180, **kwargs):
    lab = session()
    command = [
        "docker", "compose", "--env-file", os.devnull,
        "-p", lab.project, "-f", str(ROOT / "compose.yaml"), *args,
    ]
    result = subprocess.run(
        command, env=lab.env, text=True, timeout=timeout, check=True,
        stdout=subprocess.PIPE if capture else None, **kwargs,
    )
    if capture:
        return result.stdout.strip()


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait(condition, label, seconds=90):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            value = condition()
            if value:
                return value
        except OSError:
            pass  # Services may refuse connections during startup.
        time.sleep(1)
    raise TimeoutError(label)


def api(port, path, **kwargs):
    request = urllib.request.Request(f"http://127.0.0.1:{port}{path}", **kwargs)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def query(expr):
    url = "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    return api(PROMETHEUS_PORT, url)["data"]["result"]


def sql(statement, reporting=False):
    if reporting:
        service, user = "reporting-postgres", "reporting"
    else:
        service, user = "postgres", "kinetiq"
    return dc(
        "exec", "-T", service, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
        "-U", user, "-c", statement, capture=True, timeout=15,
    )


def targets(expected):
    def ready():
        data = api(PROMETHEUS_PORT, "/api/v1/targets")["data"]
        workers = [t for t in data["activeTargets"] if t["labels"]["job"] == "worker-service"]
        addresses = {t["labels"]["instance"] for t in workers if t["health"] == "up"}
        samples = query('up{job="worker-service"} == 1')
        scraped = {sample["metric"]["instance"] for sample in samples}
        apis = query('up{job=~"job-service|reporting-service"} == 1')

        # DNS discovery and the latest scrape may disagree just after scaling.
        if len(workers) != expected or len(addresses) != expected:
            return None
        if scraped == addresses and len(apis) == 2:
            return sorted(addresses)

    message = f"expected {expected} distinct healthy worker targets"
    print("Scraping", wait(ready, message, 45), flush=True)


def running_workers():
    containers = dc("ps", "-q", "--status", "running", "worker-service", capture=True)
    return len(containers.splitlines())


def scale(workers):
    require(workers in WORKER_COUNTS, "choose 1, 2 or 4")
    dc("up", "-d", "--no-deps", "--wait", "--scale", f"worker-service={workers}", "worker-service")
    targets(workers)


def summary():
    return api(REPORTING_PORT, "/api/v1/reports/summary")


def totals(count):
    return {"completedJobs": count, "totalPages": 2 * count}


def baseline():
    count = int(sql(f"SELECT count(*) FROM jobs WHERE tenant_id='{session().tenant}'"))
    unfinished = sql("SELECT count(*) FROM jobs WHERE state <> 'SUCCEEDED'")
    require(unfinished == "0", "unfinished or failed jobs")
    wait(lambda: summary() == totals(count), "previous projection still behind")
    return count


def check_outage(before):
    def send_failed():
        failures = sql("""
            SELECT coalesce(sum(failed_attempts), 0)
            FROM job_succeeded_outbox WHERE published_at IS NULL
        """)
        return int(failures) > 0

    wait(send_failed, "missing send failure", 35)
    require(summary() == totals(before), "report advanced during outage")


def check_projection(expected, facts):
    pending = "SELECT count(*) FROM job_succeeded_outbox WHERE published_at IS NULL"
    wait(lambda: summary() == totals(expected), "projection timeout", 180)
    wait(lambda: sql(pending) == "0", "outbox still pending")
    rows = sql(f"""
        SELECT job_id, event_id, tenant_id, page_count
        FROM successful_jobs WHERE tenant_id='{session().tenant}'
    """, reporting=True)
    projected = [tuple(row.split("|")) for row in rows.splitlines()]
    require(len(projected) == expected and facts.issubset(projected), "projection mismatch")


def reconcile(run, count, before, attempts=1, offline=False):
    """Match each completed job to its outbox event and, when online, its reporting row."""
    prefix = uuid.UUID(hex=run).hex
    rows = sql(f"""
        SELECT j.id, o.event_id, j.tenant_id, j.page_count, j.attempts, j.fencing_token,
               o.published_at IS NOT NULL
        FROM jobs j LEFT JOIN job_succeeded_outbox o ON j.id = o.job_id
        WHERE j.tenant_id='{session().tenant}' AND j.idempotency_key LIKE '{prefix}-%'
          AND j.state='SUCCEEDED'
    """).splitlines()

    facts = set()
    for row in rows:
        job, event, owner, pages, tries, token, published = row.split("|")
        require(event and pages == "2" and tries == token == str(attempts), row)
        if offline:
            require(published == "f", "unexpected publication")
        facts.add((job, event, owner, pages))
    require(len(facts) == len(rows) == count, f"expected {count} successes, saw {len(facts)}")

    if offline:
        check_outage(before)
    else:
        check_projection(before + count, facts)
    print(
        f"{prefix} verified {count} successes, {count * 2} pages, "
        f"{attempts} attempt(s) each. Report {summary()}"
    )
    return {job for job, *_ in facts}


def participation(ids):
    logs = dc("logs", "--no-color", "worker-service", capture=True)
    by_worker = {}
    seen = set()
    for line in logs.splitlines():
        prefix, marker, message = line.partition("Completed PDF job ")
        if not marker:
            continue
        job = message.split()[0]
        if job in ids:
            worker = prefix.partition("|")[0].strip()
            by_worker[worker] = by_worker.get(worker, 0) + 1
            seen.add(job)
    require(seen == ids, "incomplete worker logs")
    return by_worker


def sample_timer(service, timer, index=1):
    path = "/metrics" if service == "worker-service" else "/actuator/prometheus"
    raw = dc(
        "exec", "-T", "--index", str(index), service, "curl", "-fsS",
        "localhost:9000" + path, capture=True, timeout=10,
    )
    prefix = timer + "_seconds_"
    values = {}
    for line in raw.splitlines():
        if line.startswith(prefix) and "{" not in line:
            name, value, *_ = line.split()
            values[name] = float(value)
    return values[prefix + "count"], values[prefix + "sum"]


def timings(workers):
    # Read each replica directly so short runs don't depend on Prometheus scrape timing.
    samples = elapsed = 0
    for index in range(1, workers + 1):
        count, seconds = sample_timer("worker-service", "kinetiq_worker_processing", index)
        samples += count
        elapsed += seconds
    return {
        "processing": (samples, elapsed),
        "queue": sample_timer("job-service", "kinetiq_queue_wait"),
        "projection": sample_timer("reporting-service", "kinetiq_projection_delay"),
    }


def timer_means(start, end, expected, offline):
    means = {}
    for key, (samples, elapsed) in end.items():
        initial_samples, initial_elapsed = start[key]
        delta = samples - initial_samples
        if delta == expected:
            means[key] = 1000 * (elapsed - initial_elapsed) / delta
        elif not (offline and key == "projection"):
            print(f"{key} samples {delta}, expected {expected}. Check resets and concurrent activity.")
    return means


def run_k6(run, count, rate, seconds):
    return dc(
        "run", "--rm", "--no-deps", "-T",
        "-e", f"RUN={run}", "-e", f"COUNT={count}",
        "-e", f"RATE={rate}", "-e", f"SECONDS={seconds}",
        "k6", "run", "-q", "/scripts/workload.js",
        capture=True, timeout=max(300, seconds + 90),
    )


def workload(workers=1, count=100, rate=0, seconds=120, offline=False):
    before = baseline()
    run = uuid.uuid4().hex
    expected = rate * seconds if rate else count
    print("Starting", run, expected, flush=True)
    if offline:
        (OUT / "outage.json").write_text(json.dumps([run, expected, before]))

    start = timings(workers)
    raw = run_k6(run, count, rate, seconds)
    result = json.loads(raw)
    path = OUT / f"{run}.json"
    path.write_text(raw)  # Keep the k6 output even if reconciliation fails.
    submitted = result["submitted"]["count"]
    succeeded = result["succeeded"]["count"]
    failed = result["failed_jobs"]["count"]
    dropped = result.get("dropped_iterations", {}).get("count", 0)
    require(
        submitted == succeeded == expected and failed == dropped == 0,
        f"incomplete k6 run, inspect {path}",
    )

    ids = reconcile(run, expected, before, offline=offline)
    end = timings(workers)
    result["meansMs"] = timer_means(start, end, expected, offline)
    result["workers"] = participation(ids)
    result["replicas"] = workers
    result["run"] = run
    path.write_text(json.dumps(result, indent=2))
    print(
        "Observed", result["workers"], "jobs/s", round(result["succeeded"]["rate"], 2),
        "completion ms", result["completion"], "means ms", result["meansMs"], flush=True,
    )
    return result


def resources(runs):
    # Measure from the first submission through the last success, excluding warm-up.
    keys = [uuid.UUID(hex=run["run"]).hex for run in runs]
    prefixes = ", ".join(f"'{key}'" for key in keys)
    window = sql(f"""
        SELECT extract(epoch FROM min(submitted_at)),
               extract(epoch FROM max((payload->>'occurredAt')::timestamptz))
        FROM jobs JOIN job_succeeded_outbox ON job_id = id
        WHERE left(idempotency_key, 32) IN ({prefixes})
    """)
    start, end = window.split("|")
    expressions = (
        'sum(process_cpu_usage{job="worker-service"})',
        'sum(jvm_memory_used_bytes{area="heap",job="worker-service"})',
        "kinetiq_jobs_queued",
        "kinetiq_outbox_pending",
        "kinetiq_outbox_oldest_seconds",
    )
    for expr in expressions:
        params = urllib.parse.urlencode({"start": start, "end": end, "step": 5, "query": expr})
        response = api(PROMETHEUS_PORT, "/api/v1/query_range?" + params)
        values = []
        for series in response["data"]["result"]:
            for _, value in series["values"]:
                values.append(float(value))
        if values:
            print(expr, len(values), "samples, mean", sum(values) / len(values), "peak", max(values))
        else:
            print(expr, "no samples")


def compare(repeats):
    measurements = {}
    rates = {}
    for workers in WORKER_COUNTS:
        scale(workers)
        workload(workers, 20)  # Warm up each configuration separately.
        runs = []
        participants = set()
        for _ in range(repeats):
            result = workload(workers)
            runs.append(result)
            participants.update(result["workers"])
        resources(runs)
        require(len(participants) == workers, "missing worker evidence")
        measurements[workers] = runs
        rates[workers] = statistics.median(run["succeeded"]["rate"] for run in runs)

    for workers, rate in rates.items():
        speedup = rate / rates[1]
        print(
            f"{workers} workers: {rate:.2f} jobs/s, speedup {speedup:.3f}, "
            f"efficiency {speedup / workers:.1%}"
        )
    (OUT / "comparison.json").write_text(json.dumps(measurements, indent=2))


def hold():
    before = baseline()
    dc("stop", "worker-service")
    dc("up", "-d", "--build", "--wait", "held-worker", timeout=600)
    run = uuid.uuid4().hex
    response = api(
        JOB_PORT, "/api/v1/jobs", data=b'{"fixtureId":"sample-pdf"}',
        headers={"Content-Type": "application/json", "Idempotency-Key": run + "-0"},
    )
    job = response["id"]
    (OUT / "crash.json").write_text(json.dumps([run, before, job]))
    statement = f"""
        SELECT state, attempts, fencing_token, lease_expires_at
        FROM jobs WHERE id='{uuid.UUID(job)}'
    """
    wait(lambda: sql(statement).startswith("RUNNING|1|1|"), "held claim", 30)
    first = sql(statement)
    print(job, first, flush=True)
    scale(1)

    def renewed():
        current = sql(statement)
        return current != first and current.startswith("RUNNING|1|1|")

    wait(renewed, "renewal", 35)
    print("Renewed", sql(statement), flush=True)


def crash():
    run, before, job = json.loads((OUT / "crash.json").read_text())
    state = sql(f"SELECT state, attempts, fencing_token FROM jobs WHERE id='{uuid.UUID(job)}'")
    require(state == "RUNNING|1|1", "expected original live execution")
    dc("kill", "-s", "SIGKILL", "held-worker")
    print("Owner killed. Watching the replacement poll.", flush=True)

    def succeeded():
        return api(JOB_PORT, "/api/v1/jobs/" + job)["state"] == "SUCCEEDED"

    wait(succeeded, "expired job recovery", 100)
    reconcile(run, 1, before, attempts=2)
    print(participation({job}))


def offsets():
    output = dc(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "kafka:29092", "--describe", "--group", GROUP,
        capture=True, timeout=30,
    )
    print(output, flush=True)
    rows = [line.split() for line in output.splitlines() if line.startswith(GROUP)]
    if len(rows) != 3:
        return {}

    checkpoints = {}
    for row in rows:
        partition, committed, _, lag = row[2:6]
        if lag not in ("0", "-"):
            return {}
        if committed.isdigit():
            checkpoints[partition] = int(committed)
    return checkpoints


def wait_for_offset_advance(checkpoints, message):
    previous = sum(checkpoints.values())
    wait(lambda: sum(offsets().values()) > previous, message)


def recover():
    run, count, before = json.loads((OUT / "outage.json").read_text())
    dc("up", "-d", "--wait", "kafka")
    dc("run", "--rm", "--no-deps", "kafka-init")
    reconcile(run, count, before)

    # Reuse the original event and key so only the Kafka offset changes.
    prefix = uuid.UUID(hex=run).hex
    record = sql(f"""
        SELECT job_id::text || ':' || payload::text FROM job_succeeded_outbox o
        JOIN jobs j ON j.id = o.job_id WHERE idempotency_key='{prefix}-0'
    """)
    require(record, "outage record not found")
    checkpoints = wait(offsets, "group catch-up")
    metric = "kinetiq_projection_duplicates_total"
    previous = float(query(metric)[0]["value"][1])
    dc(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:29092", "--topic", "kinetiq.jobs.v1",
        "--reader-property", "parse.key=true", "--reader-property", "key.separator=:",
        input=record + "\n", timeout=35,
    )

    def duplicate_seen():
        return any(float(sample["value"][1]) > previous for sample in query(metric))

    wait(duplicate_seen, "expected a consumed duplicate")
    reconcile(run, count, before)
    wait_for_offset_advance(checkpoints, "duplicate offset commit")


def restart():
    before = baseline()
    checkpoints = wait(offsets, "no committed offsets")
    dc("stop", "worker-service", "job-service", "reporting-service")
    dc("up", "-d", "--wait", "worker-service", "reporting-service")
    require(baseline() == before, "data changed during restart")
    wait(lambda: offsets() == checkpoints, "checkpoint mismatch", 60)
    workload(running_workers(), 1)
    wait_for_offset_advance(checkpoints, "no new committed offset")


def dashboard():
    grafana = api(GRAFANA_PORT, "/api/dashboards/uid/kinetiq")["dashboard"]
    require(grafana["title"] == "Kinetiq - System Overview", "dashboard missing")
    datasource = api(GRAFANA_PORT, "/api/datasources/uid/kinetiq")
    require(datasource["url"] == "http://prometheus:9090", "datasource")
    proxy = "/api/datasources/proxy/uid/kinetiq/api/v1/query?"
    for panel in grafana["panels"]:
        for target in panel["targets"]:
            params = urllib.parse.urlencode({"query": target["expr"]})
            data = api(GRAFANA_PORT, proxy + params)
            values = [sample["value"][1] for sample in data["data"]["result"]]
            print(panel["title"], target["legendFormat"], values or "absent")


def up():
    dc("up", "-d", "--build", "--scale", "worker-service=1", timeout=900)
    wait(lambda: summary() == totals(int(sql("SELECT count(*) FROM jobs"))), "startup")
    targets(1)
    workload(count=1)
    dashboard()


def ready_workers():
    workers = running_workers()
    require(workers > 0, "start a worker")
    targets(workers)
    return workers


def outage():
    workers = ready_workers()
    baseline()
    dc("stop", "kafka")
    workload(workers, 10, offline=True)


def main():
    commands = {
        "up": up,
        "hold": hold,
        "crash": crash,
        "outage": outage,
        "recover": recover,
        "restart": restart,
        "dashboard": dashboard,
        "offsets": offsets,
    }
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=[*commands, "scale", "batch", "sustain", "compare", "dc"])
    parser.add_argument("args", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    args = options.args

    print(session().project, file=sys.stderr, flush=True)
    if options.command == "dc":
        dc(*args, timeout=900)
    elif options.command == "scale":
        if not args:
            parser.error("scale requires a worker count (1, 2 or 4)")
        scale(int(args[0]))
    elif options.command == "compare":
        compare(int(args[0]) if args else 3)
    elif options.command == "batch":
        workload(ready_workers(), int(args[0]) if args else 100)
    elif options.command == "sustain":
        if args and len(args) != 2:
            parser.error("sustain expects both rate and duration in seconds")
        rate, seconds = map(int, args) if args else (10, 120)
        result = workload(ready_workers(), rate=rate, seconds=seconds)
        resources([result])
    else:
        commands[options.command]()


if __name__ == "__main__":
    main()
