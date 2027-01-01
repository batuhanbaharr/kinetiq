"""Isolated kind experiments. Run sequentially against the base deployment."""
import argparse
import concurrent.futures
import contextlib
import json
import re
import statistics
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "out/kind"
TOPIC = "kinetiq.jobs.v1"
K = ["kubectl", "--kubeconfig", str(OUT / "kubeconfig"), "--context", "kind-kinetiq-pdf-lab",
     "--namespace", "kinetiq-lab"]
JOBS = "/api/v1/jobs"


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def k(*args, stdin=None, timeout=100):
    return subprocess.run([*K, *args], input=stdin, text=True, stdout=subprocess.PIPE,
                          timeout=timeout, check=True).stdout.strip()


def get(resource):
    return json.loads(k("get", resource, "-o", "json"))


def wait(check, label, timeout=120, delay=0.5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            value = check()
            if value:
                return value
        except (OSError, subprocess.CalledProcessError):
            pass  # Pod endpoints can disappear during recovery.
        time.sleep(delay)
    raise TimeoutError(label)


@contextlib.contextmanager
def forward(service, port):
    # Ask kubectl to allocate a loopback port. Never fall back to a running Compose API.
    proc = subprocess.Popen([*K, "port-forward", "--address=127.0.0.1", "svc/" + service, f":{port}"],
                            stdout=subprocess.PIPE, text=True)
    try:
        match = re.search(r"127\.0\.0\.1:(\d+)", proc.stdout.readline())
        require(match, f"cannot forward {service}")
        yield "http://" + match.group()
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def api(path, key=None, fixture="sample-pdf"):
    req = urllib.request.Request((job_url if path.startswith(JOBS) else report_url) + path)
    if key:
        req.add_header("Content-Type", "application/json")
        req.add_header("Idempotency-Key", key)
        req.data = json.dumps(dict(fixtureId=fixture)).encode()
    try:
        with urllib.request.urlopen(req, timeout=10) as res:
            require(res.status == (202 if key else 200), res.status)
            return json.load(res)
    except urllib.error.HTTPError as error:
        if key and error.code in (409, 503):
            return dict(error=error.code, retry=error.headers.get("Retry-After"))
        raise


def sql(query, reporting=False):
    pod, user = ("reporting-postgres-0", "reporting") if reporting else ("postgres-0", "kinetiq")
    return k("exec", pod, "--", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", user,
             "-c", query, timeout=15)


def summary():
    return api("/api/v1/reports/summary")


def totals(n):
    return dict(completedJobs=n, totalPages=n * 2)


def baseline():
    n = int(sql("SELECT count(*) FROM jobs"))
    require(sql("SELECT count(*) FROM jobs WHERE state <> 'SUCCEEDED'") == "0", "unresolved jobs")
    require(sql("SELECT count(*) FROM job_succeeded_outbox WHERE published_at IS NOT NULL") == str(n),
            "publication backlog")
    wait(lambda: summary() == totals(n), "projection baseline")
    return n


def reconcile(prefix, n, before, attempts=1):
    wait(lambda: summary() == totals(before + n), "reporting did not converge")
    wait(lambda: sql("SELECT count(*) FROM job_succeeded_outbox WHERE published_at IS NULL") == "0",
         "pending publications")
    rows = sql(f"""
        SELECT j.id,o.event_id,j.tenant_id,j.page_count
        FROM jobs j JOIN job_succeeded_outbox o ON j.id=o.job_id
        WHERE idempotency_key LIKE '{uuid.UUID(prefix).hex}-%' AND j.state='SUCCEEDED'
          AND j.attempts={attempts} AND j.fencing_token={attempts} AND j.page_count=2
          AND o.published_at IS NOT NULL
    """).splitlines()
    projections = sql("SELECT job_id,event_id,tenant_id,page_count FROM successful_jobs", True).splitlines()
    require(len(projections) == before + n and len(set(rows)) == n and set(rows).issubset(projections),
            f"identity mismatch for {prefix}")
    require(baseline() == before + n, "unexpected jobs")
    return rows


def scale(n):
    k("scale", "deployment/worker-service", f"--replicas={n}")
    k("rollout", "status", "deployment/worker-service", "--timeout=90s")
    wait(lambda: len(workers()) == n and all(ready(p) for p in workers()), f"{n} workers")


def workers():
    return json.loads(k("get", "pods", "-l", "app=worker-service", "-o", "json"))["items"]


def ready(pod):
    return not pod["metadata"].get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))


def metrics(name):
    worker = name.startswith("worker-service-")
    args = ["-c", "worker"] if worker else []
    path = "/metrics" if worker else "/actuator/prometheus"
    raw = k("exec", name, *args, "--", "curl", "-fsS", "localhost:9000" + path)
    return {line.split()[0]: float(line.split()[1]) for line in raw.splitlines()
            if line.startswith("kinetiq_") and "{" not in line}


def kafka(script, *args):
    return k("exec", "kafka-0", "--", "env", "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m",
             "/opt/kafka/bin/kafka-" + script + ".sh", "--bootstrap-server", "broker:29092",
             "--topic", TOPIC, *args, timeout=40)


def offsets(*args):
    values = kafka("get-offsets", *args).splitlines()
    result = {int(p): int(end) for topic, p, end in (line.split(":") for line in values) if topic == TOPIC}
    require(set(result) == {0, 1, 2}, "expected three partitions")
    return result


def read_events(partition, offset, count):
    raw = kafka("console-consumer", "--partition", str(partition), "--offset", str(offset),
                "--max-messages", str(count), "--timeout-ms", "12000", "--formatter-property", "print.key=true")
    lines = raw.splitlines()
    require(len(lines) == count, "incomplete Kafka read")
    for line in lines:
        key, payload = line.split("\t", 1)
        yield key, json.loads(payload)


def read_event(partition, offset):
    return next(read_events(partition, offset, 1))


def audit():
    """Compare a small, idle lab's full retained history without moving the reporting group's offsets."""
    n = baseline()
    records = sql("""
        SELECT j.id, o.event_id, j.tenant_id, j.page_count,
               extract(epoch FROM (o.payload->>'occurredAt')::timestamptz), o.payload
        FROM jobs j JOIN job_succeeded_outbox o ON j.id=o.job_id
        WHERE j.tenant_id=(o.payload->>'tenantId')::uuid AND j.page_count=(o.payload->>'pageCount')::int
          AND o.event_id=(o.payload->>'eventId')::uuid AND o.job_id=(o.payload->>'jobId')::uuid
          AND o.payload->>'eventType'='JobSucceeded' AND o.payload->>'schemaVersion'='1'
          AND o.published_at IS NOT NULL
    """).splitlines()
    expected, projections = {}, set()
    for line in records:
        key, event, tenant, pages, occurred, raw = line.split("|", 5)
        projections.add((key, event, tenant, pages, occurred))
        expected[key] = json.loads(raw)
    require(len(expected) == len(records) == n, "jobs and outbox disagree")
    rows = sql("""
        SELECT job_id, event_id, tenant_id, page_count, extract(epoch FROM occurred_at)
        FROM successful_jobs
    """, True).splitlines()
    require(len(rows) == n and {tuple(row.split("|")) for row in rows} == projections,
            "outbox and reporting disagree")
    ends = offsets()
    require(not any(offsets("--time", "earliest").values()), "audit needs history from offset zero")
    seen = set()
    for partition, count in ends.items():
        if count:
            for key, payload in read_events(partition, 0, count):
                require(key in expected and expected[key] == payload, f"Kafka mismatch for job {key}")
                seen.add(key)
    require(seen == expected.keys() and offsets() == ends and baseline() == n, "incomplete or changing history")
    return dict(jobs=n, published=len(expected), partitionEnds=ends, kafkaRecords=sum(ends.values()),
                repeatedRecords=sum(ends.values()) - len(seen), projections=len(rows), summary=summary())


def workflow():
    scale(1)
    before, ends = baseline(), offsets()
    prefix = uuid.uuid4().hex
    pod = workers()[0]["metadata"]["name"]
    count = "kinetiq_worker_attempts_total"
    start = metrics(pod)[count]
    job = api(JOBS, prefix + "-0")
    row, = reconcile(prefix, 1, before)
    job_id, event_id, tenant, _ = row.split("|")
    status = api(JOBS + "/" + job_id)
    require(job["id"] == job_id and status["state"] == "SUCCEEDED" and status["pageCount"] == 2, status)
    require(metrics(pod)[count] == start + 1, "expected one gRPC claim")
    after = offsets()
    changed = [p for p in ends if after[p] != ends[p]]
    require(len(changed) == 1 and after[changed[0]] == ends[changed[0]] + 1, "unexpected Kafka activity")
    p, offset = changed[0], ends[changed[0]]
    key, event = read_event(p, offset)
    require(key == job_id == event["jobId"] and event["tenantId"] == tenant
            and event["eventId"] == event_id and event["pageCount"] == 2
            and event["eventType"] == "JobSucceeded", "wrong Kafka record")
    return dict(job=job_id, event=event_id, state=status["state"], pages=2, worker=pod,
                partition=p, offset=offset, before=before, after=summary())


def admission():
    before, prefix = baseline(), uuid.uuid4().hex
    limit = int(sql("SELECT max_active FROM job_capacity WHERE fixture_id='sample-pdf'"))
    require(limit == 64, f"expected default capacity, got {limit}")
    scale(0)
    try:
        keys = [f"{prefix}-{i}" for i in range(300)]
        with concurrent.futures.ThreadPoolExecutor(12) as pool:
            responses = list(pool.map(lambda key: api(JOBS, key), keys))
        accepted = {s: r["id"] for s, r in zip(keys, responses) if "id" in r}
        rejected = [s for s, r in zip(keys, responses) if r == dict(error=503, retry="1")]
        require(len(accepted) == limit and len(rejected) == 300 - limit, "unexpected HTTP results")
        first = next(iter(accepted))
        require(api(JOBS, first)["id"] == accepted[first], "retry changed identity")
        require(api(JOBS, first, "sample-image").get("error") == 409, "conflict hidden")
        require(api(JOBS, rejected[0]) == dict(error=503, retry="1"), "retry bypassed capacity")
        queued = sql("SELECT id FROM jobs WHERE state='QUEUED' AND attempts=0").splitlines()
        require(set(queued) == set(accepted.values()) and len(queued) == limit, "wrong queue contents")
        require(int(sql("SELECT count(*) FROM jobs")) == before + limit, "extra reservations")
    finally:
        scale(4)
    reconcile(prefix, limit, before)
    return dict(capacity=limit, submitted=300, accepted=limit, rejected=len(rejected), retryAfter=1,
                replay="same job", conflict=409, before=before, after=summary())


def crash():
    scale(1)
    before, prefix = baseline(), uuid.uuid4().hex
    pod, = workers()
    name = pod["metadata"]["name"]
    original = pod["spec"]["containers"][0]["image"]
    held = "kinetiq/held-worker:lab-v1"
    require(original == "kinetiq/worker-service:lab-v1", original)
    # Mutate only this Pod. Its ReplicaSet still specifies the normal worker.
    k("set", "image", "pod/" + name, "worker=" + held)
    try:
        def holding():
            live = get("pod/" + name)
            status = live["status"]["containerStatuses"][0]
            return ready(live) and held in status["image"] and status["restartCount"] > 0

        wait(holding, "held image startup", 90)
        job = uuid.UUID(api(JOBS, prefix + "-0")["id"])

        def lease():
            value = sql(f"""SELECT extract(epoch FROM lease_expires_at) FROM jobs
                            WHERE id='{job}' AND state='RUNNING' AND attempts=1 AND fencing_token=1""")
            return float(value) if value else 0
        first = wait(lease, "first lease", 15)
        renewed = wait(lambda: (v := lease()) > first and v, "heartbeat", 35)
        require("Holding claimed PDF" in k("logs", name, "-c", "worker"), "wrong holder")
        renewals = int(metrics(name)["kinetiq_worker_renewals_total"])
        require(renewals >= 1, "missing successful renewal")
    finally:
        start = time.monotonic()
        k("delete", "pod", name, "--wait=false")

    def replacement():
        return next((p["metadata"]["name"] for p in workers()
                     if ready(p) and p["metadata"]["uid"] != pod["metadata"]["uid"]
                     and p["spec"]["containers"][0]["image"] == original), None)
    new = wait(replacement, "ReplicaSet replacement", 50)
    pod_time = time.monotonic() - start

    # Observe the database transition separately from the later successful completion.
    def retry():
        return sql(f"""SELECT extract(epoch FROM retry_at) FROM jobs
                       WHERE id='{job}' AND state='RETRY_WAIT' AND attempts=1
                         AND fencing_token=1 AND lease_expires_at IS NULL""")

    eligible = float(wait(retry, "missed RETRY_WAIT after lease expiry", 75, 0.25))
    require(eligible == renewed + 2, "unexpected retry backoff")

    def recovered():
        return sql(f"""SELECT extract(epoch FROM (o.payload->>'occurredAt')::timestamptz)
                       FROM jobs j JOIN job_succeeded_outbox o ON j.id=o.job_id
                       WHERE j.id='{job}' AND j.state='SUCCEEDED' AND j.fencing_token=2""")
    done = float(wait(recovered, "second attempt", 30, 0.25))
    job_time = time.monotonic() - start
    require(done >= eligible, "completion before eligibility")
    reconcile(prefix, 1, before, attempts=2)
    require(metrics(new)["kinetiq_worker_attempts_total"] == 1, "replacement did not claim once")
    return dict(job=str(job), old=name, replacement=new, firstLease=first, renewedLease=renewed,
                renewals=renewals, retryEligible=eligible, completed=done, token=2, attempts=2,
                podReadyObservedSeconds=round(pod_time, 3), jobObservedSeconds=round(job_time, 3),
                before=before, after=summary())


def persistence():
    reference = workflow()
    def restarts():
        return workers()[0]["status"]["containerStatuses"][0]["restartCount"]
    initial_restarts = restarts()
    pod_names = ["postgres", "reporting-postgres", "kafka"]
    def volumes():
        return {name: get(f"pvc/data-{name}-0")["spec"]["volumeName"] for name in pod_names}
    disks = volumes()
    before = baseline()
    replacements = {}
    for name in pod_names:
        pod = name + "-0"
        old = get("pod/" + pod)["metadata"]["uid"]
        start = time.monotonic()
        if name != "kafka":
            k("delete", "pod", pod)
        else:
            # Keep the broker unavailable until we see a durable failed publication.
            prefix = uuid.uuid4().hex
            k("scale", "statefulset/kafka", "--replicas=0")
            try:
                k("wait", "--for=delete", "pod/kafka-0", "--timeout=80s")
                job = uuid.UUID(api(JOBS, prefix + "-0")["id"])
                def pending():
                    return sql(f"""SELECT failed_attempts FROM job_succeeded_outbox
                                   WHERE job_id='{job}' AND published_at IS NULL AND failed_attempts>0""")
                failures = int(wait(pending, "failed delivery during outage", 50))
                require(summary() == totals(before), "offline report changed")
            finally:
                k("scale", "statefulset/kafka", "--replicas=1")
        k("rollout", "status", "statefulset/" + name, "--timeout=90s")
        new = get("pod/" + pod)
        require(ready(new) and new["metadata"]["uid"] != old, "Pod was not replaced")
        replacements[name] = dict(old=old, new=new["metadata"]["uid"],
                                  readySeconds=round(time.monotonic() - start, 3))
        if name != "kafka":
            wait(lambda: api(JOBS + "/" + reference["job"])["state"] == "SUCCEEDED"
                 and summary() == totals(before), "application reconnection")
            require(baseline() == before, "database state changed")
            replacements[name]["apiSeconds"] = round(time.monotonic() - start, 3)
        print(name, replacements[name], flush=True)

    reconcile(prefix, 1, before)
    delays = sql(f"""SELECT failed_attempts,
                     round(extract(epoch FROM published_at - (payload->>'occurredAt')::timestamptz),3)
                     FROM job_succeeded_outbox WHERE job_id='{job}'""").split("|")
    require(disks == volumes(), "PVC binding changed")
    key, payload = read_event(reference["partition"], reference["offset"])
    require(key == reference["job"] and payload["eventId"] == reference["event"], "lost Kafka record")
    return dict(volumes=disks, replacements=replacements, retained=reference, outageJob=str(job),
                failedAttemptsObserved=failures, failuresBeforeMark=int(delays[0]),
                markerDelaySeconds=float(delays[1]), workerRestarts=restarts()-initial_restarts, after=summary())


def cache():
    expected = totals(baseline())
    def counters():
        raw = k("exec", "deploy/reporting-service", "--", "curl", "-fsS", "localhost:9000/actuator/prometheus")
        return {key: float(value) for key, value in re.findall(
            r'^kinetiq_summary_lookups_total\{result="(\w+)"\} ([\d.]+)', raw, re.MULTILINE)}

    def hit():
        initial = counters().get("hit", 0)
        require(summary() == expected and summary() == expected, "wrong cached totals")
        return counters().get("hit", 0) > initial

    wait(hit, "warm cache", 30)
    before = counters()
    k("scale", "deployment/redis", "--replicas=0")
    try:
        k("wait", "--for=delete", "pod", "-l", "app=redis", "--timeout=60s")
        queries = metrics("deploy/reporting-service")["kinetiq_summary_queries_total"]
        require(summary() == expected, "fallback changed totals")
        offline = counters()
        require(offline.get("fallback", 0) > before.get("fallback", 0)
                and metrics("deploy/reporting-service")["kinetiq_summary_queries_total"] > queries,
                "expected PostgreSQL fallback")
    finally:
        k("scale", "deployment/redis", "--replicas=1")
        k("rollout", "status", "deployment/redis", "--timeout=60s")
    wait(hit, "cache recovery", 30)
    return dict(before=before, offline=offline, recovered=counters(), summary=expected)


def resources():
    """Direct cgroup v2 samples. The kubelet cache can outlive a whole trial."""
    data = {}
    for pod in workers():
        name = pod["metadata"]["name"]
        values = k("exec", name, "-c", "worker", "--", "cat",
                   "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.current").splitlines()
        cpu = dict(line.split() for line in values[:-1])
        data[name] = dict(timestamp=time.time(), usageUs=int(cpu["usage_usec"]),
                          throttledUs=int(cpu["throttled_usec"]), memoryBytes=int(values[-1]))
    return data


def sample():
    jobs = metrics("deploy/job-service")
    counts = {p["metadata"]["name"]: int(metrics(p["metadata"]["name"])["kinetiq_worker_processing_seconds_count"])
              for p in workers()}
    return jobs["kinetiq_queue_wait_seconds_count"], jobs["kinetiq_queue_wait_seconds_sum"], counts


def batch(pod, count):
    before, prefix = baseline(), uuid.uuid4().hex
    start, seconds, counts = sample()
    def load():
        return json.loads(k("exec", "-i", pod, "--", "k6", "run", "-q", "-e", "RUN=" + prefix,
                            "-e", "COUNT=" + str(count), "-", stdin=(ROOT / "lab/workload.js").read_text(),
                            timeout=210))
    waits = []
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        result = pool.submit(load)
        while not result.done():
            waits.append(int(sql("""SELECT count(*) FROM pg_stat_activity WHERE datname=current_database()
                                     AND wait_event_type='Lock'""")))
            time.sleep(0.1)
        data = result.result()
    require(data["submitted"]["count"] == data["succeeded"]["count"] == count
            and data["failed_jobs"]["count"] == 0 and data["checks"]["rate"] == 1, "failed k6 run")
    reconcile(prefix, count, before)
    end, elapsed, final = sample()
    delta = {name: final[name] - initial for name, initial in counts.items()}
    require(sum(delta.values()) == count == end - start and min(delta.values()) >= 0, "counter mismatch")
    return dict(run=prefix, accepted=count, rejected=0, completed=count, jobsPerSecond=data["succeeded"]["rate"],
                observedMs=data["completion"], meanWaitMs=1000 * (elapsed-seconds) / count, workers=delta,
                lockSamples=len(waits), maxBlocked=max(waits, default=None), after=summary())


def scaling():
    name = "k6-" + uuid.uuid4().hex[:10]
    spec = dict(apiVersion="v1", kind="Pod", metadata=dict(name=name),
                spec=dict(restartPolicy="Never", automountServiceAccountToken=False, containers=[
                    dict(name="k6", image="grafana/k6:1.2.3", imagePullPolicy="Never",
                         command=["sleep", "1800"], resources=dict(requests=dict(cpu="100m", memory="64Mi"),
                                                                 limits=dict(cpu="2", memory="384Mi")))]))
    k("create", "-f", "-", stdin=json.dumps(spec))
    values = {}
    try:
        k("wait", "--for=condition=Ready", "pod/" + name, "--timeout=60s")
        for size in (1, 2, 4):
            scale(size)
            batch(name, 20)
            initial = resources()
            trials = []
            for _ in range(3):
                result = batch(name, 100)
                trials.append(result)
                print(size, result, flush=True)
            rate = statistics.median(t["jobsPerSecond"] for t in trials)
            if size == 1:
                baseline_rate = rate
            values[size] = dict(medianJobsPerSecond=rate, efficiency=rate / (baseline_rate * size),
                                resourcesBefore=initial, resourcesAfter=resources(), trials=trials)
    finally:
        k("delete", "pod", name, "--wait=false")
    return values


if __name__ == "__main__":
    commands = {f.__name__: f for f in (workflow, scaling, admission, crash, persistence, cache, audit)}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=commands)
    args = parser.parse_args()
    subprocess.run(["bash", "lab/kind.sh", "check"], cwd=ROOT, check=True)
    variant = "redis" if args.experiment == "cache" else "base"
    require(get("deployment/redis")["spec"]["replicas"] == int(variant == "redis"),
            f"run bash lab/kind.sh deploy {variant} first")
    with forward("job-service", 8080) as job_url, forward("reporting-service", 8081) as report_url:
        result = commands[args.experiment]()
    dest = OUT / f"{args.experiment}-{time.time_ns()}.json"
    dest.write_text(json.dumps(result, indent=2) + "\n")
    print(dest, result if args.experiment != "scaling" else
          {n: v["medianJobsPerSecond"] for n, v in result.items()}, flush=True)
