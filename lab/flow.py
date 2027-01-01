"""Private Compose sessions for comparing the same workload across revisions."""
import argparse
import csv
import json
import subprocess
import time
import urllib.parse
import uuid

import lab


def configure(name):
    lab.require(name.isalnum(), "use an alphanumeric session name")
    lab.OUT = lab.ROOT / "out" / "flow" / name
    lab.JOB_PORT, lab.REPORTING_PORT = 28080, 28081
    lab.GRAFANA_PORT, lab.PROMETHEUS_PORT = 23000, 29091
    lab.session().env.update(KINETIQ_DB_PORT="25432", KINETIQ_REPORTING_DB_PORT="25433",
                             KINETIQ_KAFKA_PORT="29092")


def publication(run):
    return lab.sql(f"""
        WITH events AS (
            SELECT published_at, (payload->>'occurredAt')::timestamptz AS done, failed_attempts, submitted_at
            FROM job_succeeded_outbox JOIN jobs ON job_id=id WHERE idempotency_key LIKE '{run}-%'
        )
        SELECT count(*), sum(failed_attempts), min(submitted_at), max(done), max(published_at),
               count(*) FILTER (WHERE published_at > (SELECT max(done) FROM events)),
               extract(epoch FROM avg(published_at-done))*1000,
               extract(epoch FROM percentile_cont(0.95) WITHIN GROUP (ORDER BY published_at-done))*1000,
               extract(epoch FROM max(published_at)-max(done))*1000 FROM events
    """)


def compare():
    lab.require(not list(lab.OUT.glob("trial*.json")), "choose a fresh session")
    lab.dc("up", "-d", "--build", "--scale", "worker-service=4", timeout=900)
    lab.targets(4)
    lab.workload(4, 20)
    for i in range(1, 4):
        start = time.time()
        result = lab.workload(4, rate=20, seconds=90)
        run = result["run"]
        trial = dict(run=run, start=start, end=time.time(), publication=publication(run))
        (lab.OUT / f"trial{i}.json").write_text(json.dumps(trial))
        print(trial, flush=True)
        lab.resources([result])
    export()


def samples(path, start, end):
    queries = {
        "queued": "kinetiq_jobs_queued",
        "running": "kinetiq_jobs_running",
        "pending": "kinetiq_outbox_pending",
        "oldest_s": "kinetiq_outbox_oldest_seconds",
        "success_total": "kinetiq_jobs_succeeded_total",
        "projected_total": "kinetiq_projection_delay_seconds_count",
        "failures_total": "kinetiq_publication_failures_total",
        "job_cpu": 'process_cpu_usage{job="job-service"}',
        "job_heap_bytes": 'sum(jvm_memory_used_bytes{area="heap",job="job-service"})',
        "job_gc_s": 'sum(jvm_gc_pause_seconds_sum{job="job-service"})',
        "active_connections": 'hikaricp_connections_active{job="job-service"}',
        "empty_total": "kinetiq_outbox_empty_total",
        "rejected_total": "kinetiq_jobs_rejected_total",
        "lag": "kinetiq_consumer_lag",
        "expired_total": "kinetiq_leases_expired_total",
        "active_pdf": 'kinetiq_jobs_active{fixture="sample-pdf"}',
        "capacity_pdf": 'kinetiq_jobs_capacity{fixture="sample-pdf"}',
        "db_transactions": "kinetiq_db_transactions_total",
        "db_blocked": "kinetiq_db_blocked",
        "connections_waiting": 'hikaricp_connections_pending{job="job-service"}',
        "duplicates": "kinetiq_projection_duplicates_total",
        "submitted_total": "kinetiq_jobs_submitted_total",
        "ack_count": "kinetiq_kafka_ack_seconds_count",
        "ack_seconds": "kinetiq_kafka_ack_seconds_sum",
        "batch_count": "kinetiq_outbox_batch_seconds_count",
        "workers": 'sum(up{job="worker-service"})',
    }
    rows = {}
    for key, query in queries.items():
        params = urllib.parse.urlencode(dict(start=start, end=end, step=5, query=query))
        data = lab.api(lab.PROMETHEUS_PORT, "/api/v1/query_range?" + params)
        for series in data["data"]["result"]:
            for stamp, value in series["values"]:
                rows.setdefault(stamp, {})[key] = value
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, ["unix_s", *queries], lineterminator="\n")
        writer.writeheader()
        for stamp in sorted(rows):
            writer.writerow(dict(unix_s=stamp, **rows[stamp]))


def export():
    for trial in sorted(lab.OUT.glob("trial*.json")):
        data = json.loads(trial.read_text())
        samples(trial.with_suffix(".csv"), int(data["start"]), int(data["end"]))


def idle():
    start = int(time.time())
    time.sleep(40)
    samples(lab.OUT / "idle.csv", start, int(time.time()))


def crash_relay():
    before = lab.baseline()
    run = uuid.uuid4().hex
    lab.sql("""
        CREATE FUNCTION delay_marker() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(10);
            RAISE EXCEPTION 'lab marker must roll back';
        END; $$;
        CREATE TRIGGER hold_marker BEFORE UPDATE ON job_succeeded_outbox
        FOR EACH ROW WHEN (NEW.published_at IS NOT NULL) EXECUTE FUNCTION delay_marker()
    """)
    metric = "kinetiq_projection_duplicates_total"
    duplicates = float(lab.query(metric)[0]["value"][1])
    try:
        job = lab.api(lab.JOB_PORT, "/api/v1/jobs", data=b'{"fixtureId":"sample-pdf"}',
                      headers={"Content-Type": "application/json", "Idempotency-Key": run + "-0"})
        lab.wait(lambda: lab.summary() == lab.totals(before + 1), "projection before marker")
        lab.wait(lambda: lab.sql("""
            SELECT count(*) FROM pg_stat_activity WHERE wait_event='PgSleep'
            AND query LIKE '%UPDATE job_succeeded_outbox%'
        """) == "1", "marker blocked")
        lab.dc("kill", "-s", "SIGKILL", "job-service")
    finally:
        lab.sql("DROP TRIGGER hold_marker ON job_succeeded_outbox; DROP FUNCTION delay_marker()")
    event = lab.sql("SELECT event_id FROM job_succeeded_outbox WHERE published_at IS NULL")
    lab.require(bool(event), "missing pending event")
    lab.dc("up", "-d", "--no-deps", "--wait", "job-service")
    lab.wait(lambda: float(lab.query(metric)[0]["value"][1]) == duplicates + 1, "duplicate delivery")
    lab.reconcile(run, 1, before)
    result = dict(job=job["id"], pendingAtRestart=event, before=before, after=lab.summary(),
                  duplicatesBefore=duplicates, duplicatesAfter=float(lab.query(metric)[0]["value"][1]))
    (lab.OUT / "relay-crash.json").write_text(json.dumps(result, indent=2))
    print(result)


def sweep():
    before = lab.baseline()
    lab.dc("stop", "worker-service", "job-service")
    folder = lab.OUT.resolve() / "bench"
    folder.mkdir(exist_ok=True)
    jar = next((lab.ROOT / "services/job-service/target").glob("*-SNAPSHOT.jar"))
    subprocess.run(["jar", "xf", jar, "BOOT-INF"], check=True, cwd=folder)
    cp = "BOOT-INF/classes:BOOT-INF/lib/*"
    subprocess.run(["javac", "-cp", cp, "-d", "BOOT-INF/classes", lab.ROOT / "lab/RelayBench.java"],
                   check=True, cwd=folder)
    result = subprocess.run(["java", "-cp", cp, "io.kinetiq.job.infrastructure.kafka.RelayBench"],
                            cwd=folder, env=lab.session().env, text=True, stdout=subprocess.PIPE,
                            check=True, timeout=180)
    lines = [line[7:] for line in result.stdout.splitlines() if line.startswith("RESULT,")]
    (lab.OUT / "sweep.csv").write_text("poll,batch,window,trial,events,marker_span_ms\n" + "\n".join(lines) + "\n")
    expected = before + sum(int(line.split(",")[4]) for line in lines)
    lab.require(len(lines) == 36 and lab.baseline() == expected, "incomplete sweep")
    print(expected, lab.summary())


if __name__ == "__main__":
    commands = {"compare": compare, "export": export, "idle": idle, "crash-relay": crash_relay, "sweep": sweep,
                "down": lambda: lab.dc("--profile", "*", "down")}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session")
    parser.add_argument("action", choices=commands)
    args = parser.parse_args()
    configure(args.session)
    commands[args.action]()
