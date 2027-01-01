"""POST-only overload probes and failure experiments in an existing flow lab."""
import argparse
import json
import time
import uuid

import flow
import lab


def record(**values):
    with (lab.OUT / "pressure.jsonl").open("a") as out:
        print(json.dumps(values), file=out)
    print(values, flush=True)


def load(name, rate, seconds, retry=""):
    run = uuid.uuid4().hex
    start = time.time()
    raw = lab.dc("run", "--rm", "--no-deps", "-T",
                 "-e", f"RUN={run}", "-e", f"RATE={rate}", "-e", f"SECONDS={seconds}",
                 "-e", f"RETRY={retry}", "k6", "run", "-q", "/scripts/pressure.js", capture=True)
    end = time.time()
    data = json.loads(raw)
    (lab.OUT / f"{run}.json").write_text(raw)
    accepted = data.get("accepted", {}).get("count", 0)
    rejected = data.get("rejected", {}).get("count", 0)
    dropped = data.get("dropped_iterations", {}).get("count", 0)
    record(name=name, run=run, start=start, end=end, workers=lab.running_workers(), rate=rate,
           seconds=seconds, attempts=accepted + rejected, accepted=accepted, rejected=rejected,
           dropped=dropped, p95_202=data["admitted_ms"]["p(95)"] if accepted else None,
           p95_503=data["rejected_ms"]["p(95)"] if rejected else None, durationMs=data["durationMs"])
    if retry:
        lab.require(rejected == 72 and accepted == 0, "expected 24 clients with two retries")
    else:
        lab.require(accepted + rejected == rate * seconds and not dropped, "incomplete arrival schedule")
    return run, accepted


def verify(run, accepted, before):
    lab.wait(lambda: lab.summary() == lab.totals(before + accepted), "waiting for all accepted jobs")
    lab.reconcile(run, accepted, before)
    lab.require(lab.baseline() == before + accepted, "unexpected reservations")
    record(name="reconciled", run=run, completed=accepted, summary=lab.summary(),
           publication=flow.publication(run))


def probe(name, rate, seconds):
    before = lab.baseline()
    run, accepted = load(name, rate, seconds)
    verify(run, accepted, before)


def scale():
    for workers in [1, 2, 4]:
        lab.scale(workers)
        lab.workload(workers, 20)
        for rate in [50, 100, 200, 400]:
            probe("step", rate, 12)
    probe("sustained", 800, 30)
    probe("spike", 1200, 2)


def stress():
    for workers in [1, 4]:
        lab.scale(workers)
        lab.workload(workers, 20)
        probe("stress", 1600, 20)
    probe("stress", 2400, 30)


def profile():
    """Group committed work by second since first admission, including the final drain."""
    times = """
        WITH events AS (
            SELECT left(idempotency_key, 32) AS run, submitted_at,
                   (payload->>'occurredAt')::timestamptz AS done
            FROM jobs JOIN job_succeeded_outbox ON job_id = id
        )
    """
    gaps = lab.sql(times + """
        , gaps AS (
            SELECT run, extract(epoch FROM done - lag(done) OVER (PARTITION BY run ORDER BY done)) AS seconds
            FROM events
        )
        SELECT run, count(*), count(*) FILTER (WHERE seconds > 0.9),
               round(coalesce(sum(seconds) FILTER (WHERE seconds > 0.9), 0), 3), round(max(seconds), 3)
        FROM gaps GROUP BY run ORDER BY run
    """)
    bins = lab.sql(times + """
        , times AS (
            SELECT *, min(submitted_at) OVER (PARTITION BY run) AS origin FROM events
        ), bins AS (
            SELECT run, floor(extract(epoch FROM submitted_at - origin)) AS sec, 1 AS accepted, 0 AS finished
            FROM times UNION ALL
            SELECT run, floor(extract(epoch FROM done - origin)), 0, 1 FROM times
        )
        SELECT run, sec, sum(accepted), sum(finished) FROM bins GROUP BY run, sec ORDER BY run, sec
    """)
    (lab.OUT / "gaps.csv").write_text("run,completed,gaps_over_900ms,total_long_gap_s,max_gap_s\n"
                                     + gaps.replace("|", ",") + "\n")
    (lab.OUT / "bins.csv").write_text("run,second,accepted,completed\n" + bins.replace("|", ",") + "\n")
    # Include the interrupted job even while a different run is submitting new work.
    overlap = lab.sql(times + """
        , changes AS (
            SELECT run, submitted_at AS stamp, 1 AS delta FROM events
            UNION ALL
            SELECT run, done, -1 FROM events
        ), occupancy AS (
            SELECT run, delta, sum(delta) OVER (ORDER BY stamp, delta) AS active FROM changes
        )
        SELECT run, count(*) FILTER (WHERE delta = 1), min(active), max(active)
        FROM occupancy GROUP BY run ORDER BY run
    """)
    (lab.OUT / "occupancy.csv").write_text("run,submitted,min_active_at_change,max_active_at_change\n"
                                          + overlap.replace("|", ",") + "\n")


def saturation():
    before = lab.baseline()
    lab.dc("stop", "worker-service")
    run, accepted = load("stopped", 100, 3)
    limit = int(lab.sql("SELECT max_active FROM job_capacity WHERE fixture_id = 'sample-pdf'"))
    lab.require(accepted == limit, "capacity mismatch")
    load("storm", 0, 0, "immediate")
    load("paced", 0, 0, "paced")
    lab.require(lab.sql("SELECT count(*) FROM jobs WHERE state = 'QUEUED'") == str(limit), "retry leak")
    record(name="resume", time=time.time())
    lab.scale(4)
    verify(run, accepted, before)


def crash():
    lab.hold()
    held, before, job = json.loads((lab.OUT / "crash.json").read_text())
    lab.dc("kill", "-s", "SIGKILL", "held-worker")
    record(name="killed", job=job, time=time.time(),
           lease=lab.sql(f"SELECT lease_expires_at FROM jobs WHERE id='{uuid.UUID(job)}'"))
    run, accepted = load("crash", 50, 70)
    lab.reconcile(held, 1, before + accepted, attempts=2)
    verify(run, accepted, before + 1)
    record(name="reclaimed", job=job, outcome=lab.sql(f"""
        SELECT attempts, fencing_token, payload->>'occurredAt', published_at
        FROM jobs JOIN job_succeeded_outbox ON job_id=id WHERE id='{uuid.UUID(job)}'
    """))


def outage():
    lab.outage()
    run, count, before = json.loads((lab.OUT / "outage.json").read_text())
    record(name="offline", time=time.time(), before=before, pending=lab.sql(
        "SELECT count(*) FROM job_succeeded_outbox WHERE published_at IS NULL"), summary=lab.summary())
    time.sleep(10)
    record(name="restart", time=time.time())
    lab.recover()
    record(name="recovered", time=time.time(), run=run, publication=flow.publication(run),
           summary=lab.summary(), duplicates=lab.query("kinetiq_projection_duplicates_total")[0]["value"][1])


if __name__ == "__main__":
    commands = {"scale": scale, "saturation": saturation, "crash": crash, "outage": outage,
                "stress": stress, "profile": profile}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session")
    parser.add_argument("scenario", choices=commands)
    args = parser.parse_args()
    flow.configure(args.session)
    start = int(time.time())
    commands[args.scenario]()
    if args.scenario != "profile":
        time.sleep(10)
        flow.samples(lab.OUT / (args.scenario + ".csv"), start, int(time.time()))
