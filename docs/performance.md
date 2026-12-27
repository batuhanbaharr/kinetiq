# Performance and recovery report

On 25 December 2026, four workers finished **1,800 jobs in a 90-second test**.
The tenant summary eventually included all 3,600 pages. It lagged job
completion by 17.89 s on average. Almost all of that time elapsed before
the relay marked each event published.

[Trial results](results/scaling.csv) · [Sustained load](results/sustained.json) ·
[Outbox timings](results/publication.csv) · [Prometheus series](results/prometheus.csv) ·
[Java test suites](results/tests.csv)

## What we measured

The apps, two PostgreSQL instances, one Kafka broker, k6 and monitoring shared
one macOS arm64 host. Docker Desktop had 18 CPUs and 7.75 GiB of memory available.
Every worker used the same bundled two-page PDF. The tests cover the cost of
coordinating many small jobs. Large files, uploads, multiple hosts and
long-running traffic remain untested.

The [workload](../lab/workload.js) submits a fresh idempotency key, polls the
job every 100 ms and checks for two pages. It reads the summary once per success.
That read checks whether the summary is internally consistent. It can pass while
the latest job is missing.

The [lab](../lab/lab.py) checks freshness separately after k6 stops. It waits
for the expected totals and an empty outbox, then matches job ID, event ID,
tenant and page count across both databases. We divide successful jobs by
k6 wall time, including the final HTTP read and excluding this catch-up.

## Worker scaling

Each series tested one, two and four workers in order. Each configuration
started with 20 warm-up jobs, then three batches of 100 jobs with 20 virtual
users. All 18 measured batches returned 100 successes and 200 pages each.

| Series | Workers | Trial 1, jobs/s | Trial 2 | Trial 3 | Median | Speedup vs one worker |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 1 | 38.30 | 22.87 | 29.20 | 29.20 | 1.00× |
| A | 2 | 43.52 | 43.66 | 50.94 | 43.66 | 1.50× |
| A | 4 | 43.77 | 43.90 | 19.88 | 43.77 | 1.50× |
| B | 1 | 19.30 | 24.57 | 19.96 | 19.96 | 1.00× |
| B | 2 | 35.67 | 52.99 | 38.42 | 38.42 | 1.92× |
| B | 4 | 56.55 | 41.71 | 41.73 | 41.73 | 2.09× |

The second worker helped in both series. The gain from two to four was
0.25% in A and 8.62% in B. In the slowest four-worker trial, all four workers
participated, splitting 100 jobs **58 / 16 / 13 / 13**. The batch took 5.03 s.
The [worker loop](../services/worker-service/src/main/java/io/kinetiq/worker/WorkerApplication.java)
waits a second after an empty poll, which may affect short batches. The test
did not isolate this effect. Series B also overlapped a Maven test run on the
same host. These trials cannot establish a production worker count.

The [trial CSV](results/scaling.csv) lists job counts by worker index from
the logs. Speedups use unrounded medians within each series.

## Sustained arrivals

The [90-second run](results/sustained.json) scheduled 20 jobs/s with four
workers. k6 measured 90.056 s, **19.99 successes/s**, 15,257 HTTP requests and
17,057 passing checks. There were zero HTTP errors, failed jobs or dropped
iterations. The workers completed 499, 453, 428 and 420 jobs.

In the k6 export, `http_req_failed` measures how often the failure condition
was true. Its `rate` is 0. The `fails` field counts 15,257 false observations
of that condition. All 1,800 scheduled iterations ran, and k6 emitted no
`dropped_iterations` metric.

| Client measurement, ms | Mean | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| POST start to acceptance | 1.79 | 1 | 4 | 5 |
| POST start to observed success | 555.30 | 510.5 | 1,012 | 1,015 |
| Individual job GET | 0.398 | 0.334 | 0.749 | 1.143 |
| Summary GET | 0.716 | 0.613 | 1.217 | 2.307 |

A fast summary GET tells us how quickly the API answered. To measure how
current the answer was, we used service timers. The lab divides the change
in each timer's sum by its change in count, checking for 1,800 observations.
These means and client percentiles describe different intervals.

| Interval | Mean | How we measured it |
| --- | ---: | --- |
| Submission to first claim | 500.58 ms | PostgreSQL timestamps recorded by the Job Service |
| Worker processing | 0.569 ms | Worker timers around the page-counting task |
| Completion to publication marker | 17.8936 s | Outbox timestamps after Kafka acknowledgement |
| Completion to reporting commit | 17.8943 s | Reporting timer for newly inserted rows |

The [relay](../services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java)
sends at most 16 rows per batch. For each row it waits for Kafka and updates
PostgreSQL. Its one-second pause starts **after** the batch. At 20 completions/s
the relay cannot keep up even with zero send failures. Kafka consumer lag
alone misses events still waiting in PostgreSQL.

## How we measured the backlog

The [Grafana capture](assets/grafana-sustained.png) shows four panels from
the [provisioned dashboard](../monitoring/grafana/overview.json) using the
archived data. Throughput uses a rolling one-minute rate, so the first part
includes earlier traffic. The other three panels show sampled gauges.

| Source | Window on 25 December, UTC | Pending events |
| --- | --- | ---: |
| Lab range query | 18 evaluations, starting at 17:13:15.560 in 5 s steps | 473 maximum |
| [Prometheus export](results/prometheus.csv) | 17:13:10–17:15:40 in 5 s steps | 495 maximum |
| [PostgreSQL](results/publication.csv) | At the last completion, 17:14:45.516 | 520 at that instant |

The lab's query ended at the last completion. Its final evaluation fell at
17:14:40.560. The next step would have landed 44 ms past the end of the run.
The wider window captured 495 at 17:14:45. The [Job Service](../services/job-service/src/main/java/io/kinetiq/job/metrics/JobMetrics.java)
refreshes its gauges approximately every five seconds and [Prometheus](../monitoring/prometheus.yml)
scrapes independently. Samples can miss changes between updates.

For the third measurement we counted events whose publication marker came
after the last completion. **1,280 of 1,800** already had a marker by then.
The last marker arrived at 17:15:21.293, **35.78 s** later. The p95 delay from
completion to publication was **33.23 s**. As the backlog shrank, the age of
the oldest pending event rose from 23.96 s at 17:14:40 to 34.43 s at 17:15:20.
At 17:15:25 the sampled count was zero.

<details>
<summary>Reproduce the PostgreSQL measurement for a completed run</summary>

Replace the example `run` value with the 32-character prefix printed after
`Starting` by `lab.py sustain`. The query produced [publication.csv](results/publication.csv)
for the archived run. Wait for all events to publish before interpreting
the delay and drain time.

```sh
run=7cf6348754ea4e2f88a0acb6db185839
python3 lab/lab.py dc exec -T postgres psql -X -U kinetiq --csv -v run="$run" <<'SQL'
WITH events AS (
    SELECT j.submitted_at, (o.payload->>'occurredAt')::timestamptz AS done,
           o.published_at, o.failed_attempts
    FROM jobs j JOIN job_succeeded_outbox o ON o.job_id = j.id
    WHERE left(j.idempotency_key, 32) = :'run'
)
SELECT count(*) AS events, count(published_at) AS published,
       sum(failed_attempts) AS send_failures,
       min(submitted_at) AS first_submission, max(done) AS last_completion,
       max(published_at) AS last_publication,
       count(*) FILTER (WHERE published_at > (SELECT max(done) FROM events)
                           OR published_at IS NULL) AS pending_at_last_completion,
       avg(published_at - done) AS mean_delay,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY published_at - done) AS p95_delay,
       max(published_at) - max(done) AS drain_time
FROM events;
SQL
```

`occurredAt` comes from the completion transaction. `published_at` records
the local update after acknowledgement. Neither timestamp measures the exact
instant the broker made a record available to a consumer.

</details>

## Recovery evidence

The [five-second series](results/prometheus.csv) continues through a worker
crash and the first broker outage. Timestamps are Prometheus query evaluation
times in UTC. Counters include prior runs, so compare changes within each test.

| Time | What changed | What we verified |
| --- | --- | --- |
| 17:15:45–17:16:55 | We killed the test worker after it renewed the lease. | One job remained `RUNNING` until a poll detected expiry. |
| 17:17:00 | Expired leases and retries each rose from 0 to 1. | The replacement used token 2. One job and two pages reached the report. |
| 17:17:10 | With Kafka stopped, successes rose from 2,762 to 2,772. Ten events waited in the outbox. | The summary remained readable at 2,762 jobs and 5,524 pages. |
| 17:17:45–17:18:00 | After recovery the pending count fell from 10 to 3, 1 and 0. We replayed an original event. | The duplicate counter rose by one. Totals stayed at 2,772 jobs and 5,544 pages after replay. |

The [Prometheus screenshot](assets/prometheus-recovery.png) plots
`kinetiq_outbox_pending or kinetiq_projection_duplicates_total`. The first
series is a gauge and the second a counter. The lab also checks that the
consumer committed a new offset for the replay.

At the end of the entire session, including warm-ups, startup checks and
both broker outages, the job database contained 3,847 successes from 3,848
attempts. All 3,847 events had publication markers. Reporting held 3,847
distinct event IDs and job IDs and the same 7,694 pages.

## Reproduce the experiments

Use Python 3.10+ and Docker Compose with BuildKit. The [isolated lab](local-dev.md#load-and-failure-experiments)
uses separate ports and volumes. The commands below run one scaling series,
then load and recovery tests. Each `compare 3` writes `out/lab/comparison.json`.
Save a copy before repeating the comparison.

```sh
python3 lab/lab.py up
python3 lab/lab.py compare 3
python3 lab/lab.py sustain 20 90
python3 lab/lab.py hold
python3 lab/lab.py crash
python3 lab/lab.py outage
python3 lab/lab.py recover
python3 lab/lab.py offsets
```

Watch [Grafana](http://127.0.0.1:13000/d/kinetiq/kinetiq-system-overview) and
[Prometheus](http://127.0.0.1:19091/query) on the lab ports. Query
`kinetiq_outbox_pending` and `kinetiq_outbox_oldest_seconds` through the
drain period. New sessions have different starting totals and timestamps.

The [Java suite results](results/tests.csv) come from a separate local
`./mvnw --offline --batch-mode --no-transfer-progress clean verify` on
27 December 2026 with JDK 21 and Docker. Surefire and Failsafe reported 82
tests across ten suites, including three [end-to-end cases](../end-to-end/src/test/java/io/kinetiq/PdfWorkflowIT.java).
All passed in a 3 min 8 s build.
