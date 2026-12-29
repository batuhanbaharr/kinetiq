# Kinetiq

[![Build on main](https://github.com/batuhanbaharr/kinetiq/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/batuhanbaharr/kinetiq/actions/workflows/build.yml)
![Java 21](https://img.shields.io/badge/Java-21-255A83)
![Spring Boot 4.2](https://img.shields.io/badge/Spring_Boot-4.2-31724B)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-365A78)

Kinetiq processes PDF jobs asynchronously. Clients submit a job over REST
and get a status URL. Workers count pages with PDFBox, and a reporting
service builds per-tenant totals from Kafka events. The demo uses a
bundled two-page PDF.

**Why was reporting 17.89 seconds behind on average?** Four workers completed
all **1,800 jobs** in a local test at **20 jobs/s**. I traced the delay to
the outbox relay. At the last completion, **520 events** still awaited publication.

[Quickstart](#quickstart) · [Architecture](#architecture) · [Load tests](#where-the-time-went) · [Recovery](#failure-and-recovery) · [Redis cache](#caching-the-reporting-summary) · [Limiter experiment](#why-i-removed-the-rate-limiter) · [Next milestone](#what-happens-when-workers-cant-keep-up)

## Architecture

![REST clients call Job Service and Reporting. Workers pull jobs over gRPC. Job Service publishes from a PostgreSQL outbox to Kafka. Reporting owns its projection and optional Redis cache.](docs/assets/architecture.svg)

I separated submission from execution so PDF work can outlive an HTTP request.
PostgreSQL keeps job state across restarts. Kafka lets Reporting rebuild its
own view from retained events and serve reads independently. A job can appear as
complete while the summary still shows the previous total.

| Problem | Decision | Trade-off |
| --- | --- | --- |
| Lost submission response | [Store the job and idempotency key together][jobs]. A unique tenant/key pair resolves concurrent retries. | Reusing a key for another fixture returns `409`. |
| Competing workers | Idle [workers][worker] pull one job over [gRPC][grpc] without database credentials. `FOR UPDATE SKIP LOCKED` skips busy rows. | No strict ordering. Workers wait a second after an empty poll. |
| Crash between commit and send | Commit the job result and one [transactional outbox][outbox] row together. The relay publishes later. | A crash after Kafka acknowledges a send can cause a duplicate. |
| Duplicate delivery | [Commit the projection][consumer] before the partition offset. [Check both event ID and job ID][projection] on replay. | Matching replays leave totals unchanged. Conflicts stop the consumer. |

### Job lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> QUEUED
    QUEUED --> RUNNING: claim
    RUNNING --> SUCCEEDED: valid result
    RUNNING --> RETRY_WAIT: retryable failure or expiry
    RETRY_WAIT --> RUNNING: claim when due
    RUNNING --> FAILED: permanent failure or exhausted attempts
```

I release the row lock before PDFBox starts. That keeps transactions short,
but a worker can disappear with a job still marked `RUNNING`. A **60-second
lease** makes the job recoverable. Workers renew every **15 seconds** during
processing. Each claim increments a fencing token so a late worker cannot
overwrite the replacement's result.

<details>
<summary>How a replacement worker takes over and a late result is rejected</summary>

```mermaid
sequenceDiagram
    participant A as Worker A
    participant J as Job Service
    participant DB as PostgreSQL
    participant B as Worker B
    A->>J: Claim PDF
    J->>DB: RUNNING · token 1 · 60 s lease
    J-->>A: Job and token 1
    Note over A,DB: A stops responding. The lease expires.
    B->>J: Poll
    J->>DB: RETRY_WAIT until expiry + 2 s
    J-->>B: No job yet
    B->>J: Poll when due
    J->>DB: RUNNING · token 2 · new lease
    J-->>B: Job, token 2
    A->>J: Late completion with token 1
    J->>DB: Check ownership
    J-->>A: NOT_APPLIED
    B->>J: Finish, token 2
    J->>DB: Commit SUCCEEDED, pages and one event
    J-->>B: ACCEPTED
```

Each poll handles up to 32 expired leases. Without a poller, expired jobs
remain `RUNNING`. Expiry and retryable failures share three attempts.
Backoff of 2 s and 4 s prevents immediate retries. For expiry, the delay
starts at the lease deadline, so a late poll can reclaim in the same transaction.

[Ownership checks][jobs] verify the tenant, job, token and lease, checking
expiry after the row lock. If the reply is lost, the same winning token and
page count return `ALREADY_ACCEPTED` without another event.

</details>

## Where the time went

On 25 December 2026, [k6](lab/workload.js) offered **20 jobs/s for 90 s**
on one Docker Desktop host. All **1,800 submissions** succeeded and
Reporting eventually counted **3,600 pages**. This run predates Redis.

| Interval | Measurement | Source |
| --- | ---: | --- |
| Submit to HTTP 202 | 4 ms p95 | [k6](docs/results/sustained.json) |
| Submit to observed success | 1,012 ms p95 | k6 polling every 100 ms |
| Submit to first claim | 500.58 ms mean | Job Service timer |
| Worker processing | 0.57 ms mean | Worker timers |
| Completion to committed reporting row | 17.89 s mean | Reporting timer |

![Grafana shows submissions and completions tracking near 20 jobs per second. Queued jobs fall to zero while pending events and the age of the oldest event rise.](docs/assets/grafana-sustained.png)

**The workers kept up.** At 17:14:50 UTC the job queue was empty, yet
472 completed jobs still had unpublished events. Kafka consumer lag cannot
show events waiting in PostgreSQL.

The [relay][relay] sends up to 16 events serially, waiting for each Kafka
acknowledgment and recording it in PostgreSQL. It then waits a full second.
Even with zero send failures, one relay cannot publish 20 events/s.
Draining the last 520 events took another **35.78 s**.

<details>
<summary>Why the graph peaks at 495 and how I measured the delay</summary>

The [five-second samples](docs/results/prometheus.csv) peaked at 495 pending
events at 17:14:45 UTC. Gauges refresh independently of scrapes.
The [SQL export](docs/results/publication.csv) compares publication timestamps
with the last completion at 17:14:45.516. Only 1,280 events had a publication
marker by then. The last marker arrived at 17:15:21.293.

Mean time to the publication marker was **17.8936 s**, nearly the entire
**17.8943 s** to projection. The marker records the database update after
acknowledgment. Kafka can deliver the event before that update.

[Full Grafana capture](docs/assets/grafana-overview.png) · [Dashboard queries](monitoring/grafana/overview.json) · [Lab reconciliation](lab/lab.py)

</details>

### Did more workers help?

![Median successful jobs per second for one, two and four workers. Series A reached 29.20, 43.66 and 43.77. Series B reached 19.96, 38.42 and 41.73. Whiskers span the three trials.](docs/assets/worker-scaling.svg)

The second worker raised median throughput by **49.5% and 92.4%** across
the two series. Going from two to four added **0.25% and 8.62%**.
Each worker count had a 20-job warm-up and three 100-job batches with
20 virtual users. Throughput excludes the subsequent reporting catch-up.

The [18 trials](docs/results/scaling.csv) lasted only 1.77–5.18 s.
A one-second idle wait can skew a short batch, and series B shared the host
with Maven tests. These results describe coordination costs for one small PDF.

## Failure and recovery

| Controlled experiment | Observed result |
| --- | --- |
| Kill a worker after its first renewal | One lease expired. A replacement completed attempt 2 with token 2. Reporting added one job and two pages. |
| Stop Kafka and submit ten jobs | All ten finished. Ten events waited in the outbox. The summary stayed readable at 2,762 jobs and 5,524 pages. |
| Restart Kafka and replay an original event | Pending events fell from 10 to 3 to 1 to 0. The duplicate counter rose by one. Totals stayed at 2,772 jobs and 5,544 pages after replay. |

I tested [worker loss](docs/results/recovery.json) by killing the process.
[Concurrent PostgreSQL tests][jobtests] separately cover the late completion
shown in the sequence diagram.

<details>
<summary>Prometheus capture of broker recovery and duplicate delivery</summary>

![Prometheus shows pending outbox events in green draining to zero and the duplicate counter in blue rising from zero to one.](docs/assets/prometheus-recovery.png)

[Counter samples](docs/results/prometheus.csv) show publication failures
rising from 4 to 14 across the outage. In a second replay, partition 1's
committed offset advanced from 1,247 to 1,248 while the totals held steady.

</details>

## Caching the reporting summary

I kept the optional [Redis cache][cache] because it saved a count and sum
over the tenant's history on every warm hit. In the 27 December trial,
**600 warm reads** needed **zero SQL aggregates**. Summary p95 fell from
**2.95 to 1.94 ms**. Redis stays outside the Kafka consumer and its transactions.

![Reporting GET latency with caching disabled versus warm Redis. Median 1.87 versus 0.80 ms, p95 2.95 versus 1.94 ms, p99 3.75 versus 2.53 ms. Aggregate attempts fell from 601 to zero.](docs/assets/reporting-cache.svg)

I seeded **20,000 successes and 40,000 pages** directly in PostgreSQL for one
tenant. After a 2 s warm-up per mode, k6 offered 100 GETs/s for 6 s. A fixed
20 s TTL prevented expiry during the warm phase. Both modes met the offered
rate, so maximum throughput remains untested.

<details>
<summary>Expiry, fallback and recovery in the 27 December trial</summary>

| Phase | Successful GETs | SQL attempts | Observation |
| --- | ---: | ---: | --- |
| Disabled | 601 | 601 | One aggregate per request |
| Warm | 600 | 0 | 600 hits |
| Forced expiry | 32 | 1 | 31 concurrent readers joined the first |
| Redis stopped | 600 | 600 | All reads fell back to PostgreSQL |
| After restart and refill | 601 | 0 | All hits, excluding reconnect time |

[SummaryQuery][query] coalesces concurrent reads per tenant within one JVM.
On a cache miss it reads PostgreSQL and fills the versioned tenant key only if absent.
Invalid values and Redis read failures go straight to SQL. Failed cache writes
still return the SQL result.

A [29 December rerun](docs/redis/cache-2026-12-29.jsonl) again needed one query
after expiry. This time 30 readers joined and one hit the refilled key.
All 601 outage reads succeeded. Disabled and warm p95 were 2.91 and 2.22 ms.

[Raw k6 and counter deltas][redisdata] · [Conditions][conditions] · [Cache tests][cachetests] · [Redis dashboard](monitoring/grafana/redis.json)

</details>

The trade-off is freshness. By default, entries expire **2.5–3 s** after population
(3 s TTL minus up to 500 ms of jitter). Reads never extend that deadline.
A committed update can remain invisible until expiry, on top of any outbox
and Kafka delay.

## Why I removed the rate limiter

**Historical experiment · 27 December 2026.** I tested whether two Job Service
instances could enforce one tenant quota. The original Redis token bucket
used Lua, held 10 tokens, refilled at 5 tokens/s and charged one per request.
Splitting a 40-request burst across two JVMs still admitted **10 in total**.

![Historical HTTP outcomes. The single and shared bursts each accepted 10 of 40, sustained traffic 39 of 300, local outage pacing 6 of 61 and recovered Redis 24 of 60.](docs/assets/historical-submissions.svg)

<details>
<summary>Request counts, response latency and the later Lua vs WATCH trial</summary>

```mermaid
flowchart LR
    T[One tenant] -->|20 requests| A[Job Service A]
    T -->|20 requests| B[Job Service B]
    A --> R[(Shared Redis bucket)]
    B --> R
```

| Scenario | Requests | 202 | 429 | HTTP p95 |
| --- | ---: | ---: | ---: | ---: |
| Burst, one JVM | 40 | 10 | 30 | 13.83 ms |
| Burst, two JVMs alternating | 40 | 10 | 30 | 13.16 ms |
| 50/s for 6 s | 300 | 39 | 261 | 4.86 ms |
| Redis down, 20/s for 3 s | 61 | 6 | 55 | 5.35 ms |
| Redis back, 20/s for 3 s | 60 | 24 | 36 | 7.66 ms |

The healthy trials started with a fresh bucket. During the outage one JVM
paced all 61 requests locally. Redis made all 60 decisions after recovery.
The p95 mixes 202 and 429 responses. Workers were off, so these timings say
nothing about completion latency or sustainable job throughput.

The [28 December comparison](docs/redis/limit-comparison.jsonl) used a later
integer refill implementation at **100 tokens/s**. With eight concurrent
users over 20 s, Lua and WATCH each admitted 2,009 requests. WATCH retried
9,275 conflicts. Both runs mostly returned 429.

[Original results][redisdata] · [Trial settings][conditions] · [Archived limiter test counts](docs/redis/historical-tests.csv)

</details>

I removed the limiter because the development API uses one fixed tenant and
the project has no quota requirement. Even if every tenant respects a quota,
their combined work can exceed capacity. Losing a worker or processing
larger PDFs can lower that capacity mid-run.

The earlier outbox backlog made me look at capacity across the whole system.
Overload protection is my next priority. The relay's publication ceiling
still needs separate attention. I'd revisit quotas at an API gateway or in
the application for tenant fairness, abuse prevention or contractual limits.

## What happens when workers can't keep up?

**Planned milestone · Overload protection and flow control.** I want to use
stress and overload tests for capacity planning. How much pending work is
safe, and how quickly can the system recover if worker capacity drops?

I'll investigate how multiple Job Service instances could enforce a bounded
queue without races and how admission control should treat idempotent retries.
When should concurrency limits, backpressure or load shedding take effect?
How should a client respond to an overload signal?

## Quickstart

Use Docker Compose v2 or newer with BuildKit, OpenSSL and curl. Run from
the repository root. For existing database volumes, reuse their credentials.
For a fresh stack, generate a password once in the ignored `.env` file.

```sh
if [ ! -e .env ]; then
  (umask 077 && printf 'KINETIQ_DB_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env)
fi
docker compose --profile monitoring up -d --build
docker compose --profile monitoring ps -a
```

Wait for healthy services. `kafka-init` exits after creating the topic.
The Redis cache is off by default. To enable it, start the Redis profile
and turn on caching in Reporting.

```sh
KINETIQ_CACHE_ENABLED=true docker compose --profile monitoring --profile redis up -d --build
```

### Submit a PDF

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"fixtureId":"sample-pdf"}'
```

The API returns `202 Accepted`. Use the `Location` path or replace `<id>`
below with the response ID. Reuse the same key to retrieve the same job.
A new key creates another job.

```sh
curl -fsS 'http://127.0.0.1:8080/api/v1/jobs/<id>'
curl -fsS http://127.0.0.1:8081/api/v1/reports/summary
```

Look for `SUCCEEDED` and `pageCount: 2`. On a fresh stack the summary
eventually shows `{"completedJobs":1,"totalPages":2}`.
Open [Grafana](http://127.0.0.1:3000/d/kinetiq/kinetiq-system-overview),
[cache metrics](http://127.0.0.1:3000/d/kinetiq-redis) or
[Prometheus targets](http://127.0.0.1:9091/targets).

**Local development only.** Ports bind to loopback. REST uses one configured
tenant. Worker gRPC is plaintext and unauthenticated, Redis has no password
and Grafana permits anonymous viewing. Keep the stack on a trusted host.
Only `sample-pdf` has a worker. The API also accepts `sample-image`, which
stays queued.

### Stop and test

Stop the stack without deleting named volumes. Run the tests with JDK 21
and Docker running. They start their own containers.

```sh
docker compose --profile monitoring --profile redis down
./mvnw clean verify
```

The [29 December 2026 verification](docs/results/tests-2026-12-29.csv) passed
**87 tests** with no failures, errors or skips. [Three end-to-end tests](end-to-end/src/test/java/io/kinetiq/PdfWorkflowIT.java)
run the packaged services through normal execution, worker loss and broker
recovery with duplicate delivery.

<details>
<summary>Reproduce the experiments and inspect the outbox</summary>

With Python 3.10+ and Docker, run one experiment at a time. The [load lab](lab/lab.py)
uses separate ports and volumes, disables caching and stores credentials with
its results in ignored `out/lab/`. Save prior comparisons before repeating
`compare`, which replaces `comparison.json`.

```sh
python3 lab/lab.py up
python3 lab/lab.py compare 3
python3 lab/lab.py sustain 20 90
python3 lab/lab.py hold
python3 lab/lab.py crash
python3 lab/lab.py outage
python3 lab/lab.py recover
python3 lab/lab.py dc --profile '*' down
```

For the isolated [cache benchmark](lab/redis/bench.py), run
`python3 lab/redis/bench.py` after `./mvnw clean verify`. It prints fresh JSONL
and removes its temporary project. `sh lab/redis/smoke.sh` checks the full
stack with caching and monitoring enabled.

In the regular development stack, compare Kafka lag with this count of
events awaiting publication.

```sh
docker compose exec -T postgres psql -U kinetiq -c \
  'SELECT count(*) FROM job_succeeded_outbox WHERE published_at IS NULL'
```

Run one relay per job database because concurrent relays can select the same
events. Published rows have no automatic cleanup. Compose runs one broker,
and rebuilding the projection from Kafka covers only retained events.

</details>

[jobs]: services/job-service/src/main/java/io/kinetiq/job/infrastructure/persistence/PostgresJobRepository.java
[worker]: services/worker-service/src/main/java/io/kinetiq/worker/PdfWorker.java
[grpc]: contracts/pdf-worker/src/main/proto/kinetiq/worker/v1/pdf_worker.proto
[outbox]: services/job-service/src/main/resources/db/migration/V6__job_succeeded_outbox.sql
[relay]: services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java
[consumer]: services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/kafka/ReportingConsumer.java
[projection]: services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/persistence/PostgresSuccessfulJobs.java
[jobtests]: services/job-service/src/test/java/io/kinetiq/job/JobServiceApplicationTest.java
[cache]: services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/redis/SummaryCache.java
[query]: services/reporting-service/src/main/java/io/kinetiq/reporting/summary/SummaryQuery.java
[cachetests]: services/reporting-service/src/test/java/io/kinetiq/reporting/infrastructure/kafka/CachedSummaryTest.java
[redisdata]: docs/redis/benchmark.jsonl
[conditions]: docs/redis/conditions.json

<!-- Keep the engineering record here. For significant changes, update the relevant decision, trade-off and verified evidence. Retire obsolete explanations and keep study materials out of the repository. -->
