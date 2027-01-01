# Kinetiq

[![Build on main](https://github.com/batuhanbaharr/kinetiq/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/batuhanbaharr/kinetiq/actions/workflows/build.yml)
![Java 21](https://img.shields.io/badge/Java-21-255A83)
![Spring Boot 4.2](https://img.shields.io/badge/Spring_Boot-4.2-31724B)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-365A78)

Kinetiq processes PDF jobs asynchronously. Clients submit a job over REST
and get a status URL. Workers count pages with PDFBox, and a reporting
service builds per-tenant totals from Kafka events. The demo uses a
bundled two-page PDF.

The first sustained test left **520 events** unpublished when the last PDF
finished. At 20 jobs/s the new relay cut mean reporting delay from **17.94 s
to 374 ms**. Shorter waits between worker polls brought it down to **43 ms**.
The API now limits unfinished work and tells clients when to retry.

[Quickstart](#quickstart) · [Kubernetes](#local-kubernetes-lab) · [Architecture](#architecture) · [Load tests](#where-the-time-went) · [Recovery](#failure-and-recovery) · [Redis cache](#caching-the-reporting-summary) · [Limiter experiment](#why-i-removed-the-rate-limiter) · [Admission control](#what-happens-when-workers-cant-keep-up)

## Architecture

![REST clients call Job Service and Reporting. Workers pull jobs over gRPC. Job Service publishes from a PostgreSQL outbox to Kafka. Reporting owns its projection and optional Redis cache.](docs/assets/architecture.svg)

I separated submission from execution so PDF work can outlive an HTTP request.
PostgreSQL keeps job state across restarts. Kafka lets Reporting rebuild its
own view from retained events and serve reads independently. A job can appear as
complete while the summary still shows the previous total.

| Problem | Decision | Trade-off |
| --- | --- | --- |
| Queue saturation | [Serialize admission][jobs] per workload in PostgreSQL. | A full queue returns `503` for new jobs. Concurrent submissions share a short lock. |
| Lost submission response | [Store the job and idempotency key together][jobs]. A unique tenant/key pair resolves concurrent retries. | Reusing a key for another fixture returns `409`. |
| Competing workers | Idle [workers][worker] pull one job over [gRPC][grpc] without database credentials. `FOR UPDATE SKIP LOCKED` skips busy rows. | No strict ordering. Empty polls back off from 50 ms to one second. |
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

On 29 December 2026 I ran each version three times in a fresh Docker
Desktop project. Four workers, a 20-job warm-up, then **20 jobs/s for
90 s** each time. Every trial reconciled 1,800 jobs, 1,800 publication
markers and 3,600 reported pages. The table shows medians of run statistics.

| Measurement | Original | Relay only | Relay + admission | Final¹ |
| --- | ---: | ---: | ---: | ---: |
| HTTP 202 p95 | 4 ms | 3 ms | 3 ms | 3 ms |
| Observed completion p95 | 1,013 ms | 1,013 ms | 1,013 ms | 105 ms |
| First claim wait, mean | 501 ms | 500 ms | 500 ms | 24 ms |
| Worker processing, mean | 0.61 ms | 0.60 ms | 0.61 ms | 0.59 ms |
| Completion to marker p95 | 34.39 s | 685 ms | 685 ms | 66 ms |
| Completion to projection, mean | 17.94 s | 374 ms | 370 ms | 43 ms |
| Unpublished at last completion | 512 | 9 | 11 | 2 |
| Additional drain | 35.50 s | 353 ms | 383 ms | 34 ms |

**The relay alone reduced mean reporting delay by 97.9%.** It runs after
completion, so it had little effect on how long clients waited for a job.
Admission made little difference at this load.

¹ The final version also adapts the worker's empty-poll delay. Observed
completion p95 fell **89.6%**. The client polls every 100 ms, which limits
what it can tell us about faster completions. A steadier flow of results
also kept the relay from backing off between one-second bursts.

![Queue and outbox depth in the first run of each configuration.](docs/assets/flow-backlog.svg)

<details>
<summary>Throughput, CPU, heap and measurement boundaries</summary>

![Publication rate including drain, marker p95, Job Service CPU and heap.](docs/assets/flow-comparison.svg)

[SQL and timer results](docs/results/flow/trials.csv) · Raw k6 and Prometheus
samples for [original](docs/results/flow/original), [relay](docs/results/flow/relay),
[admission](docs/results/flow/protected) and [final](docs/results/flow/adaptive) runs.

An [excluded pilot](docs/results/flow/original/pilot.json) sent 1,801 jobs.
k6 scheduled one more iteration at the duration boundary, so I capped
submissions at 1,800 and repeated the baseline from scratch.

All runs used the two-page fixture, one broker, three partitions, one
reporting consumer and no cache. The Docker VM had 18 CPUs and 7.75 GiB.
The versions ran in order on one shared host. History accumulated within
each set. Both admission versions use worker timer counts in place of
per-job success logs. One millisecond of HTTP p95 or a small heap difference
is weak evidence on this setup.

The last two versions show a batching trade-off. During the measured
windows, mean sends per batch fell from about 19 to 1.2 as workers stopped
finishing in waves. More frequent marker updates bought lower latency.
[Idle samples](docs/results/flow/adaptive/idle.csv) show one empty relay
poll/s after settling. The Job Service averaged 0.05% CPU and 61 MiB of
used heap over those last 35 seconds.

The rate includes the whole interval from first submission to last marker.
It is limited by the offered workload. The last marker depends on poll
timing, so compare the full distribution as well. Job and outbox timestamps
come from PostgreSQL. Reporting times end on the consumer clock, so they
depend on clock alignment. Five-second scrapes can miss short spikes.

</details>

<details>
<summary>The original incident and why SQL and Grafana disagree at the peak</summary>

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

The original relay sent up to 16 events serially, waiting for each Kafka
acknowledgment and recording it in PostgreSQL. It then waited a full second.
Even with zero send failures, one relay could never publish 20 events/s.
Draining the last 520 events took another **35.78 s**.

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

### Breaking the relay ceiling

The original loop could never sustain 20 events/s. Its one-second pause
alone capped it at 16, before any network or database work. Raising the
batch size alone would still pay one round trip per record.

```mermaid
flowchart TB
    A["Original · read up to 16"] --> B[Send one and wait]
    B --> C[Mark one row]
    C -->|more| B
    C -->|done| D[Wait 1 s] --> A
    E["Current · read up to 64"] --> F[Send by job ID]
    F --> G[Collect acknowledgments]
    G --> H[Mark successes and defer failures]
    H -->|full and healthy| E
    H -->|partial or idle| I[Wait 50 ms to 1 s] --> E
```

One [relay][relay] owns a bounded batch until all sends settle. PostgreSQL
connections return to the pool before Kafka I/O. The callback records timing
and in-flight work. The relay thread waits on futures and writes the markers.
A single slow acknowledgment can delay its batch. After an empty poll, the
wait doubles up to one second, so the first event after idle can still wait.

<details>
<summary>Producer settings, retry policy and ordering</summary>

The batch limit is a record count. Kafka groups bytes per partition
(16 KiB, 5 ms linger here) and allows up to five outstanding requests per
broker connection. I kept these settings and used the existing idempotent
producer with `acks=all`, a 3 s request timeout and a 10 s delivery timeout.
This lab has one broker and one replica.

The relay backs off after send failures. Failed IDs get a randomized 1–2 s
delay, doubling up to 16–32 s. Delivery attempts continue while the row
remains unpublished. Each job has one success event and a stable key.
Unrelated jobs have no global ordering contract. A restart can resend an
acknowledged event. The [projection][projection] verifies both identities
and the stored facts before accepting a duplicate.

In the [crash test](docs/results/flow/relay/relay-crash.json) I blocked the
marker, waited for the projection and killed Job Service. Restart produced
one duplicate delivery. The report increased by just one job and two pages.

Polling keeps this setup small. CDC would remove the polling delay but
would add replication slots, WAL retention and connector recovery to operate.
I would reconsider it for tighter freshness requirements or more event streams.

</details>

<details>
<summary>Fixed polling, batch sizes and outstanding sends</summary>

![Throughput under a preloaded backlog for five batch sizes and four publication windows.](docs/assets/flow-sweep.svg)

With 64 records per SQL batch, adding a fixed second between batches
limited the busy relay to **63 events/s**. Without that sleep, serial sends
reached **149/s** and a window of 64 reached **7,625/s**. A batch of 128
drained faster but doubled the possible replay window. I kept 64.

[RelayBench](lab/RelayBench.java) ran in a local JVM against Compose.
Each configuration had a 128-event warm-up followed by three 512-event
bursts. I divided the events after the first batch by the interval from
first to last marker. These short [drain rates](docs/results/flow/relay/sweep.csv)
exclude idle wake-up, PDF processing and consumer catch-up.

![Grafana during the three relay-only trials. Completion and reporting rates track one another.](docs/assets/grafana-relay.png)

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

On 29 December, I killed a worker after its first lease renewal. One
remaining worker handled all 3,500 new jobs at 50/s. It also reclaimed
the interrupted job **61.5 s** after the kill, with fencing token 2.

With Kafka offline, ten more PDFs finished and all ten events stayed in
PostgreSQL. Reporting held at 61,650 jobs. The relay recorded five failed
attempts. The last marker arrived **7.2 s after I requested the restart**.
Replaying one event moved partition 0's committed offset from 20,434 to
20,435. The report stayed at 61,660 jobs and 123,320 pages.

![Recovery after a worker crash and a separate Kafka outage.](docs/assets/flow-recovery.svg)

[Worker samples](docs/results/flow/adaptive/crash.csv) ·
[Outage samples](docs/results/flow/adaptive/outage.csv) ·
[Relay and consumer logs](docs/results/flow/adaptive/events.txt)

<details>
<summary>Earlier recovery drills and Prometheus capture (25 December)</summary>

| Controlled experiment | Observed result |
| --- | --- |
| Kill a worker after its first renewal | One lease expired. A replacement completed attempt 2 with token 2. Reporting added one job and two pages. |
| Stop Kafka and submit ten jobs | All ten finished. Ten events waited in the outbox. The summary stayed readable at 2,762 jobs and 5,524 pages. |
| Restart Kafka and replay an original event | Pending events fell from 10 to 3 to 1 to 0. The duplicate counter rose by one. Totals stayed at 2,772 jobs and 5,544 pages after replay. |

I tested [worker loss](docs/results/recovery.json) by killing the process.
[Concurrent PostgreSQL tests][jobtests] separately cover the late completion
shown in the sequence diagram.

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

## What happens when workers can't keep up?

I now limit unfinished work across all Job Service instances that share a
database. A queued job reserves a place until success or terminal failure.
A lease expiry or retry keeps that place. This prevents a retry wave from
competing for new reservations.

```mermaid
flowchart TB
    Client -->|POST with key| Admission
    Admission -->|202| PDF["64 active PDFs"]
    Admission -->|202| Images["8 images · no worker"]
    PDF -->|pull one| Workers
    Workers -->|retry within reservation| PDF
    Workers --> Done["Success or failure releases place"]
    Admission -->|503| Delay["Retry-After + jitter"]
    Delay -->|same key, limited retries| Client
```

At 20 jobs/s, one idle polling interval can accumulate about 20 PDFs.
**64** allows roughly three such intervals. The right limit depends on the PDF mix
and acceptable wait. **Eight** limits the unsupported image
fixture to a small independent backlog. With no image worker, it stays full
once those places are taken. Each PDF worker already processes one claim
at a time. A semaphore would duplicate that limit.

With workers stopped, the API admitted **64 of 300** submissions and
rejected 236. The 202 and 503 response p95s were 2.26 and 1.59 ms.
All 64 completed when workers returned.

![The queue filled to 64 and drained after workers restarted. The same 72 attempts took 36 ms or 3.93 s depending on retry behavior.](docs/assets/flow-capacity.svg)

Rejecting new work sheds load. Backpressure requires the caller to slow
down. Against the full queue, 24 [k6 clients](lab/pressure.js) each made
one request and two retries. Immediate retries produced 72 requests in
36 ms. Honoring `Retry-After` with exponential backoff and up to 500 ms
of jitter spread them over **3.93 s**. Neither probe reserved another place.

<details>
<summary>How concurrent requests share the last place</summary>

```mermaid
sequenceDiagram
    participant A as Job Service A
    participant P as PostgreSQL
    participant B as Job Service B
    A->>P: Lock PDF capacity row
    B->>P: Request same lock
    A->>P: Insert if active count below limit
    A->>P: Commit and release
    P-->>B: Lock granted
    B->>P: New statement sees full queue
    B->>P: Find tenant and key
    alt Same request
        P-->>B: Existing job (202)
    else Different fixture
        P-->>B: Key conflict (409)
    else New request
        P-->>B: No job (503 with Retry-After)
    end
```

The [policy rows and partial index][capacity] live beside the jobs.
[Admission][jobs] locks the relevant row **before** the conditional insert.
At READ COMMITTED, the next statement sees the previous winner. Counting
without this lock would race. The job itself is the reservation, so rollback
needs no cleanup. Lowering a limit leaves existing work intact.

This trades a short serialized section and an indexed count per attempt
for simple recovery. A per-workload counter would avoid scanning active
entries but would need correct updates on every terminal transition.
Redis would split reservation and job creation across two databases.
All writers must follow the same locking protocol. Drain old application
instances before enabling this policy on an existing database.

</details>

### Why adding workers did little at first

With the original worker loop, one worker accepted 812 of 1,200 submissions
at 100/s. Four accepted just 799. [SQL completion gaps](docs/results/flow/protected/gaps.csv)
showed 11 pauses over 900 ms for one worker. They consumed 11.08 s
of the 12 s probe. An empty poll sent a worker to sleep for a full second.
At 100/s the queue could fill in 640 ms.

I changed the [worker loop][loop] to wait 50 ms after the first empty
poll following work, then double the delay up to one second. A burst after
a long quiet period can still encounter sleeping workers.

![Four workers with fixed and adaptive waits at the same offered loads.](docs/assets/flow-worker-wait.svg)

<details>
<summary>When rejections started and how long they lasted</summary>

These are single **POST-only** probes. The client skips status and summary
reads and checks all accepted work after the run. With the new loop, one,
two and four workers each took all 1,200 requests at 100/s. None of the
[completion gaps](docs/results/flow/adaptive/gaps.csv) exceeded 900 ms.

![Admitted and shed requests per second, with HTTP 202 p95 for each load.](docs/assets/flow-admission.svg)

At 800/s, four workers finished **23,750 of 24,000** offered jobs. The
other 250 received 503. [SQL counts](docs/results/flow/adaptive/bins.csv)
show 552 admissions in the first second, then 799–801 per second. Most of
the shortfall came at startup. The two-second spike at 1,200/s shed 224
requests, too short a run to establish a sustainable rate.

[Trial records](docs/results/flow/adaptive/pressure.jsonl) ·
[k6 results](docs/results/flow/adaptive/pressure-k6.jsonl) ·
[Grafana with the original worker wait](docs/assets/grafana-fixed-worker.png)

![Grafana during worker scale-up and the four-worker probes. Thirty-second rates smooth short bursts.](docs/assets/grafana-admission.png)

</details>

### What saturated next?

On 30 December I restarted the same lab and raised the offered load.
Four workers admitted **1,420 jobs/s** at 1,600/s. At 2,400/s, admissions
fell to **1,092/s**. Every rejection still needed a database connection,
the fixture lock and an idempotency lookup.

![SQL admissions per second with one and four workers under sustained load.](docs/assets/flow-stress.svg)

<details>
<summary>Successful and rejected requests, database waits and reconciliation</summary>

| Offered | Workers | Accepted and completed | Rejected | 202 p95 | 503 p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,600/s × 20 s | 1 | 16,968 | 15,032 | 1.0 ms | 1.1 ms |
| 1,600/s × 20 s | 4 | 28,395 | 3,605 | 6.3 ms | 12.1 ms |
| 2,400/s × 30 s | 4 | 32,757 | 39,243 | 6.0 ms | 10.9 ms |

These are single probes with no dropped iterations. Counts include the
drain. The rates divide admissions by the offered interval. The
[1,600/s samples](docs/results/flow/adaptive/stress.csv) show consumer lag
reaching 789 records before catching up. At [2,400/s](docs/results/flow/adaptive/ceiling.csv)
the pool reached ten active connections with up to four callers waiting.
In a separate 20 s repeat, 51 of 52 [PostgreSQL samples](docs/results/flow/adaptive/locks.csv)
showed sessions waiting on the capacity row, with a median of eight
waiters. No other statement showed a lock wait in those samples.

The lock protects the limit but competes with claims and completions for
connections. I would test a cheaper rejection path before adding workers.
The [plans after drain](docs/results/flow/adaptive/plans.txt) use both partial
indexes. They say little about lock time under load.

[Two excluded pilots](docs/results/flow/adaptive/stress-pilot.jsonl) fell
short of 32,000 requests. k6 ran out of clients in one and finished one
iteration short in the other. I increased preallocated clients and allowed
10 ms for the last iteration while capping actual POSTs.

Including pilots, warm-ups and failure drills, the [final database check](docs/results/flow/adaptive/audit.json)
matched 189,819 successful jobs to as many published events and reporting
rows, with 379,638 pages. Counting +1 at submission and −1 at completion
across the session gave a [peak overlap](docs/results/flow/adaptive/occupancy.csv)
of 64. This reconstructs timestamps, while the two-server test checks
the transaction boundary directly.

![Grafana during the 1,600/s trials. The four-worker run shows higher lock waits, lag and request latency.](docs/assets/grafana-stress.png)

</details>

### Reading the dashboards

[Overview](monitoring/grafana/overview.json) covers workers, queue waits,
retries, JVM memory, CPU and GC. [Admission and delivery](monitoring/grafana/flow.json)
separates 202 and 503 latency, then follows work from completion to reporting.

| Symptom | First check |
| --- | --- |
| New requests get 503 | Compare `kinetiq_jobs_active / kinetiq_jobs_capacity` by fixture with worker availability and first claim wait. |
| Completions outpace publications | Compare `rate(kinetiq_jobs_succeeded_total[30s])` and `rate(kinetiq_publication_delay_seconds_count[30s])`. Check pending age, relay health, retries and acknowledgment p95. |
| Markers keep up but reports lag | Check consumer lag, projection delay and duplicate counts. The consumer gauge uses locally known partition ends and can be stale during outages. |
| Database pressure | Check waiting Hikari requests, lock waiters and transaction rate. A five-second scrape can miss short waits. |

Use rates for per-instance counters. For database-wide gauges, take the
maximum across replicas to avoid counting the same jobs repeatedly.
The dashboards use histogram buckets for percentiles. The trial tables
use direct k6 values, SQL timestamps and timer deltas.

Transaction counts alone cannot tell us how often each query runs. In a
separate [400-job check](docs/results/flow/sql-k6.json) with one worker and
Redis enabled, I reset `pg_stat_statements` after warm-up. Over 20.62 s
PostgreSQL recorded [400 admission locks, 743 claim queries and 326 outbox polls](docs/results/flow/sql-calls.csv),
about 19, 36 and 16 calls/s respectively. Empty claims cost a query too.

## Local Kubernetes lab

[Compose](#quickstart) remains independent. The [kind lab](lab/kind.sh)
uses one Docker node, cluster `kinetiq-pdf-lab`, namespace `kinetiq-lab` and
a private kubeconfig under ignored `out/kind/`. The helper checks the local
node, API address and context before touching workloads. It creates two
random database passwords once in an immutable Secret. Keep that Secret
with the three PVCs. No password belongs in Git.

Use a local Docker Engine with BuildKit and `docker image save --platform`,
Python 3.10+, Bash, kind and kubectl with built-in Kustomize. On macOS
`brew install kind kubectl` supplies both CLIs if missing. The verified
setup used kind v0.33.0, kubectl v1.36.1 and a pinned Kubernetes v1.36.4
node on Docker Desktop ARM64 (18 CPUs, 7.75 GiB).

```sh
bash lab/kind.sh create                     # once
bash lab/kind.sh build                      # Dockerfile runtime and held targets
bash lab/kind.sh load                       # native images into the node
bash lab/kind.sh deploy                     # storage, topic, then services
bash lab/kind.sh k get deploy,rs,sts,pod,job,svc,pvc
kubectl kustomize k8s/base
kubectl kustomize k8s/redis
bash lab/kind.sh k apply --dry-run=server -k k8s/base
bash lab/kind.sh k apply --dry-run=server -k k8s/redis
```

All images are local to the node at execution time. For a source rebuild,
stop the workloads, then repeat `build`, `load` and `deploy`. Reapplying an
unchanged `lab-v1` tag does not restart a running container.

Use separate terminals for the two forwards. Keep manual traffic separate
from experiments. Use a fresh key for a new job, or reuse it for a replay.

```sh
bash lab/kind.sh k port-forward --address 127.0.0.1 svc/job-service 18080:8080
bash lab/kind.sh k port-forward --address 127.0.0.1 svc/reporting-service 18081:8081
```

```sh
curl -i http://127.0.0.1:18080/api/v1/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: kind-demo-1' \
  -d '{"fixtureId":"sample-pdf"}'
curl -fsS 'http://127.0.0.1:18080/api/v1/jobs/<id>'
curl -fsS http://127.0.0.1:18081/api/v1/reports/summary
```

### Deployment decisions

| Resource | Why it is here |
| --- | --- |
| [Infrastructure](k8s/base/infra) | A Namespace and three single-replica StatefulSets. Each owns a PVC and a headless Service. JVMs use stable [ClusterIP destinations](k8s/base/infra/clients.yaml) across Pod IP changes. |
| [Topic Job](k8s/base/topic.yaml) | Create `kinetiq.jobs.v1` with three partitions and replication factor one after broker startup. The broker advertises `broker:29092`. |
| [Spring configuration](k8s/base/kustomization.yaml) | A generated ConfigMap shares the dev profile, tenant, Kafka address, management port and JVM settings. Flyway applies migrations in each service. |
| [Job Service](k8s/base/job-service.yaml) | One relay-enabled replica with `Recreate`. A template update interrupts REST and gRPC until its replacement is ready. Keep at most one replica. Manual Pod deletion can overlap publishers. A network partition can also leave an old publisher alive. |
| [Worker](k8s/base/worker-service.yaml) | An init container waits for Job Service readiness. Each worker pulls one claim over internal gRPC. Its standalone `/metrics` listener only confirms startup. Check actual attempts, completions and reporting. |
| [Reporting](k8s/base/reporting-service.yaml) | Each Spring readiness probe checks the service's own database. Liveness excludes external dependencies. Broker or consumer failure can leave a readable summary stale. |
| [Redis](k8s/base/redis.yaml) and [overlay](k8s/redis) | Zero replicas and cache disabled by default. The overlay starts an ephemeral Redis and enables cache reads in Reporting. |

This lab has private service addresses, plaintext internal traffic and one
configured tenant. There is no node redundancy. The default local storage
survives Pod replacement. Deleting the cluster destroys that storage.

### What the single node measured

The [same k6 script](lab/workload.js) ran inside the cluster with 20 virtual
users and a two-page PDF. Each configuration warmed up with 20 jobs, then
ran three batches of 100. All 900 measured submissions succeeded with zero
rejections. Job IDs, event IDs, tenants, pages and reporting totals reconciled
after each batch. The table shows medians across the three trials.

| Workers | Jobs/s | Efficiency | Observed p50 / p95 / p99 (ms) | Mean queue wait (ms) | Completions per worker |
| ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 93.68 | 100% | 109 / 631 / 631 | 144.98 | 300 |
| 2 | 130.07 | 69.4% | 110 / 314 / 315 | 89.45 | 206 / 94 |
| 4 | 180.27 | 48.1% | 109 / 112 / 114 | 44.96 | 38 / 115 / 38 / 109 |

[Trial data](docs/results/kind/scaling.json) show four-worker rates from
104.95 to 183.09 jobs/s. One worker handled zero jobs in the slowest batch.
Throughput uses the k6 run duration, excluding subsequent reconciliation.
Efficiency divides throughput by workers times the one-worker rate. Status
polls are 100 ms apart and each p99 covers just 100 jobs. These are short
bursts. [Equivalent Compose batches](docs/results/kind/compose.csv) reached
104.31, 155.03 and 68.45 jobs/s respectively. Resource limits, networking
and idle timing differ, so this cannot isolate the cost of Kubernetes.

[Worker cgroups](docs/results/kind/scaling.csv) averaged 114, 147 and 163
millicores in aggregate across each measurement window including gaps.
End-of-window memory including cache was 88, 171 and 345 MiB. No blocked
session appeared in 65 samples of PostgreSQL lock waits. Short waits can
fall between samples.

- [Workflow](docs/results/kind/workflow.json) verified the Kafka key and
  payload at partition 2, offset 645, and a single two-page projection.
- [Worker loss](docs/results/kind/crash.json) after a heartbeat produced a
  ready replacement in 2.248 s. Success took 61.980 s from the same delete
  request. SQL showed `RETRY_WAIT` with eligibility two seconds after lease
  expiry, token 2 on completion and one projection. An [earlier run](docs/results/kind/crash-first.json)
  measured 2.278 s and 62.774 s with eligibility inferred from the lease.
- [Admission](docs/results/kind/admission.json) with zero workers returned
  64 HTTP 202 and 236 HTTP 503 with `Retry-After: 1`. Replaying an accepted
  key returned the same job. Four workers drained all 64 jobs.
- [Persistence](docs/results/kind/persistence.json) preserved all three
  volume bindings and a prior Kafka record. The worker restarted twice
  during the Job database outage. The pending event took 25.923 s from
  completion to publication marker with ClusterIP clients, compared with
  63.881 s in a [headless pilot](docs/results/kind/headless-pilot.json).
  Each setup ran once. Outage duration and randomized backoff also vary.
- [Cache](docs/results/kind/cache.json) confirmed SQL fallback and
  subsequent hits. [Events, logs and SQL](docs/results/kind/observations.txt)
  show 2,057 jobs and 4,114 pages before and after a stop and deploy.
  A [fresh submission](docs/results/kind/resume.json) then completed.
- [Cold start](docs/results/kind/startup.txt) exposed a race when the
  Spring JVMs started before database DNS worked. The Kubernetes ConfigMap
  gives Flyway up to eight connection retries with an eight-second maximum
  interval. With both databases deliberately delayed for 14 seconds, both
  original containers reached readiness without restarting. After a separate
  node restart each JVM retried seven times and started in about 48 seconds.
  The retries cover startup only. A long outage can still exhaust them.
- The [final audit](docs/results/kind/audit.json) matched all 2,062 jobs
  with their published outbox payloads, Kafka keys and values, and reporting
  rows (4,124 pages). This includes pilots and warm-ups. No duplicate record
  appeared in this history. A crash between Kafka acknowledgment and the
  PostgreSQL marker can still cause a duplicate.

<details>
<summary>Run experiments, troubleshoot and stop</summary>

[Experiments](lab/kube.py) use ephemeral loopback forwards and unique
submission keys. Run them sequentially on an idle base deployment with
only completed sample PDFs. They retain test data. The crash and persistence
commands deliberately interrupt components in the lab. Each successful
command writes a timestamped JSON file to `out/kind/`. Scaling uses cgroup v2.
The crash test switches only one Pod to the held image. Its ReplicaSet
keeps the normal template. A slow test client may miss the brief retry
state. Inspect the row and worker logs before repeating a failed test.

```sh
python3 lab/kube.py workflow
python3 lab/kube.py scaling
python3 lab/kube.py crash
python3 lab/kube.py admission
python3 lab/kube.py persistence
bash lab/kind.sh deploy redis
python3 lab/kube.py cache
bash lab/kind.sh deploy base
python3 lab/kube.py audit
```

The audit reads all three partitions directly, leaving the reporting
consumer offsets alone. Use it on a small, idle lab before Kafka retention
removes any records. It compares the full history in memory.

To reproduce the delayed database start, begin with a drained base lab.
The early JVMs should stay unready. The normal deploy brings back both
databases, Kafka and the worker. Compare Pod names and restart counts.

```sh
bash lab/kind.sh stop
bash lab/kind.sh k scale deployment/job-service deployment/reporting-service --replicas=1
sleep 14
bash lab/kind.sh k get pods
bash lab/kind.sh k logs deployment/job-service --tail=15
bash lab/kind.sh deploy
bash lab/kind.sh k get pods
python3 lab/kube.py workflow
```

Inspect the running lab with these commands. Use `--previous` for a
container that has restarted within the same Pod.

```sh
bash lab/kind.sh k scale deployment/worker-service --replicas=4
bash lab/kind.sh k get pods -o wide
bash lab/kind.sh k describe pod kafka-0
bash lab/kind.sh k logs job/kafka-init
bash lab/kind.sh k logs deployment/job-service --tail=80
bash lab/kind.sh k logs deployment/worker-service -c worker --previous
bash lab/kind.sh k get events --sort-by=.lastTimestamp
bash lab/kind.sh k exec postgres-0 -- psql -U kinetiq -c 'SELECT state,count(*) FROM jobs GROUP BY state'
bash lab/kind.sh k exec deployment/job-service -- curl -fsS localhost:9000/actuator/prometheus
bash lab/kind.sh k exec deployment/worker-service -c worker -- curl -fsS localhost:9000/metrics
```

For `ErrImageNeverPull`, repeat `load` and inspect Pod events. For a pending
PVC, check the storage class and local provisioner. Check the broker listener
and Job logs before diagnosing reporting lag. The Compose dashboards remain
in Compose. Run `bash lab/kind.sh stop` after the queue drains to scale the
workloads down without deleting data. Resume with `bash lab/kind.sh deploy`.

</details>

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
A new key creates another job if capacity is available. On a capacity
`503`, wait at least the `Retry-After` delay (one second here). Reuse the key,
back off exponentially with jitter and cap retries. A conflicting key gets `409`.

```sh
curl -fsS 'http://127.0.0.1:8080/api/v1/jobs/<id>'
curl -fsS http://127.0.0.1:8081/api/v1/reports/summary
```

Look for `SUCCEEDED` and `pageCount: 2`. On a fresh stack the summary
eventually shows `{"completedJobs":1,"totalPages":2}`.
Open [admission and delivery](http://127.0.0.1:3000/d/kinetiq-flow),
[Grafana](http://127.0.0.1:3000/d/kinetiq/kinetiq-system-overview),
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

The [flow verification](docs/results/flow/tests.csv) passed
**93 tests** with no failures, errors or skips. [Three end-to-end tests](end-to-end/src/test/java/io/kinetiq/PdfWorkflowIT.java)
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

For the [flow lab](lab/flow.py) run the following in order. It uses
separate projects under `out/flow/` and shares ports with the Redis smoke
test. Pick a fresh alphanumeric session name for each comparison. The
failure commands intentionally kill processes inside this session.

```sh
python3 lab/flow.py demo compare
python3 lab/flow.py demo idle
python3 lab/pressure.py demo saturation
python3 lab/pressure.py demo scale
python3 lab/pressure.py demo crash
python3 lab/pressure.py demo outage
python3 lab/pressure.py demo stress
python3 lab/pressure.py demo profile
python3 lab/flow.py demo crash-relay
python3 lab/flow.py demo sweep
python3 lab/flow.py demo down
```

`compare` warms four workers, runs the three 90-second trials and exports
Prometheus samples. `profile` groups admissions and completions by second.
Match the run ID to `pressure.jsonl`. Its pipe-separated publication values
follow the columns from `events` through `drain_ms` in [trials.csv](docs/results/flow/trials.csv).
`sweep` uses the packaged Job Service JAR and JDK 21,
stops the normal relay and seeds completed jobs directly. Use it last.

For a historical comparison, use a temporary copy of revision `0250d84`
with today's lab scripts. For relay only, also copy the current
`JobSucceededRelay.java` and `ReportingConsumer.java`. For admission with
the old worker wait, use today's sources with `WorkerApplication.java`
from that revision. Stop each project before starting the next.

Use `KINETIQ_RELAY_BATCH_SIZE` (1–512, default 64) to change the window.
Keep `KINETIQ_RELAY_ENABLED=true` on exactly one Job Service for each
database. Set it to `false` on the others. There is no leader election.
To adjust capacity across replicas, change `job_capacity.max_active` for
the relevant fixture in the job database.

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

The queue limit does not bound outbox storage during a long Kafka outage.
Published rows have no automatic cleanup. Rebuilding the projection from
Kafka covers only retained events.

</details>

[capacity]: services/job-service/src/main/resources/db/migration/V8__job_capacity.sql
[jobs]: services/job-service/src/main/java/io/kinetiq/job/infrastructure/persistence/PostgresJobRepository.java
[loop]: services/worker-service/src/main/java/io/kinetiq/worker/WorkerApplication.java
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
