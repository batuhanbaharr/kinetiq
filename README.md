# Kinetiq

Kinetiq is a Java 21 and Spring Boot system for asynchronous PDF jobs.
Clients submit jobs over REST, workers count pages with PDFBox, and a separate
service builds per-tenant totals from Kafka events. The local demo uses a
bundled two-page PDF.

**How far can the summary fall behind?** At 20 jobs/s, all 1,800 jobs
succeeded. The p95 time from submission to observed success was 1.01 s.
Reporting lagged job completion by **17.89 s on average**. We traced most
of that delay to the relay that publishes completed jobs to Kafka.

[Quickstart](#quickstart) · [Test report and data](docs/performance.md) ·
[Architecture](docs/architecture.md) · [Local development](docs/local-dev.md)

## Architecture

```mermaid
flowchart LR
    worker[PDFBox worker] -->|gRPC| jobs[Job Service]
    client[Client] -->|REST| jobs
    jobs --> db[(Jobs + outbox)]
    db -->|Relay| kafka[Kafka]
    kafka --> reporting[Reporting Service]
    client -->|REST| reporting
    reporting --> reports[(Successful jobs)]
```

`GET /api/v1/jobs/{id}` reads the result as soon as the Job Service commits it.
`GET /api/v1/reports/summary` includes that job only after Reporting consumes
its `JobSucceeded` event and commits a row in its own database.

| Decision | Why we chose it | Cost or failure mode |
| --- | --- | --- |
| REST for clients, [gRPC](contracts/pdf-worker/src/main/proto/kinetiq/worker/v1/pdf_worker.proto) for workers | Clients can poll a URL. Workers share a typed contract for claims, renewals and results without database credentials. | A lost claim response can leave a job waiting for its lease to expire. |
| [PostgreSQL queue](services/job-service/src/main/java/io/kinetiq/job/infrastructure/persistence/PostgresJobRepository.java) with `SKIP LOCKED` | A unique constraint prevents duplicate submissions per tenant and key. The Job Service skips locked rows and releases locks before PDF processing. | Claim order can differ from submission order. Idle workers wait a second before polling again. |
| One-minute lease and fencing token | Workers renew every 15 seconds. Each new claim increments the token so a late worker cannot overwrite the new owner's result. | Recovery needs an active poller and must wait for expiry and retry backoff. |
| Transactional outbox and Kafka | Committing the result and event together lets jobs finish while the broker is offline. Kafka lets Reporting replay retained events. | The relay can fall behind or resend an event after a crash. |
| [Separate reporting database](services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/persistence/PostgresSuccessfulJobs.java) | Reporting can serve reads during a Job Service outage. It commits each row before the Kafka offset and checks IDs on replay. | The summary can be stale. Conflicting events stop the consumer for investigation. |

## Where the time went

On 25 December 2026, [k6](lab/workload.js) submitted 20 jobs/s for 90 seconds
to the Job Service. Four workers on one Docker Desktop host completed all
**1,800 jobs**. The report eventually counted **3,600 pages**. There were
no HTTP errors or dropped iterations.

| Measurement | Result | Source |
| --- | ---: | --- |
| Submit to HTTP 202 | 4 ms p95 | k6 |
| Submit to first observed `SUCCEEDED` | 1,012 ms p95 | k6 polling every 100 ms |
| Waiting for the first worker claim | 500.58 ms mean | Job Service timer |
| Worker processing | 0.57 ms mean | Worker timers |
| Completion to committed reporting row | 17.89 s mean | Reporting timer |

![Grafana shows submissions and completions tracking each other near 20 jobs/s while the outbox grows to almost 500 events and drains after arrivals stop.](docs/assets/grafana-sustained.png)

**The workers kept up. The relay fell behind.** At 17:14:50 UTC, Grafana
showed zero queued jobs in the top right panel and 472 events waiting for
publication in the bottom left.

The [relay](services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java)
sends up to 16 events serially, then waits a full second. Even with Kafka
available, that schedule cannot sustain 20 events/s.

By the time the last job finished, the relay had marked 1,280 of 1,800
events as published. The remaining **520 events** took another
[35.78 s to clear](docs/results/publication.csv). The
[test report](docs/performance.md#how-we-measured-the-backlog) explains why
the five-second samples peaked at 495.

[Full Grafana dashboard](docs/assets/grafana-overview.png) ·
[Prometheus samples](docs/results/prometheus.csv) · [k6 results](docs/results/sustained.json)

## Did more workers help?

We ran two series of 100-job batches with 20 virtual users and three trials
per worker count. Each series had its own warm-up at each size.

![Median jobs per second for one, two and four workers rose from 29.20 to 43.66 to 43.77 in series A and from 19.96 to 38.42 to 41.73 in series B.](docs/assets/worker-scaling.svg)

The second worker raised median throughput by **50%** in series A and **92%**
in B. Doubling again added **less than 1%** and **8.6%** respectively.
The [18 trials](docs/results/scaling.csv) lasted only 1.77–5.18 seconds each.
The one-second wait after an empty poll can skew such short runs. Series B
also shared the host with a running Maven test suite.

**What we'd test next.** Shorten the relay pause at the same arrival rate and
compare backlog, reporting delay and database load. For faster job completion,
measure the cost of more frequent worker polls. Waiting for a claim took far
longer than processing this small PDF.

## What happened when things failed?

| Experiment | Observed result |
| --- | --- |
| Kill a worker after it renewed its lease | A replacement completed the same job on attempt 2 with token 2. Reporting counted one job and two pages. |
| Stop Kafka and submit ten jobs | All ten finished. Ten events waited in PostgreSQL. The summary still returned 2,762 jobs. |
| Restart Kafka and replay one event | The summary reached 2,772 jobs and 5,544 pages. Replaying the event left both totals unchanged. |

![Prometheus during the Kafka outage. Pending events fall from 10 to 3 to 1 to 0. The duplicate counter rises from 0 to 1.](docs/assets/prometheus-recovery.png)

In Prometheus, the green line tracks pending events and the blue line counts
duplicates. The [publication failure counter](docs/results/prometheus.csv)
helps distinguish the two backlogs. It stayed at 4 throughout the load test
and rose from 4 to 14 during the outage.

[Reproduce the load, crash and recovery experiments](docs/local-dev.md#load-and-failure-experiments)

## Quickstart

Run these commands from the repository root with Docker Compose v2 or newer
and BuildKit. The containers include Java and the build uses the Maven wrapper.

### Start the stack

For a fresh database, generate a password once and keep it in the ignored
`.env` file. If you already have database volumes, reuse their credentials.

```sh
if [ ! -e .env ]; then
  (umask 077 && printf 'KINETIQ_DB_PASSWORD=%s\n' "$(openssl rand -hex 24)" > .env)
fi
docker compose --profile monitoring up -d --build
docker compose --profile monitoring ps -a
```

Wait for the services to become healthy. `kafka-init` exits after creating
the topic. Open [Grafana](http://127.0.0.1:3000/d/kinetiq/kinetiq-system-overview)
or check the [Prometheus targets](http://127.0.0.1:9091/targets).

The development profile assigns a fixed tenant to REST requests. Keep the
stack on a trusted local network. The worker API has no authentication.

### Submit a PDF

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -d '{"fixtureId":"sample-pdf"}'
```

The API returns `202 Accepted` and a `Location` header. Repeat the request
with the same key to retrieve the same job, or change the key to queue another.
Reusing the key with a different supported fixture returns `409 Conflict`.

Use the returned job ID in the first URL below. A successful job has
`state` set to `SUCCEEDED` and `pageCount` set to `2`. The summary may
take a few seconds to reflect the new job.

```sh
curl -sS 'http://127.0.0.1:8080/api/v1/jobs/<id>'
curl -sS http://127.0.0.1:8081/api/v1/reports/summary
```

Stop the stack and keep its volumes for the next run.

```sh
docker compose --profile monitoring down
```

### Run the tests

Use JDK 21 with Docker running. The tests start their own containers and
do not require the Compose stack.

```sh
./mvnw clean verify
```

The [local verification on 27 December 2026](docs/results/tests.csv) passed
**82 tests** with zero failures, errors or skips. The three
[end-to-end tests](end-to-end/src/test/java/io/kinetiq/PdfWorkflowIT.java)
exercise the packaged services through normal execution, a worker crash,
and broker recovery with duplicate delivery.
