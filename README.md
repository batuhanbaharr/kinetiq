# Kinetiq

Kinetiq processes PDF jobs asynchronously using Java 21 and Spring Boot.
Clients submit a job over REST, workers count pages with PDFBox, and a separate
reporting service aggregates completed jobs by tenant. The local stack uses
a bundled two-page PDF for load tests and failure experiments.

## Architecture

```mermaid
flowchart TB
    client[Client] -->|REST| jobs[Job Service]
    jobs <-->|gRPC| worker[Worker Service]
    jobs -->|Single transaction| store[("PostgreSQL · jobs + outbox")]
    store --> relay[Job Service relay]
    relay -->|JobSucceeded| kafka[Kafka]
    kafka --> reporting[Reporting Service]
    client -->|REST| reporting
    reporting --> reports[("PostgreSQL · successful jobs")]

    jobs & worker & reporting -.->|Metrics| prom[Prometheus]
    prom --> grafana[Grafana]
```

The Job Service owns the queue and the result of each job. Workers pull work
over gRPC. Kafka carries completion events to reporting, so a broker outage
delays the summary while workers continue to process jobs.

## Core capabilities

- **Idempotent submission.** Retrying with the same tenant, key and fixture
  returns the original job. Changing the fixture returns HTTP 409.
- **Concurrent claims.** PostgreSQL `FOR UPDATE SKIP LOCKED` lets workers
  claim different jobs without waiting on the same row.
- **Crash recovery.** Workers renew a one-minute lease. A new claim increments
  the fencing token, so a late result from the previous worker is rejected.
- **Durable publication.** The page count and outbox event commit together.
  A relay retries publication until Kafka acknowledges the event.
- **Replay-safe reporting.** The consumer records each success once in its
  own database before committing the Kafka offset.
- **Failure tests.** Testcontainers runs PostgreSQL and Kafka for integration
  tests covering lease expiry, redelivery and recovery after a failed commit.

## Observability and performance

Median throughput in 100-job k6 runs rose from **19.96 jobs/s** with one worker
to **38.42** with two and **41.73** with four. At 20 jobs/s, all 1,800 jobs succeeded.
The relay fell behind at 16 rows per batch with a one-second pause between batches.
Prometheus recorded a peak of **473 pending events** before the backlog drained.

[Benchmark setup and results](docs/performance.md)

<details>
<summary>Grafana dashboard · execution, queue depth, outbox and reporting delay</summary>

![Kinetiq dashboard showing worker throughput, pending outbox events and reporting delay](docs/assets/grafana-overview.png)

</details>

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

## Documentation

- [Architecture](docs/architecture.md) covers ownership, transactions and failure modes.
- [Local development](docs/local-dev.md) covers host JVMs, Kafka inspection and lab commands.
- [Performance](docs/performance.md) compares worker counts and explains reporting lag.
