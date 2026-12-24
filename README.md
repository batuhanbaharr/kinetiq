# Kinetiq

Kinetiq is a greenfield distributed workload execution platform for asynchronous document and digital asset processing.

The Job Service supports idempotent fixture submission and tenant-scoped lookup. A local gRPC API claims PDF jobs and records page counts. The separate Worker Service counts pages in the bundled two-page `sample-pdf` using PDFBox.

## Job claims and completion

Each committed claim sets `RUNNING`, increments both the attempt count and the per-job fencing token, and grants a one-minute lease on the PostgreSQL clock. The PDF worker renews every 15 seconds while processing. Renewal, completion and failure reporting require the current tenant, job ID, positive token and a live PDF lease. The database locks the row before checking expiry. These operations have no HTTP endpoints.

A completion stores a positive page count, clears the lease and sets `SUCCEEDED`. Identical replays confirm the committed result without updating it. A different count, token or tenant cannot change the result.

A retryable failure enters `RETRY_WAIT` for two seconds after the first claim and four after the second. Permanent failures and a third failed attempt enter terminal `FAILED`. Each poll accounts for up to 32 expired executions of the requested type before claiming one queued or due job. Abandonment uses the same budget, with delay measured from lease expiry. Without polling, expired rows remain `RUNNING`. A later poll can account for expiry and start an already due retry in one transaction.

`GET /api/v1/jobs/{id}` and matching submission retries include `retryAt` during retry wait and `pageCount` only after success. Lookup from another tenant returns 404.

```json
{"id":"d98afaca-d092-47a2-808a-6829dd1ef867","fixtureId":"sample-pdf","state":"SUCCEEDED","pageCount":2}
```

## Architecture

The Job Service owns job identity, submission and execution state in PostgreSQL. Clients use REST for admission and lookup. Workers coordinate over gRPC. Kafka distributes committed lifecycle events. Submission and completion work while Kafka is offline.

Within the Job Service, packages follow use cases. The `submit` slice validates a command and decides whether a retry matches the winning job. The `query` slice reads by tenant and job ID. Both use the `domain.JobRepository` port. The PostgreSQL adapter in `infrastructure.persistence` implements that contract with Spring JDBC. The domain model has no persistence or HTTP dependencies; the `http` package handles shared response mapping and errors.

Submission runs in one READ COMMITTED transaction. PostgreSQL enforces uniqueness on tenant and key. A losing insert reads the winner in a second statement, and the handler compares the fixture before returning. Reads use the same authoritative store. Reporting uses a separate projection for cross-job totals. Keep explicit SQL for concurrency-sensitive operations such as job claims and lease and fencing operations. Conventional persistence may use JPA behind a port when a use case warrants it.

### Publishing JobSucceeded

```text
REST -> Job Service -> jobs (PostgreSQL)
Worker -> gRPC claim -> PDFBox -> gRPC complete
  Job Service transaction    UPDATE jobs RETURNING ... -> INSERT job_succeeded_outbox -> COMMIT
  Scheduled relay            SELECT due rows -> Kafka send -> broker ack -> UPDATE published_at
```

[Completion SQL](services/job-service/src/main/java/io/kinetiq/job/infrastructure/persistence/PostgresJobRepository.java) locks the current PDF owner before checking the lease. Only an updated row supplies the insert. [V6](services/job-service/src/main/resources/db/migration/V6__job_succeeded_outbox.sql) enforces one success per job. A rejected insert rolls back the result. A second READ COMMITTED statement distinguishes matching replays from rejected reports. Neither writes another event. Stop older Job Service writers before upgrading. Existing successes have no backfill.

The key is the job UUID as a UTF-8 string. The value is the stored JSON, including the database time of the transition (with UTC offset), independent of the later send time. Example from a two-page Compose run on partition 2, offset 0, with whitespace normalized for display.

```json
{
  "eventId": "d2a488d4-d28c-4827-933e-9d7ed03d302b",
  "eventType": "JobSucceeded",
  "schemaVersion": 1,
  "jobId": "db305d42-17f7-4e2d-a5f8-bb1bd565b0f8",
  "tenantId": "9cfaf222-e08c-443c-b528-868f91c20542",
  "occurredAt": "2026-12-23T11:21:02.312795+01:00",
  "pageCount": 2
}
```

- **Delivery.** Enable the [polling relay](services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java) on one Job Service instance per database. It defaults to off. Completion always writes the outbox. A poll reads up to 16 due events and releases the connection before sending serially. Polls start one second after the last finishes. A failed send or mark ends the batch and schedules that event ten seconds later. Each send bounds metadata/buffer waits to 3 s, delivery to 10 s and the future wait to 12 s. Pending events remain eligible until published. Monitor pending age, failures and disk usage. There is no cleanup policy yet.
- **Duplicates.** Publication is at least once assuming durable storage, eventual availability, valid configuration and a running relay. A crash or failed database write after the ack can repeat a send. Producer idempotence handles protocol retries within a session. An application resend can still get a new offset. Reporting persists a unique success before committing its offset. External effects need separate idempotency.
- **Scaling.** Two active pollers can read the same row. To parallelize, claim a batch in a short transaction with `FOR UPDATE SKIP LOCKED`, persist a lease and ownership token, commit, then send. Fence the mark by token and reclaim expired leases. This still permits duplicates. A stable key usually routes a job to one partition while the partition count stays fixed. There is no global order or guarantee of commit order.
- **Design.** Synchronous downstream calls couple availability. Direct Kafka sends can escape a rollback. A callback after commit can be lost on a crash. Kafka transactions can coordinate Kafka records and offsets, while our atomic boundary is PostgreSQL. Polling avoids running a WAL connector for one event. Revisit Debezium if polling latency or load becomes a problem. The native producer exposes acknowledgements directly. Spring Kafka would help with managed listener containers later. JSON is inspectable and stored once. Avro or Protobuf would add typed schemas and compatibility tooling. The job row remains authoritative. This is event-driven integration without event sourcing.

### Reporting from committed successes

```text
Job Service PostgreSQL -> relay -> kinetiq.jobs.v1 (key = jobId)
                                          |
                              kinetiq-reporting-v1
                                          |
                         validate -> SQL commit -> offset commit
                                          |
GET /api/v1/reports/summary -> reporting PostgreSQL (successful_jobs)
```

The [Reporting Service](services/reporting-service) is a separate Spring Boot application. It has no dependency on the Job Service or its database. Logical ownership means only reporting controls its schema, migrations and writes. Two databases on one PostgreSQL instance could enforce separate access while sharing resources and outages. Compose uses a second instance with its own volume and login. This costs another process but works with existing initialized job volumes and avoids cross-service bootstrap scripts.

This is CQRS for the reporting workload. Execution commands and authoritative job lookup stay in the Job Service. The independently stored read model is eventually consistent. A successful job lookup gives no read-your-writes guarantee for reports. Only consumed successes count. The stream cannot reconstruct job state, failures, pre-outbox history or expired events. There is no historical backfill.

[The projection](services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/persistence/PostgresSuccessfulJobs.java) stores one immutable fact per event and job. The primary key deduplicates event IDs. The job ID is globally unique just as it is in the producer. On either conflict a second READ COMMITTED statement checks both IDs, tenant, instant and page count. A match confirms a replay. A mismatch stops consumption. The fact itself is the durable deduplication marker. A separate inbox would be useful for several effects in one transaction. Query-time count and sum avoid a hot counter row but cost work proportional to the tenant's history. Revisit counters if measured read cost warrants them. Keep facts for as long as their totals or replay protection are needed.

[The native Kafka client](services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/kafka/ReportingConsumer.java) matches the producer dependency and makes the commit boundary explicit. Spring Kafka listener containers would reduce lifecycle and error handling code for more listeners. One thread subscribes, polls one record at a time and waits for the database transaction to commit. Auto-commit is off. Only then does it synchronously commit that partition's next offset. A lost acknowledgement or rebalance can cause replay. This provides idempotent database effects with at-least-once delivery while the records are available. No distributed transaction or external side effect is covered.

- **Recovery.** Database, transaction and Kafka exceptions that reach the loop close the client and rejoin from group offsets after 1, 2, 4, 8, 16, then 30 seconds between attempts. A successful commit resets the delay. Kafka can also reconnect internally. Flyway needs the database at startup. Restart after correcting startup failures. On shutdown the owner thread finishes in-flight work and closes the client. A forced exit can leave a replay.
- **Invalid input.** Expect exactly the seven v1 fields, canonical UUIDs, a matching UTF-8 job key, an offset timestamp representable at microsecond precision and a positive integer page count. Malformed input, tombstones, unsupported schemas and identity conflicts stop this consumer thread without acknowledging the record. Check the logged partition, offset and error class. Health goes down when the thread exits. Other partitions on this instance can also stall. Another member may encounter the same record. Inspect the source and retained record, repair the contract or deploy a compatible reader, reconcile affected data and restart. There is no automatic skip or dead-letter queue. Repeated infrastructure errors require investigation even if the thread is alive.
- **Operations.** Monitor lag, retries and outbox age. Health alone cannot establish freshness. Use a single logical reporting database for every member of this group, including those serving different dev tenants. Each member handles all tenants in its assigned partitions. A new group or an invalid checkpoint starts at the earliest **retained** record. Retention can leave permanent gaps. After storage loss, restore the projection and align group checkpoints to the restored data before resuming. Starting an empty database with old offsets misses history. Replay from sufficiently early retained offsets is safe against intact facts.

## PDF worker contract

The Job Service owns the [v1 worker API](contracts/pdf-worker/src/main/proto/kinetiq/worker/v1/pdf_worker.proto). Build the contract JAR independently with `./mvnw -pl contracts/pdf-worker clean verify` on JDK 21. Maven generates Java messages and gRPC stubs under `contracts/pdf-worker/target/generated-sources/protobuf`. Edit the schema and regenerate the sources.

`ClaimPdfJob` returns a job with tenant and job UUIDs and a fixture ID plus a positive fencing token, or omits the job when no PDF is available. `CompletePdfJob` takes those UUIDs, the unchanged fencing token and a positive page count. `ACCEPTED` confirms a new result, `ALREADY_ACCEPTED` confirms a matching replay and `NOT_APPLIED` rejects the report. Never replay a claim blindly after a timeout.

`RenewPdfLease` returns `renewed`. `FailPdfJob` requires a `RETRYABLE` or `PERMANENT` kind and returns `accepted`. Both calls use the UUIDs and token from the claim. A false or absent acknowledgement cannot establish success.

With the dev profile the Job Service serves plaintext gRPC on `127.0.0.1:9090` (override the port with `KINETIQ_GRPC_PORT`). Use a trusted local client with a deadline per call. Check `hasJob()` before reading the job. Invalid UUIDs, missing or nonpositive tokens and nonpositive counts return `INVALID_ARGUMENT`. Unavailable storage returns `UNAVAILABLE`, and unexpected failures return `INTERNAL`.

The worker API has no authentication. It claims across tenants and requires the claimed tenant and job IDs and token for completion. Tokens are predictable and do not authenticate callers. The configured dev tenant applies to REST only.

Drain active jobs and stop old workers and Job Service instances before upgrading. Run the new Job Service through Flyway V6, then start matching workers. V5 infers past attempts from V4 tokens capped at three and preserves existing tokens and results. Legacy token-zero expired jobs remain recoverable. The wire changes are additive, but old binaries do not understand retry states, the new budget or replay confirmation. Upgrade REST clients that assume a closed state set.

## Applying Designing Data-Intensive Applications

`ClaimJobHandler.handle()` accepts either fixture. `handlePdf()` filters for `sample-pdf` before locking, leaving images available to general claimants. Both use `FOR UPDATE SKIP LOCKED` in a READ COMMITTED transaction. A competing claim skips locked rows and can return empty even when work exists. Rollback restores the prior state, token and deadline.

The claim commits before PDF processing starts. A paused worker can resume after another worker has reclaimed the same job. Both may process it, but only the current unexpired token can save the result. External side effects need their own safeguards.

## Build and test

Use JDK 21 and a running Docker engine. On Docker Desktop with a non-default Unix socket, export `DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"` first.

```sh
./mvnw --batch-mode --no-transfer-progress clean verify
```

Local verification on 2026-12-24 with Temurin 21.0.12.1 and Docker Desktop passed all 78 tests in 3 min 16 s, with no failures, errors or skips. The breakdown was 4 contract, 39 Job Service, 15 Worker Service, 17 Reporting Service and 3 end-to-end tests. The PR #36 merge tree passed 61 tests in the same environment.

### Verify PDF processing and reporting

Run the build above from the repository root. To limit the reactor to the workflow and its prerequisites, run `./mvnw -pl end-to-end -am clean verify`. No Compose stack, running services or local database credentials are required.

Failsafe runs `PdfWorkflowIT` against the packaged Job Service and Worker Service in separate JVMs. Testcontainers provides fresh PostgreSQL 16 storage. The test selects loopback ports, waits up to 60 seconds for Job Service health, then submits `sample-pdf` over REST. The normal workflow starts the worker and polls the returned `Location` for up to 30 seconds. The worker claims and completes the job over gRPC using the PDF bundled in its JAR.

Look for three passing tests in `io.kinetiq.PdfWorkflowIT` and `BUILD SUCCESS`. The crash test holds completion in a test-only loopback gRPC proxy, forcibly terminates the first worker, verifies `RUNNING` and starts a replacement directly against the Job Service. Allow up to 90 seconds for real lease expiry, backoff and recovery. REST must show the original ID, `SUCCEEDED` and two pages. PostgreSQL must show attempt and token two. The [publication test](#failure-experiments) also starts Kafka through Testcontainers. The harness stops its processes and containers on exit. Check `end-to-end/target/failsafe-reports/` and the service and crashed-worker logs under `end-to-end/target/` before the next clean build.

## Worker Service

Build with `./mvnw -pl services/worker-service -am package`. With the dev Job Service running, start the worker in a separate terminal without database settings:

```sh
java -jar services/worker-service/target/worker-service-0.1.0-SNAPSHOT.jar
```

The worker uses the same loopback port (`KINETIQ_GRPC_PORT`, default 9090). It processes one job at a time, waits one second after an empty claim and gives each RPC five seconds. It replays the exact completion once on `UNAVAILABLE` or `DEADLINE_EXCEEDED`. Both positive outcomes confirm success. Unknown fixtures and zero-page files are permanent failures. Other ordinary processing exceptions are retryable. After an accepted failure the worker continues polling.

Processing has a 15-minute limit. A rejected or uncertain heartbeat, exceeded processing limit, uncertain claim or unconfirmed final report stops the worker. Cancellation requests interruption and cannot force PDFBox to cooperate. A replacement worker must poll to recover abandoned jobs. Ctrl-C interrupts the coordinator and allows up to twelve seconds for shutdown.

## Run locally

Set `KINETIQ_DB_PASSWORD` to a local secret before the first database start. Reuse it with the same volume. Set `KINETIQ_DB_PORT` if port 5432 is occupied.

```sh
export KINETIQ_TENANT_ID=9cfaf222-e08c-443c-b528-868f91c20542
docker compose up -d --wait postgres
java -jar services/job-service/target/job-service-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev
```

The dev profile binds to loopback and assigns every REST job request to the configured tenant. Use it only for trusted local development. Submit a fixture (`sample-pdf` or `sample-image`) and GET the returned `Location` on the same server:

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-1' -d '{"fixtureId":"sample-pdf"}'
```

Keys are case-sensitive and allow 1–128 ASCII letters, digits, dots, underscores, or hyphens. Reuse the key and fixture to recover the same job after a timeout. A different fixture with that tenant and key returns HTTP 409. Stop the service with Ctrl-C and run `docker compose down` to keep the database volume.

### Run Kafka and the relay

Keep `KINETIQ_DB_PASSWORD` set for Compose interpolation, including Kafka-only commands. Use the same exported port overrides in the Job Service shell. Start the stack and run the one-shot initializer. Repeating it preserves existing topics. Check the partition count because `--if-not-exists` does not repair a misconfigured topic.

```sh
docker compose config --quiet
docker compose up -d --wait postgres kafka
docker compose run --rm kafka-init
docker compose ps
docker compose logs --tail 30 kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --describe --topic kinetiq.jobs.v1
```

Expect three partitions with leader, replica and in-sync replica 1. The single KRaft node runs the broker and metadata controller. With replication factor one, `acks=all` cannot protect against loss of the only replica. This plaintext setup is for trusted local development. The Spring Boot 4.2.0 BOM pins Kafka clients 4.4.0 and Testcontainers 2.0.5. Compose and the broker test use `apache/kafka:4.4.0`.

Host JVMs reach `127.0.0.1:5432` and `127.0.0.1:9092` by default. Change the latter with `KINETIQ_KAFKA_PORT` before starting both Compose and Java. The broker advertises that host port back to host clients. Containers use Compose DNS and the internal listener at `kafka:29092`. A future containerized Job Service would use `KINETIQ_KAFKA_BOOTSTRAP_SERVERS=kafka:29092` and `SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/kinetiq`. See [Compose networking](https://docs.docker.com/compose/how-tos/networking/), [broker configuration](https://kafka.apache.org/44/configuration/broker-configs/) and [producer configuration](https://kafka.apache.org/44/configuration/producer-configs/).

Start or restart the Job Service with the tenant and password above. Run the Worker Service in another terminal. Submit a PDF with a fresh idempotency key.

```sh
KINETIQ_RELAY_ENABLED=true java -jar services/job-service/target/job-service-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=dev
```

Read keys, partitions, offsets and JSON. Run the group commands in another terminal. Two consumers in the same group split partitions. A new group with `--from-beginning` reads retained history. An existing group resumes from committed offsets.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic kinetiq.jobs.v1 --group inspection --from-beginning \
  --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group inspection
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group inspection --members --verbose
```

For a manual producer exercise, use a scratch topic to keep synthetic records out of the jobs stream.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic kinetiq.sandbox --partitions 3 --replication-factor 1
printf '%s\n' 'demo-1:hello' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 --topic kinetiq.sandbox --reader-property parse.key=true --reader-property key.separator=:
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 \
  --topic kinetiq.sandbox --from-beginning --max-messages 1 --timeout-ms 15000 \
  --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true
```

### Run reporting and observe catch-up

Build the JARs with the root verification command. For reporting alone use `./mvnw -pl services/reporting-service clean verify`. Use the same exported tenant and port settings in each relevant shell. Set a local `KINETIQ_DB_PASSWORD` for Compose and the Job Service. Set `KINETIQ_REPORTING_DB_PASSWORD` for Compose and Reporting before first use, or let it default to the local job password. Keep the passwords consistent with the initialized volumes. The reporting database binds to loopback port 5433 by default (`KINETIQ_REPORTING_DB_PORT`). Its internal address is `reporting-postgres:5432`.

```sh
export KINETIQ_TENANT_ID=9cfaf222-e08c-443c-b528-868f91c20542
docker compose up -d --wait postgres reporting-postgres kafka
docker compose run --rm kafka-init

# Terminal 1
KINETIQ_RELAY_ENABLED=true java -jar services/job-service/target/job-service-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev
# Terminal 2
java -jar services/worker-service/target/worker-service-0.1.0-SNAPSHOT.jar
# Terminal 3, initially serve reads with consumption disabled
KINETIQ_CONSUMER_ENABLED=false java -jar services/reporting-service/target/reporting-service-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev
```

Use a fresh tenant for a zero baseline. The dev endpoint trusts only the configured tenant. Caller-supplied headers and query parameters cannot switch it. This convention assumes trusted local users and provides no authentication. In terminal 4, use curl and jq. Repeat the job GET until it shows `SUCCEEDED` and two pages.

```sh
curl -fsS http://127.0.0.1:8081/api/v1/reports/summary
job=$(curl -fsS http://127.0.0.1:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -H "Idempotency-Key: report-$(date +%s)" -d '{"fixtureId":"sample-pdf"}' | jq -er .id)
curl -fsS "http://127.0.0.1:8080/api/v1/jobs/$job"
curl -fsS http://127.0.0.1:8081/api/v1/reports/summary
```

With no other reporting consumer running, the summary stays unchanged. Stop terminal 3 with Ctrl-C and restart it with consumption enabled. Repeat the summary request until a fresh tenant shows `{"completedJobs":1,"totalPages":2}`. Stop reporting again, submit another PDF with a new key and wait for success. Restart against the same volume and group to observe two jobs and four pages.

```sh
# Terminal 3
java -jar services/reporting-service/target/reporting-service-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev

# Terminal 4
curl -fsS http://127.0.0.1:8081/api/v1/reports/summary
docker compose exec reporting-postgres psql -U reporting -d reporting -c \
  "SELECT event_id, job_id, tenant_id, occurred_at, page_count FROM successful_jobs WHERE tenant_id = '$KINETIQ_TENANT_ID' ORDER BY occurred_at"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --list
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group kinetiq-reporting-v1 --members --verbose
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 \
  --describe --group kinetiq-reporting-v1
```

A group shares progress. A consumer instance owns a subset of partitions until a rebalance redistributes them. Use a separate inspection group for ad hoc reads. Polling advances the in-memory position even before SQL. A record offset identifies one log entry within its partition. CURRENT-OFFSET is the committed next position. LAG is LOG-END-OFFSET minus that checkpoint. A dash can mean no commit yet. Zero lag says nothing about unpublished outbox rows. Stop the JVMs and run `docker compose down` to retain the three volumes.

#### Verify duplicate protection and replay

```sh
./mvnw -pl services/reporting-service -Dtest=ReportingConsumerTest test
./mvnw -pl end-to-end -am -Dit.test='PdfWorkflowIT#publishesAfterOutage*' verify
```

The [consumer tests](services/reporting-service/src/test/java/io/kinetiq/reporting/infrastructure/kafka/ReportingConsumerTest.java) establish committed offset 1. A test listener fails after the real SQL commit for record 1. The replacement reads **offset 1 again**, preserves one job and two pages and commits 2. A later five-page success brings the total to two jobs and seven pages at checkpoint 3. A deferred foreign key also forces an actual database commit failure while a later record waits. Other cases verify a blocking malformed record and partition reassignment. See Surefire reports under `services/reporting-service/target/surefire-reports/`.

The packaged workflow below exercises a **single event at different offsets**. The report stays empty with consumption disabled, reaches one job and two pages after both records are consumed, and survives a Reporting Service restart. Failsafe runs the three executable JARs against Kafka and two separate PostgreSQL containers.

### Failure experiments

With the relay and worker running, stop the broker. Submit a new job, check its REST location and inspect the row. Repeat the query after the broker returns.

```sh
docker compose stop kafka
curl -i http://127.0.0.1:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -H "Idempotency-Key: outage-$(date +%s)" -d '{"fixtureId":"sample-pdf"}'
docker compose exec postgres psql -U kinetiq -d kinetiq -c \
  'SELECT j.id, j.state, o.event_id, o.failed_attempts, o.next_attempt_at, o.published_at
   FROM jobs j JOIN job_succeeded_outbox o ON j.id = o.job_id ORDER BY o.next_attempt_at DESC LIMIT 10'
docker compose up -d --wait kafka
```

Expect `SUCCEEDED` with a pending event, then a populated `published_at` after recovery. The broker volume retains the topic. Stop the JVMs with Ctrl-C and use `docker compose down` to preserve the named volumes.

To reproduce the ack gap, run the isolated Testcontainers case. It pauses Kafka before the Job Service starts, observes a failed send after successful processing, then resumes Kafka. A test-only PostgreSQL constraint rejects the first publication mark. A sequence advances even on rollback, allowing the second mark. The test compares both Kafka values against the original stored JSON and verifies publication. In one run, event `e534c687-50d3-4a96-bc04-46da40cead4a` with key `4d39b0eb-7531-4a91-a66c-11c89ca9ea17` appeared on partition 1 at offsets 0 and 1. IDs and partition assignments vary.

```sh
./mvnw -pl end-to-end -am -Dit.test='PdfWorkflowIT#publishesAfterOutage*' verify
```

## Development

Development follows GitHub Flow. Each change starts with an issue defining its scope, acceptance criteria, and tests. Use a dedicated branch with the issue number, Conventional Commits, and a pull request linked to the issue. Merge after review and successful CI checks.

Changes to `main` require a pull request that is up to date with `main` and passes `Java 21 Maven verify` from GitHub Actions. The rule applies to administrators and blocks force pushes and branch deletion. GitHub requires zero approving reviews for this solo-maintained repository. Administrators can edit the protection rule.
