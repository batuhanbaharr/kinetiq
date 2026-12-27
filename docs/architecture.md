# Architecture

The Job Service owns job state in PostgreSQL. Workers use the
[gRPC contract](../contracts/pdf-worker/src/main/proto/kinetiq/worker/v1/pdf_worker.proto)
to claim work and return results. Reporting builds its own view from Kafka events.
A job lookup reads the committed result immediately, while the summary can lag.

## Retrying a submission

`POST /api/v1/jobs` accepts a fixture ID and an `Idempotency-Key`. A unique
constraint on `(tenant_id, idempotency_key)` resolves concurrent submissions.
The [repository](../services/job-service/src/main/java/io/kinetiq/job/infrastructure/persistence/PostgresJobRepository.java)
tries `INSERT ... ON CONFLICT DO NOTHING`. If another request won, a second
statement under `READ COMMITTED` sees the row that request committed.

A matching fixture returns the original job and its current state with HTTP 202.
Reusing the key for a different fixture returns 409. Lookups by job ID also
include the tenant, so jobs belonging to other tenants return 404.

## Claiming work and recovering from a crash

A worker polls for one queued PDF or a retry whose delay has elapsed.
`FOR UPDATE SKIP LOCKED` lets other workers claim different rows immediately.
The claim transaction sets `RUNNING`, increments the attempt count and fencing
token, and grants a one-minute lease on the database clock. The lock lasts
only through the claim transaction. PDFBox runs outside it.

The worker renews every 15 seconds. Renewals, failures and completions must
match the tenant, job ID and current token. The Job Service locks the row
before checking expiry because the lease can expire while waiting for the lock.
A stalled worker may still finish computing after a replacement takes over,
but its old token can no longer change the result.

Each poll handles up to 32 expired leases before claiming work. Expiry and
retryable failures share a three-attempt budget, with delays of two and four
seconds. For a lost worker, the delay starts at lease expiry. Without polling,
expired jobs stay `RUNNING`. Permanent failures go straight to `FAILED`.

## Publishing through a transactional outbox

Writing to PostgreSQL and Kafka separately leaves a crash window. Publishing
first can announce a result that rolls back. Committing first can leave a
successful job with no event.

Instead, the completion transaction stores the page count, sets `SUCCEEDED`
and inserts one `JobSucceeded` event into `job_succeeded_outbox`. If the worker
loses the response, repeating the same completion confirms the result without
creating another event.

The [relay](../services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java)
sends the stored payload to `kinetiq.jobs.v1`, keyed by job ID. It marks the
row published after the broker acknowledges the send. A crash between those
steps can produce a duplicate. During an outage, pending events accumulate in
PostgreSQL and job execution continues.

## Manual offset commits and idempotent reporting

The [consumer](../services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/kafka/ReportingConsumer.java)
reads one record at a time with auto-commit disabled. After validation and a
successful reporting transaction, it synchronously commits the next offset
for that partition. If the process dies between commits, Kafka can deliver
the same record again.

The [projection](../services/reporting-service/src/main/java/io/kinetiq/reporting/infrastructure/persistence/PostgresSuccessfulJobs.java)
enforces uniqueness on both event ID and job ID. A replay must match both IDs,
tenant, timestamp and page count. A match leaves totals unchanged. Conflicting
or malformed records stop the consumer without advancing the offset, so they
require investigation. The summary counts rows and sums pages for the tenant.

## Operating limits

- **One relay per job database.** Concurrent relays can select the same rows.
  A single relay sends up to 16 events serially, then waits one second.
  [Load tests](performance.md) show how this limits reporting throughput.
- **Local development only.** The dev profile assigns one configured REST
  tenant. gRPC is plaintext and unauthenticated, and workers claim across
  tenants. Fencing tokens identify a claim and provide no authentication.
- **Storage and recovery.** Compose runs one Kafka broker. Rebuilding a lost
  projection from Kafka covers only retained events. Published outbox rows
  have no automatic cleanup policy.
