# Kinetiq

Kinetiq is a greenfield distributed workload execution platform for asynchronous document and digital asset processing.

The Job Service supports idempotent fixture submission and tenant-scoped lookup. A local gRPC API claims PDF jobs and records page counts. The separate Worker Service counts pages in the bundled two-page `sample-pdf` using PDFBox.

## Job completion

Claiming moves one job from `QUEUED` to `RUNNING`, increments its fencing token and starts a one-minute lease on the PostgreSQL clock. For a running `sample-pdf`, call `CompletePdfJobHandler.handle(tenant, id, fencingToken, pageCount)` with the token from that claim. Nonpositive tokens or counts raise `IllegalArgumentException`. Claim and completion have no HTTP endpoints.

PostgreSQL locks the matching execution and checks that its lease is still live after any lock wait. A successful update clears the expiry, sets `SUCCEEDED` and stores the count. The handler returns `true` if it updated the row. Missing jobs, tenant mismatches, ineligible jobs and all repeats return `false`. The first committed result wins.

`GET /api/v1/jobs/{id}` and matching submission retries include `pageCount` only after success. Lookup from another tenant returns 404.

```json
{"id":"d98afaca-d092-47a2-808a-6829dd1ef867","fixtureId":"sample-pdf","state":"SUCCEEDED","pageCount":2}
```

## Architecture

Kinetiq's target is independently deployable, event-driven microservices. Each service owns its database. The Job Service owns job identity, submission and execution state in PostgreSQL; clients use REST for admission and lookup. Future services will consume lifecycle events through Kafka. Today's submission path commits to PostgreSQL and has no broker dependency.

Within the Job Service, packages follow use cases. The `submit` slice validates a command and decides whether a retry matches the winning job. The `query` slice reads by tenant and job ID. Both use the `domain.JobRepository` port. The PostgreSQL adapter in `infrastructure.persistence` implements that contract with Spring JDBC. The domain model has no persistence or HTTP dependencies; the `http` package handles shared response mapping and errors.

Submission runs in one READ COMMITTED transaction. PostgreSQL enforces uniqueness on tenant and key. A losing insert reads the winner in a second statement, and the handler compares the fixture before returning. Reads use the same authoritative store. Introduce separate CQRS projections only for a concrete read workload. Keep explicit SQL for concurrency-sensitive operations such as job claims and lease and fencing operations. Conventional persistence may use JPA behind a port when a use case warrants it.

## PDF worker contract

The Job Service owns the [v1 worker API](contracts/pdf-worker/src/main/proto/kinetiq/worker/v1/pdf_worker.proto). Build the contract JAR independently with `./mvnw -pl contracts/pdf-worker clean verify` on JDK 21. Maven generates Java messages and gRPC stubs under `contracts/pdf-worker/target/generated-sources/protobuf`. Edit the schema and regenerate the sources.

`ClaimPdfJob` returns a job with tenant and job UUIDs and a fixture ID plus a positive fencing token, or omits the job when no PDF is available. `CompletePdfJob` takes those UUIDs, the unchanged fencing token and a positive page count. Only `ACCEPTED` confirms a new transition. `NOT_APPLIED` also covers repeats. A timeout leaves the outcome uncertain, so callers must avoid blindly replaying claims.

With the dev profile the Job Service serves plaintext gRPC on `127.0.0.1:9090` (override the port with `KINETIQ_GRPC_PORT`). Use a trusted local client with a deadline per call. Check `hasJob()` before reading the job. Invalid UUIDs, missing or nonpositive tokens and nonpositive counts return `INVALID_ARGUMENT`. Unavailable storage returns `UNAVAILABLE`, and unexpected failures return `INTERNAL`.

The worker API has no authentication. It claims across tenants and requires the claimed tenant and job IDs and token for completion. Tokens are predictable and do not authenticate callers. The configured dev tenant applies to REST only.

Drain active jobs and stop old workers before upgrading the Job Service, then start matching workers. The new v1 fields are additive on the wire, but an old worker omits the required token and a new worker stops on a tokenless claim. Migration V4 preserves existing results and marks legacy running jobs as expired. Expiry blocks completion but does not yet requeue work or change the REST state.

## Applying Designing Data-Intensive Applications

PostgreSQL integration tests exercise both general and PDF claims. `ClaimJobHandler.handle()` accepts either fixture. `handlePdf()` filters for `sample-pdf` before locking, leaving images available to general claimants. While one transaction holds the only queued job, a competing claim returns empty. If the claiming transaction rolls back, the job can be claimed again.

## Build and test

Use JDK 21 and a running Docker engine. On Docker Desktop with a non-default Unix socket, export `DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"` first.

```sh
./mvnw --batch-mode --no-transfer-progress clean verify
```

### Verify PDF processing across both services

Run the build above from the repository root. To limit the reactor to the workflow and its prerequisites, run `./mvnw -pl end-to-end -am clean verify`. No Compose stack, running services or local database credentials are required.

Failsafe runs `PdfWorkflowIT` against the packaged Job Service and Worker Service in separate JVMs. Testcontainers provides fresh PostgreSQL 16 storage. The test selects loopback ports, waits up to 60 seconds for Job Service health, then starts the worker. It submits the fixture ID `sample-pdf` over REST and polls the returned `Location` for up to 30 seconds. The worker claims and completes the job over gRPC using the PDF bundled in its JAR.

Look for one passing `io.kinetiq.PdfWorkflowIT` and `BUILD SUCCESS`. The test checks that the same job reaches `SUCCEEDED` with `pageCount` equal to 2. It stops both processes and removes the database on success or failure. For diagnostics, see `end-to-end/target/failsafe-reports/`, `end-to-end/target/job-service.log` and `end-to-end/target/worker-service.log` before the next clean build.

## Worker Service

Build with `./mvnw -pl services/worker-service -am package`. With the dev Job Service running, start the worker in a separate terminal without database settings:

```sh
java -jar services/worker-service/target/worker-service-0.1.0-SNAPSHOT.jar
```

The worker uses the same loopback port (`KINETIQ_GRPC_PORT`, default 9090). It processes one job at a time, waits one second on an empty queue and gives each RPC five seconds. Only `ACCEPTED` prints success. RPC errors, processing failures and unconfirmed results stop the worker. Check job state before restarting. A lost claim or failed parse can leave a job `RUNNING` indefinitely. Ctrl-C signals the loop to stop and allows up to twelve seconds for shutdown.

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

## Development

Development follows GitHub Flow. Each change starts with an issue defining its scope, acceptance criteria, and tests. Use a dedicated branch with the issue number, Conventional Commits, and a pull request linked to the issue. Merge after review and successful CI checks.

Changes to `main` require a pull request that is up to date with `main` and passes `Java 21 Maven verify` from GitHub Actions. The rule applies to administrators and blocks force pushes and branch deletion. GitHub requires zero approving reviews for this solo-maintained repository. Administrators can edit the protection rule.
