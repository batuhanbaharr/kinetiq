# Kinetiq

Kinetiq is a greenfield distributed workload execution platform for asynchronous document and digital asset processing.

The Job Service accepts fixture metadata jobs and stores them in PostgreSQL. Jobs stay queued until execution support arrives.

## Build and test

Use JDK 21 and a running Docker engine. On Docker Desktop with a non-default Unix socket, export `DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"` first.

```sh
./mvnw --batch-mode --no-transfer-progress clean verify
```

## Run locally

Set `KINETIQ_DB_PASSWORD` to a local secret before the first database start. Reuse it with the same volume. Set `KINETIQ_DB_PORT` if port 5432 is occupied.

```sh
export KINETIQ_TENANT_ID=9cfaf222-e08c-443c-b528-868f91c20542
docker compose up -d --wait postgres
java -jar services/job-service/target/job-service-0.1.0-SNAPSHOT.jar --spring.profiles.active=dev
```

The dev profile binds to loopback and assigns every request to the configured tenant. Use it only for trusted local development. Submit a fixture (`sample-pdf` or `sample-image`) and GET the returned `Location` on the same server:

```sh
curl -i http://127.0.0.1:8080/api/v1/jobs -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-1' -d '{"fixtureId":"sample-pdf"}'
```

Keys are case-sensitive and allow 1–128 ASCII letters, digits, dots, underscores, or hyphens. Reuse the key and fixture to recover the same job after a timeout. A different fixture with that tenant and key returns HTTP 409. Stop the service with Ctrl-C and run `docker compose down` to keep the database volume.

## Development

Development follows GitHub Flow. Each change starts with an issue defining its scope, acceptance criteria, and tests. Use a dedicated branch with the issue number, Conventional Commits, and a pull request linked to the issue. Merge after review and successful CI checks.

Changes to `main` require a pull request that is up to date with `main` and passes `Java 21 Maven verify` from GitHub Actions. The rule applies to administrators and blocks force pushes and branch deletion. GitHub requires zero approving reviews for this solo-maintained repository. Administrators can edit the protection rule.
