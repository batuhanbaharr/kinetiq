# Local development

Run commands from the repository root with Docker Compose v2 or newer and
BuildKit. Use the same database passwords whenever you reuse existing volumes.
`KINETIQ_REPORTING_DB_PASSWORD` defaults to `KINETIQ_DB_PASSWORD`.

## Docker Compose

Follow the [quickstart](../README.md#quickstart) to create a local `.env`,
start the stack and submit a PDF. Compose reads `.env` automatically. The
`monitoring` profile adds Prometheus and Grafana.

```sh
docker compose --profile monitoring up -d --build --scale worker-service=4
docker compose --profile monitoring ps -a
docker compose logs --tail 30 job-service worker-service reporting-service
docker compose exec job-service curl -fsS localhost:9000/actuator/health/readiness
```

| Endpoint | Default host port | Lab port |
| --- | ---: | ---: |
| Job API | 8080 | 18080 |
| Reporting API | 8081 | 18081 |
| Job PostgreSQL | 5432 | 15432 |
| Reporting PostgreSQL | 5433 | 15433 |
| Kafka | 9092 | 19092 |
| Grafana | 3000 | 13000 |
| Prometheus | 9091 | 19091 |

The stack binds host ports to loopback. gRPC and management endpoints stay
inside the Compose network. Stop the stack with
`docker compose --profile monitoring down` to keep named volumes.

## Run the services on host JVMs

Stop the containerized applications first. Only one Job Service should run
the relay against a database. Build with JDK 21, then start the infrastructure.

```sh
./mvnw -DskipTests package
docker compose up -d --wait postgres reporting-postgres kafka
docker compose run --rm kafka-init
```

In each API terminal, export the database credentials and the same tenant.
For the local `.env` created in the quickstart, use the following setup.
If you set a custom Compose tenant, use its UUID here too.

```sh
set -a
. ./.env
set +a
export KINETIQ_TENANT_ID="${KINETIQ_TENANT_ID:-9cfaf222-e08c-443c-b528-868f91c20542}"
```

Run each process in a separate terminal. Start the worker after the Job
Service is listening on `127.0.0.1:9090`. The worker needs no database credentials.

```sh
KINETIQ_RELAY_ENABLED=true java -jar services/job-service/target/job-service-*.jar \
  --spring.profiles.active=dev
```

```sh
java -jar services/reporting-service/target/reporting-service-*.jar \
  --spring.profiles.active=dev
```

```sh
java -jar services/worker-service/target/worker-service-*.jar
```

Use the [same REST requests](../README.md#submit-a-pdf) as in Compose.
`sample-pdf` is the only fixture the worker processes. The API also accepts
`sample-image`, which stays queued. To shut down, stop the JVMs with Ctrl-C
and run `docker compose down`.

## Inspect Kafka and the outbox

The initializer creates `kinetiq.jobs.v1` with three partitions. Use the
internal listener for commands inside the broker.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --describe --topic kinetiq.jobs.v1
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic kinetiq.jobs.v1 --from-beginning \
  --max-messages 1 --timeout-ms 10000 --formatter-property print.key=true
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group kinetiq-reporting-v1
```

Consumer lag only covers records already in Kafka. If the summary is behind
with low lag, check how many events still await publication.

```sh
docker compose exec -T postgres psql -U kinetiq -c \
  'SELECT count(*) AS pending FROM job_succeeded_outbox WHERE published_at IS NULL'
```

## Load and failure experiments

The [lab](../lab/lab.py) uses Python 3.10+ and a separate Compose project.
It stores credentials in the ignored `out/lab/session.json`. Keep that file
with the lab volumes. Run one experiment at a time so the lab can reconcile
job IDs, events and page totals across both stores.

```sh
python3 lab/lab.py up
python3 lab/lab.py compare 3
python3 lab/lab.py scale 4
python3 lab/lab.py batch 20
python3 lab/lab.py sustain 20 90
```

`up` builds the stack, starts one worker and checks a sample job.
`compare` warms up 1, 2 and 4 workers and runs three batches of 100 jobs
at each size by default. `batch` defaults to 100 jobs. `sustain` accepts
jobs per second and duration in seconds, defaulting to 10 and 120.
Allow extra time for the outbox to drain. Results go to `out/lab/`.

The lab expects exactly `rate × seconds` submissions and successes. k6 can
start one extra iteration, which triggers the same count check as a missing
job. If the lab reports an incomplete run, compare `submitted`, `succeeded`,
`failed_jobs` and `dropped_iterations` in the JSON file named in the error.

Watch [Grafana](http://127.0.0.1:13000/d/kinetiq/kinetiq-system-overview) and
[Prometheus targets](http://127.0.0.1:19091/targets) on the lab ports.
Run the commands below in order to reproduce each failure and recovery.

| Commands after `python3 lab/lab.py` | What to expect |
| --- | --- |
| `hold`, then `crash` | A worker renews a held claim. After it is killed, another worker recovers the expired lease on attempt two. |
| `outage`, then `recover` | Ten jobs finish with Kafka stopped. Recovery drains the outbox and replays one event to check deduplication. |
| `restart` | The services restart, check stored totals and offsets, then process a new job. |
| `dashboard` | Run the provisioned panel queries through Grafana. |
| `offsets` | Inspect the reporting group's committed offsets and lag. |

Use `dc` to pass Compose commands to the lab project. The final command
removes its containers and network while keeping its volumes.

```sh
python3 lab/lab.py dc ps -a
python3 lab/lab.py dc logs --tail 30 worker-service
python3 lab/lab.py dc --profile '*' down
```
