# Performance

The [k6 workload](../lab/workload.js) submits the bundled two-page PDF with
a fresh key, polls every 100 ms until success and reads the summary once.
Throughput counts successful jobs over the k6 run. The lab checks reporting
catch-up separately, after the timed run.

## Fixed work per run

Each worker count had a 20-job warm-up followed by three 100-job runs with
20 virtual users. All nine runs finished with 100 successes and 200 pages each.

| Workers | Jobs/s by trial | Median jobs/s | Speedup |
| ---: | :--- | ---: | ---: |
| 1 | 19.30, 24.57, 19.96 | 19.96 | 1.00× |
| 2 | 35.67, 52.99, 38.42 | 38.42 | 1.92× |
| 4 | 56.55, 41.71, 41.73 | 41.73 | 2.09× |

The second worker nearly doubled median throughput. Going from two to four
added about 9%. These are short runs on Docker Desktop (macOS arm64), where
the services, k6 and monitoring all ran on the same host.
A worker sleeps for a second after an empty poll, long enough to affect
a run lasting only a few seconds.

## Sustained arrivals

Four workers handled 20 jobs/s for 90 seconds. All 1,800 jobs succeeded
(3,600 pages) at 19.99 observed jobs/s, with no dropped iterations or HTTP
errors. The p95 time to acceptance was 4 ms. From submission to observed
success, p95 was 1,012 ms.

Service timer deltas showed a mean wait of 501 ms for the first claim and
0.57 ms of worker processing. The mean delay from job completion to a
committed reporting row was **17.89 seconds**.

## Why reporting fell behind

The [outbox relay](../services/job-service/src/main/java/io/kinetiq/job/infrastructure/kafka/JobSucceededRelay.java)
reads up to 16 rows, sends them one at a time and waits one second **after**
each batch. That puts sustained publication below 16 events/s once sends
and database updates take time. At 20 completions/s the outbox grew even
with Kafka available.

Prometheus sampled the run every five seconds. Across 18 samples, the
pending count peaked at 473 and the oldest pending event reached 23.96 s.
The relay drained the backlog after arrivals stopped. Adding workers alone
cannot increase the relay's publication rate.

[Run the comparison and sustained load locally](local-dev.md#load-and-failure-experiments).
