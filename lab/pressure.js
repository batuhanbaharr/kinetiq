import http from 'k6/http';
import exec from 'k6/execution';
import { check, fail, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const rate = Number(__ENV.RATE);
const seconds = Number(__ENV.SECONDS);
const retry = __ENV.RETRY;
const accepted = new Counter('accepted');
const rejected = new Counter('rejected');
const admittedMs = new Trend('admitted_ms', true);
const rejectedMs = new Trend('rejected_ms', true);
const url = 'http://job-service:8080/api/v1/jobs';
const expected = http.expectedStatuses(202, 503);

export const options = {
  scenarios: {
    submissions: retry
      ? { executor: 'per-vu-iterations', vus: 24, iterations: 1, maxDuration: '20s' }
      // Give k6 time to schedule the last iteration. The index guard caps actual POSTs.
      : { executor: 'constant-arrival-rate', rate, duration: (seconds * 1000 + 10) + 'ms',
          // Allow 100 ms of outstanding requests at the highest offered rates.
          preAllocatedVUs: Math.max(64, Math.ceil(rate / 10)) },
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
  thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'] },
};

export default function () {
  const index = exec.scenario.iterationInTest;
  if (!retry && index >= rate * seconds) return;
  const key = __ENV.RUN + '-' + index;
  for (let attempt = 0; attempt < 3; attempt++) {
    const response = http.post(url, '{"fixtureId":"sample-pdf"}', {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key },
      responseCallback: expected, timeout: '5s',
    });
    const advice = Number(response.headers['Retry-After']);
    if (!check(response, { 'accepted or shed with delay': r =>
      (r.status === 202 && !!r.json('id')) || (r.status === 503 && advice >= 1) })) fail('unexpected response');
    if (response.status === 202) {
      accepted.add(1);
      admittedMs.add(response.timings.duration);
      return;
    }
    rejected.add(1);
    rejectedMs.add(response.timings.duration);
    if (!retry || attempt === 2) return;
    if (retry === 'paced') {
      sleep(Math.max(advice, 2 ** attempt) + Math.random() * 0.5);
    }
  }
}

export function handleSummary(data) {
  const result = { durationMs: data.state.testRunDurationMs };
  for (const [name, metric] of Object.entries(data.metrics)) result[name] = metric.values;
  return { stdout: JSON.stringify(result) + '\n' };
}
