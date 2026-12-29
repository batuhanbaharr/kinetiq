import http from 'k6/http';
import { Counter } from 'k6/metrics';

const errors = new Counter('errors');
const accepted = new Counter('accepted');
const rate = Number(__ENV.RATE);
const size = Number(__ENV.SIZE);
export const options = {
  scenarios: { traffic: rate
    ? { executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: size + 's', preAllocatedVUs: 32 }
    : { executor: 'per-vu-iterations', vus: size, iterations: 1, maxDuration: '20s' } },
  summaryTrendStats: ['med', 'p(95)', 'p(99)'],
};

export default function () {
  const r = http.get('http://' + __ENV.TARGET + ':8080/api/v1/reports/summary', { timeout: '4s' });
  let ok = false;
  try {
    ok = r.status === 200 && r.json('completedJobs') === 20000 && r.json('totalPages') === 40000;
  } finally {
    accepted.add(ok ? 1 : 0);
    errors.add(ok ? 0 : 1);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  const t = m.http_req_duration.values;
  const count = key => m[key] ? m[key].values.count : 0;
  return { stdout: JSON.stringify({
    p50: t.med, p95: t['p(95)'], p99: t['p(99)'], rps: m.http_reqs.values.rate,
    total: count('http_reqs'), accepted: count('accepted'),
    errors: count('errors'), dropped: count('dropped_iterations'),
  }) + '\n' };
}
