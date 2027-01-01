import http from 'k6/http';
import exec from 'k6/execution';
import { check, fail, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const jobs = 'http://job-service:8080/api/v1/jobs';
const reports = 'http://reporting-service:8081/api/v1/reports/summary';
const submitted = new Counter('submitted');
const succeeded = new Counter('succeeded');
const failed = new Counter('failed_jobs');
const acceptance = new Trend('acceptance', true);
const lookup = new Trend('lookup', true);
const summary = new Trend('summary', true);
const completion = new Trend('completion', true);
const rate = Number(__ENV.RATE);
const count = Number(__ENV.COUNT || 100);
const seconds = Number(__ENV.SECONDS || 120);
if (!__ENV.RUN) throw new Error('Supply a unique RUN prefix');

export const options = {
  scenarios: {
    pdf: rate
      ? { executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: seconds + 's',
          preAllocatedVUs: 32, maxVUs: 128, gracefulStop: '55s' }
      : { executor: 'shared-iterations', vus: Math.min(20, count), iterations: count,
          maxDuration: '3m', gracefulStop: '55s' },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'] },
};

export default function () {
  // k6 can schedule one extra iteration exactly at the duration boundary.
  if (rate && exec.scenario.iterationInTest >= rate * seconds) return;
  const started = Date.now();
  failed.add(0);
  const response = http.post(jobs, JSON.stringify({ fixtureId: 'sample-pdf' }), {
    timeout: '5s',
    headers: { 'Content-Type': 'application/json',
      'Idempotency-Key': __ENV.RUN + '-' + exec.scenario.iterationInTest },
  });
  if (!check(response, { accepted: r => r.status === 202 && !!r.json('id') })) fail('submission');
  acceptance.add(Date.now() - started);
  submitted.add(1);
  const id = response.json('id');
  while (Date.now() - started < 45000) {
    const status = http.get(jobs + '/' + id, { timeout: '5s', tags: { name: 'GET job' } });
    lookup.add(status.timings.duration);
    if (!check(status, { found: r => r.status === 200 && r.json('id') === id })) fail('lookup');
    const job = status.json();
    if (job.state === 'FAILED') {
      failed.add(1);
      fail('terminal failure');
    }
    if (job.state === 'SUCCEEDED') {
      if (!check(job, { pages: j => j.pageCount === 2 })) fail('page count');
      completion.add(Date.now() - started);
      succeeded.add(1);
      const report = http.get(reports, { timeout: '5s' });
      summary.add(report.timings.duration);
      check(report, { readable: r => r.status === 200 && r.json('totalPages') === 2 * r.json('completedJobs') });
      return;
    }
    sleep(0.1);
  }
  fail('completion timeout');
}

export function handleSummary(data) {
  const result = { durationMs: data.state.testRunDurationMs };
  for (const [name, metric] of Object.entries(data.metrics)) result[name] = metric.values;
  return { stdout: JSON.stringify(result) + '\n' };
}
