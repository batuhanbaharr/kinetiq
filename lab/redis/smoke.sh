#!/bin/sh
# From the repository root. Reserve a fresh Compose project and separate loopback ports.
set -eu
project=kinetiq-smoke-$(openssl rand -hex 6)
export KINETIQ_DB_PASSWORD="$(openssl rand -hex 24)"
export KINETIQ_REPORTING_DB_PASSWORD="$KINETIQ_DB_PASSWORD"
export KINETIQ_REDIS_PORT=26379 KINETIQ_DB_PORT=25432 KINETIQ_REPORTING_DB_PORT=25433
export KINETIQ_HTTP_PORT=28080 KINETIQ_REPORTING_HTTP_PORT=28081 KINETIQ_KAFKA_PORT=29092
export KINETIQ_GRAFANA_PORT=23000 KINETIQ_PROMETHEUS_PORT=29091
export KINETIQ_CACHE_ENABLED=true
dc() { docker compose --env-file /dev/null -p "$project" -f compose.yaml --profile monitoring --profile redis "$@"; }
trap 'dc down --volumes --rmi local' EXIT
trap 'exit 1' INT TERM
dc up -d --wait --wait-timeout 90 postgres reporting-postgres kafka redis prometheus grafana
dc run --rm --no-deps kafka-init
dc up -d --build --wait --wait-timeout 150 job-service reporting-service worker-service
dc exec -T redis redis-cli PING
curl -fsS http://127.0.0.1:23000/api/dashboards/uid/kinetiq-redis | python3 -c 'import json,sys; assert len(json.load(sys.stdin)["dashboard"]["panels"]) == 5'
python3 - <<'PY'
import json
import time
from urllib.request import Request, urlopen
from urllib.parse import urlencode

def read(url):
    with urlopen(url, timeout=5) as response:
        return json.load(response)

summary = 'http://127.0.0.1:28081/api/v1/reports/summary'
assert read(summary) == read(summary) == dict(completedJobs=0, totalPages=0)
job = read(Request('http://127.0.0.1:28080/api/v1/jobs', b'{"fixtureId":"sample-pdf"}',
                   {'Content-Type': 'application/json', 'Idempotency-Key': 'redis-smoke'}))
deadline = time.monotonic() + 60
while time.monotonic() < deadline:
    if read(summary) == dict(completedJobs=1, totalPages=2):
        print('PDF projected once')
        break
    time.sleep(.25)
else:
    raise RuntimeError('No projection')

with open('monitoring/grafana/redis.json') as f:
    expressions = [target['expr'] for panel in json.load(f)['panels'] for target in panel['targets']]
while time.monotonic() < deadline:
    if read('http://127.0.0.1:29091/api/v1/query?query=kinetiq_summary_lookups_total')['data']['result']:
        break
    time.sleep(.5)
else:
    raise RuntimeError('Prometheus did not scrape the summary lookup counter')
for expression in expressions:
    url = 'http://127.0.0.1:29091/api/v1/query?' + urlencode(dict(query=expression))
    assert read(url)['status'] == 'success'
print('Prometheus evaluated all dashboard queries')
PY
dc exec -T reporting-service curl -fsS localhost:9000/actuator/prometheus | grep '^kinetiq_summary_lookups_total.*result="hit"'
