#!/usr/bin/env python3
"""Measure the reporting cache on a fresh internal Docker network."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import uuid
from collections import Counter

HERE = Path(__file__).resolve().parent
TENANT = str(uuid.uuid4())
PROJECT = 'kinetiq-redis-' + secrets.token_hex(6)
KEY = 'kinetiq:summary:v1:' + TENANT
ENV = dict(os.environ, BENCH_PASSWORD=secrets.token_hex(24), BENCH_TENANT=TENANT)


def dc(*args):
    command = ['docker', 'compose', '--env-file', os.devnull, '-p', PROJECT, '-f', 'bench.yaml', *args]
    return subprocess.check_output(command, cwd=HERE, env=ENV, text=True, timeout=150).strip()


def sql(statement):
    return dc('exec', '-T', 'reports', 'psql', '-U', 'postgres', '-At', '-v', 'ON_ERROR_STOP=1', '-c', statement)


def redis(*args):
    return dc('exec', '-T', 'redis', 'redis-cli', '--raw', *args)


def curl(service, path):
    return dc('exec', '-T', service, 'curl', '--max-time', '6', '-fsS', 'http://localhost:8080/' + path)


def meters(target):
    result = Counter()
    for line in curl(target, 'actuator/prometheus').splitlines():
        if not line.startswith('kinetiq_'):
            continue
        series, value = line.split()[:2]
        name = series.split('{')[0]
        if name == 'kinetiq_summary_lookups_total':
            name = series.split('result="')[1].split('"')[0]
        result[name] += float(value)
    return result


def phase(label, target, rate, size):
    before = meters(target)
    raw = dc('run', '--rm', '--no-deps', '-T', 'k6', 'run', '--quiet',
             '-e', 'TARGET=' + target, '-e', 'RATE=' + str(rate),
             '-e', 'SIZE=' + str(size), '/traffic.js')
    row = json.loads(raw.splitlines()[-1])
    delta = meters(target) - before
    calls = delta['kinetiq_redis_operation_seconds_count']
    reads = sum(delta[key] for key in ['hit', 'miss', 'fallback'])
    row.update(sql=delta['kinetiq_summary_queries_total'], hits=delta['hit'], misses=delta['miss'],
               fallback=delta['fallback'], joined=delta['kinetiq_summary_coalesced_total'],
               hitRatio=delta['hit'] / reads if reads else None,
               redisErrors=delta['kinetiq_redis_errors_total'],
               redisMs=1000 * delta['kinetiq_redis_operation_seconds_sum'] / calls if calls else None)
    print(json.dumps(dict(phase=label, **row)), flush=True)
    if row['errors'] or row['dropped'] or row['total'] != row['accepted']:
        raise RuntimeError(label + ' failed workload validation')
    return row


def main():
    if not (HERE / '../../services/reporting-service/target/reporting-service-0.1.0-SNAPSHOT.jar').is_file():
        raise RuntimeError('Run ./mvnw clean verify first')
    try:
        # Exercise startup before the optional dependency even exists.
        dc('up', '-d', '--wait', 'plain', 'cached')
        sql(f"""INSERT INTO successful_jobs SELECT gen_random_uuid(), gen_random_uuid(),
               '{TENANT}', now(), 2 FROM generate_series(1,20000); ANALYZE successful_jobs""")
        if phase('absent', 'cached', 0, 1)['fallback'] != 1:
            raise RuntimeError('Expected fallback during offline startup')
        dc('up', '-d', '--wait', 'redis')
        phase('prime-plain', 'plain', 100, 2)
        phase('prime-cache', 'cached', 100, 2)
        baseline = phase('plain', 'plain', 100, 6)
        redis('DEL', KEY)
        cold = phase('cold', 'cached', 0, 1)
        warm = phase('warm', 'cached', 100, 6)
        if baseline['sql'] != baseline['total'] or cold['misses'] != 1 or warm['hitRatio'] != 1:
            raise RuntimeError('Unexpected baseline or cache state')
        redis('PEXPIRE', KEY, '100')
        deadline = time.monotonic() + 5
        while redis('EXISTS', KEY) == '1':
            if time.monotonic() > deadline:
                raise RuntimeError('Cache entry failed to expire')
            time.sleep(.05)
        phase('expiry', 'cached', 0, 32)
        dc('stop', 'redis')
        if not phase('outage', 'cached', 100, 6)['fallback']:
            raise RuntimeError('Missing SQL fallback')
        dc('up', '-d', '--wait', 'redis')
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            curl('cached', 'api/v1/reports/summary')
            if redis('EXISTS', KEY) == '1':
                break
        else:
            raise RuntimeError('Redis did not recover')
        if not phase('recovery', 'cached', 100, 6)['hits']:
            raise RuntimeError('Recovery incomplete')
        redis('PEXPIRE', KEY, '2000')
        sql(f"INSERT INTO successful_jobs VALUES(gen_random_uuid(), gen_random_uuid(), '{TENANT}', now(), 2)")
        start = time.monotonic()
        while time.monotonic() - start < 8:
            response = json.loads(curl('cached', 'api/v1/reports/summary'))
            if response == dict(completedJobs=20001, totalPages=40002):
                print(json.dumps(dict(phase='freshness', observedMs=(time.monotonic() - start) * 1000)))
                break
            time.sleep(.05)
        else:
            raise RuntimeError('New fact not visible')
    finally:
        dc('down', '--volumes', '--timeout', '8')


if __name__ == '__main__':
    main()
