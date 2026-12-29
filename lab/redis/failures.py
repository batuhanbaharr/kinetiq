#!/usr/bin/env python3
"""Only targets containers created in this process. No published ports or host data."""
from contextlib import contextmanager
import secrets
import subprocess
import time

IMAGE = 'redis:8.2.13-alpine'


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, timeout=30).strip()


def cli(container, *args):
    return docker('exec', container, 'redis-cli', '--raw', *args)


def wait(condition):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(.15)
    raise RuntimeError('Condition timed out')


@contextmanager
def server(*args, network='none'):
    container = docker('run', '-d', '--network', network, '--memory', '96m', IMAGE,
                       'redis-server', '--save', '', *args)
    try:
        wait(lambda: cli(container, 'PING') == 'PONG')
        yield container
    finally:
        docker('rm', '-fv', container)


def persistence():
    for mode in ('off', 'rdb', 'aof'):
        options = ('--appendonly', 'yes', '--appendfsync', 'always') if mode == 'aof' else ()
        with server(*options) as node:
            assert cli(node, 'SET', 'job', 'before') == 'OK'
            if mode == 'rdb':
                assert cli(node, 'SAVE') == 'OK'
            assert cli(node, 'SET', 'job', 'after') == 'OK'
            docker('kill', node)
            docker('start', node)
            wait(lambda: cli(node, 'PING') == 'PONG')
            value = cli(node, 'GET', 'job')
            print(mode, 'recovered', value or '(nil)')
            assert value == {'off': '', 'rdb': 'before', 'aof': 'after'}[mode]


def pressure():
    for policy in ('noeviction', 'allkeys-lru', 'allkeys-lfu'):
        with server('--maxmemory', '4mb', '--maxmemory-policy', policy) as node:
            # One command per key lets Redis enforce maxmemory between writes.
            docker('exec', node, 'sh', '-ec', """
                value=$(head -c 8192 /dev/zero | tr '\\000' x)
                for i in $(seq 1 800); do printf 'SET item:%s %s\\n' "$i" "$value"; done | redis-cli --raw > /tmp/replies
            """)
            rejected = int(docker('exec', node, 'sh', '-c', 'grep -c OOM /tmp/replies || true'))
            stats = dict(line.split(':', 1) for line in cli(node, 'INFO', 'stats').splitlines() if ':' in line)
            evicted = int(stats['evicted_keys'])
            print(policy, 'rejected', rejected, 'evicted', evicted, 'keys', cli(node, 'DBSIZE'))
            assert (rejected > 0 and evicted == 0) if policy == 'noeviction' else (evicted > 0 and rejected == 0)


def replication():
    network = 'kinetiq-replica-' + secrets.token_hex(6)
    docker('network', 'create', '--internal', network)
    try:
        with server('--repl-diskless-sync-delay', '0', network=network) as primary, server(network=network) as copy:
            address = docker('inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', primary)
            assert cli(primary, 'SET', 'version', '1') == 'OK'
            assert cli(copy, 'REPLICAOF', address, '6379') == 'OK'
            wait(lambda: cli(copy, 'GET', 'version') == '1')
            docker('network', 'disconnect', network, copy)
            assert cli(primary, 'SET', 'version', '2') == 'OK'
            print('partition', 'primary', cli(primary, 'GET', 'version'), 'replica', cli(copy, 'GET', 'version'))
            docker('kill', primary)
            assert cli(copy, 'REPLICAOF', 'NO', 'ONE') == 'OK'
            assert cli(copy, 'GET', 'version') == '1'
            print('promoted replica retained only version 1')
    finally:
        docker('network', 'rm', network)


if __name__ == '__main__':
    persistence()
    pressure()
    replication()
