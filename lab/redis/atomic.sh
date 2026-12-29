#!/bin/sh
# Non-interactive smoke test. Never takes a target from the environment.
set -eu
node=$(docker run -d --network none --memory 96m redis:8.2.13-alpine redis-server --save '' --appendonly no)
trap 'docker rm -fv "$node" >/dev/null' EXIT
trap 'exit 1' INT TERM
cli() { docker exec "$node" redis-cli --raw "$@"; }

cli SET count 0
a=$(cli GET count)
b=$(cli GET count)
cli SET count "$((a+1))"
cli SET count "$((b+1))"
test "$(cli GET count)" = 1
echo 'two GET/SET updates left 1'
cli SET count 0
cli INCR count &
pid=$!
cli INCR count
wait "$pid"
test "$(cli GET count)" = 2
echo 'two INCR updates left 2'

owner=$(docker exec "$node" cat /proc/sys/kernel/random/uuid)
test "$(cli SET lock "$owner" NX PX 10000)" = OK
release="if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end; return 0"
test "$(cli EVAL "$release" 1 lock stale)" = 0
test "$(cli EVAL "$release" 1 lock "$owner")" = 1
echo 'release rejected the wrong owner'

cli XGROUP CREATE jobs workers 0 MKSTREAM
id=$(cli XADD jobs '*' fixture sample-pdf)
cli XREADGROUP GROUP workers a COUNT 1 STREAMS jobs '>'
cli XPENDING jobs workers
cli XAUTOCLAIM jobs workers b 0 0-0 COUNT 1
test "$(cli XACK jobs workers "$id")" = 1
echo 'pending message claimed by b and acknowledged'
