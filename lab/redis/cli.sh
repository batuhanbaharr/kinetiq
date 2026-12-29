#!/bin/sh
# A private server for the two-terminal exercises. Only this process owns cleanup.
set -eu
node=$(docker run -d --network none --memory 96m redis:8.2.13-alpine redis-server --save '' --appendonly no)
trap 'docker rm -fv "$node" >/dev/null' EXIT
trap 'exit 1' INT TERM
echo "For a second terminal: docker exec -it $node redis-cli"
echo "For shell exercises: export NODE=$node"
docker exec -it "$node" redis-cli
