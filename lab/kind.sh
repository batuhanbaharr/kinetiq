#!/usr/bin/env bash
# One local Docker cluster. Never use the caller's current kubectl context.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
export PATH="$PWD/out/kind/bin:$PATH"
export KUBECONFIG="$PWD/out/kind/kubeconfig" KIND_EXPERIMENTAL_PROVIDER=docker
cluster=kinetiq-pdf-lab
namespace=kinetiq-lab
node=kindest/node:v1.36.4@sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed
apps=(kinetiq/job-service:lab-v1 kinetiq/reporting-service:lab-v1 kinetiq/worker-service:lab-v1 kinetiq/held-worker:lab-v1)
infra=(postgres:16 apache/kafka:4.4.0 grafana/k6:1.2.3 redis:8.2.13-alpine)

fail() { echo "$*" >&2; exit 1; }
k() { kubectl --kubeconfig "$KUBECONFIG" --context "kind-$cluster" -n "$namespace" "$@"; }

local_docker() {
  [[ -z "${DOCKER_HOST:-}" && "$(docker context inspect --format '{{.Endpoints.docker.Host}}')" == unix://* ]] ||
    fail "Use a local Docker socket and unset DOCKER_HOST."
}

check() {
  local_docker
  [[ -s "$KUBECONFIG" ]] || fail "No lab kubeconfig. Run create first."
  local address
  address=$(docker port "$cluster-control-plane" 6443/tcp)
  [[ "$address" == 127.0.0.1:* && "$(k config view --minify -o jsonpath='{.clusters[0].cluster.server}')" == "https://$address" ]] ||
    fail "Refusing an endpoint outside the local kind node."
  [[ "$(k get nodes -o name)" == "node/$cluster-control-plane" ]] || fail "Unexpected node set."
}

storage() {
  k apply -f k8s/base/infra/namespace.yaml
  if [[ -z "$(k get secret database-passwords --ignore-not-found -o name)" ]]; then
    [[ -z "$(k get pvc -o name)" ]] || fail "Existing PVCs without credentials. Restore the original Secret."
    python3 - <<'PY' | k create -f -
import json, secrets
print(json.dumps({"apiVersion":"v1", "kind":"Secret", "metadata":{"name":"database-passwords"},
                  "type":"Opaque", "immutable":True,
                  "stringData":{name:secrets.token_hex(24) for name in ("kinetiq","reporting")}}))
PY
  fi
  k apply -k k8s/base/infra
  for s in postgres reporting-postgres kafka; do k rollout status "statefulset/$s" --timeout=180s; done
  k apply -f k8s/base/topic.yaml
  k wait --for=condition=complete job/kafka-init --timeout=250s
}

case "${1:-}" in
  create)
    local_docker
    mkdir -p out/kind
    [[ ! -e "$KUBECONFIG" ]] || fail "Lab config exists. Use check, then deploy."
    kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --image "$node" --wait 120s
    check ;;
  build)
    local_docker
    for svc in job-service reporting-service worker-service; do
      docker build --build-arg SERVICE="$svc" -t "kinetiq/${svc}:lab-v1" .
    done
    docker build --build-arg SERVICE=worker-service --target held -t kinetiq/held-worker:lab-v1 . ;;
  load)
    check
    for image in "${infra[@]}"; do docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"; done
    # Docker Desktop may cache only the native layers of a multi-platform index.
    platform="linux/$(k get node "$cluster-control-plane" -o jsonpath='{.status.nodeInfo.architecture}')"
    docker image save --platform "$platform" "${apps[@]}" "${infra[@]}" |
      docker exec -i "$cluster-control-plane" ctr -n k8s.io images import --platform "$platform" - ;;
  check) check ;;
  infra) check; storage ;;
  deploy)
    check
    variant=${2:-base}
    [[ "$variant" == base || "$variant" == redis ]] || fail "Choose base or redis."
    storage
    k apply -k "k8s/$variant"
    for svc in job-service reporting-service worker-service redis; do
      k rollout status "deployment/$svc" --timeout=180s
    done ;;
  k) check; shift; k "$@" ;;
  stop)
    check
    for svc in worker-service job-service reporting-service redis; do
      k scale deployment/"$svc" --replicas=0
      k wait --for=delete pod -l app="$svc" --timeout=120s
    done
    k scale statefulset postgres reporting-postgres kafka --replicas=0
    k wait --for=delete pod -l 'app in (postgres,reporting-postgres,kafka)' --timeout=120s ;;
  *) fail "Use create | build | load | check | infra | deploy [base|redis] | k <kubectl args> | stop" ;;
esac
