#!/usr/bin/env bash
# CI uses the private Service with real mTLS rather than depending on the
# runner's Docker-published NodePort connectivity. Reconnect after rollouts.
set -euo pipefail
context=kind-${CLUSTER:-d2k}
root=$(cd "$(dirname "$0")" && pwd)
pki=$root/.pki/client
tmp=$(mktemp -d)
pids=()
cleanup() {
  local pid
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if [[ "${1:-0}" != 0 ]]; then
    tail -n 30 "$tmp"/*.log >&2 || true
  fi
  rm -rf "$tmp"
}
trap 'status=$?; cleanup "$status"; exit "$status"' EXIT
forward() (
  local ns=$1 port=$2 child=
  trap 'if [[ -n "$child" ]]; then kill "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; fi; exit 0' TERM INT
  while true; do
    kubectl --context "$context" -n "$ns" port-forward --address 127.0.0.1 service/d2k "$port:2376" >>"$tmp/$ns.log" 2>&1 &
    child=$!
    wait "$child" || true
    child=
    sleep 1
  done
)
for pair in d2k:31112 d2k-swarm:31111; do
  ns=${pair%:*}
  port=${pair#*:}
  [[ "$(kubectl --context "$context" -n "$ns" get svc d2k -o jsonpath='{.spec.type}')" == ClusterIP ]]
  forward "$ns" "$port" &
  pids+=($!)
done
for port in 31112 31111; do
  ready=false
  for _ in $(seq 30); do
    if [[ "$(curl --silent --fail --max-time 3 --cacert "$pki/ca.pem" --cert "$pki/cert.pem" --key "$pki/key.pem" "https://127.0.0.1:$port/_ping" 2>/dev/null)" == OK ]]; then
      ready=true
      break
    fi
    sleep 1
  done
  [[ "$ready" == true ]] || { echo "Authenticated API preflight failed on $port" >&2; exit 1; }
  env -u DOCKER_CONTEXT DOCKER_HOST="tcp://127.0.0.1:$port" DOCKER_TLS_VERIFY=1 DOCKER_CERT_PATH="$pki" timeout 15s docker version
done
unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH
export STANDALONE=tcp://127.0.0.1:31112 SWARM=tcp://127.0.0.1:31111
"$@"
