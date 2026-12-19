#!/usr/bin/env bash
# CI only: connect to stable private Service IPs from the disposable Kind node.
# Keep TLS end-to-end and isolate each TCP connection (including exec/attach).
set -euo pipefail
unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH
cluster=${CLUSTER:-d2k}
context=kind-$cluster
root=$(cd "$(dirname "$0")" && pwd)
pki=$root/.pki/client
node=$(kind get nodes --name "$cluster")
[[ "$node" == "$cluster-control-plane" ]] || { echo "A single disposable Kind control plane is required" >&2; exit 1; }
pid=$(docker inspect --format '{{.State.Pid}}' "$node")
[[ "$pid" =~ ^[1-9][0-9]*$ ]] || exit 1
service_ip() {
  local type
  type=$(kubectl --context "$context" -n "$1" get svc d2k -o jsonpath='{.spec.type}')
  [[ "$type" == ClusterIP ]] || { echo "Expected a private ClusterIP Service in $1" >&2; return 1; }
  kubectl --context "$context" -n "$1" get svc d2k -o jsonpath='{.spec.clusterIP}'
}
standalone_ip=$(service_ip d2k)
swarm_ip=$(service_ip d2k-swarm)
work=$(mktemp -d)
relay_pid=
cleanup() {
  if [[ -n "$relay_pid" ]]; then
    kill -TERM "$relay_pid" 2>/dev/null || true
    wait "$relay_pid" 2>/dev/null || true
  fi
  cat "$work/relay.log" >&2 || true
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
sudo -n python3 -u "$root/../../.github/ci/api_relay.py" "$pid" "$standalone_ip" "$swarm_ip" >"$work/relay.log" 2>&1 &
relay_pid=$!
export NO_PROXY="${NO_PROXY:+$NO_PROXY,}127.0.0.1,localhost"
export no_proxy="${no_proxy:+$no_proxy,}127.0.0.1,localhost"
for pair in d2k:31112 d2k-swarm:31111; do
  ns=${pair%:*}
  port=${pair#*:}
  ready=false
  for _ in $(seq 30); do
    kill -0 "$relay_pid" 2>/dev/null || break
    if [[ "$(curl -q --noproxy '*' --silent --show-error --fail --max-time 5 --cacert "$pki/ca.pem" --cert "$pki/cert.pem" --key "$pki/key.pem" "https://127.0.0.1:$port/_ping" 2>"$work/curl.err")" == OK ]]; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ "$ready" != true ]]; then
    cat "$work/curl.err" >&2 || true
    kubectl --context "$context" -n "$ns" get svc,endpointslice,pods -o wide >&2 || true
    echo "Authenticated API preflight failed on $port" >&2
    exit 1
  fi
  env DOCKER_HOST="tcp://127.0.0.1:$port" DOCKER_TLS_VERIFY=1 DOCKER_CERT_PATH="$pki" timeout 15s docker version
  expected=$(kubectl --context "$context" get ns "$ns" -o jsonpath='{.metadata.uid}')
  actual=$(env DOCKER_HOST="tcp://127.0.0.1:$port" DOCKER_TLS_VERIFY=1 DOCKER_CERT_PATH="$pki" timeout 15s docker info --format '{{.ID}}')
  [[ "$actual" == "$expected" ]] || { echo "Wrong daemon identity on $port" >&2; exit 1; }
done
export STANDALONE=tcp://127.0.0.1:31112 SWARM=tcp://127.0.0.1:31111
"$@"
