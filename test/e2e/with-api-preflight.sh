#!/usr/bin/env bash
# Use real TCP over the disposable Kind cluster's loopback NodePort mappings.
# A kubelet port-forward exits on a reset from an upgraded Docker exec
# connection, making unrelated subsequent client operations fail.
set -euo pipefail
context=kind-${CLUSTER:-d2k}
root=$(cd "$(dirname "$0")" && pwd)
pki=$root/.pki/client
for pair in d2k:31112 d2k-swarm:31111; do
  ns=${pair%:*}
  port=${pair#*:}
  actual=$(kubectl --context "$context" -n "$ns" get svc d2k -o jsonpath='{.spec.type}:{.spec.ports[0].nodePort}')
  [[ "$actual" == "NodePort:$port" ]] || { echo "Unexpected fixture Service: $ns $actual" >&2; exit 1; }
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
exec "$@"
