#!/usr/bin/env bash
# The actual shipped daemon manages a workload across graceful process loss.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-tls ]]; then
  echo "Refusing: requires disposable d2k-tls Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
NS=e2e-health-daemon
diagnostics() {
  local status=$?
  if (( status != 0 )); then
    k -n "$NS" get pods,deploy,lease,endpointslices -o wide >&2 || true
    k -n "$NS" logs deployment/d2k --tail=100 >&2 || true
  fi
  cleanup || true
  exit "$status"
}
trap diagnostics EXIT
namespaces+=("$NS")
# Reuse the exact shipped image built in the TLS projection gate.
k create namespace "$NS"
sed "s/namespace: d2k$/namespace: $NS/" "$ROOT/deploy/swarm-health-rbac.yaml" | k apply -f -
render "$ROOT/deploy/kubernetes.yaml" "$NS" tls-projection true |
  sed '/- name: D2K_SWARM_MODE/i\
            - name: D2K_SWARM_HEALTH_CONTROLLER\
              value: "true"' | k apply -f -
k -n "$NS" rollout status deployment/d2k --timeout=240s
certs=$(client_cert "$NS")
connect "$NS" 2376 26785 "$certs"
spec='{"Name":"probe","TaskTemplate":{"ContainerSpec":{"Image":"busybox:1.37.0","Command":["sh","-c"],"Args":["touch /tmp/ready; exec sleep 3600"],"Healthcheck":{"Test":["CMD-SHELL","test -e /tmp/ready"],"Interval":1000000000,"Timeout":2000000000,"Retries":2}},"RestartPolicy":{"Condition":"none"}},"Mode":{"Replicated":{"Replicas":1}}}'
curl -q -fsS --max-time 20 --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" -H 'Content-Type: application/json' --data "$spec" https://127.0.0.1:26785/services/create
dk service ls
k -n "$NS" rollout status deployment/probe --timeout=180s
pod=$(k -n "$NS" get pod -l app=probe -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name] | if length == 1 then .[0] else empty end')
uid=$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')
endpoint() {
  k -n "$NS" get endpointslices -l kubernetes.io/service-name=probe -o json |
    jq -er --arg uid "$uid" '[.items[].endpoints[] | select(.targetRef.uid == $uid and .conditions.ready == true)] | length'
}
wait_endpoint() {
  local wanted=$1 deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    [[ "$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')" == "$uid" ]]
    if [[ "$(endpoint)" == "$wanted" ]]; then return 0; fi
    sleep 2
  done
  echo "FAIL expected $wanted ready endpoints for $uid" >&2
  return 1
}
wait_endpoint 1
k -n "$NS" scale deployment/d2k --replicas=0
deadline=$((SECONDS + 90))
stopped=false
while (( SECONDS < deadline )); do
  if [[ -z "$(k -n "$NS" get pods -l d2k.portainer.io/component=daemon -o name)" ]]; then
    stopped=true
    break
  fi
  sleep 2
done
[[ "$stopped" == true ]]
wait_endpoint 0
if k -n "$NS" get lease d2k-health-manager >/dev/null 2>&1; then
  echo "FAIL gracefully stopped daemon retained leadership" >&2
  exit 1
fi
echo "PASS graceful daemon shutdown withdrew the workload endpoint and released leadership"

k -n "$NS" scale deployment/d2k --replicas=1
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26785 "$certs"
wait_endpoint 1
k -n "$NS" exec "$pod" -c probe -- rm /tmp/ready
wait_endpoint 0
[[ "$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')" == "$uid" ]]
echo "PASS restarted controller reestablished health, then withdrew a failed endpoint without replacing restart-none task"
