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
  local status=${1:-$?}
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
service=probe
endpoint() {
  k -n "$NS" get endpointslices -l "kubernetes.io/service-name=$service" -o json |
    jq -er --arg uid "$uid" '
      [.items[].endpoints[]? | select(.conditions.ready == true)] as $ready |
      if any($ready[]; .targetRef.uid != $uid) then error("unexpected ready task identity")
      else $ready | length end'
}
wait_endpoint() {
  local wanted=$1 deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    local current count
    current=$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}') || return 1
    [[ "$current" == "$uid" ]] || { echo "FAIL task identity changed" >&2; return 1; }
    count=$(endpoint) || return 1
    if [[ "$count" == "$wanted" ]]; then return 0; fi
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
# Deny only the actual controller's status writes. A persisted True gate
# is not a lease: characterize the degraded state without claiming fail-closed.
k -n "$NS" get role d2k-swarm-health -o json | jq '.rules' >"$WORKDIR/health-role-rules.json"
k -n "$NS" get role d2k-swarm-health -o json |
  jq '.rules |= map(select(.resources != ["pods/status"]))' | k replace -f -
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
  if [[ "$(k auth can-i update pods --subresource=status --as="system:serviceaccount:$NS:d2k" -n "$NS" 2>/dev/null || true)" == no ]]; then
    break
  fi
  sleep 1
done
[[ "$(k auth can-i update pods --subresource=status --as="system:serviceaccount:$NS:d2k" -n "$NS" 2>/dev/null || true)" == no ]]
k -n "$NS" exec "$pod" -c probe -- rm /tmp/ready
deadline=$((SECONDS + 60))
denied=false
while (( SECONDS < deadline )); do
  if k -n "$NS" logs deployment/d2k --tail=100 | grep 'Unable to update Swarm health readiness' | grep -Fq 'forbidden'; then
    denied=true
    break
  fi
  sleep 1
done
[[ "$denied" == true ]] || { echo "FAIL no evidence of denied status write" >&2; exit 1; }
echo "OBSERVED ready endpoints with status writes denied: $(endpoint) (not a fail-closed guarantee)"
# Stop the original container directly in the disposable node runtime, without
# executing the Deployment's graceful preStop path. Capture its identity first.
daemon=$(k -n "$NS" get pods -l d2k.portainer.io/component=daemon -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and any(.status.containerStatuses[]?; .name == "d2k" and .ready == true))] | if length == 1 then .[0] else empty end')
daemon_name=$(jq -er '.metadata.name' <<<"$daemon")
daemon_node=$(jq -er '.spec.nodeName' <<<"$daemon")
daemon_id=$(jq -er '.status.containerStatuses[] | select(.name == "d2k" and .state.running != null) | .containerID' <<<"$daemon")
[[ "$daemon_id" == containerd://* ]]
env -u DOCKER_HOST -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH docker exec "$daemon_node" crictl stop --timeout 0 "${daemon_id#containerd://}"
deadline=$((SECONDS + 120))
refused=false
while (( SECONDS < deadline )); do
  if [[ "$(k -n "$NS" get pod "$daemon_name" -o json | jq -r --arg id "$daemon_id" '[.status.containerStatuses[]? | select(.containerID == $id and .state.running != null)] | length')" == 0 ]]; then
    if { k -n "$NS" logs "$daemon_name" --tail=100 2>/dev/null || true; k -n "$NS" logs "$daemon_name" --previous --tail=100 2>/dev/null || true; } |
       grep 'Unable to start Swarm health controller' | grep -Fq 'forbidden'; then
      refused=true
      break
    fi
  fi
  sleep 1
done
[[ "$refused" == true ]] || { echo "FAIL replacement daemon did not explicitly refuse unsafe startup" >&2; exit 1; }
[[ "$(k -n "$NS" get endpointslices -l kubernetes.io/service-name=d2k -o json | jq '[.items[].endpoints[] | select(.conditions.ready == true)] | length')" == 0 ]]
echo "PASS abrupt runtime stop and startup refusal with denied readiness writes; observed workload ready endpoints: $(endpoint)"

# Restore only the test-owned role rules using the current version.
k -n "$NS" get role d2k-swarm-health -o json |
  jq --slurpfile rules "$WORKDIR/health-role-rules.json" '.rules = $rules[0]' | k replace -f -
k -n "$NS" rollout restart deployment/d2k
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26785 "$certs"
wait_endpoint 0
[[ "$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')" == "$uid" ]]
echo "PASS restored permissions and controller recovered unhealthy readiness without replacing restart-none task"

# A failed restart-none task is terminal. Start a distinct task for this
# fault instead of trying to revive the original task's monitor.
original_uid=$uid
service=partition-probe
spec=$(jq -c --arg name "$service" '.Name = $name' <<<"$spec")
curl -q -fsS --max-time 20 --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" -H 'Content-Type: application/json' --data "$spec" https://127.0.0.1:26785/services/create
k -n "$NS" rollout status "deployment/$service" --timeout=180s
pod=$(k -n "$NS" get pod -l "app=$service" -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name] | if length == 1 then .[0] else empty end')
uid=$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')
[[ -n "$uid" && "$uid" != "$original_uid" ]]
wait_endpoint 1
# Partition only the daemon Pod's connection to the Kubernetes API, not the
# workload or the test operator. The sandbox survives container restarts.
daemon=$(k -n "$NS" get pods -l d2k.portainer.io/component=daemon -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and any(.status.containerStatuses[]?; .name == "d2k" and .ready == true))] | if length == 1 then .[0] else empty end')
daemon_name=$(jq -er '.metadata.name' <<<"$daemon")
daemon_node=$(jq -er '.spec.nodeName' <<<"$daemon")
daemon_id=$(jq -er '.status.containerStatuses[] | select(.name == "d2k" and .state.running != null) | .containerID' <<<"$daemon")
node_exec() {
  env -u DOCKER_HOST -u DOCKER_CONTEXT -u DOCKER_TLS_VERIFY -u DOCKER_CERT_PATH docker exec "$daemon_node" "$@"
}
sandbox=$(node_exec crictl pods -o json | jq -er --arg ns "$NS" --arg name "$daemon_name" '[.items[] | select(.metadata.namespace == $ns and .metadata.name == $name and .state == "SANDBOX_READY") | .id] | if length == 1 then .[0] else empty end')
sandbox_pid=$(node_exec crictl inspectp "$sandbox" | jq -er '.info.pid | select(. > 0)')
sandbox_net=$(node_exec readlink "/proc/$sandbox_pid/ns/net")
api_ip=$(k -n default get svc kubernetes -o jsonpath='{.spec.clusterIP}')
api_port=$(k -n default get svc kubernetes -o jsonpath='{.spec.ports[0].port}')
rule=(-d "$api_ip" -p tcp --dport "$api_port" -m comment --comment d2k-health-api-partition -j REJECT --reject-with tcp-reset)
partitioned=false
log_pid=
partition_cleanup() {
  if [[ -n "$log_pid" ]]; then
    kill "$log_pid" 2>/dev/null || true
    wait "$log_pid" 2>/dev/null || true
    log_pid=
  fi
  if [[ "$partitioned" == true ]]; then
    if [[ "$(node_exec readlink "/proc/$sandbox_pid/ns/net" 2>/dev/null || true)" == "$sandbox_net" ]]; then
      node_exec nsenter -t "$sandbox_pid" -n iptables -D OUTPUT "${rule[@]}"
    fi
  fi
}
trap 'status=$?; partition_cleanup || true; diagnostics "$status"' EXIT
api_reachable() {
  node_exec nsenter -t "$sandbox_pid" -n timeout 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$api_ip" "$api_port"
}
api_reachable
k -n "$NS" logs -f "$daemon_name" -c d2k >"$WORKDIR/partition-daemon.log" 2>&1 &
log_pid=$!
node_exec nsenter -t "$sandbox_pid" -n iptables -I OUTPUT 1 "${rule[@]}"
partitioned=true
node_exec nsenter -t "$sandbox_pid" -n iptables -C OUTPUT "${rule[@]}"
if api_reachable; then echo "FAIL API partition did not block the daemon network namespace" >&2; exit 1; fi
k -n "$NS" exec "$pod" -c "$service" -- rm /tmp/ready
deadline=$((SECONDS + 90))
withdrawn=false
while (( SECONDS < deadline )); do
  original=$(k -n "$NS" get pod "$daemon_name" -o json | jq -er --arg id "$daemon_id" '[.status.containerStatuses[]? | select(.containerID == $id and .state.running != null)] | length')
  ready=$(k -n "$NS" get endpointslices -l kubernetes.io/service-name=d2k -o json | jq -er '[.items[].endpoints[] | select(.conditions.ready == true)] | length')
  if [[ "$original" == 0 && "$ready" == 0 ]] && grep -Fq 'Swarm health controller lost leadership; withdrawing API' "$WORKDIR/partition-daemon.log"; then
    withdrawn=true
    break
  fi
  sleep 1
done
[[ "$withdrawn" == true ]] || { cat "$WORKDIR/partition-daemon.log" >&2; echo "FAIL partition did not prove original process withdrawal" >&2; exit 1; }
echo "OBSERVED workload ready endpoints during API partition: $(endpoint) (not a fail-closed guarantee)"
[[ "$(node_exec readlink "/proc/$sandbox_pid/ns/net")" == "$sandbox_net" ]]
node_exec nsenter -t "$sandbox_pid" -n iptables -D OUTPUT "${rule[@]}"
partitioned=false
api_reachable
partition_cleanup
trap diagnostics EXIT
k -n "$NS" rollout restart deployment/d2k
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26785 "$certs"
wait_endpoint 0
[[ "$(k -n "$NS" get pod "$pod" -o jsonpath='{.metadata.uid}')" == "$uid" ]]
echo "PASS real API partition withdrew daemon and recovery restored unhealthy readiness on the original task"
