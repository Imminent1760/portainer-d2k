#!/usr/bin/env bash
# Test-only binary exercises the same serve lifecycle; never publish this image.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-cilium ]]; then
  echo "Refusing: requires disposable d2k-cilium Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
trap 'status=$?; cleanup || true; exit "$status"' EXIT
NS=e2e-isolation-candidate
namespaces+=("$NS")
mkdir "$WORKDIR/candidate"
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go test -c -tags livek8s -o "$WORKDIR/candidate/d2k-test" ./cmd)
cat >"$WORKDIR/candidate/Dockerfile" <<'DOCKER'
FROM d2k:api-ingress
COPY --chmod=0555 d2k-test /d2k-test
ENTRYPOINT ["/d2k-test", "-test.run=^TestServeIsolationCandidate$", "-test.v", "-test.timeout=0"]
DOCKER
docker build -t d2k:isolation-candidate "$WORKDIR/candidate"
kind load docker-image d2k:isolation-candidate --name "$CLUSTER"
k create namespace "$NS"
sed "s/namespace: d2k$/namespace: $NS/" "$ROOT/deploy/network-isolation-rbac.yaml" | k apply -f -
render "$ROOT/deploy/kubernetes.yaml" "$NS" isolation-candidate false |
  sed '/- name: D2K_SWARM_MODE/i\
            - name: D2K_NETWORK_ISOLATION\
              value: "true"\
            - name: D2K_POD_CIDRS\
              value: "10.244.0.0/16"\
            - name: D2K_SERVICE_CIDRS\
              value: "10.96.0.0/12"\
            - name: D2K_LIVE_ISOLATION_DAEMON\
              value: "1"' | k apply -f -
k -n "$NS" rollout status deployment/d2k --timeout=240s
certs=$(client_cert "$NS")
connect "$NS" 2376 26784 "$certs"
[[ "$(k get namespace "$NS" -o jsonpath='{.metadata.annotations.d2k\.portainer\.io/network-isolation-mode}')" == v2 ]]
dk network create --internal isolated-a
dk network create isolated-b
dk create --name target-a --restart always --network isolated-a busybox:1.37.0 sh -c 'mkdir -p /www; echo d2k-ok >/www/index.html; exec httpd -f -p 8080 -h /www'
dk create --name probe-b --restart always --network isolated-b busybox:1.37.0 sleep 3600
workers=$(k get nodes -o json | jq -er '[.items[] | select(.metadata.labels["node-role.kubernetes.io/control-plane"] == null) | .metadata.name] | sort | if length >= 2 then .[0:2][] else empty end')
mapfile -t nodes <<<"$workers"
# Controlled fixture placement before the first start; no competing writers.
k -n "$NS" patch deployment target-a --type=merge -p "$(jq -n --arg node "${nodes[0]}" '{spec:{template:{spec:{nodeSelector:{"kubernetes.io/hostname":$node}}}}}')"
k -n "$NS" patch deployment probe-b --type=merge -p "$(jq -n --arg node "${nodes[1]}" '{spec:{template:{spec:{nodeSelector:{"kubernetes.io/hostname":$node}}}}}')"
dk start target-a probe-b
k -n "$NS" rollout status deployment/target-a --timeout=180s
k -n "$NS" rollout status deployment/probe-b --timeout=180s
target_ip=$(k -n "$NS" get pods -l app=target-a -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and .status.phase == "Running") | .status.podIP] | if length == 1 then .[0] else empty end')
probe=$(k -n "$NS" get pods -l app=probe-b -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and .status.phase == "Running") | .metadata.name] | if length == 1 then .[0] else empty end')
probe_uid=$(k -n "$NS" get pod "$probe" -o jsonpath='{.metadata.uid}')
[[ "$(k -n "$NS" get pod "$probe" -o jsonpath='{.spec.nodeName}')" == "${nodes[1]}" ]]
[[ "$(k -n "$NS" get pod -l app=target-a -o json | jq -er '.items[0].spec.nodeName')" == "${nodes[0]}" ]]
expect_flow() {
  local wanted=$1 count=0 deadline=$((SECONDS + 90)) result
  while (( SECONDS < deadline )); do
    # An exec failure is a test failure, not evidence of network denial.
    result=$(k -n "$NS" exec "$probe" -- sh -c 'if wget -q -T 2 -O - "http://$1:8080/" | grep -q d2k-ok; then echo reachable; else echo blocked; fi' probe "$target_ip")
    if [[ "$result" == "$wanted" ]]; then
      count=$((count+1))
      if (( count == 3 )); then return 0; fi
    else
      count=0
    fi
    sleep 1
  done
  echo "FAIL expected $wanted, got $result" >&2
  return 1
}
dk network connect isolated-a probe-b
expect_flow reachable
dk network disconnect isolated-a probe-b
expect_flow blocked
echo "PASS actual Docker endpoint changed cross-node network membership"

# New process must restore policies from the durable namespace catalog.
k -n "$NS" rollout restart deployment/d2k
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26784 "$certs"
dk network inspect isolated-a >/dev/null
expect_flow blocked
dk network connect isolated-a probe-b
expect_flow reachable
dk network disconnect isolated-a probe-b
expect_flow blocked
[[ "$(k -n "$NS" get pod "$probe" -o jsonpath='{.metadata.uid}')" == "$probe_uid" ]]
echo "PASS candidate restart preserved the workload and enforced network state"

# Change the Lease as the disposable cluster administrator. The old daemon
# must withdraw its listener and must not delete the successor Lease.
holder=acceptance-successor
k -n "$NS" patch lease d2k-network-isolation --type=merge -p "$(jq -n --arg h "$holder" --arg t "$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)" '{spec:{holderIdentity:$h,renewTime:$t,leaseDurationSeconds:120}}')"
deadline=$((SECONDS + 60))
stopped=false
while (( SECONDS < deadline )); do
  if k -n "$NS" logs deployment/d2k --previous 2>/dev/null | grep -Fq 'Network isolation controller stopped; withdrawing API'; then
    if [[ "$(k -n "$NS" get endpointslices -l kubernetes.io/service-name=d2k -o json | jq '[.items[].endpoints[] | select(.conditions.ready == true)] | length')" == 0 ]]; then
      stopped=true
      break
    fi
  fi
  sleep 2
done
[[ "$stopped" == true ]] || { echo "FAIL lost leadership did not withdraw API" >&2; exit 1; }
[[ "$(k -n "$NS" get lease d2k-network-isolation -o jsonpath='{.spec.holderIdentity}')" == "$holder" ]]
if curl -q -fsS --max-time 5 --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" https://127.0.0.1:26784/_ping; then
  echo "FAIL stale leader still answers authenticated requests" >&2
  exit 1
fi
echo "PASS actual candidate lost leadership, stopped serving, and preserved successor Lease"
