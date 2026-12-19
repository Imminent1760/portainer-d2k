#!/usr/bin/env bash
# Test-only binary exercises the same serve lifecycle; never publish this image.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-cilium ]]; then
  echo "Refusing: requires disposable d2k-cilium Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
NS=e2e-isolation-candidate
diagnostics() {
  local status=$?
  if (( status != 0 )); then
    k -n "$NS" get pods,deploy,lease,endpointslices -o wide >&2 || true
    k -n "$NS" logs deployment/d2k --tail=100 >&2 || true
    k -n "$NS" logs deployment/d2k --previous --tail=100 >&2 || true
    cat "$WORKDIR/leader.log" "$WORKDIR/api-forward.log" >&2 || true
  fi
  cleanup || true
  exit "$status"
}
trap diagnostics EXIT
family=${D2K_E2E_IP_FAMILY:-ipv4}
pod_cidrs=10.244.0.0/16
service_cidrs=10.96.0.0/12
case "$family" in
  ipv4) ;;
  dual)
    pod_cidrs="$pod_cidrs,fd00:10:244::/56"
    service_cidrs="$service_cidrs,fd00:10:96::/112"
    ;;
  *) echo "Unsupported test IP family: $family" >&2; exit 1 ;;
esac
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
              value: "1"' |
  sed -e "s|value: \"10.244.0.0/16\"|value: \"$pod_cidrs\"|" \
      -e "s|value: \"10.96.0.0/12\"|value: \"$service_cidrs\"|" |
  k apply -f -
k -n "$NS" rollout status deployment/d2k --timeout=240s
certs=$(client_cert "$NS")
connect "$NS" 2376 26784 "$certs"
[[ "$(k get namespace "$NS" -o jsonpath='{.metadata.annotations.d2k\.portainer\.io/network-isolation-mode}')" == v2 ]]
dk network create --internal isolated-a
dk network create isolated-b
api_status() {
  local method=$1 path=$2 expected=$3 got
  reconnect
  got=$(curl -q -sS --connect-timeout 3 --max-time 15 \
    --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" \
    -X "$method" -o "$WORKDIR/api-response" -w '%{http_code}' "https://127.0.0.1:26784$path")
  if [[ "$got" != "$expected" ]]; then
    echo "FAIL $method $path: expected $expected, got $got" >&2
    cat "$WORKDIR/api-response" >&2
    return 1
  fi
}
dk network create unused-network
dk network rm unused-network
api_status GET /networks/unused-network 404
dk create --name target-a --restart always --network isolated-a busybox:1.37.0 sh -c 'mkdir -p /www; echo d2k-ok >/www/index.html; exec httpd -f -p 8080 -h /www'
dk create --name probe-b --restart always --network isolated-b busybox:1.37.0 sleep 3600
workers=$(k get nodes -o json | jq -er '[.items[] | select(.metadata.labels["node-role.kubernetes.io/control-plane"] == null) | .metadata.name] | sort | if length >= 2 then .[0:2][] else empty end')
mapfile -t nodes <<<"$workers"
# Controlled fixture placement before the first start; no competing writers.
k -n "$NS" patch deployment target-a --type=merge -p "$(jq -n --arg node "${nodes[0]}" '{spec:{template:{spec:{nodeSelector:{"kubernetes.io/hostname":$node}}}}}')"
k -n "$NS" patch deployment probe-b --type=merge -p "$(jq -n --arg node "${nodes[1]}" '{spec:{template:{spec:{nodeSelector:{"kubernetes.io/hostname":$node}}}}}')"
dk start target-a probe-b
api_status DELETE /networks/isolated-a 403
api_status GET /networks/isolated-a 200
k -n "$NS" rollout status deployment/target-a --timeout=180s
k -n "$NS" rollout status deployment/probe-b --timeout=180s
target=$(k -n "$NS" get pods -l app=target-a -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and .status.phase == "Running") | .metadata.name] | if length == 1 then .[0] else empty end')
probe=$(k -n "$NS" get pods -l app=probe-b -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and .status.phase == "Running") | .metadata.name] | if length == 1 then .[0] else empty end')
probe_uid=$(k -n "$NS" get pod "$probe" -o jsonpath='{.metadata.uid}')
target_uid=$(k -n "$NS" get pod "$target" -o jsonpath='{.metadata.uid}')
pod_ips() {
  k -n "$NS" get pod "$1" -o json | jq -ce '[.status.podIPs[].ip]'
}
verify_families() {
  jq -e --arg family "$family" '
    if $family == "dual" then
      length == 2 and any(.[]; contains(":")) and any(.[]; contains(":") | not)
    else
      length == 1 and all(.[]; contains(":") | not)
    end
  ' <<<"$1" >/dev/null
}
target_ips_json=$(pod_ips "$target")
probe_ips_json=$(pod_ips "$probe")
verify_families "$target_ips_json"
verify_families "$probe_ips_json"
mapfile -t target_ips < <(jq -r '.[]' <<<"$target_ips_json")
[[ "$(k -n "$NS" get pod "$probe" -o jsonpath='{.spec.nodeName}')" == "${nodes[1]}" ]]
[[ "$(k -n "$NS" get pod -l app=target-a -o json | jq -er '.items[0].spec.nodeName')" == "${nodes[0]}" ]]
expect_address() {
  local wanted=$1 address=$2 count=0 deadline=$((SECONDS + 90)) result=unknown url
  if [[ "$address" == *:* ]]; then
    url="http://[$address]:8080/"
  else
    url="http://$address:8080/"
  fi
  while (( SECONDS < deadline )); do
    # An exec failure is a test failure, not evidence of network denial.
    result=$(k -n "$NS" exec "$probe" -- sh -c 'if wget -q -T 2 -O - "$1" | grep -q d2k-ok; then echo reachable; else echo blocked; fi' probe "$url")
    if [[ "$result" == "$wanted" ]]; then
      count=$((count+1))
      if (( count == 3 )); then
        echo "PASS $probe -> $address expected=$wanted"
        return 0
      fi
    else
      count=0
    fi
    sleep 1
  done
  echo "FAIL $probe -> $address expected $wanted, got $result" >&2
  return 1
}
expect_flow() {
  local address
  for address in "${target_ips[@]}"; do
    expect_address "$1" "$address"
  done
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
[[ "$(k -n "$NS" get pod "$target" -o jsonpath='{.metadata.uid}')" == "$target_uid" ]]
[[ "$(pod_ips "$probe")" == "$probe_ips_json" ]]
[[ "$(pod_ips "$target")" == "$target_ips_json" ]]
echo "PASS candidate restart preserved the workloads and enforced $family network state"

# Capture the current process log before inducing failure. CrashLoopBackOff
# can replace --previous repeatedly before the test observes the first exit.
capture_leader() {
  leader=$(k -n "$NS" get pods -l d2k.portainer.io/component=daemon -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null and any(.status.containerStatuses[]?; .name == "d2k" and .ready == true)) | .metadata.name] | if length == 1 then .[0] else empty end')
  leader_id=$(k -n "$NS" get pod "$leader" -o jsonpath='{.status.containerStatuses[?(@.name=="d2k")].containerID}')
  [[ -n "$leader_id" ]]
  : >"$WORKDIR/leader.log"
  kubectl --context "$CONTEXT" -n "$NS" logs "$leader" -c d2k --follow >"$WORKDIR/leader.log" 2>&1 &
  log_pid=$!
  forwards+=("$log_pid")
  local deadline=$((SECONDS + 15))
  while (( SECONDS < deadline )); do
    if grep -Fq 'Serving the Docker API over mutual TLS' "$WORKDIR/leader.log"; then
      [[ "$(k -n "$NS" get pod "$leader" -o jsonpath='{.status.containerStatuses[?(@.name=="d2k")].containerID}')" == "$leader_id" ]]
      return 0
    fi
    kill -0 "$log_pid" 2>/dev/null || return 1
    sleep 1
  done
  echo "FAIL could not capture the active leader log" >&2
  return 1
}
expect_withdrawal() {
  local deadline=$((SECONDS + 60)) stopped=false
  while (( SECONDS < deadline )); do
    if grep -Fq 'Network isolation controller stopped; withdrawing API' "$WORKDIR/leader.log" &&
       grep -Eq '(^|[[:space:]"=:])Stopped([[:space:]"}]|$)' "$WORKDIR/leader.log"; then
      if [[ "$(k -n "$NS" get pod "$leader" -o json | jq -r --arg id "$leader_id" '[.status.containerStatuses[]? | select(.containerID == $id and .state.running != null)] | length')" == 0 ]] &&
         [[ "$(k -n "$NS" get endpointslices -l kubernetes.io/service-name=d2k -o json | jq '[.items[].endpoints[] | select(.conditions.ready == true)] | length')" == 0 ]]; then
        stopped=true
        break
      fi
    fi
    sleep 1
  done
  [[ "$stopped" == true ]] || { echo "FAIL controller loss did not withdraw the original API process" >&2; return 1; }
  if curl -q -fsS --max-time 5 --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" https://127.0.0.1:26784/_ping; then
    echo "FAIL stale leader still answers authenticated requests" >&2
    return 1
  fi
  kill "$log_pid" 2>/dev/null || true
  wait "$log_pid" 2>/dev/null || true
  cat "$WORKDIR/leader.log"
}
capture_leader
# Change the Lease as the disposable cluster administrator. The old daemon
# must withdraw its listener and must not delete or modify the successor Lease.
holder=acceptance-successor
successor=$(k -n "$NS" patch lease d2k-network-isolation --type=merge -p "$(jq -n --arg h "$holder" --arg t "$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)" '{spec:{holderIdentity:$h,renewTime:$t,leaseDurationSeconds:120}}')" -o json)
expect_withdrawal
[[ "$(k -n "$NS" get lease d2k-network-isolation -o json | jq -c '[.metadata.uid,.metadata.resourceVersion,.spec]')" == "$(jq -c '[.metadata.uid,.metadata.resourceVersion,.spec]' <<<"$successor")" ]]
echo "PASS actual candidate lost leadership, stopped serving, and preserved successor Lease"

# The next fault is an additive native allow policy, not a controller-owned
# grant. Recovery is deliberately confined to this disposable namespace.
k -n "$NS" delete lease d2k-network-isolation
k -n "$NS" rollout restart deployment/d2k
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26784 "$certs"
expect_flow blocked
capture_leader
foreign=$(k -n "$NS" create -f - -o json <<'YAML'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: acceptance-foreign-allow
spec:
  podSelector:
    matchLabels:
      d2k.portainer.io/managed-by: d2k
  policyTypes: [Ingress]
  ingress:
    - {}
YAML
)
expect_withdrawal
grep -Fq 'may permit traffic outside d2k isolation' "$WORKDIR/leader.log"
[[ "$(k -n "$NS" get networkpolicy acceptance-foreign-allow -o json | jq -c '[.metadata.uid,.metadata.resourceVersion,.spec]')" == "$(jq -c '[.metadata.uid,.metadata.resourceVersion,.spec]' <<<"$foreign")" ]]
k -n "$NS" delete networkpolicy acceptance-foreign-allow
k -n "$NS" rollout restart deployment/d2k
k -n "$NS" rollout status deployment/d2k --timeout=240s
connect "$NS" 2376 26784 "$certs"
expect_flow blocked
dk network connect isolated-a probe-b
expect_flow reachable
dk network disconnect isolated-a probe-b
expect_flow blocked
[[ "$(k -n "$NS" get pod "$probe" -o jsonpath='{.metadata.uid}')" == "$probe_uid" ]]
[[ "$(k -n "$NS" get pod "$target" -o jsonpath='{.metadata.uid}')" == "$target_uid" ]]
echo "PASS foreign additive policy caused API withdrawal, was not adopted or modified, and recovery restored the network boundary"
