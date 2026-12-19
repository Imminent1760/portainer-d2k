#!/usr/bin/env bash
# Disposable Cilium Kind only. Test the shipped manifest via its actual Service.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-cilium ]]; then
  echo "Refusing: requires disposable d2k-cilium Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
trap 'status=$?; cleanup || true; exit "$status"' EXIT
ns=e2e-api-ingress
clientns=e2e-api-clients
image working-tree api-ingress
k apply -f "$ROOT/deploy/admission-policy.yaml" >/dev/null
install "$ROOT/deploy/kubernetes.yaml" "$ns" api-ingress false
[[ "$(k -n "$ns" get svc d2k -o jsonpath='{.spec.type}')" == ClusterIP ]]
certs=$(client_cert "$ns")
namespaces+=("$clientns")
k create namespace "$clientns"
k label namespace "$clientns" d2k.portainer.io/api-client=true
k -n "$clientns" create secret generic client --from-file="$certs"
# Exercise both same-node and cross-node sources in the three-node fixture.
daemon_node=$(k -n "$ns" get pod -l app=d2k -o json | jq -er '[.items[] | select(.metadata.deletionTimestamp == null) | .spec.nodeName] | if length == 1 then .[0] else empty end')
other_node=$(k get nodes -o json | jq -er --arg node "$daemon_node" '[.items[] | select(.metadata.name != $node and .metadata.labels["node-role.kubernetes.io/control-plane"] == null and any(.status.conditions[]?; .type == "Ready" and .status == "True")) | .metadata.name][0]')
for pod in approved unapproved; do
  node=$daemon_node
  if [[ "$pod" == unapproved ]]; then node=$other_node; fi
  k -n "$clientns" run "$pod" --image=curlimages/curl:8.12.1 --restart=Never --dry-run=client -o json --command -- sleep 1800 |
    jq --arg node "$node" '.spec.nodeSelector = {"kubernetes.io/hostname":$node} |
        .spec.volumes = [{"name":"tls","secret":{"secretName":"client"}}] |
        .spec.containers[0].volumeMounts = [{"name":"tls","mountPath":"/tls","readOnly":true}]' |
    k -n "$clientns" apply -f -
done
k -n "$clientns" label pod approved d2k.portainer.io/api-client=true
k -n "$clientns" wait pod/approved pod/unapproved --for=condition=Ready --timeout=180s
[[ "$(k -n "$clientns" get pod approved -o jsonpath='{.spec.nodeName}')" == "$daemon_node" ]]
[[ "$(k -n "$clientns" get pod unapproved -o jsonpath='{.spec.nodeName}')" == "$other_node" ]]

ping() {
  local pod=$1
  shift
  k -n "$clientns" exec "$pod" -- curl -q -fsS --connect-timeout 3 --max-time 5 \
    --cacert /tls/ca.pem "$@" "https://d2k.$ns.svc:2376/_ping"
}
authenticated() {
  ping "$1" --cert /tls/cert.pem --key /tls/key.pem
}
allow() {
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if [[ "$(authenticated "$1" 2>/dev/null)" == OK ]]; then return 0; fi
    sleep 2
  done
  echo "FAIL authorized client did not reach the actual daemon" >&2
  authenticated "$1"
  return 1
}
deny() {
  local deadline=$((SECONDS + 90)) failures=0 output status
  while (( SECONDS < deadline )); do
    if output=$(authenticated "$1" 2>&1); then
      failures=0
    else
      status=$?
      # Only network connection failure counts; DNS, TLS, HTTP, or kubectl
      # errors are not proof of policy enforcement.
      if [[ "$status" == 28 || "$status" == 7 ]] && grep -Eq 'curl: \((7|28)\)' <<<"$output"; then
        failures=$((failures + 1))
        if (( failures == 3 )); then return 0; fi
      else
        echo "$output" >&2
        return 1
      fi
    fi
    sleep 2
  done
  echo "FAIL unauthorized client was not consistently blocked" >&2
  return 1
}

allow approved
# Prove both clients and their credentials actually work before denying one.
k -n "$clientns" label pod unapproved d2k.portainer.io/api-client=true
allow unapproved
k -n "$clientns" label pod unapproved d2k.portainer.io/api-client-
deny unapproved
allow approved
echo "PASS approved namespace alone cannot access the API"

k label namespace "$clientns" d2k.portainer.io/api-client-
deny approved
k label namespace "$clientns" d2k.portainer.io/api-client=true
allow approved
echo "PASS approved Pod alone cannot access the API"

if output=$(ping approved 2>&1); then
  echo "FAIL API accepted an approved source without a client certificate" >&2
  exit 1
else
  status=$?
  # Require the peer TLS alert, not an arbitrary connection failure. The
  # approved client must still succeed immediately after this rejection.
  if [[ "$status" != 56 && "$status" != 35 ]] || ! grep -Fq "alert certificate required" <<<"$output"; then
    echo "$output" >&2
    exit 1
  fi
fi
allow approved
echo "PASS network approval does not bypass mTLS (peer certificate-required alert)"


# The shipped ServiceAccount is namespace-scoped, but has native write
# permissions within its namespace. Exercise the real API ownership checks,
# not just an RBAC impersonation query.
k -n "$ns" create deployment native-guard --image=busybox:1.37.0 --replicas=0
k -n "$ns" create configmap native-guard --from-literal=fixture=unchanged
k -n "$ns" create secret generic native-guard --from-literal=fixture=unchanged
cat <<YAML | k -n "$ns" apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: native-guard
spec:
  storageClassName: ""
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Mi
YAML

snapshot_native() {
  local resource
  for resource in deployment pvc configmap secret; do
    k -n "$ns" get "$resource/native-guard" -o json |
      jq -S 'del(.metadata.resourceVersion, .metadata.managedFields, .status)'
  done
}
snapshot_native >"$WORKDIR/native-before.json"
api_status() {
  local method=$1 path=$2 expected=$3 got
  shift 3
  got=$(k -n "$clientns" exec approved -- curl -q -sS --connect-timeout 3 --max-time 15 \
    --cacert /tls/ca.pem --cert /tls/cert.pem --key /tls/key.pem \
    -X "$method" -o /dev/null -w '%{http_code}' "$@" "https://d2k.$ns.svc:2376$path") || return 1
  if [[ "$got" != "$expected" ]]; then
    echo "FAIL $method $path: expected $expected, got $got" >&2
    return 1
  fi
}
native_guard() {
  api_status GET /containers/json 200
  api_status GET /volumes 200
  api_status GET /containers/native-guard/json 404
  api_status POST /containers/native-guard/start 404
  api_status DELETE '/containers/native-guard?force=true' 404
  api_status GET /volumes/native-guard 404
  api_status DELETE /volumes/native-guard 404
  # Docker force-remove is idempotent for a volume invisible to this daemon.
  api_status DELETE '/volumes/native-guard?force=true' 204
  snapshot_native >"$WORKDIR/native-after.json"
  cmp "$WORKDIR/native-before.json" "$WORKDIR/native-after.json"
}
native_guard
echo "PASS real flat daemon leaves native Deployment and PVC untouched"

# A valid isolation configuration must still be refused by the qualification
# guard. Do not bypass it in a live acceptance script or enable workload mode.
expect_startup_refusal() {
  local expected=$1 deadline=$((SECONDS + 120)) found=false pod
  while (( SECONDS < deadline )); do
    pod=$(k -n "$ns" get pods -l app=d2k -o json | jq -r '[.items[] | select(.metadata.deletionTimestamp == null)] | if length == 1 then .[0].metadata.name else "" end')
    if [[ -n "$pod" ]] && k -n "$ns" logs "$pod" 2>/dev/null | grep -Fq "$expected"; then
      found=true
      break
    fi
    sleep 2
  done
  [[ "$found" == true ]] || { echo "FAIL missing refusal: $expected" >&2; return 1; }
  [[ "$(k -n "$ns" get deployment d2k -o jsonpath='{.status.readyReplicas}')" =~ ^([0]|)$ ]]
  if authenticated approved; then
    echo "FAIL rejected mode served the Docker API" >&2
    return 1
  fi
}
k -n "$ns" set env deployment/d2k D2K_NETWORK_ISOLATION=true D2K_POD_CIDRS=10.244.0.0/16 D2K_SERVICE_CIDRS=10.96.0.0/12
expect_startup_refusal 'network isolation forward-port is not yet qualified'
echo "PASS shipped binary retains isolation activation guard"
k -n "$ns" set env deployment/d2k D2K_NETWORK_ISOLATION- D2K_POD_CIDRS- D2K_SERVICE_CIDRS-
k -n "$ns" rollout status deployment/d2k --timeout=240s
allow approved

# Test the marker interlock with an otherwise empty disposable workload
# namespace. Restore this synthetic marker only; never retire real policies.
k annotate namespace "$ns" d2k.portainer.io/network-isolation-mode=v2
k -n "$ns" rollout restart deployment/d2k
expect_startup_refusal 'namespace is marked for network isolation'
k annotate namespace "$ns" d2k.portainer.io/network-isolation-mode-
k -n "$ns" set env deployment/d2k D2K_SWARM_MODE=true
k -n "$ns" rollout status deployment/d2k --timeout=240s
allow approved
native_guard
api_status GET /secrets 200
api_status GET /configs 200
for object in secrets configs; do
  api_status GET "/$object/native-guard" 404
  api_status DELETE "/$object/native-guard" 404
  api_status POST "/$object/create" 201 -H 'Content-Type: application/json' --data '{"Name":"approved-fixture","Data":"dGVzdA=="}'
  api_status GET "/$object/approved-fixture" 200
  api_status DELETE "/$object/approved-fixture" 204
done
api_status POST /nodes/native-guard/update 403 -H 'Content-Type: application/json' --data '{}'
snapshot_native >"$WORKDIR/native-after.json"
cmp "$WORKDIR/native-before.json" "$WORKDIR/native-after.json"
allow approved
echo "PASS real Swarm daemon refuses native resource mutations and accepts owned resources"
