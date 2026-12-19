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
