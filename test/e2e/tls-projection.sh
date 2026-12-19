#!/usr/bin/env bash
# Disposable Kind only: actual image, optional Secret volume, first start,
# certificate rotation without restarting the serving process.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-tls ]]; then
  echo "Refusing: requires disposable d2k-tls Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
ns=e2e-tls-projection
image working-tree tls-projection
k apply -f "$ROOT/deploy/admission-policy.yaml" >/dev/null
# Exercise the actual daemon with its shipped ServiceAccount before the
# binding exists. Dry-run preflight must refuse to open a listener.
k delete validatingadmissionpolicybinding d2k-namespace-network-annotations >/dev/null
namespaces+=("$ns")
render "$ROOT/deploy/kubernetes.yaml" "$ns" tls-projection false | k apply -f - >/dev/null
rejected=0
for _ in $(seq 60); do
  if k -n "$ns" logs deployment/d2k 2>/dev/null | grep -q "Namespace admission preflight failed"; then
    rejected=1
    break
  fi
  sleep 2
done
if [[ "$rejected" != 1 ]]; then
  echo "FAIL missing policy binding did not produce startup rejection" >&2
  k -n "$ns" logs deployment/d2k >&2 || true
  exit 1
fi
if [[ "$(k -n "$ns" get deployment d2k -o jsonpath='{.status.readyReplicas}')" =~ ^[1-9] ]]; then
  echo "FAIL daemon became ready without policy binding" >&2
  exit 1
fi
echo "PASS actual daemon refuses to serve without namespace admission binding"
k apply -f "$ROOT/deploy/admission-policy.yaml" >/dev/null
k -n "$ns" rollout restart deployment/d2k >/dev/null
k -n "$ns" rollout status deployment/d2k --timeout=240s
# Rollout status can succeed while the rejected old Pod is still visible
# as terminating. Select exactly one current, ready, non-terminating Pod.
pod=
for _ in $(seq 30); do
  if pod=$(k -n "$ns" get pods -l app=d2k -o json | jq -er '
    [.items[] | select(.metadata.deletionTimestamp == null and
      any(.status.conditions[]?; .type == "Ready" and .status == "True")) |
      .metadata.name] | if length == 1 then .[0] else empty end'); then
    break
  fi
  sleep 2
done
if [[ -z "$pod" ]]; then
  echo "FAIL unable to identify one ready daemon after installing policy binding" >&2
  exit 1
fi
k get namespace "$ns" -o json | jq -e '
  (.metadata.labels["d2k.portainer.io/admission-preflight"] == null) and
  (.metadata.annotations["d2k.portainer.io/admission-preflight"] == null) and
  ([.metadata.annotations // {} | keys[] | select(startswith("d2k.portainer.io/network-"))] | length == 0)' >/dev/null
old=$(client_cert "$ns")
identity() {
  k -n "$ns" get pod "$pod" -o jsonpath='{.metadata.uid}:{.status.containerStatuses[0].containerID}:{.status.containerStatuses[0].restartCount}'
}
original=$(identity)
diagnostics() {
  local status=$?
  if (( status != 0 )); then
    k -n "$ns" get pods -o wide >&2 || true
    k -n "$ns" logs "$pod" --tail=100 >&2 || true
    k -n "$ns" get events --sort-by=.lastTimestamp >&2 || true
    cat "$WORKDIR/forward.log" >&2 || true
  fi
  cleanup || true
  exit "$status"
}
trap diagnostics EXIT
# A rejected handshake may reset the tunnel, even while the serving Pod
# remains healthy. Reconnect only to the original Pod; never substitute one.
forward_pid=
ensure_forward() {
  if [[ -n "$forward_pid" ]] && kill -0 "$forward_pid" 2>/dev/null; then
    return
  fi
  [[ "$(identity)" == "$original" ]] || return 1
  k -n "$ns" port-forward "pod/$pod" 26783:2376 >>"$WORKDIR/forward.log" 2>&1 &
  forward_pid=$!
  forwards+=("$forward_pid")
}
ping() {
  curl -q --silent --show-error --fail --max-time 3 --cacert "$1/ca.pem" --cert "$2/cert.pem" --key "$2/key.pem" https://localhost:26783/_ping
}
eventually_ping() {
  local deadline=$((SECONDS + 180))
  while true; do
    ensure_forward || return 1
    if [[ "$(ping "$1" "$2" 2>/dev/null)" == OK ]]; then
      return 0
    fi
    if (( SECONDS >= deadline )); then
      echo "TLS positive control did not converge" >&2
      return 1
    fi
    sleep 2
  done
}
eventually_ping "$old" "$old"
echo "PASS generated TLS projected and real daemon accepts client"
(cd "$ROOT" && go run ./cmd pki init --san localhost,127.0.0.1 --out "$WORKDIR/rotated" >/dev/null)
k -n "$ns" create secret generic d2k-tls --from-file="$WORKDIR/rotated/server" --dry-run=client -o yaml | k apply -f - >/dev/null
next="$WORKDIR/rotated/client"
eventually_ping "$next" "$next"
# Count actual server-side CA rejections in this disposable, isolated test.
# Curl/port-forward transport failures alone are not evidence of rejection.
rejections() {
  local logs
  logs=$(k -n "$ns" logs "$pod") || return 1
  printf '%s\n' "$logs" | awk '/TLS handshake error.*failed to verify certificate: x509: certificate signed by unknown authority/ { n++ } END { print n+0 }'
}
# Confirm rejection of the old credential with the new server CA, bracketed
# by successful fresh TLS handshakes to the same Pod and process.
rejected=0
for attempt in 1 2 3; do
  eventually_ping "$next" "$next"
  before=$(rejections)
  if ping "$next" "$old" >"$WORKDIR/old-client.out" 2>"$WORKDIR/old-client.err"; then
    echo "FAIL old client trust survived projected rotation" >&2
    exit 1
  else
    status=$?
    case "$status" in
      35|56) ;; # TLS handshake or receive alert; require positive controls below.
      *) echo "FAIL unexpected old-client curl status: $status" >&2; cat "$WORKDIR/old-client.err" >&2; exit 1 ;;
    esac
  fi
  eventually_ping "$next" "$next"
  after=$(rejections)
  if [[ "$original" != "$(identity)" ]]; then
    echo "FAIL daemon identity or restart count changed during rotation" >&2
    exit 1
  fi
  if (( after > before )); then
    echo "PASS rotated projection accepted; server logged old client CA rejection; unchanged daemon process"
    rejected=1
    break
  fi
  echo "No server CA rejection evidence on attempt $attempt" >&2
done
if [[ "$rejected" != 1 ]]; then
  echo "FAIL unable to bracket old-client rejection with positive controls" >&2
  exit 1
fi

# Require actual projection, readiness withdrawal and server-side handshake
# evidence on the original Pod. An unrelated tunnel failure cannot pass.
invalid_projection() {
  local patch=$1 expected=$2 deadline before after
  before=$(k -n "$ns" logs "$pod" | awk -v needle="$expected" 'index($0,"TLS handshake error") && index($0,needle) {n++} END {print n+0}')
  k -n "$ns" patch secret d2k-tls --type=merge -p "$patch" >/dev/null
  deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    [[ "$(identity)" == "$original" ]] || return 1
    ensure_forward || return 1
    if ping "$next" "$next" >"$WORKDIR/invalid.out" 2>"$WORKDIR/invalid.err"; then
      sleep 2
      continue
    fi
    after=$(k -n "$ns" logs "$pod" | awk -v needle="$expected" 'index($0,"TLS handshake error") && index($0,needle) {n++} END {print n+0}')
    if (( after > before )) && [[ "$(k -n "$ns" get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" == False ]]; then
      break
    fi
    sleep 2
  done
  if (( SECONDS >= deadline )); then
    echo "FAIL invalid projection did not withdraw readiness and reject a new handshake: $expected" >&2
    return 1
  fi
  k -n "$ns" create secret generic d2k-tls --from-file="$WORKDIR/rotated/server" --dry-run=client -o yaml | k apply -f - >/dev/null
  eventually_ping "$next" "$next"
  k -n "$ns" wait pod/"$pod" --for=condition=Ready --timeout=90s >/dev/null
  [[ "$(identity)" == "$original" ]] || return 1
  echo "PASS invalid projection rejected with $expected; recovered readiness and authentication on original process"
}
invalid_projection '{"data":{"ca.crt":"aW52YWxpZC1jYQ=="}}' 'load client CA: no certificates'
invalid_projection '{"data":{"tls.key":null}}' 'read TLS material:'

# Exercise the exact daemon and original process, not a fake listener.
eventually_ping "$next" "$next"
python3 -u "$ROOT/test/e2e/api-budgets.py" 26783 "$next"
eventually_ping "$next" "$next"
[[ "$(identity)" == "$original" ]]
