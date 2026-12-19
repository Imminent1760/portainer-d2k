#!/usr/bin/env bash
# Actual daemon/ServiceAccount and a real local-path volume, not a fake client.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 || "${CLUSTER:-}" != d2k-tls ]]; then
  echo "Refusing: requires disposable d2k-tls Kind cluster" >&2
  exit 2
fi
umask 077
. "$(dirname "$0")/upgrade-lib.sh"
NS=e2e-native-volume
trap 'status=$?; if (( status != 0 )); then k -n "$NS" get pods,sts,pvc -o wide >&2 || true; k -n "$NS" logs deployment/d2k --tail=100 >&2 || true; fi; cleanup || true; exit "$status"' EXIT
install "$ROOT/deploy/kubernetes.yaml" "$NS" tls-projection false
certs=$(client_cert "$NS")
connect "$NS" 2376 26786 "$certs"
dk volume create native-data
k -n "$NS" apply -f - <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: native-writer
spec:
  restartPolicy: Never
  containers:
    - name: writer
      image: busybox:1.37.0
      command: ["sh", "-ec", "printf '%s' original-data >/data/probe"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: native-data
YAML
k -n "$NS" wait --for=jsonpath='{.status.phase}'=Succeeded pod/native-writer --timeout=180s
claim=$(k -n "$NS" get pvc native-data -o json)
uid=$(jq -er '.metadata.uid' <<<"$claim")
pv=$(jq -er '.spec.volumeName | select(length > 0)' <<<"$claim")
class=$(jq -er '.spec.storageClassName' <<<"$claim")
[[ "$(jq -er '.status.phase' <<<"$claim")" == Bound ]]
[[ "$(k get storageclass "$class" -o jsonpath='{.provisioner}')" == rancher.io/local-path ]]
k -n "$NS" delete pod native-writer --wait=true --timeout=60s
k -n "$NS" apply -f - <<'YAML'
apiVersion: v1
kind: Service
metadata:
  name: native
spec:
  clusterIP: None
  selector:
    app: native
  ports:
    - port: 80
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: native
spec:
  serviceName: native
  replicas: 0
  selector:
    matchLabels:
      app: native
  template:
    metadata:
      labels:
        app: native
    spec:
      containers:
        - name: reader
          image: busybox:1.37.0
          command: ["sh", "-ec", "test \"$(cat /data/probe)\" = original-data; exec sleep 3600"]
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: native-data
YAML
expect_conflict() {
  local code current
  reconnect
  code=$(curl -q -sS --max-time 20 --cacert "$certs/ca.pem" --cert "$certs/cert.pem" --key "$certs/key.pem" \
    -X DELETE -o "$WORKDIR/body" -w '%{http_code}' https://127.0.0.1:26786/volumes/native-data)
  [[ "$code" == 409 ]] || { cat "$WORKDIR/body" >&2; return 1; }
  jq -er '.message' "$WORKDIR/body" | grep -F 'StatefulSet/native'
  current=$(k -n "$NS" get pvc native-data -o json)
  jq -e --arg uid "$uid" --arg pv "$pv" '.metadata.uid == $uid and .spec.volumeName == $pv and .metadata.deletionTimestamp == null' <<<"$current" >/dev/null
}
native_pods=$(k -n "$NS" get pods -l app=native -o name)
[[ -z "$native_pods" ]]
expect_conflict
k -n "$NS" scale sts/native --replicas=1
k -n "$NS" rollout status sts/native --timeout=180s
[[ "$(k -n "$NS" exec native-0 -c reader -- cat /data/probe)" == original-data ]]
k -n "$NS" scale sts/native --replicas=0
k -n "$NS" wait --for=delete pod/native-0 --timeout=90s
expect_conflict
k -n "$NS" delete sts native --cascade=foreground --wait=true --timeout=90s
dk volume rm native-data
k -n "$NS" wait --for=delete pvc/native-data --timeout=90s
echo "PASS stopped native StatefulSet protected the original bound claim and its data; deletion succeeded only after reference removal"
