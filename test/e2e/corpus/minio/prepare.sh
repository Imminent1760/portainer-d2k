#!/usr/bin/env bash
# Prepare the historical image only inside a disposable amd64 Kind cluster.
set -euo pipefail
unset DOCKER_HOST DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH
cd "$(dirname "$0")"
nodes=$(kind get nodes --name "${CLUSTER:-d2k}")
test -n "$nodes"
image=d2k-fixture/minio:2024-10-13
docker build --platform linux/amd64 --provenance=false -t "$image" .
docker run --rm --network none "$image" --version | grep -F RELEASE.2024-10-13T13-34-11Z
docker run --rm --network none --entrypoint mc "$image" --version | grep -F RELEASE.2024-10-08T09-37-26Z
archive=$(mktemp)
trap 'rm -f "$archive"' EXIT
docker image save --platform linux/amd64 "$image" -o "$archive"
while IFS= read -r node; do
  docker exec --privileged -i "$node" ctr --namespace=k8s.io images import --platform linux/amd64 --digests --snapshotter=overlayfs - < "$archive"
done <<< "$nodes"
