#!/usr/bin/env bash
# Disposable CI only: install the actual shipped RBAC and admission artifacts
# without starting an image or modifying any existing user cluster.
set -euo pipefail
if [[ "${D2K_DISPOSABLE_KIND:-}" != 1 ]]; then
  echo "Refusing: set D2K_DISPOSABLE_KIND=1 only for a newly created Kind cluster" >&2
  exit 2
fi
context="$(kubectl config current-context)"
if [[ "$context" != kind-d2k-cilium ]]; then
  echo "Refusing unexpected Kubernetes context: $context" >&2
  exit 2
fi
# The manifest has separate YAML documents; retain only identity/RBAC objects.
awk 'BEGIN {RS="\n---\n"; ORS="\n---\n"} /(^|\n)kind: (Namespace|ServiceAccount|Role|RoleBinding|ClusterRole|ClusterRoleBinding)(\n|$)/ {print}' deploy/kubernetes.yaml | kubectl apply -f -
kubectl apply -f deploy/admission-policy.yaml
sa=system:serviceaccount:d2k:d2k
yes_can() {
  if [[ "$(kubectl auth can-i "$@" --as="$sa")" != yes ]]; then
    echo "Expected allow: $*" >&2
    exit 1
  fi
}
no_can() {
  if [[ "$(kubectl auth can-i "$@" --as="$sa")" != no ]]; then
    echo "Expected deny: $*" >&2
    exit 1
  fi
}
yes_can get replicasets.apps -n d2k
yes_can list replicasets.apps -n d2k
yes_can list statefulsets.apps -n d2k
yes_can list daemonsets.apps -n d2k
yes_can list jobs.batch -n d2k
yes_can list cronjobs.batch -n d2k
yes_can list replicationcontrollers -n d2k
no_can create statefulsets.apps -n d2k
no_can list jobs.batch -n kube-system
no_can update replicasets.apps -n d2k
no_can get replicasets.apps -n kube-system
kubectl apply -f deploy/network-isolation-rbac.yaml
if [[ -f deploy/swarm-health-rbac.yaml ]]; then
  kubectl apply -f deploy/swarm-health-rbac.yaml
fi
yes_can create networkpolicies.networking.k8s.io -n d2k
yes_can update leases.coordination.k8s.io/d2k-network-isolation -n d2k
no_can update leases.coordination.k8s.io/unrelated -n d2k
no_can patch namespaces/kube-system
no_can create rolebindings.rbac.authorization.k8s.io -n d2k
no_can create networkpolicies.networking.k8s.io -n kube-system
no_can patch nodes
if [[ -f deploy/swarm-health-rbac.yaml ]]; then
  yes_can update pods --subresource=status -n d2k
  yes_can patch pods -n d2k
  yes_can update leases.coordination.k8s.io/d2k-health-manager -n d2k
else
  no_can update pods --subresource=status -n d2k
fi
