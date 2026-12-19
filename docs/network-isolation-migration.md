# Offline network metadata migration (forward-port candidate)

The isolation server startup guard remains enabled until acceptance is complete.
The migration subcommand does not start the API server, change replica counts,
delete legacy ConfigMaps or NetworkPolicies, or activate isolation.

1. Back up the namespace's workload objects, Service objects, network ConfigMaps,
   namespace annotations and policies, as well as all persistent data. Record
   original replica counts and the exact old image/configuration.
2. Stop the old d2k daemon (including any remote clients or external controllers)
   and all managed workloads. Wait for non-terminal workload and daemon Pods to
   disappear. Keep GitOps or other writers suspended.
3. Set the intended D2K_NAMESPACE, D2K_KUBECONFIG, D2K_NETWORK_ISOLATION=true,
   D2K_POD_CIDRS, D2K_SERVICE_CIDRS and D2K_NETWORK_EXCLUDED_CIDRS for the target
   cluster. Verify the kubeconfig context yourself.
4. Run `d2k network migrate` for a read-only plan. Review names, target namespace,
   publication mapping and the digest. The digest binds the reviewed snapshot;
   it is not an authorization mechanism.
5. Run `d2k network migrate --apply --confirm <digest>` using the same credentials.
   The command re-plans, rejects a mismatch and uses namespace UID/resourceVersion
   tests plus Kubernetes optimistic concurrency for workload/Service writes.
   It imports legacy records, canonical membership, stable identity labels,
   workload-bound Service selectors and numeric published target ports.
   Named targetPorts, external routing and ambiguous Service ownership require
   explicit operator review rather than an inferred allow rule.
6. Do not restart the old or new daemon or scale workloads up yet. Compare
   the resulting objects against the backup. Review legacy allow policies,
   any foreign policy and CNI-specific host/node/NAT exceptions. A separate
   controlled policy cutover and real connectivity acceptance are required.

The operation is not atomic across Kubernetes resources. If interrupted, keep
all workloads stopped, inspect completed changes, and obtain a new preview.
Never remove original recovery data before successful cutover. To roll back,
while stopped restore the backed-up object fields using current resourceVersions,
restore old policies/configuration and verify selectors and network records
before restoring the old replica counts. Do not blindly apply stale manifests.

This is a candidate migration tool, not a production cutover automation.

A namespace-level `d2k.portainer.io/network-isolation-mode: v2` marker is
persisted before installing isolation policies or applying migration metadata.
Flat-mode startup refuses this marker, remaining isolation workload identities
or legacy isolation ConfigMaps. Do not remove the marker to bypass the guard.
Offline retirement must first restore compatible metadata and explicitly retire
old policies and legacy state using a reviewed backup and current resource versions.

The live qualification workflow builds a **test-only Go test executable** that exercises the normal serving lifecycle with initialization, reconciliation and controller-loss shutdown enabled. It uses the actual ServiceAccount, TLS, Cilium and Docker API in a disposable namespace. This is not the production binary and cannot qualify or activate production isolation on its own. The ordinary executable still refuses isolation until all required gates are established. The daemon ingress policy explicitly excludes managed workload Pods, so it does not overlap the workload-policy boundary.

The Cilium acceptance workflow also exercises stopped-fixture rollback using reviewed backup fields, current object resource versions, UID checks, preservation of the legacy network record and allocated Service addresses, and explicit policy restoration. It does not automatically roll back production clusters or demonstrate compatibility with every historical daemon. The candidate-only serving test runs on IPv4 and dual-stack clusters; the dual-stack lane checks actual IPv4 and IPv6 Pod addresses, membership grant/revoke, restart preservation, and controller loss. IPv6 external publication and NAT still require their own qualification.
