# Offline legacy Service ownership binding

Current d2k binds workload Services to Deployment UIDs. Earlier versions used
labels and names alone, which cannot prove which incarnation owns a Service.
The daemon does not silently adopt an ownerless Service, and an ordinary
upgrade must not weaken that rule.

For a **flat-network** install with label-only Services:

1. Back up the namespace objects and persistent data. Stop the old daemon,
   wait for its Pods to exit, disconnect remote Docker clients, and suspend
   GitOps and every other writer. Verify the kubeconfig and namespace. The
   command can check the supplied daemon's labels, not all possible external
   writers. This is an offline maintenance operation.
2. Use creation records, backups and actual workload/Service identity to
   establish which Deployment owns each legacy Service. Do not infer consent
   from a matching name or label. Leave uncertain or foreign objects alone.
3. Set `D2K_NAMESPACE` and `D2K_KUBECONFIG` explicitly and use the candidate
   binary with `D2K_NETWORK_ISOLATION=false`. For each reviewed object:
   ```sh
   d2k service bind --service web --deployment web
   d2k service bind --service web --deployment web --apply --confirm <reviewed-digest>
   ```
   Review the exact namespace, Service and Deployment UIDs, resource versions,
   original/new selectors, ports and type. A changed snapshot is refused;
   review a fresh plan. A Service with another owner, stale identity, foreign
   Pod selector candidate, external routing or unsupported legacy shape is
   refused. The command adds the reviewed owner reference and the managed-Pod
   selector, preserving Service identity, ports and allocated addresses.
4. Verify every intended binding before installing the new daemon and
   reconnecting clients. Restore the previous selectors and owner metadata
   from the reviewed backup with current resource versions if rolling back.
   Never reapply stale full objects.

This is not an atomic cross-object transaction or an ownership-discovery
mechanism. The operator must maintain the offline exclusion boundary.
The isolation metadata migration has separate preflight and cutover rules;
do not use this command to retire or activate isolation.
