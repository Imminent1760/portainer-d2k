# d2k — Docker-to-Kubernetes Translator

d2k lets Docker tooling manage a single Kubernetes namespace. It exposes the Docker Engine API over mutual TLS on port 2376 and translates every Docker call into Kubernetes operations scoped to one namespace. Portainer, the Docker CLI, or any Docker SDK client connects to d2k and gets a Kubernetes-backed execution environment without needing to know about Kubernetes.

Enable `D2K_SWARM_MODE=true` and the same endpoint emulates a Docker Swarm cluster instead, translating Swarm API calls (services, stacks, tasks, secrets, configs) into Kubernetes Deployments and resources.

d2k 1.3.2 serves Docker Engine API **1.44 to 1.52**, as Docker Engine 29 does: its routes are generated from Docker's 1.52 specification, and clients negotiate the version as they do with a Docker daemon. Upgrading from 1.2.x changes the defaults (mutual TLS, Docker host mode): see [Upgrading from d2k 1.2.x](#upgrading-from-d2k-12x).

Before upgrading a flat-network installation with legacy label-only Services, follow [offline Service ownership binding](docs/legacy-service-binding.md). Existing ownerless Services are deliberately not adopted based solely on names or labels.

### Requirements

- Kubernetes 1.30 or later, for the ValidatingAdmissionPolicy in `deploy/admission-policy.yaml` (see Networking).
- A default StorageClass, for `docker volume create`.
- Optional: metrics-server, for `docker stats`.

---

## Modes

d2k runs in one of two modes, controlled by the `D2K_SWARM_MODE` environment variable.

**Docker host mode** (default) emulates a single Docker Engine. `docker run`, `docker ps`, `docker exec`, and all container-level operations are translated to Kubernetes Deployments and Pods. Portainer connects as a Docker standalone environment.

**Swarm mode** (`D2K_SWARM_MODE=true`) emulates a Docker Swarm cluster. `docker service`, `docker stack`, `docker secret`, and `docker config` operations are translated to Kubernetes resources. Portainer connects as a Swarm environment and renders the full cluster view including nodes, services, stacks, and secrets.

---

## Docker host mode

| Docker concept | Kubernetes translation |
|---|---|
| `docker run` | Deployment, the container's record. `--restart always` and `unless-stopped`: its replica runs the container. `--restart no` (the default) and `on-failure`: a pod created from it runs the container |
| `docker stop` | Scale the Deployment to 0, or delete the pod; record its exit code and return once the pod is gone |
| `docker start` | Scale the Deployment to 1, or run a new pod; fails with Kubernetes' reason when it refuses to create the pod (a full pod quota), and leaves the container stopped, as Docker's start fails when the container cannot run. A pod waiting to be scheduled is not a failure |
| `docker restart` | Stop, then start; as in Docker, returns once the container runs again (or fails to), waiting at most 30 s; a client that goes away (Ctrl-C) does not stop it halfway; if d2k itself stops halfway (upgrade, rollout, node drain), an `always` or `unless-stopped` container is started again when d2k starts, and a run-once container stays stopped, as Docker leaves them after a daemon restart |
| `docker run --rm` | As in Docker, the container is removed when its run ends, once an attached `docker run` has its output, or when its start fails; it cannot have a restart policy |
| `docker rm` | Delete the Deployment (and its pod) + Service. As in Docker, a running container needs `-f`, which stops it and returns once the pod is gone. A container with restart policy `no` or `on-failure` is killed at once (1 s grace); one with `always` or `unless-stopped` that ignores SIGTERM runs out its stop timeout first |
| `-p <host>:<container>` | LoadBalancer Service |
| `-P` (publish all) | NodePort Service |
| No port flags | No Service created |
| `docker volume create` | PersistentVolumeClaim |
| `docker network create` | Synthetic (namespace network is flat) |
| `docker pull` | Acknowledged — Kubernetes pulls at schedule time |
| `docker logs` | Kubernetes pod log stream |
| `docker exec` | Kubernetes pod exec via SPDY. As in Docker, refused (409) while the container is not running or is restarting |
| `docker stats` | Kubernetes metrics API (falls back to zeroes if unavailable) |
| `docker events` | Kubernetes resource watch + event history |
| `--gpus all` / `--gpus N` | Pod resource limits via device plugin (opt-in) |
| `-u`, `-w`, `-t`, `-i`, `-m`, `--cpus`, `--cpu-shares`, `--memory-reservation`, `--add-host`, `--read-only`, `--privileged`, `--stop-timeout` | Container and pod settings (`-u` must be numeric). A user other than root also sets `runAsNonRoot`, which Pod Security's `restricted` level requires |
| `--cap-add`, `--cap-drop` | Container capabilities. Adding `NET_RAW` changes nothing in Docker, which grants it by default, so it is left out of the pod, unless it was dropped first (`--cap-drop ALL --cap-add NET_RAW`): Pod Security's `baseline` level refuses a pod that adds it. The container then has `NET_RAW` only if the runtime grants it by default: containerd does, CRI-O doesn't. Docker's other default capabilities are added as asked |
| Seccomp | As Docker applies its default seccomp profile, every pod uses the runtime's default profile (`RuntimeDefault`), which Pod Security's `restricted` level requires. `--security-opt seccomp=unconfined` turns it off |
| `--health-*`, compose `healthcheck:` | Readiness probe; `State.Health` reports starting/healthy/unhealthy. Readiness can affect Kubernetes Service traffic, unlike Docker's health status alone. A `HEALTHCHECK` defined only in the image is not seen |
| `--restart` | `always` and `unless-stopped`: the Deployment restarts the container. `no` (the default): the pod's container runs once (`restartPolicy: Never`) and exits with its exit code. `on-failure`: `restartPolicy: OnFailure`; a maximum retry count returns a warning. A pod is not rescheduled if its node fails. A restart the kubelet makes, or a new pod replacing the container's pod (deleted, drained, evicted), is reported as Docker reports a restart: `die`, `restarting` while it waits, then `start`. `docker inspect`'s `RestartCount` is the current pod's container restart count; a pod Kubernetes replaces (deleted by hand, drained, evicted) restarts that count from zero, unlike Docker's, which counts for the container's whole life |
| Any other setting | Ignored, and named in a warning on create (`docker run` prints it) |

---

## Swarm mode

| Swarm concept | Kubernetes translation |
|---|---|
| Service | Deployment + optional LoadBalancer Service |
| Task | Pod |
| Stack | Group of Deployments labelled by stack name |
| Secret | Kubernetes Secret |
| Config | Kubernetes ConfigMap |
| Node | Kubernetes Node |
| VIP endpoint mode | LoadBalancer Service (default) |
| dnsrr endpoint mode | hostPort on container + node IPs returned per running pod |
| Manager node | Control-plane node (`node-role.kubernetes.io/control-plane` or `master`) |
| Worker node | Non-control-plane node |
| Swarm leader | Control-plane node serving the Kubernetes API (matched by IP) |
| Overlay network | Synthetic (namespace network is flat) |

Swarm IDs are derived deterministically from Kubernetes UIDs so they are stable across d2k restarts. The cluster identity is stored in a ConfigMap (`d2k-identity`) in the target namespace.

Node count, manager count, and the Swarm leader are derived from the live Kubernetes cluster on every `/info` call. Multi-node clusters are represented correctly. `docker swarm init` and `docker swarm leave` return `501 Not Implemented` — d2k is a translator, not a real Swarm node.

### Tested and confirmed working

`docker service create`, `docker service scale`, `docker service update --image`, and `docker service rm` all converge correctly with the CLI progress bar. `docker service logs` and `docker service logs --follow` stream with correct Docker multiplexed wire format and swarm details context. `docker stack deploy`, `docker stack ls`, `docker stack ps`, and `docker stack rm` all work correctly alongside standalone services. `docker secret` and `docker config` CRUD are fully functional. Portainer renders the Swarm cluster view including nodes, CPU, memory, services, stacks, networks, secrets, and configs.

---

## Docker Compose and docker stack deploy

**`docker compose`**: every attribute of the Compose Specification, and what d2k does with it, is listed in [docs/compose-support.md](docs/compose-support.md). Each row compose sends to d2k is checked against a cluster by `test/e2e/compose_spec.py`.

**`docker stack deploy`** (Swarm mode) supports a standard Compose file. The following documents what is supported, what is partially supported, and what is not.

### Supported

**Services** — all services in a stack are translated to Kubernetes Deployments. `deploy.replicas` is honoured. Services with no explicit `deploy.replicas` default to 1 replica. Image, environment variables and supported port mappings are translated. Native Deployments use Kubernetes restart behavior; strict Swarm restart policy semantics are not available.

**Ports** — `ports` mappings create a LoadBalancer Service. Both `<host>:<container>` and short-form syntax are supported.

**dnsrr / host-port mode** — services using `--endpoint-mode dnsrr` or any port with `mode: host` are translated to hostPort bindings on the pod spec rather than a LoadBalancer Service. Pods bind directly on the node's network interface at the published port, and the service endpoint returns the individual node IPs of running pods rather than a VIP. This allows an external load balancer to target cluster nodes directly, bypassing the Kubernetes service routing layer. The endpoint node IP list updates automatically as pods are scheduled or rescheduled.

**Secrets** — secrets defined in the `secrets:` block and referenced by services are created as Kubernetes Secrets and mounted into containers at `/run/secrets/<name>`. Secret names containing underscores (e.g. `my_secret`) are automatically sanitised to hyphen form for Kubernetes compatibility (`my-secret`) and resolved back transparently when the Docker CLI references them by the original name. `docker stack deploy` is idempotent for secrets — re-deploying a stack does not error if the secret already exists. `docker secret create` on an already-existing secret returns an error as expected.

**Configs** — configs defined in the `configs:` block and referenced by services are created as Kubernetes ConfigMaps and mounted into containers. The same name sanitisation and idempotency behaviour as secrets applies.

**Networks** — networks defined in the `networks:` block are created as synthetic overlay networks. Kubernetes namespace networking is flat so no real network isolation is enforced, but the network names resolve correctly for DNS within the namespace. Networks are removed correctly when `docker stack rm` is run.

**Volumes (standard)** — named volumes without driver options are created as PersistentVolumeClaims against the cluster's default StorageClass with `ReadWriteOnce` access mode and a default size of 1Gi. Volumes are mounted into service containers at the path specified in the service `volumes:` entry.

**Volume mounts** — `volumes:`, `bind` mounts, and `tmpfs` mounts in the service spec are all translated: named volumes become PVC references, bind mounts become hostPath volumes, and tmpfs mounts become emptyDir with memory medium.

**Service inspection by ID** — `docker service inspect <ID>` works with the full ID, any unique prefix (matching Docker CLI behaviour), or the service name.

**Uptime formatting** — `docker ps` STATUS column shows human-readable uptime (e.g. `8 days`) rather than raw duration.

### Partially supported

**NFS volumes** — volumes with `driver_opts.type: nfs` are supported when the cluster has `nfs.csi.k8s.io` installed with a StorageClass whose `parameters.server` matches the `addr=` value in the compose `driver_opts.o`. d2k locates the matching StorageClass automatically and creates a `ReadWriteMany` PVC using it. If no matching StorageClass is found, the deploy is blocked with an error indicating exactly what is required. Other NFS provisioners (e.g. `nfs-subdir-external-provisioner`) are not supported for automatic matching because their server address is not stored in the StorageClass spec.

**Global mode services** — `deploy.mode: global` is deployed as replicated with one replica, with a warning in the create response. True DaemonSet translation is not implemented.

**Health checks** — an explicit supported service healthcheck becomes a readiness probe by default. The optional Swarm health controller instead manages a readiness gate and bounded replacement bookkeeping. Image-only healthchecks are not inherited.

**Resource limits** — `deploy.resources.limits` and `deploy.resources.reservations` are translated to Kubernetes resource limits and requests.

**Dependencies** — `depends_on:` has no Kubernetes equivalent and is ignored. Kubernetes does not guarantee pod start order; use readiness probes in your application instead.

### Not supported

**Build directives** — `build:` in a service spec is ignored. d2k is a runtime translator; images must be pre-built and pushed to a registry before deployment.

**`extends`** — Compose file extension and merging is handled by the Docker CLI before the API call reaches d2k; d2k sees only the resolved spec.

**`--compatibility` flag** — Compose v2 compatibility mode flags are not acted on.

**Bind mounts from host paths** — `volumes:` entries using host path syntax (e.g. `./data:/app/data`) are translated to hostPath volumes. This will only work if the path exists on the Kubernetes node where the pod is scheduled, which is generally unreliable in a multi-node cluster.

**macvlan / ipvlan networks** — not supported. See the Networking section.

---

## GPU support

d2k can translate Docker's `--gpus` flag into Kubernetes device plugin resource requests. Support is opt-in via the `D2K_GPU_RESOURCE_NAME` environment variable — when unset, GPU flags are ignored with a warning on create (`GPU request ignored`).

Set `D2K_GPU_RESOURCE_NAME` to the resource name advertised by the device plugin installed on your cluster:

| GPU vendor | Typical resource name |
|---|---|
| NVIDIA | `nvidia.com/gpu` |
| AMD | `amd.com/gpu` |
| Intel | `intel.com/gpu` or `gpu.intel.com/i915` |

To verify what your nodes advertise:

```bash
kubectl get nodes -o json | jq '.items[].status.allocatable' | grep -Ei 'gpu|neuron|tpu'
```

Once configured, `docker run --gpus all` or `--gpus 2` will create a Deployment with the matching resource limit on the container spec, and the Kubernetes scheduler will place the pod on a GPU node.

```bash
docker --context d2k run -d --gpus all --name ml-job pytorch/pytorch:latest
```

### Notes and limitations

- Docker sends `--gpus all` as `Count=-1`. d2k treats this as `1` since Kubernetes device plugins require an explicit count. Use `--gpus N` to request more.
- Only one resource name is supported per d2k instance. Clusters with mixed GPU vendors need separate d2k deployments.
- Fractional GPUs, MIG slicing, and vendor-specific capability selectors are not parsed — d2k only emits integer counts against a single resource name.
- `docker inspect` reports the GPU limit as `HostConfig.DeviceRequests` in the form `--gpus N` sends (`Count=N`, capability `gpu`), whatever form created it, so Portainer's Recreate and Duplicate keep the GPUs.
- The device plugin for your GPU vendor must be installed and healthy on the cluster. d2k does not install or manage it.

---

## Swarm mode limitations

Swarm emulation limits a service to 4,096 desired replicas and a task-list response to 16,384 current/synthetic/historical tasks. Oversized native state is refused rather than partially reported. The health-controller state also has a separate ConfigMap byte limit.

Global mode services (`--mode global`) are deployed as replicated with one replica; the create response includes a warning. `docker service rollback` is refused with 501 because restoring the complete service state is not implemented. Service updates with a supplied version reject stale versions; ambiguous service IDs are refused. Image, environment, command, arguments, replica count and explicit healthchecks are translated. Endpoint changes require recreation; stack redeployment repairs missing owned endpoints but refuses incompatible or foreign ones. Direct updates of labels, mounts, secrets, configs, user, directory, resource limits, placement and update strategy are not supported; the recognized change requests are rejected rather than silently applied. Other unsupported Docker fields may be ignored. `docker node update` (drain, pause, active, labels) is refused with 403: manage nodes with kubectl. Port conflict detection across services is not enforced.

---

## Port mapping rules

No `-p` flag means no Service is created. `-P` (publish all) creates a NodePort Service. Explicit `-p host:container` creates a LoadBalancer Service. If a host IP is included (e.g. `-p 127.0.0.1:8080:80`), it is ignored with a warning.

For Swarm services, `--endpoint-mode dnsrr` or any port with `mode: host` bypasses LoadBalancer Service creation entirely. Ports are bound directly on each node via `hostPort`, and the service endpoint returns the node IPs of running pods. Use this when integrating with an external load balancer that needs to target individual nodes directly.

---

## Networking

Kubernetes namespace networking is flat. All Pods in the namespace can reach each other by IP regardless of which Docker network they are assigned to. `docker network create` is accepted and returns a synthetic network, but no actual network isolation is enforced. Networks created by `docker stack deploy` are removed correctly when `docker stack rm` is run.

As in Docker, `docker network rm` refuses (403, "has active endpoints") a network that a running or starting container is on; created and stopped containers do not hold it. `docker network inspect` lists those running containers under `Containers`, with no endpoint ID or MAC address.

A Docker network has no Kubernetes object of its own, so d2k records each one (name, driver, labels, and warnings for the options it ignores) as a `d2k.portainer.io/network-*` annotation on its namespace. A network reports the driver it was created with, `bridge` by default, and Docker's scope for it: `local`, or `swarm` for `overlay`. Networks therefore survive d2k restarts and upgrades. RBAC cannot limit which fields d2k patches on the namespace, so `deploy/admission-policy.yaml` installs a ValidatingAdmissionPolicy that lets d2k's ServiceAccount change only those annotations: it can never change the namespace's labels (such as the `pod-security.kubernetes.io/*` labels Portainer's policies manage), other annotations or spec. **This requires Kubernetes 1.30 or later.** Before serving, d2k uses server-side dry-run requests under its actual Kubernetes identity to verify that a network annotation change is allowed and unrelated annotation and label changes are denied by the installed policy. Startup fails if this check cannot establish the boundary. Apply the policy and binding before starting d2k, including when using a kubeconfig; the kubeconfig must authenticate as the restricted d2k ServiceAccount. This is a startup check, not continuous policy-integrity monitoring. Cluster administrators must protect the policy, binding and RBAC from subsequent changes.

---

## Volumes

`docker volume create` creates a PersistentVolumeClaim using the cluster's default StorageClass with `ReadWriteOnce` access mode. Size defaults to `1Gi` and can be overridden with `--opt size=5Gi`. The PVC name is the volume name with underscores replaced by hyphens, as Kubernetes requires; Docker clients keep seeing the original name, labels and options, which d2k records on the PVC. Two volume names that map to the same PVC name (`app_data` and `app-data`) cannot both exist. Creating a volume that already exists returns it, as in Docker; a volume created without a name gets a random one. A volume removed a moment ago may still be terminating in Kubernetes: creating it again waits up to 30 s for it to go, then fails with 409.

### NFS volumes

NFS volumes defined in a Compose file using `driver_opts` are supported when the cluster has the `nfs.csi.k8s.io` CSI driver installed with a StorageClass whose `parameters.server` matches the `addr=` value in the compose `driver_opts.o`.

Example Compose volume definition:

```yaml
volumes:
  db-data:
    driver_opts:
      type: "nfs"
      o: "addr=192.168.1.4,nolock,soft,rw"
      device: ":/mnt/nfs/data"
```

Example matching StorageClass:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: nfs-csi
provisioner: nfs.csi.k8s.io
parameters:
  server: 192.168.1.4
  share: /mnt/nfs/data
reclaimPolicy: Delete
volumeBindingMode: Immediate
mountOptions:
  - nfsvers=3
  - nolock
```

At startup, d2k probes the cluster for `nfs.csi.k8s.io` StorageClasses and logs the NFS servers it will support:

```
2026/10/07 09:00AM INF volume.go:388 > NFS volume support available | context=KubernetesAdapter server=192.168.1.4 storage_class=nfs-csi
```

When a stack service references an NFS volume, d2k creates a `ReadWriteMany` PVC using the matched StorageClass. The NFS CSI provisioner then creates a subdirectory on the share named after the PVC UID (e.g. `pvc-92f50b38-...`) and mounts it into the pod.

If no matching StorageClass is found, the deploy is blocked with an error:

```
NFS volume "db-data": no StorageClass with provisioner "nfs.csi.k8s.io" and server="192.168.1.4" found in cluster — install nfs.csi.k8s.io and create a StorageClass with parameters.server=192.168.1.4
```

Note: only `nfs.csi.k8s.io` is supported for automatic matching. Other NFS provisioners such as `nfs-subdir-external-provisioner` are not supported because their server address is not stored in the StorageClass spec.

### Volume lifecycle

Volumes (PVCs) are not deleted when a stack is removed with `docker stack rm`. This matches Docker Swarm behaviour; named volumes are intentionally preserved across stack teardown to prevent accidental data loss. Data persists and reattaches automatically if the stack is redeployed. To remove a volume explicitly, use `docker volume rm <name>`. As in Docker, `docker volume rm` refuses a volume that a container, running or stopped, still uses (409, "volume is in use"): remove the container first.

The NFS subdirectory created by the CSI provisioner is named after the PVC UID (e.g. `pvc-92f50b38-...`), not the pod. This means pod rescheduling, rolling updates, and replica scaling all reattach to the same data automatically without any intervention.

If your StorageClass has `reclaimPolicy: Delete`, the underlying NFS subdirectory (or other storage backend) will be cleaned up when the PVC is explicitly deleted via `docker volume rm`. It will not be triggered by `docker stack rm` alone.

---

## Pod Security

The containers d2k creates are pods, so the namespace's [Pod Security](https://kubernetes.io/docs/concepts/security/pod-security-admission/) level applies to them: the level its `pod-security.kubernetes.io/enforce` label sets, or the cluster's default (Talos enforces `baseline` by default). d2k never changes the level, and never leaves out a setting to get a container past it: it translates Docker settings into what Pod Security checks, and refuses what still breaks the level.

| Level | Refuses | Docker settings that comply |
|---|---|---|
| `privileged` | Nothing | Any |
| `baseline` | `--privileged`, host paths, host ports, `--security-opt seccomp=unconfined` or `apparmor=unconfined`, and `--cap-add` of capabilities Docker doesn't grant by default (such as `SYS_ADMIN`) | A plain `docker run`. Adding `NET_RAW`, which Docker grants by default, changes nothing, so d2k leaves it out of the pod |
| `restricted` | Everything `baseline` refuses, and any container that may run as root, keeps its capabilities or may gain privileges | `--user 1000:1000 --cap-drop ALL --security-opt no-new-privileges` (only `NET_BIND_SERVICE` may be added back), and an image that runs as that user |

`docker info` shows the level under Security Options (`pod-security`, `Profile: restricted`), with a warning under `baseline` or `restricted` of what to set; d2k also logs it at start-up. It works the level out with a server-side dry run of a privileged pod, and checks again at most a minute after the namespace's labels change.

d2k checks each container against the level when it is created, with a server-side dry run: a container the level refuses is refused with 403 before anything exists, naming the Docker flag and compose key to change, then Kubernetes' reason. A container created before the level was raised is refused the same way at start. Under a level that only warns (`pod-security.kubernetes.io/warn`), the container is created, and `docker run` and `docker compose` show the warning. Refusals from other admission policies (Kyverno, Gatekeeper, ValidatingAdmissionPolicy) pass through as Kubernetes words them.

A compose service for `restricted`:

```yaml
services:
  app:
    image: nginxinc/nginx-unprivileged
    user: "101:101"
    cap_drop: [ALL]
    security_opt: [no-new-privileges:true]
```

## Deployment

d2k runs inside the target cluster namespace using a ServiceAccount bound to a namespace-scoped Role for workload management and a ClusterRole for node and StorageClass read access.

### With Portainer

Portainer Business Edition 3.0 and later install d2k for you. On a Kubernetes environment connected through an Edge agent (3.0.0 or later), add a D2K environment (**Environments › Add environment › D2K**): Portainer deploys d2k (`portainer/d2k:1.3.2` from Portainer 3.2) in Docker host or Swarm mode into its own namespace, and reaches it through the Edge agent with the client certificate from the `d2k-client` Secret. The D2K environment then works as a Docker standalone or Swarm environment, and its containers show in the Kubernetes environment's Applications.

### By hand

d2k serves the Docker API over mutual TLS. In `deploy/kubernetes.yaml`, set the image to a released version (`portainer/d2k:1.3.2`) rather than `:latest`, which moves only when a release is promoted, and set `D2K_TLS_SANS` to every DNS name and IP address clients use to reach d2k (comma-separated). Check first that the cluster accepts d2k's own pod: a d2k that can't start can't report why. Its pod already fits the `restricted` Pod Security level, so only a custom admission rule can refuse it. Create the namespace first, so the cluster's defaults apply to the check (a dry run creates nothing, and the namespaced objects need it), then let the API server name any refusal:

```bash
kubectl create namespace d2k
kubectl apply --dry-run=server -f deploy/kubernetes.yaml
```

Then:

```bash
kubectl apply -f deploy/admission-policy.yaml   # once per cluster
kubectl apply -f deploy/kubernetes.yaml
kubectl -n d2k rollout status deploy/d2k
mkdir -p d2k-client
kubectl -n d2k get secret d2k-client -o jsonpath='{.data.ca\.pem}' | base64 -d > d2k-client/ca.pem
kubectl -n d2k get secret d2k-client -o jsonpath='{.data.cert\.pem}' | base64 -d > d2k-client/cert.pem
kubectl -n d2k get secret d2k-client -o jsonpath='{.data.key\.pem}' | base64 -d > d2k-client/key.pem
```

On its first start without a `d2k-tls` Secret, d2k creates its certificates: a CA, a server certificate for `D2K_TLS_SANS` plus the Service's in-cluster names (`d2k.<namespace>.svc...`) and `localhost`, and a client certificate. It stores the server's in `d2k-tls` and the client's in `d2k-client`, and keeps using them on every later start, even once `d2k-client` is deleted (you may delete it after copying the files out). An interrupted first start resumes the same staged generation. The temporary `d2k-tls-bootstrap` Secret holds the generated server and client key pairs only until publication is verified; it then retains a data-free reservation that prevents stale initializers from starting a second generation. It does not keep the CA key, so nothing in the cluster can issue further client certificates. To rotate generated certificates, first stop **all** d2k instances in the namespace, back up required credentials securely, remove `d2k-tls`, `d2k-client`, and `d2k-tls-bootstrap` together, restart d2k, and distribute the new client credentials. Do not remove the bootstrap reservation while any initializer is running. An unexpected or mismatched Secret is not overwritten automatically; review it before recovery.

To use your own CA instead (to keep the CA key, or to issue several client certificates), create the `d2k-tls` Secret before applying the manifest; d2k then uses it and creates no certificates:

```bash
docker run --rm -u "$(id -u):$(id -g)" -v "$PWD:/out" -w /out portainer/d2k:1.3.2 \
  pki init --san d2k.d2k.svc.cluster.local,d2k.example.com --out d2k-pki
kubectl create namespace d2k
kubectl -n d2k create secret generic d2k-tls --from-file=d2k-pki/server
```

From a checkout, `go run ./cmd pki init ...` does the same.

`deploy/admission-policy.yaml` holds the cluster-scoped ValidatingAdmissionPolicy and its binding, which every d2k install on the cluster shares (see Networking above). To uninstall one install, `kubectl delete -f deploy/kubernetes.yaml` (with that install's namespace); delete `deploy/admission-policy.yaml` only after the last install is gone.

With your own CA, `d2k-pki/client` holds the client certificate (`ca.pem`, `cert.pem`, `key.pem`) for the Docker CLI and for Portainer's "Docker API" environment with TLS. Keep `d2k-pki/ca.key` private. `d2k pki init` refuses to overwrite any file it would write, so give it a new `--out` directory to start over. cert-manager can issue the `d2k-tls` Secret instead, as long as it holds `tls.crt`, `tls.key` and the client CA as `ca.crt`. At first bootstrap or pending-generation recovery, d2k waits up to three minutes for the exact committed server certificate, key and client CA to appear in the default projected Secret volume before opening its listeners. The supplied manifest has a startup probe budget for this operation. Custom TLS paths must already contain valid files; they do not trigger automatic certificate creation. Once serving, d2k reloads the projected Secret when it changes, without a restart. Invalid or incomplete updates reject new TLS handshakes until valid material is available; existing connections are not retroactively revoked.

### API exposure and rollouts

The shipped daemon Service is `ClusterIP`. The included `d2k-api` ingress NetworkPolicy allows TCP 2376 only from Pods with `d2k.portainer.io/api-client=true` in namespaces with the same label. On an enforcing CNI, approve only trusted client namespaces and Pod templates, for example:

```sh
kubectl label namespace portainer d2k.portainer.io/api-client=true
kubectl -n portainer patch deployment portainer --type=merge -p '{"spec":{"template":{"metadata":{"labels":{"d2k.portainer.io/api-client":"true"}}}}}'
```

Use the in-cluster Service DNS name and a valid client certificate. For administrative access from outside the cluster, a Kubernetes-authorized `kubectl -n d2k port-forward svc/d2k 2376:2376` is an alternative; use a certificate covering the local connection name. To opt into external access, deliberately change the Service type to `LoadBalancer` or `NodePort` and add a separately scoped ingress policy/firewall rule for the actual trusted source addresses. Validate connectivity and denial with your CNI and load balancer: source NAT, node-local/host traffic, and additive NetworkPolicies can change enforcement. Do not enable plaintext or rely on labels instead of mTLS. This policy is not a boundary against principals that can create Pods in approved namespaces or administer the cluster. Upgrading an existing externally reachable installation to this manifest removes its external Service type unless the operator retains an explicit override.

Run one active daemon per managed namespace. The shipped Deployment uses `Recreate` to avoid overlapping planned upgrades; expect a brief API outage and retry interrupted client operations after it is ready. Do not scale it up or force-delete a possibly still-running daemon. Recreate is not a distributed fence against node partitions, forced replacement, or native writers.

`deploy/kubernetes.yaml` installs Docker host mode (`D2K_SWARM_MODE="false"`). For Swarm mode, set it to `"true"` before applying. An install made from an earlier manifest that ran Swarm mode must keep `"true"` when it re-applies this one: in host mode d2k doesn't serve the Swarm API, so its services, stacks, secrets and configs would no longer be listed (the Kubernetes objects stay). The single manifest covers both modes; the ClusterRole and ClusterRoleBinding for node and StorageClass access are always included, and both modes use them.

### Upgrading from d2k 1.2.x

1.2.x served the Docker API over plain TCP on port 2375 and installed Swarm mode by default. In place:

1. If the install ran Swarm mode (1.2.x's default), set `D2K_SWARM_MODE` to `"true"` in `deploy/kubernetes.yaml`. In Docker host mode d2k doesn't list Swarm services, and logs a warning when it finds them.
2. Set `D2K_TLS_SANS` to the addresses clients use, as for a new install.
3. Apply `deploy/admission-policy.yaml` (once per cluster) and `deploy/kubernetes.yaml` with the install's namespace. d2k creates its certificates on first start (see above), unless you created a `d2k-tls` Secret.
4. Re-add the environment in Portainer: "Docker API" with TLS at port 2376, with the client certificate from the `d2k-client` Secret. Docker CLI users need `DOCKER_TLS_VERIFY=1` and that certificate too.

**The first `docker compose up` of each compose project after the upgrade re-creates every container of the project**, even with an unchanged compose file: 1.2.x did not keep compose's config hash (see below). Plan for each container restarting once, and copy out data 1.2.x left outside volumes first.

On its first start, d2k records on the containers and volumes 1.2.x created what it reads now: their Docker names and labels, and the start of each container (a stopped one shows as exited). What 1.2.x did not keep can't be recovered:

- **Volume data.** In Docker host mode, 1.2.x created volumes but did not mount them into containers, so what those containers wrote is in the container's own filesystem, not the volume. It is lost when the container is re-created (the first `docker compose up` after the upgrade does), as it was on any restart under 1.2.x. Copy out anything you need before upgrading.
- **Names with underscores** show with hyphens (`data_vol` is `data-vol`), and compose's `working_dir` and `config_files` labels are gone (`docker compose ls` shows `N/A`).
- **Compose's config hash.** Compose containers get `com.docker.compose.config-hash=d2k-migrated`, so `docker compose ls` and `ps` list them; the next `docker compose up` re-creates them from the compose file.

### Multiple installs on one cluster

Portainer can point several environments at the same cluster, each as its own d2k install in its own namespace. Everything namespace-scoped (the Role, RoleBinding, ServiceAccount, Deployment, Service, Secret) is already isolated by `namespace: d2k` in the manifest, and the ValidatingAdmissionPolicy in `deploy/admission-policy.yaml` is applied once and shared: it derives the expected ServiceAccount from whichever namespace is being patched, and uninstalling one install leaves it in place for the others.

The ClusterRole and ClusterRoleBinding named `d2k-node-reader` are the exception: they are cluster-scoped, so their names must be made unique per install (for example by appending the namespace, as `test/e2e/setup.sh` does). If two installs keep the default name, the second `kubectl apply` silently overwrites the first's ClusterRoleBinding subject, and the first install's ServiceAccount loses its cluster-wide node and StorageClass access, with no error at apply time: `docker info` reports 0 CPUs and 0 memory, `docker stats` prints nothing, NFS volumes cannot be matched, and in Swarm mode `docker node ls`, the node/manager counts and the leader check stop working. Rename both objects (and `roleRef.name`) together, the same way you rename `namespace: d2k`.

### The d2k pod

d2k runs as a non-root user (`65532`) with a read-only root filesystem, every capability dropped and the `RuntimeDefault` seccomp profile, so it fits the `restricted` Pod Security Standard. The manifest sets no `pod-security.kubernetes.io/*` labels on the namespace: the cluster default, or Portainer's Pod Security Standards policy, applies to d2k and to the containers it creates.

Restarting d2k (`kubectl rollout restart`, a pod delete, a reschedule) may interrupt API calls. In addition to the single-writer rollout strategy, a `preStop` hook delays SIGTERM so kube-proxy has time to stop routing to the terminating pod before d2k stops accepting connections. Without it, a client can hit the pod in that window and see its connection reset.

### Connecting

Connect the Docker CLI, or Portainer's "Docker API" environment with TLS, to the d2k Service:

```bash
# Docker CLI
docker context create d2k \
  --docker "host=tcp://d2k.d2k.svc.cluster.local:2376,ca=d2k-pki/client/ca.pem,cert=d2k-pki/client/cert.pem,key=d2k-pki/client/key.pem"

docker --context d2k ps
docker --context d2k service ls
```

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `D2K_NAMESPACE` | `default` | Target Kubernetes namespace |
| `D2K_TLS_PORT` | `2376` | Docker API port (mutual TLS) |
| `D2K_TLS_CERT_FILE` | `/etc/d2k/tls/tls.crt` | Server certificate |
| `D2K_TLS_KEY_FILE` | `/etc/d2k/tls/tls.key` | Server key |
| `D2K_TLS_CA_FILE` | `/etc/d2k/tls/ca.crt` | CA that client certificates must be signed by |
| `D2K_TLS_SANS` | _(none)_ | DNS names and IP addresses (comma-separated) for the certificates d2k creates when `D2K_TLS_CERT_FILE` doesn't exist (no `d2k-tls` Secret) |
| `D2K_HEALTH_PORT` | `8081` | Plain HTTP port serving `GET /healthz` only |
| `D2K_SOCKET` | _(empty)_ | Also serve the Docker API on this unix socket (no TLS; file mode 0660) |
| `D2K_INSECURE` | `false` | Serve without TLS or authentication on `D2K_PORT`. Anyone who can reach it controls the namespace |
| `D2K_PORT` | `2375` | Plain Docker API port, used only with `D2K_INSECURE` |
| `D2K_SWARM_MODE` | `false` | Enable Swarm API emulation |
| `D2K_LOG_LEVEL` | `info` | Log level: debug, info, warn, error |
| `D2K_LOG_FORMAT` | `text` | Log format: text, json |
| `D2K_KUBECONFIG` | _(empty)_ | Path to kubeconfig. Empty = in-cluster auth |
| `D2K_GPU_RESOURCE_NAME` | _(empty)_ | Device plugin resource for `--gpus` (see GPU support). Empty = GPU requests ignored with a warning |

---

## Architecture

```
Docker client
     |  Docker Engine API 1.44-1.52 (mutual TLS, port 2376)
     v
+-------------------------------------------------+
|  d2k                                            |
|                                                 |
|  server       <- mTLS listener, health port,    |
|                  optional unix socket           |
|  middleware   <- request ID, logging            |
|  router       <- routes from the 1.52 spec      |
|  |               (internal/apispec), API        |
|  |               version check                  |
|  +-- api/containers, api/exec                   |
|  +-- api/images, api/volumes, api/networks      |
|  +-- api/events, api/system                     |
|  +-- api/swarm   (Swarm mode only)              |
|                                                 |
|  adapter      <- translation layer              |
|  |                                              |
|  +-- translate.go  (create request -> pod spec) |
|  +-- container.go  (Deployments, run-once pods) |
|  +-- state.go      (container state from pods)  |
|  +-- swarm.go      (services, tasks, nodes)     |
|  +-- volume.go     (PVCs)                       |
|  +-- network.go    (namespace annotations)      |
|  +-- image.go      (images from node status)    |
|  +-- logs.go, exec.go, archive.go (docker cp)   |
|  +-- metrics.go    (metrics-server)             |
|  +-- events.go     (resource watches)           |
|  +-- migrate.go    (upgrade from 1.2.x)         |
|  +-- tls.go        (certificates, d2k-tls)      |
+-------------------------------------------------+
     |  Kubernetes API (in-cluster)
     v
Kubernetes namespace
```

---

## Development and releases

`go test ./...` runs the unit and contract tests; the contract tests check every JSON response against the 1.52 specification. `test/e2e` holds the end-to-end suites, which run d2k on a kind cluster and drive it with the Docker CLI, Docker Compose and Portainer: see [test/e2e/README.md](test/e2e/README.md).

External PR artifacts remain untrusted: the read-only validator checks identity, bounded ZIP/OCI structure and digests, but does not run or publish the images. Public-repository workflows use disposable GitHub-hosted jobs when authorized; never attach persistent private runners to the public fork. Externally enforced private orchestration and runner access restrictions are required before private runner use.

Upstream publication is restricted to the exact `portainer/d2k` repository identity, protected `develop` or protected release tags, and an explicit upstream publication opt-in. The release workflow requires all five acceptance workflows at the exact source SHA, rechecks the protected source, builds with SBOM/provenance and attaches digest metadata before publishing an immutable pre-release. Promotion verifies the immutable release, bounded metadata asset size and digest and exact-source gates in a separate read-only job, then verifies the version tag and promoted digest. Protect the `portainer`, `portainerci` and `portainer-release-metadata` environments, enable immutable releases and enforce registry version-tag immutability before opting in. These external controls are prerequisites, not guarantees provided by YAML. Forks do not publish to the upstream registry; fork publication is disabled pending approval of a replacement registry destination. Pin an image digest in production manifests.

---

## RBAC

Both modes use a namespace-scoped Role and a ClusterRole (below).

Run one active d2k API writer per managed namespace, including during upgrades. Name reservation and direct-run/copy serialization are local to an adapter instance; they do not form a distributed transaction across overlapping daemon instances or native Kubernetes writers. Native workloads should use a separate namespace. Ambiguous Docker-visible names are refused rather than resolved arbitrarily. Removal checks existing Pods and built-in workload templates, including stopped workloads and retained ReplicaSets. These are observed-reference checks, not an atomic guarantee against other API writers or arbitrary custom controllers.

| Resource | Verbs |
|---|---|
| deployments | get, list, watch, create, update, patch, delete |
| replicasets | get, list _(verify Pod ownership and resource references)_ |
| statefulsets, daemonsets, jobs, cronjobs, replicationcontrollers | list _(protect referenced volumes, secrets and configs)_ |
| pods | get, list, watch, create, delete |
| pods/log | get |
| pods/exec, pods/attach | create |
| services | get, list, watch, create, update, patch, delete |
| configmaps | get, list, watch, create, update, patch, delete |
| secrets | get, list, watch, create, update, patch, delete |
| persistentvolumeclaims | get, list, watch, create, delete |
| namespaces | get, patch _(its own namespace only; an admission policy limits patch to `d2k.portainer.io/network-*` annotations)_ |
| events | get, list _(not used by d2k; `docker events` come from Deployment, Pod and PVC watches)_ |
| resourcequotas | get, list _(a container created without CPU or memory settings gets the requests and limits a quota requires: 10m CPU, 32Mi memory)_ |
| limitranges | get, list _(optional: a LimitRange's container defaults are left to apply instead of d2k's)_ |
| metrics.k8s.io/pods | get, list _(optional)_ |

Both modes also need a ClusterRole for node and StorageClass access:

| Resource | Verbs | Scope |
|---|---|---|
| nodes | get, list, watch | ClusterRole |
| storageclasses | get, list, watch | ClusterRole |

Node list access gives `docker info` its CPUs and memory and `docker stats` its limits, and backs the Swarm node views; without it `docker stats` prints nothing. StorageClass read access is required for NFS volume matching.

---

## Not supported

These features are absent by design. They reflect fundamental differences between the Docker and Kubernetes models and will not be added.

### Image management

`docker build`, `docker commit`, `docker tag`, `docker push`, `docker save`, `docker load`, `docker image prune`, and all `docker buildx` commands are not supported. d2k is a runtime translator. Image build and registry operations operate below the Kubernetes layer — Kubernetes pulls images at schedule time from a registry and has no equivalent concept of a local image daemon. Use a standard CI pipeline and container registry to build and push images before running them through d2k.

d2k stores no images: the kubelet pulls the image when a container starts. `docker images` lists the images d2k's containers use, as the cluster's nodes report them (tags, digests and size; the ID is the image's digest and `Created` is the zero time, 0001-01-01). Images used only by other namespaces, such as another d2k install's, aren't listed, nor are images still being pulled. The kubelet reports only the 50 largest images of each node by default: a running container's image beyond those is still listed, from its pod, without a size, while a stopped container's image is listed only when a node reports it. `docker pull` is acknowledged without pulling, and `docker image inspect` describes an image d2k's containers use, or else reports only the reference. As in Docker, `docker start` (and so `docker run` and `docker compose up`) returns once the container runs, waiting at most 30 seconds for its image to pull, and fails when the image can't be pulled for good: not found, not readable without credentials, or an invalid name. The container is then left created, not running. A pull the kubelet may still get past (the registry timing out or rate-limiting), or a pull taking longer than 30 seconds, is left to the kubelet: the start returns and the container shows as created until it runs. `docker rmi` is not supported. d2k ignores the registry credentials a client sends (`X-Registry-Auth`); give the namespace pull secrets instead, for example on its default ServiceAccount or through a Portainer policy.

### Container operations

These answer `501 Not Implemented`: `docker kill`, `docker pause` and `docker unpause`, `docker top`, `docker update`, `docker export`, `docker diff`, `docker container prune`, and `docker cp` out of a container (`docker cp ctr:/path .`). Use `docker stop`, `docker rm` and re-create the container instead.

`docker cp` into a container works for files, before the container starts (`docker create`, then `docker cp`, then `docker start`), as compose does for secrets and configs: d2k mounts each file at its path from a Secret. A started container refuses it. d2k never sees the image's files, so it can't tell whether a destination is an existing directory. Name the file's full path (`docker cp app.conf ctr:/etc/app/app.conf`): a destination ending in `/` fails with "no such directory", and `docker cp app.conf ctr:/etc/app` mounts the file at `/etc/app` itself; if that is a directory in the image, the container fails to start, and `docker inspect` shows why in `State.Error`.

### Advanced networking

`docker network create --driver macvlan` and `--driver ipvlan` are not supported and will not be. macvlan and ipvlan require direct Layer 2 hardware access, assigning real MAC and IP addresses to container interfaces. Kubernetes networking is CNI-managed and operates above this level — there is no Kubernetes equivalent. If your workload requires macvlan (e.g. direct access to a physical LAN segment), it cannot be translated and must remain on a native Docker host.

Additional networking features with no Kubernetes equivalent:

- `--network host` — host network namespace sharing. Use `hostNetwork: true` in a raw Kubernetes manifest instead.
- Per-container `--dns` servers. The cluster DNS server must answer first for service names to resolve. (`--dns-search` and `--dns-option` are added to the pod's DNS configuration.)
- `--ip` and `--mac-address` — static IP and MAC assignment. Not applicable in CNI-managed networking.
- `--link` — legacy Docker container linking. Has no Kubernetes equivalent.

### Other Docker-native features

- `docker checkpoint` / `docker checkpoint restore` — CRIU-based container checkpointing. No Kubernetes equivalent.
- `--privileged` — may be blocked by cluster admission policy (PodSecurity, OPA/Gatekeeper). d2k passes the flag but enforcement is cluster-dependent.
- `--device` — host device passthrough (e.g. `/dev/video0`). Requires a device plugin on Kubernetes; d2k does not configure one.
- `--ulimit` — kernel resource limits. Not expressible in Kubernetes Pod spec.
- `--sysctl` is translated to pod sysctls, but Kubernetes allows only its safe set unless the kubelet allowlists others; a container with a forbidden sysctl fails to start.
- `docker system prune` and `docker system df` — operate against a local Docker daemon. Not meaningful in a Kubernetes context.

---

## Limitations

- Bind mounts: Docker host mode ignores them with a warning; Swarm mode turns them into hostPath volumes, which are unreliable in multi-node clusters.
- Network isolation is not enforced. All pods share the namespace network.
- Image metadata is limited to what the cluster's nodes report (tags, digests, size). d2k never reads an image's configuration, so `docker image inspect` has no config or layers, and a `HEALTHCHECK` set only in the image is not used.
- `docker stats` requires metrics-server to return real data.
- Swarm services are scoped to a single namespace. Multi-namespace deployments require separate d2k instances.
- `docker swarm init` and `docker swarm leave` return `501 Not Implemented`.
- Global mode services (`--mode global`) are deployed as replicated with one replica, with a warning in the create response.
- NFS volumes require `nfs.csi.k8s.io` with a matching StorageClass. Other NFS provisioners are not auto-detected.

### Health lifecycle bounds

Swarm health lifecycle state retains at most 512 historical tasks per service, with a 900 KiB serialized-state safety budget and reserved space for pending replacement intents. Diagnostic history may be pruned; active slot ownership, restart accounting, and destructive intents are not discarded to meet the limit. Reconciliation fails closed when the required live state cannot fit. A healthy sidecar does not make a crash-looping target container healthy. The controller does not provide strict physical Swarm slot causality for interchangeable ReplicaSet Pods, and restart delay gates readiness, not the actual process launch. A previously True readiness gate can remain True while the controller cannot reach the API or has stopped. Lease rechecks and object resource-version preconditions are not atomic fencing across resources. Deploy one active writer, monitor health-controller availability, and withdraw traffic independently when stale readiness is unacceptable. Ordinary Swarm task slots are deterministic snapshots, not persistent slot assignments. Service logs cover owned current desired-slot Pods, not historical or surge tasks, with a limit of 128 task streams per request and 64 KiB per log line. Graceful shutdown stops probes and attempts to withdraw all owned readiness gates before releasing leadership; the daemon manifest allows 60 seconds for preStop, API shutdown and controller cleanup. Abrupt process death or API loss can still leave a persisted gate open.

For controller-managed Swarm health, a denied Pod status write is logged as `Unable to update Swarm health readiness`. If the controller is unavailable or cannot write Pod status, treat its persisted readiness as stale: independently withdraw traffic at the ingress/load balancer, restore API connectivity and the documented `pods/status` update permission, then restart the daemon and verify the workload's current readiness and EndpointSlices before restoring traffic. Startup resets owned gates before serving and refuses startup if that reset fails. This is not an automatically expiring readiness lease; the controller cannot guarantee traffic withdrawal when it lacks Kubernetes status access.

The HTTP server bounds accepted connections to 128 per API listener and 16 on the separate health port, with 128 KiB request headers and existing request-read deadlines. The API has separate concurrent request pools: 16 ordinary operations, 16 long-lived streams and 4 service-log requests. A saturated pool returns Docker-compatible HTTP 429 with `Retry-After: 1`; close unused streams or retry after capacity becomes available. These limits are per daemon, not cluster-wide quotas. Detached execs retain their separate instance/runtime limits.

### Copied-file snapshot safety

Copied files are committed through a Deployment resource-version update to a new immutable, UID-owned Secret. Existing snapshots are never modified or adopted from another workload. Older snapshots may still be referenced by Pods or ReplicaSets and are retained until Kubernetes garbage-collects the owning Deployment. Namespace quotas therefore also apply to retained snapshots. Identical uploads to an immutable generation are no-ops. Do not run copy and start concurrently: direct-Pod creation and Deployment updates are separate Kubernetes operations, so an already-issued start can use its prior template. A definitive conflict is retried against the current owner; ambiguous responses retain the staged Secret rather than risk deleting live data.

### Exec resource limits

JSON request bodies are limited to 4 MiB (exec retains its smaller limit), and the daemon bounds HTTP request reads to 60 seconds including headers. Archive uploads retain their own tighter limits. These read deadlines do not impose a lifetime on logs/events responses or hijacked interactive connections. Individual stream output writes and HTTP stream flushes have a 30-second deadline to release stalled clients; idle interactive sessions are not closed by this write limit. Container log records are limited to a 1 MiB buffer; oversized records terminate the log stream rather than accumulating unbounded memory.

A daemon retains at most 1,024 exec IDs and permits at most 128 running exec streams. Unstarted and completed IDs expire after ten minutes and are pruned on API access. Exec request bodies are limited to 64 KiB and execution streams to 24 hours. Detached and hijacked operations survive client stdin half-close but not daemon cancellation. Kubernetes remote-command cancellation closes the stream; it is not a guarantee that a process inside a container has been killed.

### Service ownership on upgrades

New per-workload Kubernetes Services are bound to their Deployment UID. Docker API readback, cleanup and DNS reclamation no longer infer ownership from a reused name or labels alone. Older label-only Services require explicit operator reconciliation before reuse: stop d2k and the affected workload, verify the Service's origin and the intended Deployment UID, then bind it to that Deployment or remove and recreate the workload. Do not automatically adopt ambiguous Services or delete unrelated objects. The offline network-isolation migration also verifies and binds legacy Services for that mode. Flat networking is not a tenant isolation boundary.
