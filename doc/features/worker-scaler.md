# Worker Scaler

The Worker Scaler feature dynamically spawn load_data_worker pods on receive load_data task, and clean up the 
load_data_worker pods when the load_data task is finished.

## Configuration

Default configuration values are set as follows:

```toml
[worker-scaler]
run = false
namespace = "tidb-serverless"
template-sts-name = "tikv-api"
name = "load-data-worker"
worker-port = 19500
max-size = "1TB"
spawn-data-size = "2GB"
spawn-running-tasks = 8
worker-min-storage-gb = 20
worker-max-cores = 4
expire-seconds = 600
worker-count-limit = 1024
shared-pool-enabled = false
shared-pool-name = "ldw-shared"
shared-min-replicas = 0
shared-max-replicas = 64
shared-scale-up-tasks-per-pod = 16
shared-max-tasks-per-pod = 24
shared-idle-pod-expire-sec = 600
```

- The `run` option runs the Worker-Scaler within a `tikv-worker` process.
- The `template-sts-name` option specifies the name of the stateful-set used as a template for spawning `load-data-worker` pods.
- The `name` option is used to name the spawned worker stateful-set.
- The `max-size` option limits the maximum data size to load, if the data size is larger than this value, we return error to the client.
- The `spawn-data-size` controls whether a load-data task should spawn a dedicated worker pod for large tasks.
- The `spawn-running-tasks` is used only when shared pool is disabled. In that mode, when the locally running tasks exceeds `spawn-running-tasks`, we spawn a new `load-data-worker`, otherwise the task is executed locally on the `tikv-api` pod.
- The `worker-max-cores` specifies the maximum cores for the `load-data-worker` pod.
- The `expire-seconds` specifies the expiration time for the `load-data-worker` pod, if the pod is not used for `expire-seconds`, we will delete the pod.
- The `worker-count-limit` limits the max running `load-data-worker` pods.
- The `shared-pool-enabled` controls whether new small tasks enter the shared pool.
  Existing shared tasks remain discoverable and routable after disabling it and restarting `tikv-api`.
- The `shared-pool-name` sets the StatefulSet and Service name for the shared pool.
- The `shared-min-replicas` and `shared-max-replicas` bound the shared pool size. The
  default `shared-min-replicas = 0` allows the shared pool to scale to zero when it is idle.
- The `shared-scale-up-tasks-per-pod` controls when a pod triggers shared pool scale-up.
- The `shared-max-tasks-per-pod` is the soft cap for concurrently running tasks per shared pod.
- The `shared-idle-pod-expire-sec` controls how long an idle shared pod must stay idle before it can be scaled down.

When `worker-scaler.run = true`, set the top-level `data-dir` to a directory on a
persistent volume. Only one scaler may be active, including during upgrades;
Pod replacement must reuse that volume. The scaler stores shared task ownership
in `data-dir/shared-worker-routes.json`, scoped to the cluster, namespace and pool.

## Implementation

When the `tikv-api` process received a `load_data` initial request, we check if the task should be run locally, delegated to a shared pool,
or spawn a dedicated `load-data-worker` pod.
This determination is based on the `data_size` parameter and shared pool configuration.

To spawn a new `load-data-worker` pod, we create a new stateful-set based on the `template-sts-name` option, and change the
new stateful-set name based on the unique task id, so each task creates a unique stateful-set.
The pod's cpu, memory and storage is set based on the `data_size` of the task.

For small tasks, the worker scaler schedules the task onto a shared pool of StatefulSet pods (`shared-pool-name`).
The pool keeps `shared-min-replicas` ready and scales based on total running tasks and `shared-max-tasks-per-pod`.
With the default `shared-min-replicas = 0`, the pool can stay at zero replicas until a small task arrives.

When the load-data-worker pod is running, we return the pod's address to the client and the client will send the load_data
request to the new pod.

The worker-scaler periodically checks the per-task `load-data-worker` pods, if the pod is not used for `expire-seconds`, we will
delete the stateful-set and the pvc. The shared pool is scaled up and down independently based on its aggregated load.

### Shared pool scaling behavior

The deployment system (aws-shared-cd) must provision the shared StatefulSet
(`shared-pool-name`) and its headless Service before starting `tikv-api`. It owns
images, pod resources, placement, environment variables and PVC templates. When
shared admission is enabled, the scaler returns a Kubernetes error if either
resource is missing and never creates them.
`shared-sts-config` is no longer used; configure the shared pod spec in deployment.
The deployment must leave replicas to the scaler, which writes only the StatefulSet
`scale` subresource. Dedicated task workers still use `template-sts-name`.

The shared pool is a StatefulSet (`shared-pool-name`) with a headless Service. Each task is pinned to a
specific shared pod so task state stays consistent across requests.

Shared task routing:
- A new task's binding is written and synced before returning its worker redirect.
  Retries reuse that binding even if the worker is unavailable; they never create
  a replacement task locally or on another worker.
- Normal startup loads the route file without waiting for worker task queries.
  Query failures do not prevent lookups or initialization of unrelated tasks.
- When the file is absent, the scaler first imports a complete worker snapshot,
  accounting for every StatefulSet replica. Until this succeeds, unknown-task
  GET/init return HTTP 503; known imported routes remain usable.
  During the first upgrade from an in-memory scaler, let clients with earlier
  redirects finish worker init before allowing new imports: those pending
  assignments are not yet present in worker snapshots.
- Corrupt or mismatched files fail startup. A route commit failure blocks routing
  until the scaler restarts and reloads its last complete file; do not delete the
  file to bypass this protection.
- Polling removes an assignment only after the worker has reported the task and
  a later successful query confirms its cleanup. Pod disappearance or an empty
  snapshot before client init cannot release the binding. An abandoned init
  reservation is retained conservatively and can keep its pod from draining.

Scale-up:
- The worker scaler periodically refreshes shared pod status and aggregates running tasks across the pool.
- Desired replicas = `ceil(total_running_tasks / shared-scale-up-tasks-per-pod)`, clamped to
  `[shared-min-replicas, shared-max-replicas]`.
- When a new small task arrives and all running pods are at capacity, the scaler updates the StatefulSet
  replicas to the desired value and waits for a running pod before assigning the task.
- If the pool is at zero replicas, a new small task scales the StatefulSet to at least one replica
  before assignment.

Scale-down:
- If the desired replicas is smaller than the current replica count, the scaler evaluates pods from the
  highest ordinal downward.
- A pod is eligible for scale-down only when it is running with a successful latest task query, and it has zero running tasks,
  zero idle tasks, no remaining task bindings (including pending client init),
  and has stayed idle for at least `shared-idle-pod-expire-sec`.
- Shared StatefulSet sets `persistentVolumeClaimRetentionPolicy.whenScaled=Delete`, so PVCs for scaled-down replicas are cleaned up by Kubernetes.
- An enabled pool is never scaled below `shared-min-replicas`. When `shared-min-replicas = 0`, this allows
  scale-to-zero after all shared pods are idle for `shared-idle-pod-expire-sec`.

Disabling shared admission:
- After restart, the scaler reloads task-to-pod bindings and continues discovering shared pods.
  Existing task requests and task-prefix cancellation continue using the original workers.
- New tasks run locally or on dedicated workers. Shared scale-up and the warm-pool minimum are disabled.
- The existing scale-down safety checks drain the pool to zero after tasks and retained results are removed
  and the idle timeout expires. The StatefulSet and Service remain owned by deployment.
- Clusters without a shared StatefulSet can run with shared admission disabled.
- Keep the scaler's `patch statefulsets/scale` permission while draining. Set only
  `shared-pool-enabled = false`; `worker-scaler.run` must remain enabled.

Worker task queries must return a valid JSON array, including `[]` for an empty
worker, within a 5-second deadline covering response headers and body. Empty,
`null`, invalid or stalled responses are query failures. A failed PodList skips
scaling; failed worker queries prevent deleting that pod's PVC.
