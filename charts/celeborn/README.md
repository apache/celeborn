<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Helm Chart for Apache Celeborn

[Apache Celeborn](https://celeborn.apache.org) is an intermediate data service for Big Data compute engines (i.e. ETL, OLAP and Streaming engines) to boost performance, stability, and flexibility. Intermediate data typically include shuffle and spilled data.

## Introduction

This chart will bootstrap an [Celeborn](https://celeborn.apache.org) deployment on a [Kubernetes](http://kubernetes.io) cluster using the [Helm](https://helm.sh) package manager.

## Requirements

Configure kubectl to connect to the Kubernetes cluster.

- [kubectl](https://kubernetes.io/docs/tasks/tools/install-kubectl)
- [Helm 3.0+](https://helm.sh/docs/using_helm/#installing-helm)

## Template rendering

When you want to test the template rendering, but not actually install anything. [Debugging templates](https://helm.sh/docs/chart_template_guide/debugging/) provide a quick way of viewing the generated content without YAML parse errors blocking.

There are two ways to render templates. It will return the rendered template to you so you can see the output.

- Local rendering chart templates

```shell
helm template --debug ../celeborn
```

- Server side rendering chart templates

```shell
helm install --dry-run --debug --generate-name ../celeborn
```

More details in [Helm Install](https://helm.sh/docs/helm/helm_install/).
The chart can be customized using the following [celeborn configurations](https://celeborn.apache.org/docs/latest/configuration/#important-configurations).
Specify parameters using `--set key=value[,key=value]` argument to `helm install`.

## Zone-aware worker replication

By default the chart deploys all workers in a single statefulset, and which zone a worker
lands in is whatever the scheduler decides. Pod-level spreading - `worker.affinity`, or a
topology spread constraint where the chart supports one - can balance that, but the balance is
re-derived on every scheduling decision: it holds while the constraint is satisfiable and
silently degrades when it is not, for example when one zone is out of capacity for the instance
type the workers need, or when several nodes are replaced at once.

Setting `worker.zoneAwareReplication.enabled` deploys one worker statefulset per zone
instead, which makes zone membership structural rather than emergent:

```yaml
worker:
  # Total across all zones; each zone gets ceil(replicas / zones) = 3.
  replicas: 9
  zoneAwareReplication:
    enabled: true
    zones:
      - name: us-east-1a
        nodeSelector:
          topology.kubernetes.io/zone: us-east-1a
      - name: us-east-1b
        nodeSelector:
          topology.kubernetes.io/zone: us-east-1b
      - name: us-east-1c
        nodeSelector:
          topology.kubernetes.io/zone: us-east-1c
```

This renders `celeborn-worker-us-east-1a`, `-1b` and `-1c`, each carrying a
`celeborn.apache.org/zone` label that is part of its statefulset selector. What it gives you:

- A zone's worker count is declared, not inferred, so it survives concurrent node churn and
  a full recreate.
- Each zone can be rolled, scaled or paused on its own, leaving the other zones serving.
- A worker's ordinal-to-zone mapping is stable, so its identity
  (`<pod>.<service>.<namespace>.svc.<cluster>.local`) implies its zone. That is what makes
  zone-pinned worker selection (see below) predictable.

Notes:

- `worker.replicas` is the total across zones; each zone deploys
  `ceil(worker.replicas / number of zones)`, so 5 replicas over 3 zones is 2 per zone (6
  total). Set `zones[].replicas` to size a zone explicitly, which is also the lever for
  running a zone short while its capacity is constrained.
- `zones[].nodeSelector` is merged over `worker.nodeSelector` and wins on conflicting keys;
  `zones[].affinity` replaces `worker.affinity` for that zone.
- All zones share one headless service, so the service and the pod monitor keep selecting
  workers in every zone. Only the statefulset selectors are zone-scoped.
- Per-zone `nodeSelector` already separates the zones physically, so a zone
  `topologySpreadConstraints` entry becomes redundant once this is enabled. A per-hostname
  spread or anti-affinity rule is still meaningful within a zone.

### Zone-aware replication is not zone-aware data placement

This only controls where worker pods run. It does not make a client prefer a worker in its
own zone: Celeborn allocates slots in the master, and the client-side view of which workers
are eligible comes from worker tags (`celeborn.tags.tagsExpr`, `celeborn.tags.enabled`), not
from pod topology. To keep shuffle traffic inside one zone, tag each worker with its zone and
have each application select its own zone's tag. Note that
`celeborn.client.reserveSlots.rackaware.enabled` does the opposite on purpose: it spreads a
partition's replicas across racks for durability.

### Migrating an existing release

The statefulset names change, so enabling this on a running release replaces
`<fullname>-worker` with the per-zone statefulsets. Every worker is recreated, and with it
its identity, so:

- Worker data on `hostPath` or `emptyDir` volumes does not survive.
- The master holds stale worker registrations until `celeborn.master.heartbeat.worker.timeout`
  elapses.
- In-flight shuffles fail.

Treat it as a maintenance-window change rather than a rolling update.

## Pod disruption budgets

Upgrading a node pool drains its nodes, and without a PodDisruptionBudget Kubernetes may evict
several workers at once - or two of three masters, which loses the Raft quorum and stops the
cluster until they come back. `master.podDisruptionBudget.enabled` and
`worker.podDisruptionBudget.enabled` add a `policy/v1` PodDisruptionBudget for the master
statefulset and for each worker statefulset, so an eviction that would take more pods down than
the budget allows waits until a replacement pod is Ready.

Each budget takes `minAvailable` or `maxUnavailable`. `minAvailable` wins when it is set;
otherwise the budget uses `maxUnavailable`, which defaults to 1.

Kubernetes counts a pod toward a disruption budget as soon as its `Ready` condition is true, and
the chart leaves readiness probes disabled by default. Without a readiness probe, a restarted
worker counts as healthy while Celeborn is still initializing or registering with the master,
and a restarted master counts as healthy before its RPC and Ratis process is serving, so a
second drain can start too early. On a Celeborn image that serves `/healthz`, pair the budgets
with `master.readinessProbe` and `worker.readinessProbe` (see
[Health probes](#health-probes)). Enabling `master.readinessProbe` with more than one master
requires `master.podManagementPolicy: Parallel`, which is immutable on an existing statefulset -
see [Readiness and pod management policy](#readiness-and-pod-management-policy).

With zone-aware replication, every zone's worker statefulset gets its own independent budget, so
with the default `maxUnavailable: 1` one worker per zone can be evicted at the same time (and a
single-worker zone can lose its only worker). Because a shuffle partition's primary and replica
can live on two of those workers in different zones, concurrent drains across zones can remove
both copies while applications are still reading them, causing shuffle fetch failures and stage
recomputation. When live shuffle data must survive maintenance, either serialize node drains one
zone at a time or use the worker decommission path (`worker.drain.enabled` with
`worker.drain.alwaysDecommission: true`, or decommissioning workers before draining - see
[Draining a worker before it is removed](#draining-a-worker-before-it-is-removed)).

A budget only applies to evictions. Deleting a pod, a rolling update and a scale-in from
`worker.autoscaling` do not go through it. It also holds a node drain for as long as the evicted
worker takes to come back: with `worker.drain.alwaysDecommission` that is the whole drain, so a
node upgrade can wait up to `celeborn.worker.decommission.forceExitTimeout` per worker, and
upgrade tooling with a shorter drain timeout may give up or force the eviction.

## Draining a worker before it is removed

Deleting a worker pod - by scaling in, rolling out, or draining its node - reaches Celeborn as
a `SIGTERM`. That never enters the decommission path, so the worker leaves with its shuffle data
and any application still reading from it loses that stage. Celeborn's safe drain is
`DECOMMISSION`, which waits for the worker's shuffle keys to expire (up to
`celeborn.worker.decommission.forceExitTimeout`, 6h by default) and is only reachable through
the worker's HTTP API.

This is worth having with a fixed replica count, not only with `worker.autoscaling` - any
rollout removes workers too.

`worker.drain.enabled` adds a `preStop` hook that calls it. The hook runs `files/worker-drain.sh`, shipped in the chart's
config map and mounted at `/opt/celeborn/drain/worker-drain.sh`; it takes `POD_NAME`,
`STS_NAME` and `WORKER_HTTP_PORT` from the environment, so the script itself is the same in
every zone. The hook must not decommission on a rolling update or a node
drain, or every pod replacement would block for hours, so it distinguishes the two: the
statefulset controller lowers `spec.replicas` *before* deleting pods on a scale-in, so a pod
whose ordinal is at or above the desired count is being removed for good and decommissions,
while any other pod shuts down gracefully and comes back. If the desired count cannot be read
the hook falls back to a graceful shutdown, so a broken lookup cannot stall a rollout.

This needs three things:

- `rbac.create: true`. The chart adds `get` on `statefulsets/scale` to the role when the
  drain is enabled; the hook reads the count with the pod's own service account.
- `celeborn.worker.graceful.shutdown.enabled: true`, so the non-scale-in path actually
  persists state and recovers on restart.
- `worker.terminationGracePeriodSeconds` above `celeborn.worker.decommission.forceExitTimeout`.
  This is an upper bound, not a wait: a graceful shutdown still finishes in
  `celeborn.worker.graceful.shutdown.timeout`, so a long grace period does not slow rollouts
  down.

The hook calls the worker over plain HTTP and sends no credentials, so it cannot reach a worker
with `celeborn.worker.http.ssl.enabled` or `celeborn.worker.http.auth.supportedSchemes` set. A
failed exit request falls through to `SIGTERM`, which on a scale-in would silently skip the
drain, so the chart refuses to render `worker.drain` together with either setting under
`celeborn`. It can only see what is set there: enabling TLS or authentication some other way,
such as an extra config file, still bypasses the drain.

A terminating pod is dropped from its headless service straight away, so a draining worker
would stop resolving the moment the drain starts, and clients still fetching from it would fail
with `UnknownHostException`. With the drain enabled the worker service therefore sets
`publishNotReadyAddresses: true`, keeping the worker's DNS record until the pod is gone.

It is off by default. Turn it on alongside `worker.autoscaling`, or leave it off and treat
scale-in as destructive, only letting it happen when the fleet is idle.

### When the worker's storage does not outlive the pod

Telling a scale-in from a rollout is only worth doing if a rollout can recover. Graceful
shutdown persists committed file metadata to `celeborn.worker.graceful.shutdown.recoverPath` and
recovers from it when the worker comes back - which needs both that path and
`celeborn.worker.storage.dirs` to survive the pod. On an `emptyDir`, or on instance-store disks
that are wiped when the node is replaced, neither does: the worker returns to empty disks, there
is nothing to recover, and the in-flight shuffles it was holding are lost.

`worker.drain.alwaysDecommission: true` drops the distinction and decommissions on
every termination, so a worker is never removed while an application still needs what is on it.
It also needs no Kubernetes API access, since it never reads the replica count, and the chart
leaves the `statefulsets/scale` rule out of the role.

What it costs:

- Rollouts and node drains wait for the drain as well, bounded by
  `celeborn.worker.decommission.forceExitTimeout` rather than
  `celeborn.worker.graceful.shutdown.timeout`. With `OrderedReady` a rollout drains each worker
  in turn, so budget accordingly.
- Anything that evicts a pod on a deadline shorter than the drain will still kill it mid-drain -
  a cluster autoscaler reclaiming a node, or a spot interruption with its two-minute notice.
  Make sure the node pool's own grace period is at least as long as you expect a drain to take,
  or accept that those paths behave as they did before.

#### Worked example: local NVMe through an `emptyDir`

A common shape for workers is to skip network storage entirely and write to the node's own NVMe
- an `emptyDir` mounted at `celeborn.worker.storage.dirs`, landing on the instance's local disks.
On AWS that means instance-store NVMe, and on a node OS that assembles those disks into one
array for container storage (Bottlerocket's local-storage setup, for instance) an `emptyDir`
lands on that array with no extra wiring. It is a reasonable choice: shuffle is a
write-heavy, short-lived, reproducible workload, so there is little reason to pay for network
volumes, per-volume throughput ceilings, or PVCs that pin an ordinal to one zone.

The catch is lifetime, and it is shorter than people expect. An `emptyDir` is deleted when the
pod leaves the node - not only when the node goes away. So both
`celeborn.worker.storage.dirs` and `celeborn.worker.graceful.shutdown.recoverPath`, if it sits
under the same mount, disappear on every pod replacement. Graceful shutdown still writes its
recovery database, and the replacement worker still starts up and re-registers, but it comes
back to empty disks and there is nothing to read the database against.

What that costs while jobs are running: a rolling update, a chart upgrade or a scale-in removes
a worker that is holding shuffle data for applications still running. Those fetches fail, and
since `celeborn.client.push.replicate.enabled` is `false` by default there is no second copy -
the engine recomputes the stages that produced the lost partitions. A rollout across a fleet of
workers can do this repeatedly, to whatever is running at the time.

So on ephemeral storage the drain is what keeps a running job's shuffle alive, and
`alwaysDecommission` is the setting that matters - the scale-in/rollout distinction is pointless
when neither can recover:

```yaml
worker:
  # Above celeborn.worker.decommission.forceExitTimeout (6h), so kubelet does not kill a
  # worker part-way through draining.
  terminationGracePeriodSeconds: 21900
  drain:
    enabled: true
    alwaysDecommission: true
  volumes:
    - name: celeborn-data
      emptyDir: {}
  volumeMounts:
    - name: celeborn-data
      mountPath: /celeborn-data/disk0
celeborn:
  celeborn.worker.storage.dirs: /celeborn-data/disk0:disktype=SSD
  celeborn.worker.graceful.shutdown.enabled: true
```

A worker then stays up until the applications holding data on it are finished, and only then
exits - so no running job loses its shuffle to a deployment.

Note that an `emptyDir` needs no `chown` init container, unlike the `hostPath` volumes the chart
mounts by default: Kubernetes applies `worker.podSecurityContext.fsGroup` to it, so the worker
can write to the mount as it is.

One thing to expect when first enabling the drain: the script is shipped in the config map that
master and worker share, so adding it changes the `celeborn.apache.org/conf-hash` annotation on
both and the masters roll as well.

Two things this still does not cover. Losing the node itself - a spot interruption, or a node
autoscaler consolidating - destroys the disks whatever the pod does, and gives less time than a
drain needs; set the node pool's grace period to at least the drain you expect, and treat the
remainder as accepted risk. And if you want a rollout to genuinely recover rather than wait,
storage has to outlive the pod: a `hostPath` on the NVMe mount for both `storage.dirs` and
`recoverPath` survives a pod restart on the same node, though nothing survives the node being
replaced, and a `hostPath` gives the scheduler no reason to put the pod back where its data is.

## Keeping a worker's identity across a restart

Graceful shutdown (`celeborn.worker.graceful.shutdown.enabled`) lets a worker restart without
losing the shuffle data it holds: it persists the metadata of its committed files to
`celeborn.worker.graceful.shutdown.recoverPath` on the way down, recovers it on the way back up,
and clients retry their fetches against the restarted worker. That only works if the worker
comes back as the *same* worker. Celeborn identifies a worker by its host together with its
rpc, push, fetch and replicate ports, and clients address the shuffle data they read by that
host and fetch port.

On Kubernetes two parts of that do not hold by default:

- `celeborn.worker.rpc.port`, `celeborn.worker.push.port`, `celeborn.worker.fetch.port` and
  `celeborn.worker.replicate.port` all default to `0`, a random free port (and so does
  `celeborn.worker.internal.port` when `celeborn.internal.port.enabled` is `true`, which
  `Worker` also requires to be non-zero under graceful shutdown). A restarted worker registers
  with new ports, its recovered state is orphaned, and clients keep reconnecting to the old
  fetch port until they give up.
- `celeborn.worker.graceful.shutdown.recoverPath` defaults to `<tmp>/recover`, under
  `java.io.tmpdir` in the container, which is gone after the restart it was written for.

`worker.recovery.enabled: true` fixes both. It pins the four worker ports (plus
`celeborn.worker.internal.port` when `celeborn.internal.port.enabled` is `true`) from
`worker.recovery.ports`, declares them as named container ports on every worker statefulset and
as ports on the worker service, and validates the effective ports after applying `celeborn`
overrides. All active ports must be distinct integers: RPC and internal RPC accept `1024-65535`,
`celeborn.worker.http.port` accepts `1024-65534`, and push, fetch and replicate accept `1-65535`.
For the latter three, use `1024` or higher for a non-root worker unless its container can bind
privileged ports.

The chart sets `recoverPath` to
`worker.recovery.recoverPath`, or derives `recover` under the first writable per-worker storage
mount in `worker.volumeMounts` (preferring persistent mounts such as
`worker.volumeClaimTemplates`, `hostPath`, or a shared `persistentVolumeClaim`/`nfs` volume
isolated per pod via `volumeMounts[].subPathExpr` referencing an env var populated from
`metadata.name`, and skipping read-only mounts, non-storage volumes such as `configMap` and
`secret`, inline `csi` ephemeral volumes, and shared `persistentVolumeClaim`/`nfs` volumes
without per-pod `subPathExpr` isolation). Because `celeborn-defaults.conf` is shared across all
workers, do not point `recoverPath` at a shared PVC or NFS mount without per-pod isolation; use
`worker.volumeClaimTemplates`, isolate the mount with `subPathExpr` (for example `$(POD_NAME)`
with `POD_NAME` from `valueFrom.fieldRef.fieldPath: metadata.name` in `worker.env` or
`worker.drain.enabled: true`), or set `worker.recovery.recoverPath` explicitly on per-worker
storage. The per-pod directory on a shared volume must be writable by the worker UID or group:
use `fsGroup` if the storage driver supports it, or provision the directory with those permissions.
The chart's chown init container does not set ownership on the shared PVC. A port or `recoverPath`
already set under `celeborn` takes precedence. Recovery is off by default, so existing releases
keep their current behaviour.

```yaml
celeborn:
  celeborn.worker.graceful.shutdown.enabled: true
worker:
  # Above celeborn.worker.graceful.shutdown.timeout (600s by default), or kubelet kills the
  # worker part-way through its graceful shutdown.
  terminationGracePeriodSeconds: 720
  recovery:
    enabled: true
```

Things to keep in mind:

- The recovery database is only as durable as the volume it is on. On a `hostPath` it survives
  a pod restart on the same node, on a persistent volume from `worker.volumeClaimTemplates` it
  follows the pod, and on an `emptyDir` it is lost with the pod - see
  [When the worker's storage does not outlive the pod](#when-the-workers-storage-does-not-outlive-the-pod).
- Fixed ports are per pod, so with `worker.hostNetwork: true` two workers cannot share a node.
  The default `worker.affinity` already keeps them apart.
- The host is the other half of a worker's identity. With the default
  `celeborn.network.bind.preferIpAddress: true` a worker registers by its pod IP, which changes
  when the pod is recreated; see the
  [Celeborn on Kubernetes](https://celeborn.apache.org/docs/latest/deploy_on_k8s/) documentation
  for registering by host name instead.
- Clients retry fetches while a worker restarts. Raise
  `celeborn.client.fetch.maxRetriesForEachReplica` and `celeborn.data.io.retryWait` on the
  client side to cover how long a worker restart takes in your cluster.

## Autoscaling workers with KEDA

`worker.autoscaling` creates a [KEDA](https://keda.sh) `ScaledObject` for each worker
statefulset. With zone-aware replication enabled that is one per zone, so each zone scales
on its own load - which is what you want when applications are pinned to a zone, because
their load is genuinely uneven across zones.

The chart ships two triggers on by default - disk and off-heap memory, the two resources whose
exhaustion takes a worker out of service - and an opt-in third on active slots, all querying
metrics the worker already exports. Point them at a Prometheus-compatible endpoint and they work
as they are:

```yaml
worker:
  terminationGracePeriodSeconds: 21900   # see "Draining a worker before it is removed"
  drain:
    enabled: true
  autoscaling:
    enabled: true
    prometheusAddress: http://prometheus.monitoring.svc.cluster.local:9090
    maxReplicaCount: 6
    window: 5m
```

With the drain enabled the chart paces scale-in on its own - see
[Pacing scale-in](#pacing-scale-in).

**Disk usage** is the signal that bites first, since a worker that fills up stops accepting
pushes. It scales on the average use of the statefulset's disks, as a fraction of Celeborn disk
capacity:

```promql
avg((1 - (metrics_DeviceCelebornHealthyFreeBytes_Value{...}
           or metrics_DeviceCelebornFreeBytes_Value{...})
        / ((metrics_DeviceCelebornEffectiveCapacityBytes_Value{...} > 0)
           or metrics_DeviceCelebornTotalBytes_Value{...}))
    and on (instance) metrics_IsDecommissioningWorker_Value{...} == 0)
```

It uses `metricType: Value`, because a ratio must not be divided across replicas.

The average, not the fullest disk, because shuffle files never move to a worker added later: the
fullest disk only empties when its application ends. A long application that filled the first
workers before a scale-out would keep `max` above the threshold however many workers join, and the
statefulset would climb to `maxReplicaCount`. New, empty workers do bring the average down. A full
disk is still protected by `celeborn.worker.storage.disk.reserve.size`: the worker stops writing
to it and the master stops offering its slots. `worker.autoscaling.diskUsage.aggregation: max`
scales on the fullest disk instead.

Each device's free bytes are divided by its own effective capacity: the `capacity=` of each of
its storage dirs, bounded by the filesystem's size less the disk reserve. That is the figure the
free bytes count down from, so an empty device reads 0 whatever its caps. Workers that do not
export `DeviceCelebornEffectiveCapacityBytes` yet fall back to `DeviceCelebornTotalBytes`, the
filesystem's size. That overstates use on a capped disk - a 600Gi capacity on a 1.7Ti disk reads
as 65% used while empty, and holds the statefulset at that size - so upgrade the workers before
relying on this trigger with `capacity=` below the disk size.

Only healthy disks count as free. A disk that hangs or fails stops having its free space
refreshed, so `DeviceCelebornFreeBytes` keeps its last healthy value, and one hung empty disk
next to a full one would read as 50% used - low enough to scale in at the default threshold
although nothing is writable. `DeviceCelebornHealthyFreeBytes` leaves out disks that are not
healthy while their capacity stays in the denominator, so a failed disk counts as full until it
recovers. Workers that do not export it yet fall back to `DeviceCelebornFreeBytes`.

This trigger is also the slot utilization target. Celeborn sizes a disk's slot capacity from
its space - `maxSlots = totalSpace / estimatedPartitionSize` in `WorkerInfo` - so slots and
bytes fill in step, and `activeSlots / maxSlots` reduces to the disk fraction above. A slot
percentage could not be computed anyway: `maxSlots` lives in the master's `DiskInfo` and no
metric exports it.

**Active slots** is the raw count, as a leading signal: slots are allocated when a stage starts,
before its data is written, so it moves before disk usage does. It is off by default, because
its target is a number of slots per worker that depends on the workers' disks and the estimated
partition size, so no default fits every fleet:

```yaml
worker:
  autoscaling:
    activeSlots:
      enabled: true
      threshold: "2000"   # slots one worker should hold
```

```promql
sum(metrics_ActiveSlotsCount_Value{...} and on (instance) metrics_IsDecommissioningWorker_Value{...} == 0)
```

It uses `metricType: AverageValue`: a count, so KEDA divides it by the replica count and
compares the result with the per-worker threshold. A draining worker still counts in that
replica count while its slots are left out of the sum, so the figure reads slightly low during
a drain.

**Off-heap memory** is the other way a worker takes itself out of service: it stops accepting
pushes at `celeborn.worker.directMemoryRatioToPauseReceive` (0.85) and replication at 0.95.
`DirectMemoryUsageRatio` is `memoryUsage / maxDirectMemory`, so it is already a fraction of
`CELEBORN_WORKER_OFFHEAP_MEMORY`:

```promql
max(metrics_DirectMemoryUsageRatio_Value{...} and on (instance) metrics_IsDecommissioningWorker_Value{...} == 0)
```

Also `metricType: Value`. Keep the threshold below 0.85 so capacity arrives before pushes
pause; the 0.70 default leaves the gap between scaling out and throttling.

All built-in triggers exclude decommissioning workers. A worker that is draining still holds its
disk and its slots for as long as it takes, and counting it would have the fleet scale out to
replace capacity it has not released yet.

Every threshold must be at least 0.001, and anything smaller fails the render: KEDA keeps a
trigger's target in whole milli-units, so a smaller one becomes zero, which Kubernetes rejects as
an HPA target - stopping every trigger of the ScaledObject, not just that one.

Disable any of them with `diskUsage.enabled: false`, `memoryUsage.enabled: false` or
`activeSlots.enabled: false`, and add your own with `worker.autoscaling.triggers`, which are
appended to the built-in ones and rendered through `tpl` against the zone's context, so
`{{ .zone.name }}` resolves per zone.

### Smoothing out spikes

By default the built-in triggers read each gauge's instant value. Off-heap memory in particular
moves in bursts - a stage's pushes can take a worker close to the pause threshold for seconds -
and a scale-out on such a spike adds a worker that the paced scale-in then keeps for an hour or
more. `worker.autoscaling.window` averages every gauge the built-in triggers read over a PromQL
range instead:

```yaml
worker:
  autoscaling:
    window: 5m
```

```promql
max(avg_over_time(metrics_DirectMemoryUsageRatio_Value{...}[5m]) and on (instance) ...)
```

The window must be a positive PromQL duration, such as `5m` or `1m30s`; anything else fails
the render. Choose a window of several scrape intervals, so each average covers enough samples. The
decommission check is not averaged: a worker drops out of the triggers as soon as its drain
starts. A window delays the reaction to sustained load by up to its own length, which matters
little next to the time a new worker takes to start.

### Several clusters, one Prometheus

The built-in queries select on `role="Worker"`, the release namespace and the pod names of the
statefulset they scale, so several Celeborn releases in one Kubernetes cluster can share one
Prometheus - or one namespace - without scaling on each other's workers.

That selector cannot tell Kubernetes clusters apart. Two clusters running the same release in
the same namespace produce the same pod names, and a central Prometheus, Mimir or Thanos holding
both would have each cluster scale on the other's load. Add the label your collector stamps on
each cluster's series:

```yaml
worker:
  autoscaling:
    extraSelector: cluster="prod"
```

It is appended to every built-in selector, the decommission check included. It does not touch
`worker.autoscaling.triggers`; put the same matcher in those yourself.

### Other metrics

Celeborn exports gauges as `metrics_<Name>_Value` and counters as `metrics_<Name>_Count`. Other
metrics worth scaling on are `ActiveShuffleSize` and `ActiveShuffleFileCount` (data held),
`ActiveSlotsCount` (slots allocated), and `IsHighWorkload` / `PausePushDataStatus` (the worker
is already in trouble).

`worker.zoneAwareReplication.metricsLabel` passes the zone into `celeborn.metrics.extraLabels`
so the worker stamps it on everything it emits. The built-in queries do not use it - a `zone`
label says nothing about which release a worker belongs to - but it is there for queries of your
own. `role="Worker"` matters too: masters report the device gauges for whichever volume holds
the Ratis directory.

### Floors, scaling to zero and the drain

`minReplicaCount` defaults to the statefulset's own replica count, so a zone never scales
below the size it was deployed at unless you set it explicitly.

Scaling to zero bypasses the scale-in pacing below. Once every trigger is inactive for
`cooldownPeriod` (300 seconds by default), KEDA sets the statefulset straight to zero rather
than going through the HPA, so neither the stabilization window nor the one-pod policy applies.
Under the default `OrderedReady` pod management the statefulset then deletes its pods one at a
time, highest ordinal first, and each drains as soon as the one before it is gone. With
`worker.podManagementPolicy: Parallel` it deletes them all at once, so every remaining worker
starts draining together - see
[Readiness and pod management policy](#readiness-and-pod-management-policy). If you need paced
drains, keep `minReplicaCount` at 1 or more.

Scaling to zero also needs a trigger that does not come from the workers. The built-in queries read
metrics the statefulset's own workers emit, so once the last one is gone they return nothing and
KEDA has no signal to scale back up on. The chart refuses `minReplicaCount: 0` unless
`worker.autoscaling.triggers` has an entry - a `cron` schedule, or a query on something outside
the workers such as pending Spark executors. It cannot tell what that trigger reads, so make
sure it is one that still fires with no workers running.

Enable `worker.drain` as well. Scaling in deletes worker pods, and without the drain those
workers leave with shuffle data an application may still need - see
[Draining a worker before it is removed](#draining-a-worker-before-it-is-removed).

Three properties of this fleet are worth sizing for. Scaling out is slow: a new worker
usually needs a new node, and it starts with no shuffle data on it, so autoscaling answers
sustained load changes rather than bursts. Scaling in always removes the highest ordinal,
which is not necessarily the least busy worker. And while a worker drains, its statefulset
cannot grow - so a scale-in decided at low load leaves that zone one worker short until the
drain finishes.

### Pacing scale-in

For that reason, with `worker.drain.enabled` and no `behavior.scaleDown` set, the chart paces
scale-in as slowly as the HPA allows:

```yaml
scaleDown:
  stabilizationWindowSeconds: 3600   # act on the highest recommendation of the past hour
  policies:
    - type: Pods
      value: 1
      periodSeconds: 1800            # then remove at most one worker per 30 minutes
```

Both are the HPA's upper limits for those fields. A zone four replicas above its floor takes
about two and a half hours to reach it. This pacing covers scale-in down to `minReplicaCount`
of 1 or more; the final step to zero is KEDA's and skips it - see
[Floors, scaling to zero and the drain](#floors-scaling-to-zero-and-the-drain). Set `behavior.scaleDown` to replace this; a
`behavior.scaleUp` of your own leaves it in place. Without the drain the chart adds no default,
and the HPA's own five-minute scale-down window applies.

### Helm and the autoscaler both own `replicas`

The chart keeps rendering `spec.replicas`, so a fresh install starts at the size you asked
for rather than at one. The cost is that anything reconciling the rendered manifest will fight
KEDA over that field.

A plain `helm upgrade` is included in that: its three-way merge patches a KEDA-scaled replica
count back to the chart's value, and with `OrderedReady` the controller then removes the excess
ordinals one at a time, waiting for each to terminate - which is slow once `worker.drain` is
enabled, and slower again with `alwaysDecommission`. Keep `worker.replicas` in step with where
KEDA has settled, or pass `--set worker.replicas=<current>` when upgrading.

For a continuous-delivery tool, tell it to ignore the field - in Argo CD, `ignoreDifferences`
on `/spec/replicas` for the worker statefulsets, with `RespectIgnoreDifferences=true`.

### KEDA or the master's scale manager, not both

Celeborn's master can also scale workers itself, through a scale manager set in
`celeborn.scale.manager.class` (CIP-13). It writes the same `replicas` field, so the chart refuses
to render a ScaledObject when that class is set. Use one or the other.

The two share their disk measure. `DeviceCelebornHealthyFreeBytes` and
`DeviceCelebornEffectiveCapacityBytes`, the disk trigger's numerator and denominator, are computed
the same way as the usable space and capacity in the worker's scale metric collector: free space on
healthy disks only, over the capacity of all of them.

### Scaled-in workers keep their volumes

A statefulset keeps the PVCs of a pod it scales in, by Kubernetes default. With PVC-backed
worker storage (`worker.volumeClaimTemplates`), every scale-in leaves that worker's volumes
behind, still billed and holding expired shuffle data, until someone deletes them. Set
`worker.persistentVolumeClaimRetentionPolicy` to have Kubernetes delete them on scale-in while
keeping them when the statefulset itself is deleted:

```yaml
worker:
  persistentVolumeClaimRetentionPolicy:
    whenScaled: Delete
    whenDeleted: Retain
```

A rolling restart is not a scale-in, so a restarted worker still finds its volumes. Empty, the
default, leaves the Kubernetes default (`Retain` for both).

## Health probes

Both the master and the worker serve `GET /healthz` on their HTTP port, returning `200` when the
process can serve and `503` when it cannot. The chart wires probes to that endpoint through
`master.startupProbe`, `master.livenessProbe`, `master.readinessProbe` and the matching `worker.*`
values. Each value is a complete Kubernetes probe object, passed through as it is.

All probes are off by default. `/healthz` was added after Celeborn 0.7.0, the release the chart
deploys by default, so probes pointed at it would never pass against that image: workers would
stay NotReady and masters would be restarted. Enable them only with an image that serves
`/healthz`.

With such an image, a working setup looks like this:

```yaml
master:
  podManagementPolicy: Parallel   # immutable - see "Readiness and pod management policy"
  startupProbe:
    httpGet:
      path: /healthz
      port: metrics
    periodSeconds: 10
    timeoutSeconds: 5
    failureThreshold: 30
  livenessProbe:
    httpGet:
      path: /healthz
      port: metrics
    periodSeconds: 10
    timeoutSeconds: 5
    failureThreshold: 6

worker:
  readinessProbe:
    httpGet:
      path: /healthz
      port: metrics
    initialDelaySeconds: 10
    periodSeconds: 10
    timeoutSeconds: 5
    failureThreshold: 3
```

The reasoning behind that shape:

- The master check is shallow - it reports healthy once the master HTTP service is up - so it is
  safe to restart on. Pair the liveness probe with a startup probe, which holds it off while a
  master waits for the DNS records of its peers; that can take a while if one replica is slow to
  be scheduled. The startup probe allows `failureThreshold` x `periodSeconds` - 300s above.
- The worker readiness check is the reason the probes exist: it reports healthy only after the
  worker has finished initializing and registered with the master, which stops a rolling update
  from moving on to the next worker while the previous one still rejects traffic.
- Leave the worker liveness probe off. Worker `/healthz` fails while the worker is not registered
  with the master, so a liveness probe on it would restart every worker in the cluster during a
  master outage or failover. If one is wanted, use a `tcpSocket` check on the RPC port.

### Parked workers and rolling updates

A worker parked with `DecommissionThenIdle` reports state `Idle`, which `/healthz` treats as not
serving, because the master does not schedule to an `Idle` worker either. Its pod therefore stays
NotReady and a rolling update will not advance past that ordinal. Recommission parked workers
before upgrading.

Setting `worker.readinessProbe: null` does not unblock a rollout that a parked worker is already
holding. It changes only the pod template: the parked pod keeps the probe it was created with,
and with the default `OrderedReady` policy the controller waits for that pod to become Ready
before it updates anything. Either recommission the worker, so its readiness returns, or delete
its pod, so the statefulset recreates it from the current template.

### Readiness and pod management policy

The master and worker statefulsets leave `podManagementPolicy` unset, which means
`OrderedReady`: no replica is created until the previous one is ready. A master does not start
serving until the DNS records of all master replicas resolve, so a ready-gated master-0 would wait for a master-1 that the
statefulset controller will not create until master-0 is ready. A startup probe gates readiness
as much as a readiness probe does - a container is not ready until its startup probe passes - so
the chart refuses to render `master.startupProbe` or `master.readinessProbe` with more than one
master unless `master.podManagementPolicy` is `Parallel`.

Worker readiness has no such cycle - workers wait on master DNS, not on each other - but under
`OrderedReady` it does serialize a cold start, since each worker is created only after the
previous one has registered. Set `worker.podManagementPolicy: Parallel` to start them all at
once; rolling updates stay gated by readiness either way. With zone-aware replication the policy
applies to every zone's statefulset.

`podManagementPolicy` is immutable. Changing it on an existing release makes `helm upgrade` fail,
and the statefulset - each zone's, with zone-aware replication - has to be deleted with
`--cascade=orphan` and re-applied first.

The master headless service always sets `publishNotReadyAddresses: true`. This is
required rather than cosmetic: a headless service only publishes the per-pod DNS record of a pod
once it is ready, and both the startup wait and `celeborn.master.endpoints` address masters by
those per-pod names, so a ready-gated master would withhold the very record its peers wait for.
The worker service sets it whenever `worker.startupProbe` or `worker.readinessProbe` is set, to
keep DNS and endpoints behaving as they did before readiness was gated, so that a worker
recovering from deregistration stays addressable. It also sets it when `worker.drain` is enabled -
see [Draining a worker before it is removed](#draining-a-worker-before-it-is-removed).

## S3 storage tier

Set `s3.enabled`, `s3.dir` and `s3.region` to let masters and workers store shuffle data in
S3. The chart writes `celeborn.storage.s3.dir` and `celeborn.storage.s3.endpoint.region`, and
adds `S3` to `celeborn.storage.availableTypes`. The types it starts from are that key, or the
deprecated `celeborn.storage.activeTypes`, as set in `celeborn`, else `HDD`. The `s3` values
take precedence over S3 keys set directly in `celeborn`. The chart fails to render without
`s3.dir` or `s3.region`, or when `s3.dir` is a path Celeborn would reject: Celeborn would
otherwise log an error and start with S3 disabled.

```yaml
s3:
  enabled: true
  dir: s3a://my-bucket/celeborn
  region: us-east-1
serviceAccount:
  create: true
  name: celeborn
  # IRSA only. Not needed with EKS Pod Identity, which binds the role to the service account name.
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::111122223333:role/celeborn-s3
```

- The image must be built with `-Paws`, which adds hadoop-aws, the AWS SDK and the S3
  multipart uploader.
- Credentials come from the pods' AWS identity. With EKS Pod Identity, associate an IAM role
  with `serviceAccount.name`. With IRSA, set the role in `serviceAccount.annotations`. The role
  needs object read, write, delete and multipart-upload access under `s3.dir`, and list access
  on the bucket. The master uses it too, to remove expired shuffle data.
- Workers only set up the tier. A job writes to S3 when its client sets
  `celeborn.storage.availableTypes`, `celeborn.storage.s3.dir` and
  `celeborn.storage.s3.endpoint.region` (for Spark, with the `spark.` prefix). Its executors
  read S3 partitions directly, so they need read access as well.

## ADLS Gen2 storage

The `adls` values make Azure Data Lake Storage Gen2 a storage tier of the cluster. ADLS Gen2 goes
through the Hadoop ABFS connector, so Celeborn treats it as the `HDFS` storage type with an
`abfss://` directory. The image needs `hadoop-azure`: official releases built with `-Pazure`
(starting with `1.0.0`) include it, or you can use a custom image built with `-Pazure`. The
chart's default image (`apache/celeborn:0.7.0`) predates `-Pazure` packaging, so set `image.tag`
(and `image.repository` if using a custom build) explicitly.

```yaml
image:
  # Use an official release built with -Pazure (1.0.0 or later) or a custom -Pazure image.
  # The chart's default image (apache/celeborn:0.7.0) does not include hadoop-azure.
  repository: apache/celeborn
  tag: <1.0.0-or-custom-tag>

adls:
  enabled: true
  dir: abfss://<container>@<account>.dfs.core.windows.net/celeborn
  auth:
    type: managedIdentity
    managedIdentity:
      tenantId: <Azure tenant ID>
      clientId: <client ID of the managed identity>
```

The chart sets `celeborn.storage.hdfs.dir`, adds `HDFS` to `celeborn.storage.availableTypes`
(keeping the types already configured, `HDD` by default), and renders the authentication settings
for the storage account hostname in `adls.dir` (both standard `<account>.dfs.core.*` and Azure DNS
zone `<account>.z<N>.dfs.storage.azure.net` endpoints). It fails to render when `adls.dir` is not
a valid ADLS Gen2 `dfs` URI or container name. The storage account must have hierarchical
namespace enabled, and the identity needs the `Storage Blob Data Contributor` role on the
container.

Because ADLS Gen2 shares `StorageInfo.Type.HDFS` and `celeborn.storage.hdfs.dir` with HDFS, a
cluster cannot run HDFS and ADLS Gen2 as separate tiers at the same time. If
`celeborn.storage.hdfs.dir` is already set in `celeborn` to a different URI, the chart fails to
render rather than silently replacing it. Switching an existing cluster from HDFS (or another
`celeborn.storage.hdfs.dir`) to ADLS Gen2 requires an idle cluster with no in-flight shuffles
referencing old HDFS locations, matching client configuration (see below), and removing or
updating the existing `celeborn.storage.hdfs.dir` in `celeborn` before enabling `adls`.

Two authentication types are supported, and neither puts a secret in the ConfigMap:

- `managedIdentity` uses hadoop-azure's `MsiTokenProvider`, which gets tokens from the instance
  metadata endpoint, so the identity must be assigned to the nodes the pods run on. On the
  bundled Hadoop 3.3.6, `MsiTokenProvider` requires both `adls.auth.managedIdentity.tenantId` and
  `adls.auth.managedIdentity.clientId` (even when using a system-assigned identity, where
  `clientId` is that identity's client/application ID), rendered as account-scoped
  `fs.azure.account.oauth2.msi.tenant.<host>` and `fs.azure.account.oauth2.client.id.<host>`.
  Kubernetes workload identity needs hadoop-azure's `WorkloadIdentityTokenProvider`, which is not
  in the Hadoop version Celeborn ships.
- `credentialProvider` sets `fs.azure.account.auth.type.<host>=SharedKey` and ensures
  `adls.auth.credentialProvider.path` is present in `hadoop.security.credential.provider.path`
  (preserving any preexisting ordered comma-separated provider chain and appending only missing
  entries without duplicates). Store the account key in a Hadoop credential store
  (`hadoop credential create fs.azure.account.key.<host> -provider <path>`), and mount it into
  masters and workers with `master.volumes`/`master.volumeMounts` and
  `worker.volumes`/`worker.volumeMounts`.

The chart refuses `celeborn.hadoop.fs.azure.account.key` and
`celeborn.hadoop.fs.azure.account.key.*` in `celeborn` while `adls` is enabled, because the
default redaction rules do not mask them.

Spark jobs read shuffle files from ADLS directly, and executors only initialize the HDFS/ABFS
`FileSystem` when `spark.celeborn.storage.hdfs.dir` is configured. Configure the Spark application
with `hadoop-azure` on the classpath, `spark.celeborn.storage.availableTypes` including `HDFS`,
`spark.celeborn.storage.hdfs.dir` set to the same `abfss://` URI as `adls.dir`, and matching
`spark.celeborn.hadoop.fs.azure.*` authentication settings. When using `credentialProvider`, also
set `spark.celeborn.hadoop.hadoop.security.credential.provider.path` and make the credential store
available at that path in the Spark executors (for example by mounting the store via the executor
pod template or a Kubernetes Secret volume). See the ADLS Gen2 example under
[Spark Configuration](../../README.md#spark-configuration) in the main README for the full client
properties. Each append to ADLS is a network round trip, so raise
`celeborn.worker.flusher.hdfs.threads` and `celeborn.worker.flusher.hdfs.buffer.size` in
`celeborn` well above their defaults; see the [main README](../../README.md) for details.

## Documentation

For additional details on deploying the Celeborn Kubernetes Helm chart, please refer to the [Celeborn on Kubernetes](https://celeborn.apache.org/docs/latest/deploy_on_k8s/) documentation.
