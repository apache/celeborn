---
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

# Deploy Celeborn on Azure Kubernetes Service (AKS)

This guide adds AKS-specific advice to [Deploy Celeborn on Kubernetes](deploy_on_k8s.md). It covers:

- a node pool layout that keeps shuffle data away from nodes that can be evicted,
- preparing local NVMe or temporary SSD disks for workers,
- installing Celeborn with the Helm chart,
- optionally using Azure Data Lake Storage (ADLS) Gen2 as remote shuffle storage,
- Spark client settings and the tuning that matters in practice.

The commands use the Azure CLI (`az`), `kubectl` and `helm`. Replace values in angle brackets with your own.

## Node Pool Layout

Celeborn workers hold shuffle data for running applications, so put them on nodes that are not evicted. Spark
executors, on the other hand, are a good fit for Spot nodes: with Celeborn, the shuffle output of a lost executor
stays on the workers and does not have to be recomputed (see [Fault Tolerant](developers/faulttolerant.md)).

A typical layout:

| Node pool | Priority | Disks | Runs |
|---|---|---|---|
| `system` | Regular | OS disk | System pods |
| `celeborn` | Regular (not Spot) | Local NVMe (for example the Lsv3 / Lasv3 series) or a VM size with a local temporary SSD | Celeborn masters and workers |
| `spark` | Spot or regular | Any | Spark driver and executors |

Keep the cluster autoscaler off for the `celeborn` pool, or make sure it never removes a node that hosts a worker:
scaling a worker node down loses its shuffle data, unless the workers are drained first (see
[Decommissioning](decommissioning.md)).

Example:

```shell
az aks nodepool add -g <resource-group> --cluster-name <cluster> -n celeborn \
  --node-count 3 --node-vm-size <vm-size-with-local-nvme-or-temp-ssd> \
  --labels pool=celeborn --node-taints celeborn=true:NoSchedule --mode User

az aks nodepool add -g <resource-group> --cluster-name <cluster> -n spark \
  --node-count 3 --node-vm-size <vm-size> --labels pool=spark --mode User \
  --priority Spot --eviction-policy Delete --spot-max-price -1
```

AKS adds the taint `kubernetes.azure.com/scalesetpriority=spot:NoSchedule` to Spot nodes, so Spark pods need a
matching toleration (see [Spark Client Settings](#spark-client-settings)).

## Prepare Local Disks

How local disks show up depends on the VM size:

- **Temporary SSD** (VM sizes with a `d` in the name, for example `Standard_D16ds_v5`): AKS formats it and mounts it
  at `/mnt` on the node. You can use a directory under `/mnt` directly as a `hostPath` volume.
- **Local NVMe** (for example the Lsv3 series): the disks are attached as raw block devices (`/dev/nvme*n1`) and
  are not formatted or mounted. You need to format and mount them yourself, for example with a privileged DaemonSet
  that runs on the Celeborn nodes.

Both kinds of disk are ephemeral: their contents are lost when the VM is deallocated, resized or re-imaged, which is
acceptable for shuffle data.

Check which devices a node has before formatting anything. Some VM sizes expose the OS disk as an NVMe device too, so
never format a device that has partitions or is mounted. The following DaemonSet is a starting point that only
formats NVMe devices with no filesystem, no partitions and no mount point, and mounts them at `/mnt/disk1`,
`/mnt/disk2`, ...:

```yaml
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: celeborn-disk-setup
  namespace: kube-system
spec:
  selector:
    matchLabels: {app: celeborn-disk-setup}
  template:
    metadata:
      labels: {app: celeborn-disk-setup}
    spec:
      nodeSelector: {pool: celeborn}
      tolerations: [{operator: Exists}]
      hostPID: true
      containers:
      - name: setup
        image: ubuntu:24.04
        securityContext: {privileged: true}
        command: ["/bin/bash", "-c"]
        args:
        - |
          set -euo pipefail
          H="nsenter -t 1 -m -u -i -n --"
          i=0
          for dev in $($H lsblk -dnpo NAME,TYPE | awk '$2=="disk" && $1 ~ /nvme/ {print $1}'); do
            # Skip devices that have partitions or are in use (for example an NVMe OS disk).
            [ "$($H lsblk -nro NAME "$dev" | wc -l)" -gt 1 ] && continue
            [ -n "$($H lsblk -nro MOUNTPOINT "$dev")" ] && continue
            i=$((i+1)); mnt=/mnt/disk$i
            # ext4 tools ship with both Ubuntu and Azure Linux node images.
            $H blkid "$dev" >/dev/null 2>&1 || $H mkfs.ext4 -F -q -m 0 "$dev"
            $H mkdir -p "$mnt"
            $H findmnt "$mnt" >/dev/null || $H mount -o noatime "$dev" "$mnt"
          done
          echo "prepared $i disk(s)"; sleep infinity
        resources:
          requests: {cpu: 10m, memory: 16Mi}
```

The mounts are not persisted in `/etc/fstab`; the DaemonSet mounts the disks again after a node reboot, so start
workers only when it is running (for example with an init container that waits for the mount point).

## Install Celeborn

Build an image as described in [Deploy Celeborn on Kubernetes](deploy_on_k8s.md), push it to a registry that the
cluster can pull from (for example Azure Container Registry attached with `az aks update --attach-acr`), and install
the chart with a values file such as:

```yaml
image:
  registry: <registry>.azurecr.io
  repository: celeborn
  tag: <tag>

celeborn:
  celeborn.worker.storage.dirs: /mnt/disk1:disktype=SSD:capacity=<size>Gi

master:
  replicas: 3
  nodeSelector: {pool: celeborn}
  tolerations: [{key: celeborn, operator: Equal, value: "true", effect: NoSchedule}]

worker:
  replicas: 3
  nodeSelector: {pool: celeborn}
  tolerations: [{key: celeborn, operator: Equal, value: "true", effect: NoSchedule}]
  resources:
    requests: {cpu: "<cpu>", memory: <memory>Gi}
  env:
  # Overriding `worker.env` replaces the whole default list, so keep CELEBORN_NO_DAEMONIZE.
  - name: CELEBORN_NO_DAEMONIZE
    value: "true"
  - name: CELEBORN_WORKER_MEMORY
    value: 8g
  - name: CELEBORN_WORKER_OFFHEAP_MEMORY
    value: 32g
  volumeMounts:
  - name: disk1
    mountPath: /mnt/disk1
  volumes:
  - name: disk1
    hostPath:
      type: Directory
      path: /mnt/disk1
```

For the temporary SSD, use a directory such as `/mnt/celeborn` with `type: DirectoryOrCreate` instead.

```shell
helm install celeborn ./charts/celeborn -n celeborn --create-namespace -f values-aks.yaml
```

Things to watch out for:

- Helm replaces lists instead of merging them. If you override `master.env` or `worker.env`, copy every entry you
  still need from the chart's default `values.yaml`. In particular, without `CELEBORN_NO_DAEMONIZE=true` the start
  script runs the server in the background, the container exits with code 0 and the pod ends up in
  `CrashLoopBackOff`. Check the chart's `values.yaml` for your version, as its defaults may change.
- The masters keep their Ratis state on a `hostPath` (`/mnt/celeborn_ratis` by default). After uninstalling and
  reinstalling the release on the same nodes, the masters reload that state and may briefly advertise workers that no
  longer exist. Wait until the masters have elected a leader and the new workers have registered (a couple of minutes)
  before submitting jobs, or clear the directory when you want a fresh cluster.
- Size `CELEBORN_WORKER_OFFHEAP_MEMORY` and the pod memory request together: pushed data is buffered off-heap before
  it is flushed to disk.

## Use ADLS Gen2 as Remote Storage

Celeborn can store shuffle data in ADLS Gen2 through the Hadoop ABFS connector. This requires a Celeborn distribution
built with `-Pazure` and a storage account with hierarchical namespace enabled. The configuration, the authentication
options and the known limitations are described in the
[README](https://github.com/apache/celeborn/blob/main/README.md); this section adds the Kubernetes side.

### Authentication

Prefer a managed identity, so that no secret is stored in the Celeborn or Spark configuration:

1. Create a user-assigned managed identity, grant it the `Storage Blob Data Contributor` role on the storage account
   (or container), and assign it to the VM scale sets of the `celeborn` node pool (and the `spark` pool, since shuffle
   readers fetch data directly from ADLS). You can also grant the role to the cluster's kubelet identity.
2. Configure the ABFS connector to use it:

```yaml
celeborn:
  celeborn.storage.availableTypes: HDFS
  celeborn.storage.hdfs.dir: abfss://<container>@<account>.dfs.core.windows.net/celeborn
  celeborn.worker.storage.dirs: null
  celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net: OAuth
  celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net: org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider
  celeborn.hadoop.fs.azure.account.oauth2.client.id.<account>.dfs.core.windows.net: <managed-identity-client-id>
```

If you have to use a shared key, keep it in a Hadoop credential provider file mounted from a Kubernetes Secret and set
`celeborn.hadoop.hadoop.security.credential.provider.path`. Do not put `fs.azure.account.key.*` in the configuration,
as the default redaction rules do not mask it.

### Local Scratch Space

The ABFS connector buffers each block on local disk before it uploads it (`fs.azure.data.blocks.buffer=disk`), so
workers still need some local space even when ADLS is the only storage. Point the buffer at a local disk:

```yaml
celeborn:
  celeborn.hadoop.fs.azure.buffer.dir: /abfs-buffer
worker:
  volumeMounts:
  - name: abfs-buffer
    mountPath: /abfs-buffer
  volumes:
  - name: abfs-buffer
    hostPath:
      type: DirectoryOrCreate
      path: /mnt/abfs-buffer
```

### Flusher Tuning

Each append to ADLS takes much longer than a local disk write (in the order of 100 ms or more). With the default HDFS
flusher settings, workers may not drain pushed data fast enough: off-heap memory fills up, the master excludes the
workers for high workload, and jobs slow down or fail. Raise the flusher threads and buffer size well above their
defaults, for example:

```yaml
celeborn:
  celeborn.worker.flusher.hdfs.threads: "64"
  celeborn.worker.flusher.hdfs.buffer.size: 8m
  celeborn.worker.writer.create.parallel.enabled: "true"
```

The ABFS connector also retries failed requests many times with a long backoff. Keep Celeborn RPC timeouts
(`celeborn.rpc.askTimeout`, `celeborn.client.rpc.commitFiles.askTimeout`, `celeborn.client.push.stageEnd.timeout`)
in line with `fs.azure.io.retry.max.retries` and `fs.azure.io.retry.max.backoff.interval`, or lower the retry settings.

Shuffle data on ADLS cannot be read again after a worker restarts, so avoid restarting workers while applications
are running.

## Spark Client Settings

```properties
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
spark.shuffle.sort.io.plugin.class org.apache.spark.shuffle.celeborn.CelebornShuffleDataIO
spark.celeborn.master.endpoints celeborn-master-0.celeborn-master-svc.<namespace>.svc.cluster.local:9097,celeborn-master-1.celeborn-master-svc.<namespace>.svc.cluster.local:9097,celeborn-master-2.celeborn-master-svc.<namespace>.svc.cluster.local:9097
spark.celeborn.client.spark.fetch.throwsFetchFailure true
spark.shuffle.service.enabled false
spark.sql.adaptive.localShuffleReader.enabled false
spark.kubernetes.node.selector.pool spark
```

While evaluating Celeborn, also set:

```properties
spark.celeborn.client.spark.shuffle.fallback.policy NEVER
```

With the default policy (`AUTO`), Spark silently falls back to its built-in shuffle when no Celeborn worker is
available, for example when all workers are excluded. The job still succeeds, but it no longer uses Celeborn, which can
make test results misleading. Check the driver log for `Fallback to vanilla Spark SortShuffleManager` if you keep
`AUTO`.

For ADLS Gen2, add the `spark.celeborn.storage.*` and `spark.celeborn.hadoop.fs.azure.*` settings from the README, and
put the `hadoop-azure` jar matching Spark's Hadoop version on the Spark classpath.

To run executors on Spot nodes, add the toleration with an executor pod template
(`spark.kubernetes.executor.podTemplateFile`):

```yaml
apiVersion: v1
kind: Pod
spec:
  tolerations:
  - key: kubernetes.azure.com/scalesetpriority
    operator: Equal
    value: spot
    effect: NoSchedule
```

Keep the driver on regular nodes: losing the driver fails the application.

## Example Results

The following numbers come from one test and are only meant as an indication; results depend on VM sizes, disks,
workload and region, so measure with your own jobs.

Setup: AKS 1.34, 3 Celeborn worker nodes with 16 vCPU, 64 GiB and a local temporary SSD each, 3 Spark nodes with
8 vCPU and 32 GiB each, Spark 3.5.3 with 6 executors of 3 cores, ADLS Gen2 in the same region. The job shuffled
about 103 GiB of incompressible data (720 map and 720 reduce tasks) and verified a checksum. Median of 3 runs:

| Shuffle | Job time | Added time when 2 of 6 executors were deleted during the shuffle read |
|---|---|---|
| Spark built-in shuffle (local disk) | 212 s | +99 s, reduce stage retried and map tasks recomputed |
| Celeborn, local temporary SSD | 160 s | +7 s, no fetch failures, no recomputation |
| Celeborn, ADLS Gen2 only (64 flusher threads, 8m buffers) | 229 s | +36 s, no fetch failures, no recomputation |

With the default HDFS flusher settings, the ADLS runs were two to four times slower and eventually failed because all
workers were excluded for high workload.
