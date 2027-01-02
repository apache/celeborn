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
| `sparkdriver` | Regular (not Spot) | OS disk | Spark driver pods |
| `sparkexec` | Spot (or regular) | Any | Spark executor pods |

Keep the cluster autoscaler off for the `celeborn` pool, or make sure it never removes a node that hosts a worker:
scaling a worker node down loses its shuffle data, unless the workers are drained first (see
[Decommissioning](decommissioning.md)).

Example:

```shell
az aks nodepool add -g <resource-group> --cluster-name <cluster> -n celeborn \
  --node-count 3 --node-vm-size <vm-size-with-local-nvme-or-temp-ssd> \
  --labels pool=celeborn --node-taints celeborn=true:NoSchedule --mode User

# Keep Spark drivers on regular nodes so Spot evictions do not fail the application.
az aks nodepool add -g <resource-group> --cluster-name <cluster> -n sparkdriver \
  --node-count 1 --node-vm-size <driver-vm-size> \
  --labels pool=spark-driver --mode User

# Run Spark executors on Spot nodes; AKS automatically adds the taint
# kubernetes.azure.com/scalesetpriority=spot:NoSchedule.
az aks nodepool add -g <resource-group> --cluster-name <cluster> -n sparkexec \
  --node-count 3 --node-vm-size <executor-vm-size> \
  --labels pool=spark-executor --mode User \
  --priority Spot --eviction-policy Delete --spot-max-price -1
```

If you run both Spark drivers and executors on regular (non-Spot) nodes, a single regular Spark node pool is
sufficient. When executors use a Spot pool, AKS adds the taint `kubernetes.azure.com/scalesetpriority=spot:NoSchedule`
to Spot nodes ([AKS Spot node pools](https://learn.microsoft.com/azure/aks/spot-node-pool)), so target drivers and
executors to separate pools and add the Spot toleration only to executors (see
[Spark Client Settings](#spark-client-settings)).

## Prepare Local Disks

How local disks show up depends on the VM size:

- **Temporary SSD** (VM sizes with a `d` in the name, for example `Standard_D16ds_v5`): AKS can mount a local temporary
  disk at `/mnt`, **unless** the node pool's ephemeral OS disk consumes the temporary storage
  ([AKS OS disk placement](https://learn.microsoft.com/en-us/azure/aks/concepts-storage#ephemeral-os-disk),
  [Azure temporary disk capacity](https://learn.microsoft.com/en-us/azure/virtual-machines/ephemeral-os-disks)). Always
  verify the backing device, mount, and usable space at `/mnt` on every worker node before using it
  (see [Verify the Temporary SSD Mount and Capacity](#verify-the-temporary-ssd-mount-and-capacity)).
- **Local NVMe** (for example the Lsv3 / Lasv3 series or v6 NVMe VMs): the disks are attached as raw block devices and
  are not formatted or mounted. You need to format and mount them yourself, for example with a DaemonSet that runs on
  the `celeborn` nodes and marks each node ready only after the expected mounts are verified.

Both kinds of disk are ephemeral: their contents are lost when the VM is deallocated, resized or re-imaged, which is
acceptable for shuffle data.

### Verify the Temporary SSD Mount and Capacity

Skip this subsection if your `celeborn` pool uses raw local NVMe disks.

On AKS node pools that support ephemeral OS disks, omitting OS disk sizing lets AKS place an ephemeral OS disk on the
VM's temporary storage—potentially leaving only reduced scratch space or consuming the temporary disk entirely. Distinguish
two separate risks:

- **Sharing the OS filesystem (`/`)**: when `/mnt` is not an independent mount, it sits on the root OS filesystem, so a
  `hostPath` with `type: DirectoryOrCreate` on `/mnt/celeborn` or `/mnt/abfs-buffer` succeeds while writing shuffle data
  or ABFS buffers directly into the OS filesystem until the node hits `DiskPressure`.
- **Distinct partitions sharing the OS block device**: two partitions on the same block device have separate filesystems,
  but still share the OS disk's I/O path and do not represent a dedicated `/dev/disk/azure/resource` disk. This guide
  enforces the conservative restriction that `/mnt` must be backed by a **separate temporary resource block device**
  (neither the OS filesystem nor another partition on the OS disk).

To keep a dedicated temporary SSD cleanly isolated from the OS disk on a `d`-series pool, create the pool with
`--node-osdisk-type Managed` (or choose a local NVMe VM size and follow the NVMe setup below). If you use an ephemeral
OS disk with a smaller `--node-osdisk-size`, Azure exposes a separate remaining resource disk at
`/dev/disk/azure/resource` only when the VM SKU and OS disk size leave unallocated temporary storage (and the OS disk
still shares underlying host temporary SSD IOPS with `/mnt`); shrinking the OS disk does not waive the separate-device
requirement below.

Before enabling any temporary-SSD Helm values, run the following **read-only**, fail-closed check on **every** node in
the `celeborn` pool (list them with `kubectl get nodes -l pool=celeborn -o name`, inspect each node via
`kubectl debug node/<node> -it --image=ubuntu:24.04` and `chroot /host`, then delete the debug pod when done):

```shell
set -euo pipefail

# Set MIN_AVAIL_GIB to the usable space required for Celeborn shuffle data,
# any ABFS staging buffers, and filesystem headroom.
MIN_AVAIL_GIB=<required-gib>
# Optional: set only if /dev/disk/azure/resource is unavailable on your node image
# and you have positively verified the exact temporary-disk device/partition for /mnt.
EXPECTED_MNT_DEV=""

if ! [[ "$MIN_AVAIL_GIB" =~ ^[1-9][0-9]*$ ]]; then
  echo "STOP: MIN_AVAIL_GIB must be a positive integer (got '${MIN_AVAIL_GIB}')." >&2
  exit 1
fi

top_disk() {
  local d="$1" t pk
  while true; do
    t="$(lsblk -dnro TYPE "$d")" || return 1
    [ -n "$t" ] || return 1
    pk="$(lsblk -dnro PKNAME "$d")" || return 1
    if [ -z "$pk" ]; then
      [ "$t" = "disk" ] || return 1
      echo "$d"
      return 0
    fi
    d="$(readlink -f "/dev/$pk")" || return 1
    test -b "$d" || return 1
  done
}

root_src="$(findmnt -n -o SOURCE --mountpoint /)" || { echo "STOP: cannot determine / mount source." >&2; exit 1; }
mnt_src="$(findmnt -n -o SOURCE --mountpoint /mnt)" || { echo "STOP: /mnt is not an independent mount point." >&2; exit 1; }
if [ -z "$root_src" ] || [ -z "$mnt_src" ] || [[ "$mnt_src" == *"["* ]]; then
  echo "STOP: /mnt is not an independent block-device mount (source=${mnt_src:-none})." >&2
  exit 1
fi

root_fs="$(stat -c '%d' /)" || { echo "STOP: cannot stat /." >&2; exit 1; }
mnt_fs="$(stat -c '%d' /mnt)" || { echo "STOP: cannot stat /mnt." >&2; exit 1; }
if [ -z "$root_fs" ] || [ -z "$mnt_fs" ] || [ "$mnt_fs" = "$root_fs" ]; then
  echo "STOP: /mnt shares the root OS filesystem (/) (dev=${mnt_fs:-unknown})." >&2
  exit 1
fi

root_dev="$(readlink -f "${root_src%%\[*}")" || { echo "STOP: cannot resolve / source ($root_src)." >&2; exit 1; }
mnt_dev="$(readlink -f "$mnt_src")" || { echo "STOP: cannot resolve /mnt source ($mnt_src)." >&2; exit 1; }
if ! test -b "$root_dev" || ! test -b "$mnt_dev"; then
  echo "STOP: mount source is not a block device (/=${root_dev:-none}, /mnt=${mnt_dev:-none})." >&2
  exit 1
fi
if [ "$mnt_dev" = "$root_dev" ]; then
  echo "STOP: /mnt ($mnt_dev) uses the same block device as / ($root_dev)." >&2
  exit 1
fi

root_disk="$(top_disk "$root_dev")" || { echo "STOP: cannot identify backing disk for / ($root_dev)." >&2; exit 1; }
mnt_disk="$(top_disk "$mnt_dev")" || { echo "STOP: cannot identify backing disk for /mnt ($mnt_dev)." >&2; exit 1; }
if [ "$mnt_disk" = "$root_disk" ]; then
  echo "STOP: /mnt ($mnt_dev) is a partition on the OS disk ($root_disk); this guide requires a separate temporary resource disk." >&2
  exit 1
fi

# Positively verify /mnt matches the Azure temporary resource disk (or operator-verified EXPECTED_MNT_DEV).
if [ -n "$EXPECTED_MNT_DEV" ]; then
  exp_dev="$(readlink -f "$EXPECTED_MNT_DEV")" || { echo "STOP: cannot resolve EXPECTED_MNT_DEV ($EXPECTED_MNT_DEV)." >&2; exit 1; }
  if ! test -b "$exp_dev" || [ "$mnt_dev" != "$exp_dev" ]; then
    echo "STOP: /mnt ($mnt_dev) does not match EXPECTED_MNT_DEV ($EXPECTED_MNT_DEV -> ${exp_dev:-none})." >&2
    exit 1
  fi
  expected_desc="$EXPECTED_MNT_DEV -> $exp_dev"
else
  res_alias="/dev/disk/azure/resource"
  if ! test -e "$res_alias"; then
    echo "STOP: $res_alias not found; cannot positively identify temporary resource disk (inspect lsblk and set EXPECTED_MNT_DEV only if verified)." >&2
    exit 1
  fi
  res_disk="$(readlink -f "$res_alias")" || { echo "STOP: cannot resolve $res_alias." >&2; exit 1; }
  if ! test -b "$res_disk" || [ "$mnt_disk" != "$res_disk" ]; then
    echo "STOP: /mnt ($mnt_dev on $mnt_disk) does not match $res_alias ($res_disk); refusing unrelated disk." >&2
    exit 1
  fi
  expected_desc="$res_alias -> $res_disk"
fi

avail_bytes="$(df -B1 --output=avail /mnt | tail -n1 | tr -d ' ')"
if ! [[ "$avail_bytes" =~ ^[0-9]+$ ]]; then
  echo "STOP: unable to read usable space for /mnt (got '${avail_bytes:-empty}')." >&2
  exit 1
fi
avail_gib=$(( avail_bytes / 1073741824 ))

echo "verified /mnt: $mnt_dev (disk $mnt_disk, matched $expected_desc)"
findmnt -o SOURCE,TARGET,FSTYPE,OPTIONS --mountpoint /mnt
lsblk -o NAME,TYPE,SIZE,FSTYPE,MOUNTPOINT "$mnt_dev"
df -h --output=source,fstype,size,used,avail,pcent,target / /mnt
echo "measured /mnt usable space: ${avail_gib} GiB (required >= ${MIN_AVAIL_GIB} GiB)"
if [ "$avail_gib" -lt "$MIN_AVAIL_GIB" ]; then
  echo "STOP: /mnt has only ${avail_gib} GiB available (< ${MIN_AVAIL_GIB} GiB required)." >&2
  exit 1
fi
```

**Stop conditions**—the check fails closed, and you must **not** proceed with the temporary-SSD `DirectoryOrCreate`
Helm values if any `celeborn` worker node fails because:

- the mount source for `/` or `/mnt`, the backing disk identity, the expected resource device, or the usable capacity
  cannot be determined,
- `/mnt` is unmounted, is a bind mount, shares the `/` OS filesystem, or is a partition sharing the OS physical block
  device,
- `/mnt` does not match `/dev/disk/azure/resource` (or your positively verified `EXPECTED_MNT_DEV` when that alias is
  absent), which prevents accidentally using an unrelated attached data disk, or
- the measured usable space (`avail_gib`) is below your workload requirement.

If a stop condition triggers, recreate the `celeborn` node pool with `--node-osdisk-type Managed` (or select a larger
temporary-SSD VM size, or switch to a local NVMe VM size and follow the NVMe setup below), then re-run this check on
every worker node.

**Sizing from measured capacity**:

- Base `capacity=<size>Gi` in `celeborn.worker.storage.dirs` on the **smallest** measured `avail_gib` across all
  `celeborn` worker nodes—not on the VM SKU's advertised raw temporary disk size.
- Keep at least 15–20% headroom below measured `avail_gib` for filesystem overhead, concurrent write bursts, and any
  other `/mnt` consumers (such as `/mnt/celeborn_ratis` if masters share the `celeborn` pool).
- If ADLS Gen2 also places `fs.azure.buffer.dir` under `/mnt`, subtract its staging buffer budget (roughly
  `celeborn.worker.flusher.hdfs.threads` × `celeborn.worker.flusher.hdfs.buffer.size` plus in-flight upload blocks) and
  safety headroom from the measured `avail_gib` before setting `celeborn.worker.storage.dirs` capacity (or confirm that
  measured `avail_gib` exceeds that buffer budget with headroom for ADLS-only deployments).

### Identify Target NVMe Devices First

Some Azure VM sizes also expose the OS disk and attached managed data disks as NVMe devices, so never select disks by a
broad `nvme` name match. Azure identifies local NVMe disks through stable udev symlinks
([Azure temporary disk identification](https://learn.microsoft.com/en-us/azure/virtual-machines/linux/disks-format-mount-temp-disks-linux)):

- On node images with `azure-vm-utils`, local NVMe disks appear under `/dev/disk/azure/local/by-index/*` (v6 and newer
  VMs) or `/dev/disk/azure/local/by-serial/*`, while the OS disk is `/dev/disk/azure/os` and attached managed data disks
  appear under `/dev/disk/azure/data/by-lun/*`.
- On older node images without `azure-vm-utils`, Azure local NVMe disks appear under
  `/dev/disk/by-id/nvme-Microsoft_NVMe_Direct_Disk*` (distinct from managed NVMe data disks, which use
  `MSFT_NVMe_Accelerator_Disk`).

Before enabling formatting on a node pool, inspect a node in read-only mode (for example via
`kubectl debug node/<node> -it --image=ubuntu:24.04` and `chroot /host`) and confirm the exact local NVMe symlinks and
disk count:

```shell
ls -l /dev/disk/azure/local/by-index /dev/disk/azure/local/by-serial \
  /dev/disk/by-id/nvme-Microsoft_NVMe_Direct_Disk* 2>/dev/null
lsblk -o NAME,TYPE,SIZE,MODEL,SERIAL,MOUNTPOINT
```

### Format, Mount, and Gate Worker Scheduling

The manifest below prepares local NVMe disks safely and gates Celeborn worker scheduling on verified host mounts:

- **Positive identification and safe probing**: selects only positively identified Azure local NVMe symlinks (or an
  operator-provided `ALLOWED_DEVICES` allowlist), rejects the OS disk or partitioned disks, and inspects `blkid -p`
  exit codes explicitly (`0` requires an existing `ext4` filesystem with no partition table; `2` formats only when
  `CONFIRM_FORMAT` is explicitly set to `"true"`; `8` for ambivalent signatures or any other probe error aborts).
- **Deterministic mount mapping across retries**: builds the full sorted list of stable device identities without
  skipping already-mounted disks, checks that the count equals `EXPECTED_DISKS`, maps each device deterministically to
  `/mnt/disk1`, `/mnt/disk2`, ..., verifies the actual mounted source with `findmnt -n -o SOURCE --mountpoint`, logs
  every mapping, and fails if any expected disk is missing or mismatched.
- **Node readiness gate**: `clear-label` removes `celeborn.apache.org/local-disk-ready` at pod startup, `prepare-disks`
  mounts and verifies every disk and creates `/mnt/diskN/celeborn` (and `/mnt/diskN/abfs-buffer`) *inside* each mounted
  filesystem, and `label-node` sets `celeborn.apache.org/local-disk-ready=true` only after `prepare-disks` succeeds.

Leave `CONFIRM_FORMAT: "false"` on the first apply to verify the discovered devices in the pod logs, then set
`CONFIRM_FORMAT: "true"` (and set `EXPECTED_DISKS` or `ALLOWED_DEVICES` to match your VM size) to enable formatting:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: celeborn-disk-setup
  namespace: kube-system
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: celeborn-disk-setup
rules:
- apiGroups: [""]
  resources: ["nodes"]
  verbs: ["get", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: celeborn-disk-setup
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: celeborn-disk-setup
subjects:
- kind: ServiceAccount
  name: celeborn-disk-setup
  namespace: kube-system
---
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
      serviceAccountName: celeborn-disk-setup
      nodeSelector: {pool: celeborn}
      tolerations: [{operator: Exists}]
      hostPID: true
      initContainers:
      - name: clear-label
        image: registry.k8s.io/kubectl:v1.34.0
        env:
        - name: NODE_NAME
          valueFrom:
            fieldRef:
              fieldPath: spec.nodeName
        args:
        - label
        - node
        - $(NODE_NAME)
        - celeborn.apache.org/local-disk-ready-
        resources:
          requests: {cpu: 10m, memory: 16Mi}
      - name: prepare-disks
        image: ubuntu:24.04
        securityContext: {privileged: true}
        env:
        # Set to "true" only after confirming the target local NVMe devices on your nodes.
        - name: CONFIRM_FORMAT
          value: "false"
        # Exact number of local NVMe disks expected on each node in the celeborn pool.
        - name: EXPECTED_DISKS
          value: "1"
        # Optional space-separated allowlist of stable host device paths, for example:
        # "/dev/disk/azure/local/by-index/0 /dev/disk/azure/local/by-index/1"
        - name: ALLOWED_DEVICES
          value: ""
        command: ["/bin/bash", "-c"]
        args:
        - |
          set -euo pipefail
          H=(nsenter -t 1 -m -u -i -n --)
          expected="${EXPECTED_DISKS:?EXPECTED_DISKS must be set}"
          confirm_format="${CONFIRM_FORMAT:-false}"

          # Build the complete ordered list of stable device identities without skipping
          # mounted disks, so device -> /mnt/diskN stays identical across retries.
          id_paths=()
          declare -A seen_devs=()
          if [ -n "${ALLOWED_DEVICES:-}" ]; then
            read -r -a raw_list <<< "$ALLOWED_DEVICES"
            for p in "${raw_list[@]}"; do
              if ! "${H[@]}" test -b "$p"; then
                echo "ERROR: allowlisted device missing on host: $p" >&2
                exit 1
              fi
              dev="$("${H[@]}" readlink -f "$p")"
              if [ -n "${seen_devs[$dev]+x}" ]; then
                echo "ERROR: duplicate underlying device $dev in ALLOWED_DEVICES" >&2
                exit 1
              fi
              seen_devs["$dev"]=1
              id_paths+=("$p")
            done
          else
            raw_paths="$(
              "${H[@]}" bash -c '
                shopt -s nullglob
                LC_ALL=C
                paths=(/dev/disk/azure/local/by-index/*)
                [ ${#paths[@]} -eq 0 ] && paths=(/dev/disk/azure/local/by-serial/*)
                [ ${#paths[@]} -eq 0 ] && paths=(/dev/disk/by-id/nvme-Microsoft_NVMe_Direct_Disk*)
                for p in "${paths[@]}"; do
                  [[ "$p" == *-part* ]] && continue
                  printf "%s\n" "$p"
                done | sort -V
              '
            )"
            while IFS= read -r p; do
              [ -z "$p" ] && continue
              dev="$("${H[@]}" readlink -f "$p")"
              [ -n "${seen_devs[$dev]+x}" ] && continue
              seen_devs["$dev"]=1
              id_paths+=("$p")
            done <<< "$raw_paths"
          fi

          if [ "${#id_paths[@]}" -ne "$expected" ]; then
            echo "ERROR: found ${#id_paths[@]} local NVMe disk(s) (${id_paths[*]:-none}), expected $expected" >&2
            exit 1
          fi

          echo "planned local NVMe mappings ($expected):"
          for idx in "${!id_paths[@]}"; do
            p="${id_paths[$idx]}"
            echo "  /mnt/disk$((idx + 1)) <- $p ($("${H[@]}" readlink -f "$p"))"
          done

          os_dev="$("${H[@]}" readlink -f /dev/disk/azure/os 2>/dev/null || true)"
          slot=0
          for id_path in "${id_paths[@]}"; do
            slot=$((slot + 1))
            mnt="/mnt/disk${slot}"
            dev="$("${H[@]}" readlink -f "$id_path")"

            if ! "${H[@]}" test -b "$dev"; then
              echo "ERROR: $id_path resolved to non-block device $dev" >&2
              exit 1
            fi
            if [ -n "$os_dev" ] && [ "$dev" = "$os_dev" ]; then
              echo "ERROR: refusing to use OS disk $dev ($id_path)" >&2
              exit 1
            fi
            dtype="$("${H[@]}" lsblk -dnro TYPE "$dev")"
            if [ "$dtype" != "disk" ]; then
              echo "ERROR: $id_path ($dev) has TYPE=$dtype, expected disk" >&2
              exit 1
            fi
            if [ "$("${H[@]}" lsblk -nro NAME "$dev" | wc -l)" -ne 1 ]; then
              echo "ERROR: $id_path ($dev) has partitions; refusing to use" >&2
              exit 1
            fi
            size_bytes="$("${H[@]}" blockdev --getsize64 "$dev")"
            if [ -z "$size_bytes" ] || [ "$size_bytes" -le 0 ]; then
              echo "ERROR: unable to read block device size for $id_path ($dev)" >&2
              exit 1
            fi

            dev_mnt="$("${H[@]}" findmnt -n -o TARGET --source "$dev" 2>/dev/null | head -n1 || true)"
            if [ -n "$dev_mnt" ] && [ "$dev_mnt" != "$mnt" ]; then
              echo "ERROR: $id_path ($dev) is already mounted at $dev_mnt (expected $mnt)" >&2
              exit 1
            fi

            cur_src="$("${H[@]}" findmnt -n -o SOURCE --mountpoint "$mnt" 2>/dev/null || true)"
            if [ -n "$cur_src" ]; then
              cur_dev="$("${H[@]}" readlink -f "$cur_src")"
              if [ "$cur_dev" != "$dev" ]; then
                echo "ERROR: $mnt is mounted from $cur_src ($cur_dev), expected $id_path ($dev)" >&2
                exit 1
              fi
              echo "verified: $id_path ($dev) -> $mnt"
            else
              set +e
              "${H[@]}" blkid -p "$dev" >/dev/null 2>&1
              rc=$?
              set -e
              case "$rc" in
                0)
                  pttype="$("${H[@]}" blkid -p -o value -s PTTYPE "$dev" 2>/dev/null || true)"
                  fstype="$("${H[@]}" blkid -p -o value -s TYPE "$dev" 2>/dev/null || true)"
                  if [ -n "$pttype" ] || [ "$fstype" != "ext4" ]; then
                    echo "ERROR: $id_path ($dev) has unexpected signature (TYPE=${fstype:-none}, PTTYPE=${pttype:-none}); aborting" >&2
                    exit 1
                  fi
                  ;;
                2)
                  if [ "$confirm_format" != "true" ]; then
                    echo "ERROR: $id_path ($dev) -> $mnt is unformatted; confirm target devices and set CONFIRM_FORMAT=true" >&2
                    exit 1
                  fi
                  echo "formatting: $id_path ($dev)"
                  # ext4 tools ship with both Ubuntu and Azure Linux node images.
                  "${H[@]}" mkfs.ext4 -F -q -m 0 "$dev"
                  ;;
                *)
                  echo "ERROR: blkid probe failed or was ambivalent for $id_path ($dev) (exit code $rc); aborting" >&2
                  exit 1
                  ;;
              esac

              "${H[@]}" mkdir -p "$mnt"
              "${H[@]}" mount -o noatime "$dev" "$mnt"
              actual_src="$("${H[@]}" findmnt -n -o SOURCE --mountpoint "$mnt" 2>/dev/null || true)"
              actual_dev="$("${H[@]}" readlink -f "$actual_src" 2>/dev/null || true)"
              if [ "$actual_dev" != "$dev" ]; then
                echo "ERROR: mount verification failed for $mnt (got ${actual_src:-none}, expected $dev)" >&2
                exit 1
              fi
              echo "mounted: $id_path ($dev) -> $mnt"
            fi

            # Create worker subdirectories only inside the verified mount, never on the OS disk.
            "${H[@]}" mkdir -p "$mnt/celeborn" "$mnt/abfs-buffer"
          done
          echo "prepared and verified $slot/$expected local NVMe disk(s)"
        resources:
          requests: {cpu: 10m, memory: 16Mi}
      - name: label-node
        image: registry.k8s.io/kubectl:v1.34.0
        env:
        - name: NODE_NAME
          valueFrom:
            fieldRef:
              fieldPath: spec.nodeName
        args:
        - label
        - node
        - $(NODE_NAME)
        - celeborn.apache.org/local-disk-ready=true
        - --overwrite
        resources:
          requests: {cpu: 10m, memory: 16Mi}
      containers:
      - name: hold
        image: ubuntu:24.04
        command: ["/bin/sleep", "infinity"]
        resources:
          requests: {cpu: 5m, memory: 8Mi}
```

Verify the actual device mappings and node readiness label before installing Celeborn:

```shell
kubectl logs -n kube-system -l app=celeborn-disk-setup -c prepare-disks
kubectl get nodes -l pool=celeborn -L celeborn.apache.org/local-disk-ready
```

Why both the node label gate and a subdirectory under the mount matter on reboot:

- **Mount propagation**: a `hostPath` volume uses `mountPropagation: None` by default
  ([Kubernetes mount propagation](https://kubernetes.io/docs/concepts/storage/volumes/#mount-propagation)). Because the
  NVMe mounts are not written to `/etc/fstab`, after a node reboot the empty `/mnt/disk1` mount point still exists on
  the OS disk. If a worker pod mounted `/mnt/disk1` directly and kubelet started it before the DaemonSet mounted the
  NVMe disk, kubelet would bind the OS-disk directory and the later host mount would remain invisible to the worker.
- **How the gate is restored on replacement and reboot**:
  - **New, scaled-out, or replaced nodes** do not have `celeborn.apache.org/local-disk-ready=true`, so worker pods
    (whose `nodeSelector` requires that label) wait until `prepare-disks` verifies every expected block device and
    `label-node` applies the label.
  - **Planned reboots**: drain the node and remove the label (`kubectl label node <node> celeborn.apache.org/local-disk-ready-`)
    before rebooting so no worker schedules while the disk is unmounted.
  - **Unplanned in-place reboots**: Kubernetes preserves node labels across reboots. When the node comes back, kubelet
    recreates the DaemonSet pod sandbox and re-runs its init containers in order, so `clear-label` immediately clears
    `celeborn.apache.org/local-disk-ready` until `prepare-disks` remounts and verifies every disk and `label-node`
    restores it. In addition, because the worker's `hostPath` points to `/mnt/disk1/celeborn` (`type: Directory`)—a
    subdirectory created *only inside the mounted NVMe filesystem* and absent from the OS disk—any already-scheduled
    worker pod restarting during that window fails the `hostPath` directory check (`FailedMount`) instead of binding
    the OS disk, and starts cleanly once the NVMe filesystem is remounted.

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
  celeborn.worker.storage.dirs: /mnt/disk1/celeborn:disktype=SSD:capacity=<size>Gi

master:
  replicas: 3
  nodeSelector: {pool: celeborn}
  tolerations: [{key: celeborn, operator: Equal, value: "true", effect: NoSchedule}]

worker:
  replicas: 3
  nodeSelector:
    pool: celeborn
    celeborn.apache.org/local-disk-ready: "true"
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
    mountPath: /mnt/disk1/celeborn
  volumes:
  - name: disk1
    hostPath:
      type: Directory
      path: /mnt/disk1/celeborn
```

For the temporary SSD variant, first complete
[Verify the Temporary SSD Mount and Capacity](#verify-the-temporary-ssd-mount-and-capacity) on every worker node in the
`celeborn` pool. Only if every node passes with a verified temporary resource disk mount and sufficient usable space,
omit `celeborn.apache.org/local-disk-ready` from `worker.nodeSelector`, set `celeborn.worker.storage.dirs` to
`/mnt/celeborn:disktype=SSD:capacity=<measured-size>Gi` (sized from the smallest measured `avail_gib` across worker
nodes minus headroom, and minus the ABFS buffer budget when sharing `/mnt` with ADLS), and mount `/mnt/celeborn` with
`type: DirectoryOrCreate`.

```shell
helm install celeborn ./charts/celeborn -n celeborn --create-namespace -f values-aks.yaml
```

Things to watch out for:

- Helm replaces lists instead of merging them. If you override `master.env`, `worker.env`, `master.volumeMounts`,
  `master.volumes`, `worker.volumeMounts`, or `worker.volumes`, copy every entry you still need from the chart's default
  `values.yaml`. In particular, without `CELEBORN_NO_DAEMONIZE=true` the start script runs the server in the background,
  the container exits with code 0 and the pod ends up in `CrashLoopBackOff`. Check the chart's `values.yaml` for your
  version, as its defaults may change.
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

Prefer the AKS-managed kubelet identity ([AKS managed identities](https://learn.microsoft.com/azure/aks/managed-identity-overview))
so that no secret is stored in the Celeborn or Spark configuration and the identity assignment survives node upgrades,
scaling, and node replacement. Do not attach a managed identity directly to the AKS-managed VM scale sets: direct VMSS
customization is outside the [AKS support policy](https://learn.microsoft.com/azure/aks/support-policies) and may be
overwritten when AKS upgrades or replaces nodes.

AKS attaches the cluster's kubelet identity (either the default identity AKS creates or a pre-created user-assigned
identity passed via `--assign-kubelet-identity` at cluster creation) to every node pool automatically.

1. Look up the kubelet identity and tenant ID, and grant it the `Storage Blob Data Contributor` role on the storage
   account (or scope `--scope` to a single container):

```shell
KUBELET_OBJECT_ID=$(az aks show -g <resource-group> -n <cluster> \
  --query identityProfile.kubeletidentity.objectId -o tsv)
KUBELET_CLIENT_ID=$(az aks show -g <resource-group> -n <cluster> \
  --query identityProfile.kubeletidentity.clientId -o tsv)
TENANT_ID=$(az account show --query tenantId -o tsv)
STORAGE_ID=$(az storage account show -g <storage-resource-group> -n <account> --query id -o tsv)

az role assignment create \
  --assignee-object-id "$KUBELET_OBJECT_ID" \
  --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" \
  --scope "$STORAGE_ID"
```

2. Configure the ABFS connector in Celeborn's Helm values. On Hadoop 3.3.x (including 3.3.6 bundled by Celeborn's
   `-Pazure` profile and 3.3.4 in `apache/spark:3.5.3`), `MsiTokenProvider` requires **both** the account-scoped tenant
   ID (`fs.azure.account.oauth2.msi.tenant`) and client ID (`fs.azure.account.oauth2.client.id`); omitting either fails
   filesystem initialization before the first token request:

```yaml
celeborn:
  celeborn.storage.availableTypes: HDFS
  celeborn.storage.hdfs.dir: abfss://<container>@<account>.dfs.core.windows.net/celeborn
  celeborn.worker.storage.dirs: null
  celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net: OAuth
  celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net: org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider
  celeborn.hadoop.fs.azure.account.oauth2.msi.tenant.<account>.dfs.core.windows.net: <tenant-id>
  celeborn.hadoop.fs.azure.account.oauth2.client.id.<account>.dfs.core.windows.net: <kubelet-client-id>
```

3. Verify that the Azure Instance Metadata Service (IMDS) endpoint (`169.254.169.254`) is reachable and can mint a
   storage token for `<kubelet-client-id>` from both a Celeborn worker pod and your Spark driver and executor pods
   (shuffle readers fetch data directly from ADLS). If you enforce egress `NetworkPolicy` rules, allow TCP port `80` to
   `169.254.169.254/32` for the Celeborn and Spark pods:

```shell
# From a Celeborn worker pod (the official Celeborn image bundles BusyBox wget):
kubectl exec -n celeborn celeborn-worker-0 -- \
  wget -qO- --header="Metadata: true" \
  "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://storage.azure.com/&client_id=<kubelet-client-id>" \
  | grep -q '"access_token"' && echo "Celeborn worker IMDS OK"

# From a Spark driver or executor pod (verify both driver and executor pools if policies differ):
kubectl exec -n <spark-namespace> <spark-pod> -- \
  curl -sf -H "Metadata: true" \
  "http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://storage.azure.com/&client_id=<kubelet-client-id>" \
  | grep -q '"access_token"' && echo "Spark pod IMDS OK"
```

Because the kubelet identity is shared across all nodes in the cluster, restrict storage RBAC to the dedicated shuffle
storage account or container (and use network policies to limit IMDS access if untrusted workloads share the cluster).

If you have to use a shared key instead of managed identity, do not put `fs.azure.account.key.*` directly in Celeborn
or Spark configuration, as the default redaction rules do not mask it. Store the key in a Hadoop JCEKS credential
provider file, put that file in a Kubernetes Secret, and mount it read-only at the same path (`/etc/celeborn/abfs`,
exposing `/etc/celeborn/abfs/abfs.jceks`) on Celeborn masters (which clean up expired shuffle directories on ADLS),
Celeborn workers, and Spark driver and executor pods (since Spark shuffle readers open ADLS directly):

```shell
hadoop credential create fs.azure.account.key.<account>.dfs.core.windows.net \
  -provider localjceks://file/tmp/abfs.jceks

kubectl create secret generic celeborn-abfs-cred \
  --from-file=abfs.jceks=/tmp/abfs.jceks -n celeborn
# Kubernetes Secrets are namespace-scoped; create the same Secret in <spark-namespace>
# if Spark pods run in a different namespace.
kubectl create secret generic celeborn-abfs-cred \
  --from-file=abfs.jceks=/tmp/abfs.jceks -n <spark-namespace>
rm -f /tmp/abfs.jceks
```

Configure Celeborn's Helm values to read that credential store instead of the `OAuth` / `MsiTokenProvider` properties
above (because Helm replaces list fields, keep `celeborn-ratis` on masters and any existing shuffle or `abfs-buffer`
volumes on workers):

```yaml
celeborn:
  celeborn.storage.availableTypes: HDFS
  celeborn.storage.hdfs.dir: abfss://<container>@<account>.dfs.core.windows.net/celeborn
  celeborn.worker.storage.dirs: null
  celeborn.hadoop.hadoop.security.credential.provider.path: jceks://file/etc/celeborn/abfs/abfs.jceks

master:
  volumeMounts:
  - name: celeborn-ratis
    mountPath: /mnt/celeborn_ratis
  - name: abfs-cred
    mountPath: /etc/celeborn/abfs
    readOnly: true
  volumes:
  - name: celeborn-ratis
    hostPath:
      type: DirectoryOrCreate
      path: /mnt/celeborn_ratis
  - name: abfs-cred
    secret:
      secretName: celeborn-abfs-cred
      defaultMode: 0444

worker:
  # Combine with your existing local shuffle and/or abfs-buffer mounts and volumes.
  volumeMounts:
  - name: abfs-buffer
    mountPath: /mnt/disk1/abfs-buffer
  - name: abfs-cred
    mountPath: /etc/celeborn/abfs
    readOnly: true
  volumes:
  - name: abfs-buffer
    hostPath:
      type: Directory
      path: /mnt/disk1/abfs-buffer
  - name: abfs-cred
    secret:
      secretName: celeborn-abfs-cred
      defaultMode: 0444
```

Also configure the matching `spark.celeborn.hadoop.hadoop.security.credential.provider.path` and Secret mounts on the
Spark driver and executor pods (see [Spark Properties](#spark-properties)).

### Local Scratch Space

The ABFS connector buffers each block on local disk before it uploads it (`fs.azure.data.blocks.buffer=disk`), so
workers still need local disk space even when ADLS is the only shuffle storage. Place the buffer in a subdirectory on
the verified local NVMe or temporary SSD mount—not a sibling path under `/mnt` on NVMe nodes, where `/mnt` itself sits
on the OS disk and can fill during a large shuffle.

For **ADLS-only** storage on local NVMe nodes (reusing `/mnt/disk1/abfs-buffer` created inside the verified mount by
`celeborn-disk-setup`):

```yaml
celeborn:
  celeborn.hadoop.fs.azure.buffer.dir: /mnt/disk1/abfs-buffer
worker:
  nodeSelector:
    pool: celeborn
    celeborn.apache.org/local-disk-ready: "true"
  volumeMounts:
  - name: abfs-buffer
    mountPath: /mnt/disk1/abfs-buffer
  volumes:
  - name: abfs-buffer
    hostPath:
      type: Directory
      path: /mnt/disk1/abfs-buffer
```

- On **temporary SSD** nodes, complete
  [Verify the Temporary SSD Mount and Capacity](#verify-the-temporary-ssd-mount-and-capacity) on every worker node first
  to confirm `/mnt` is mounted on the verified temporary resource disk (not the OS filesystem/disk or an unrelated disk)
  with sufficient usable space for ABFS staging buffers (and shuffle data if mixed storage is enabled). Only when every
  worker node passes can you omit `celeborn.apache.org/local-disk-ready` and use `path: /mnt/abfs-buffer` with
  `type: DirectoryOrCreate`; otherwise stop and fix the node pool disk layout before deploying so buffers are never
  written to the OS disk or an unintended volume.
- For **mixed storage** (for example `celeborn.storage.availableTypes: SSD,HDFS`), Helm replaces `worker.volumeMounts`
  and `worker.volumes` rather than merging them, so combine both the local shuffle volume(s) and the ABFS scratch
  volume in the same lists, and size `celeborn.worker.storage.dirs` (`capacity=<size>Gi`) from the measured usable space
  on the shared mount minus both the ABFS buffer budget and safety headroom:

```yaml
celeborn:
  celeborn.storage.availableTypes: SSD,HDFS
  celeborn.worker.storage.dirs: /mnt/disk1/celeborn:disktype=SSD:capacity=<size>Gi
  celeborn.hadoop.fs.azure.buffer.dir: /mnt/disk1/abfs-buffer
worker:
  volumeMounts:
  - name: disk1
    mountPath: /mnt/disk1/celeborn
  - name: abfs-buffer
    mountPath: /mnt/disk1/abfs-buffer
  volumes:
  - name: disk1
    hostPath:
      type: Directory
      path: /mnt/disk1/celeborn
  - name: abfs-buffer
    hostPath:
      type: Directory
      path: /mnt/disk1/abfs-buffer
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

### Install the Celeborn Client and ABFS Dependencies

Install the matching shaded Celeborn Spark client JAR—built with the profile for your Spark version (for example
`-Pspark-3.5`, producing `$CELEBORN_HOME/spark/celeborn-client-spark-3-shaded_2.12-<celeborn-version>.jar`; see the
[README](https://github.com/apache/celeborn/blob/main/README.md#build))—into `$SPARK_HOME/jars/` (`/opt/spark/jars/`
in official `apache/spark` images) so both the Spark driver and executors load it at startup.

When using **ADLS Gen2**, both the driver and executors also need `org.apache.hadoop:hadoop-azure` matching the
**Spark image's** Hadoop client version—not Celeborn's default Hadoop 3.3.6—**together with its required runtime
dependencies**. Official `apache/spark:3.5.3` ships Hadoop `3.3.4` (see
[Spark 3.5.3 `pom.xml`](https://github.com/apache/spark/blob/v3.5.3/pom.xml#L118-L121), `/opt/spark/RELEASE`, and
`/opt/spark/jars/hadoop-client-runtime-3.3.4.jar`). Resolving `hadoop-azure:3.3.6` while keeping Spark's
`hadoop-client-runtime-3.3.4.jar` mixes Hadoop versions on the driver and executor classpaths. Copying `hadoop-azure`
alone also fails with `ClassNotFoundException: com.microsoft.azure.storage.StorageErrorCode`
([Hadoop ABFS troubleshooting](https://hadoop.apache.org/docs/r3.3.4/hadoop-azure/abfs.html#Troubleshooting)). For
Hadoop 3.3.4 (as shipped in `apache/spark:3.5.3`), the required runtime dependency set is:

- `org.apache.hadoop:hadoop-azure` (version matching the Spark image's `hadoop-client-runtime`, `3.3.4` for `apache/spark:3.5.3`)
- `com.microsoft.azure:azure-storage`
- `com.microsoft.azure:azure-keyvault-core`
- `org.eclipse.jetty:jetty-util-ajax` and `org.eclipse.jetty:jetty-util`
- `org.wildfly.openssl:wildfly-openssl`
- plus `org.apache.hadoop.thirdparty:hadoop-shaded-guava`, `org.apache.httpcomponents:httpclient`,
  `org.apache.httpcomponents:httpcore`, `commons-codec:commons-codec`, `org.codehaus.jackson:jackson-core-asl`, and
  `org.codehaus.jackson:jackson-mapper-asl` if not already present in `/opt/spark/jars/`.

The most reliable way on AKS is to derive the Hadoop version directly from the base Spark image's
`hadoop-client-runtime` JAR, resolve `hadoop-azure` and its runtime dependencies for that exact version, and bake both
the shaded Celeborn Spark client and the ABFS dependency set into a custom Spark image used for
`spark.kubernetes.container.image` (which Kubernetes uses for both driver and executor pods by default; if you configure
separate driver and executor images, include these JARs in both):

```shell
SPARK_IMAGE=apache/spark:3.5.3
# Derive the exact Hadoop client version shipped in the Spark image (3.3.4 for apache/spark:3.5.3).
SPARK_HADOOP_VERSION=$(docker run --rm --entrypoint sh "$SPARK_IMAGE" -c \
  'ls /opt/spark/jars/hadoop-client-runtime-*.jar | head -n1 | sed -E "s|.*/hadoop-client-runtime-([0-9.]+)\.jar$|\1|"')
test -n "$SPARK_HADOOP_VERSION"
echo "Resolved Spark Hadoop version: $SPARK_HADOOP_VERSION"

rm -rf abfs-jars && mkdir -p abfs-jars
cat <<EOF > abfs-pom.xml
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example</groupId>
  <artifactId>spark-abfs-deps</artifactId>
  <version>1.0.0</version>
  <dependencies>
    <dependency>
      <groupId>org.apache.hadoop</groupId>
      <artifactId>hadoop-azure</artifactId>
      <version>${SPARK_HADOOP_VERSION}</version>
    </dependency>
  </dependencies>
</project>
EOF
mvn -f abfs-pom.xml dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=abfs-jars
```

```dockerfile
FROM apache/spark:3.5.3

USER root
# Copy the matching shaded Celeborn Spark client from $CELEBORN_HOME/spark/.
COPY celeborn-client-spark-3-shaded_2.12-<celeborn-version>.jar /opt/spark/jars/
# Copy the resolved ABFS dependency set without replacing jars already in the Spark image,
# after verifying that hadoop-azure matches the image's hadoop-client-runtime version.
COPY abfs-jars/ /tmp/abfs-jars/
RUN set -eu; \
    spark_hadoop=$(ls /opt/spark/jars/hadoop-client-runtime-*.jar | head -n1 | sed -E 's|.*/hadoop-client-runtime-([0-9.]+)\.jar$|\1|'); \
    test -f "/tmp/abfs-jars/hadoop-azure-${spark_hadoop}.jar"; \
    for f in /tmp/abfs-jars/*.jar; do \
      base=$(basename "$f"); \
      artifact=$(echo "$base" | sed -E 's/-[0-9].*\.jar$//'); \
      ls /opt/spark/jars/"${artifact}"-[0-9]*.jar >/dev/null 2>&1 || cp "$f" /opt/spark/jars/; \
    done; \
    rm -rf /tmp/abfs-jars
USER spark
```

Push the image to ACR (for example `<registry>.azurecr.io/spark-celeborn:<tag>`). If you instead supply ABFS
dependencies at submit time (for example with `--packages org.apache.hadoop:hadoop-azure:${SPARK_HADOOP_VERSION}` and
`spark.kubernetes.file.upload.path`), keep the connector pinned to the Spark image's Hadoop version (`3.3.4` for
`apache/spark:3.5.3`) and verify that the resolved jars are distributed to both the driver and executors.

### Spark Properties

Use role-specific node selectors (`spark.kubernetes.driver.node.selector.*` and
`spark.kubernetes.executor.node.selector.*`, available since Spark 3.3; see
[Spark on Kubernetes properties](https://spark.apache.org/docs/3.5.6/running-on-kubernetes.html#spark-properties)) so
the driver stays on the regular `sparkdriver` pool while executors run on the Spot `sparkexec` pool:

```properties
spark.kubernetes.container.image <registry>.azurecr.io/spark-celeborn:<tag>
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
spark.shuffle.sort.io.plugin.class org.apache.spark.shuffle.celeborn.CelebornShuffleDataIO
spark.celeborn.master.endpoints celeborn-master-0.celeborn-master-svc.<namespace>.svc.cluster.local:9097,celeborn-master-1.celeborn-master-svc.<namespace>.svc.cluster.local:9097,celeborn-master-2.celeborn-master-svc.<namespace>.svc.cluster.local:9097
spark.celeborn.client.spark.fetch.throwsFetchFailure true
spark.shuffle.service.enabled false
spark.sql.adaptive.localShuffleReader.enabled false
spark.kubernetes.driver.node.selector.pool spark-driver
spark.kubernetes.executor.node.selector.pool spark-executor
```

While evaluating Celeborn, also set:

```properties
spark.celeborn.client.spark.shuffle.fallback.policy NEVER
```

With the default policy (`AUTO`), Spark silently falls back to its built-in shuffle when no Celeborn worker is
available, for example when all workers are excluded. The job still succeeds, but it no longer uses Celeborn, which can
make test results misleading. Check the driver log for `Fallback to vanilla Spark SortShuffleManager` if you keep
`AUTO`.

For ADLS Gen2, add the storage and managed-identity properties below (Celeborn applies `spark.celeborn.hadoop.*` on
both the Spark driver and executors, and Hadoop 3.3.x—including 3.3.4 in `apache/spark:3.5.3` and 3.3.6 in
Celeborn—requires both `msi.tenant` and `client.id`; use `SSD,HDFS` for `spark.celeborn.storage.availableTypes` when
running mixed storage):

```properties
spark.celeborn.storage.availableTypes HDFS
spark.celeborn.storage.hdfs.dir abfss://<container>@<account>.dfs.core.windows.net/celeborn
spark.celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net OAuth
spark.celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider
spark.celeborn.hadoop.fs.azure.account.oauth2.msi.tenant.<account>.dfs.core.windows.net <tenant-id>
spark.celeborn.hadoop.fs.azure.account.oauth2.client.id.<account>.dfs.core.windows.net <kubelet-client-id>
```

If you use the shared-key Hadoop credential provider Secret (`celeborn-abfs-cred`) from
[Authentication](#authentication) instead of managed identity, replace the `OAuth` / `MsiTokenProvider` properties
above with the provider path and mount the same Secret at `/etc/celeborn/abfs` on **both** the Spark driver and
executor pods (Kubernetes mounts `Secret` volumes read-only):

```properties
spark.celeborn.storage.availableTypes HDFS
spark.celeborn.storage.hdfs.dir abfss://<container>@<account>.dfs.core.windows.net/celeborn
spark.celeborn.hadoop.hadoop.security.credential.provider.path jceks://file/etc/celeborn/abfs/abfs.jceks
spark.kubernetes.driver.secrets.celeborn-abfs-cred /etc/celeborn/abfs
spark.kubernetes.executor.secrets.celeborn-abfs-cred /etc/celeborn/abfs
```

If a cluster admission policy also requires `readOnly: true` explicitly on the `volumeMounts` entry in the Pod spec
(Spark's `spark.kubernetes.{driver,executor}.secrets.*` omits that field and relies on Kubernetes mounting `Secret`
volumes read-only), mount `celeborn-abfs-cred` at `/etc/celeborn/abfs` with `readOnly: true` and `defaultMode: 0444` in
both `spark.kubernetes.driver.podTemplateFile` and `spark.kubernetes.executor.podTemplateFile` instead.

To allow executors to schedule on the Spot `sparkexec` pool, add the matching toleration in an executor pod template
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

Because `spark.kubernetes.driver.node.selector.pool=spark-driver` targets the regular `sparkdriver` pool (which has no
Spot taint), the driver starts on a regular node and only executors run on Spot nodes.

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
