# Apache Celeborn

[![Celeborn CI](https://github.com/apache/celeborn/actions/workflows/maven.yml/badge.svg)](https://github.com/apache/celeborn/actions/workflows/maven.yml)  
Celeborn (/ˈkeləbɔ:n/) is dedicated to improving the efficiency and elasticity of
different map-reduce engines and provides an elastic, high-efficient 
management service for intermediate data including shuffle data, spilled data, result data, etc. Currently, Celeborn is focusing on shuffle data.

## Internals
### Architecture
![Celeborn architecture](docs/assets/img/celeborn.jpg)
Celeborn has three primary components: Master, Worker, and Client.
Master manages all resources and syncs shared states based on Raft.
Worker processes read-write requests and merges data for each reducer.
LifecycleManager maintains metadata of each shuffle and runs within the Spark driver.

### Feature
1. Disaggregate Computing and storage.
2. Push-based shuffle write and merged shuffle read.
3. High availability and high fault tolerance.

### Shuffle Process
![Celeborn shuffle](docs/assets/img/shuffle-procedure.jpg)
1. Mappers lazily ask LifecycleManager to registerShuffle.
2. LifecycleManager requests slots from Master.
3. Workers reserve slots and create corresponding files.
4. Mappers get worker locations from LifecycleManager.
5. Mappers push data to specified workers.
6. Workers merge and replicate data to its peer.
7. Workers flush to disk periodically.
8. Mapper tasks accomplish and trigger MapperEnd event.
9. When all mapper tasks are complete, workers commit files.
10. Reducers ask for file locations.
11. Reducers read shuffle data.

### Load Balance
![Load Balance](docs/assets/img/celeborn_load_balance.jpg)

We introduce slots to achieve load balance. We will equally distribute partitions on every Celeborn worker by tracking slot usage.
The Slot is a logical concept in Celeborn Worker that represents how many partitions can be allocated to each Celeborn Worker.
Celeborn Worker's slot count is decided by `total usable disk size / average shuffle file size`.
Celeborn worker's slot count decreases when a partition is allocated and increments when a partition is freed.

## Build
1. Celeborn supports Spark 3.0/3.1/3.2/3.3/3.4/3.5/4.0/4.1/4.2, Flink 1.18/1.19/1.20/2.0/2.1/2.2/2.3/2.4 and Hadoop MapReduce 3.
2. Celeborn tested under Scala 2.11/2.12/2.13 and Java 8/11/17 environment.

Build Celeborn via `make-distribution.sh`:
```shell
./build/make-distribution.sh -Pspark-3.0/-Pspark-3.1/-Pspark-3.2/-Pspark-3.3/-Pspark-3.4/-Pspark-3.5/-Pspark-4.0/-Pspark-4.1/-Pspark-4.2/-Pflink-1.18/-Pflink-1.19/-Pflink-1.20/-Pflink-2.0/-Pflink-2.1/-Pflink-2.2/-Pflink-2.3/-Pflink-2.4/-Pmr
```

Package `apache-celeborn-${project.version}-bin.tgz` will be generated.

> **_NOTE:_** The following table indicates the compatibility of Celeborn Spark and Flink clients with different versions of Spark and Flink for various Java and Scala versions.

|            | Java 8/Scala 2.11 | Java 8/Scala 2.12 | Java 11/Scala 2.12 | Java 17/Scala 2.12 | Java 8/Scala 2.13 | Java 11/Scala 2.13 | Java 17/Scala 2.13 |
|------------|-------------------|-------------------|--------------------|--------------------|-------------------|--------------------|--------------------|
| Spark 3.0  | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#x274C;          | &#x274C;           | &#x274C;           |
| Spark 3.1  | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#x274C;          | &#x274C;           | &#x274C;           |
| Spark 3.2  | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#10004;          | &#10004;           | &#x274C;           |
| Spark 3.3  | &#x274C;          | &#10004;          | &#10004;           | &#10004;           | &#10004;          | &#10004;           | &#10004;           |
| Spark 3.4  | &#x274C;          | &#10004;          | &#10004;           | &#10004;           | &#10004;          | &#10004;           | &#10004;           |
| Spark 3.5  | &#x274C;          | &#10004;          | &#10004;           | &#10004;           | &#10004;          | &#10004;           | &#10004;           |
| Spark 4.0  | &#x274C;          | &#x274C;          | &#x274C;           | &#x274C;           | &#x274C;          | &#x274C;           | &#10004;           |
| Spark 4.1  | &#x274C;          | &#x274C;          | &#x274C;           | &#x274C;           | &#x274C;          | &#x274C;           | &#10004;           |
| Spark 4.2  | &#x274C;          | &#x274C;          | &#x274C;           | &#x274C;           | &#x274C;          | &#x274C;           | &#10004;           |
| Flink 1.18 | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#x274C;          | &#x274C;           | &#x274C;           |
| Flink 1.19 | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#x274C;          | &#x274C;           | &#x274C;           |
| Flink 1.20 | &#x274C;          | &#10004;          | &#10004;           | &#x274C;           | &#x274C;          | &#x274C;           | &#x274C;           |
| Flink 2.0  | &#x274C;          | &#x274C;          | &#10004;           | &#10004;           | &#x274C;          | &#10004;           | &#10004;           |
| Flink 2.1  | &#x274C;          | &#x274C;          | &#10004;           | &#10004;           | &#x274C;          | &#10004;           | &#10004;           |
| Flink 2.2  | &#x274C;          | &#x274C;          | &#10004;           | &#10004;           | &#x274C;          | &#10004;           | &#10004;           |
| Flink 2.3  | &#x274C;          | &#x274C;          | &#10004;           | &#10004;           | &#x274C;          | &#10004;           | &#10004;           |
| Flink 2.4  | &#x274C;          | &#x274C;          | &#10004;           | &#10004;           | &#x274C;          | &#10004;           | &#10004;           |

To compile for Spark 3.5 with Java21,  please use the following command
```shell
./build/make-distribution.sh -Pspark-3.5 -Pjdk-21
```
```shell
./build/make-distribution.sh --sbt-enabled -Pspark-3.5 -Pjdk-21
```

To compile for Spark 4.0 with Java21,  please use the following command
```shell
./build/make-distribution.sh -Pspark-4.0 -Pjdk-21
```
```shell
./build/make-distribution.sh --sbt-enabled -Pspark-4.0 -Pjdk-21
```

> **_NOTE:_** Celeborn supports automatic builds on linux aarch64 platform via `aarch64` profile. `aarch64` profile requires glibc version 3.4.21. There is potential problematic frame `C  [libc.so.6+0x8412a]` for other glibc version like 2.x etc.

To build Celeborn with AWS S3 support MPU, please use the following command
```shell
./build/make-distribution.sh --sbt-enabled -Pspark-3.4 -Pjdk-8 -Paws
```

To build Celeborn with Aliyun OSS support MPU, please use the following command
```shell
./build/make-distribution.sh --sbt-enabled -Pspark-3.4 -Pjdk-8 -Paliyun
```

To build Celeborn with Azure Data Lake Storage Gen2 (`abfs://` / `abfss://`) support, please use the following command
```shell
./build/make-distribution.sh --sbt-enabled -Pspark-3.4 -Pjdk-8 -Pazure
```
Binary release packages built with this change (starting with 1.0.0), and the official Docker images built from them, are built with `-Pazure`, so they support ADLS Gen2 without a custom build. Earlier releases (such as 0.7.0) require building from source with `-Pazure`.

### Package Details
Build procedure will create a compressed package.

General package layout:
```
    ├── RELEASE                         
    ├── bin                             
    ├── conf                            
    ├── jars           // common jars for master and worker                 
    ├── master-jars                     
    ├── worker-jars                  
    ├── cli-jars     
    ├── spark          // Spark client jars if spark profiles are activated
    ├── flink          // Flink client jars if flink profiles are activated
    ├── mr             // MapReduce client jars if mr profile is activated
    └── sbin
```

### Compatibility
Celeborn server is compatible with all clients inside various engines.
However, Celeborn clients must be consistent with the version of the specified engine.
For example, if you are running Spark 3.2, you must compile Celeborn client with -Pspark-3.2; 

## Usage
Celeborn cluster composes of Master and Worker nodes, the Master supports both single and HA mode(Raft-based) deployments.

### Deploy Celeborn
#### Deploy on host
1. Unzip the tarball to `$CELEBORN_HOME`.
2. Modify environment variables in `$CELEBORN_HOME/conf/celeborn-env.sh`.

EXAMPLE:
```properties
#!/usr/bin/env bash
CELEBORN_MASTER_MEMORY=4g
CELEBORN_WORKER_MEMORY=2g
CELEBORN_WORKER_OFFHEAP_MEMORY=4g
```
3. Modify configurations in `$CELEBORN_HOME/conf/celeborn-defaults.conf`.

EXAMPLE: single master cluster
```properties
# used by client and worker to connect to master
celeborn.master.endpoints clb-master:9097

# used by master to bootstrap
celeborn.master.host clb-master
celeborn.master.port 9097

celeborn.metrics.enabled true
celeborn.worker.flusher.buffer.size 256k

# If Celeborn workers have local disks and HDFS. Following configs should be added.
# If Celeborn workers have local disks, use following config.
# Disk type is HDD by default.
celeborn.worker.storage.dirs /mnt/disk1:disktype=SSD,/mnt/disk2:disktype=SSD

# If Celeborn workers don't have local disks. You can use HDFS.
# Do not set `celeborn.worker.storage.dirs` and use following configs.
celeborn.storage.availableTypes HDFS
celeborn.worker.sortPartition.threads 64
celeborn.worker.commitFiles.timeout 240s
celeborn.worker.commitFiles.threads 128
celeborn.master.slot.assign.policy roundrobin
celeborn.rpc.askTimeout 240s
celeborn.worker.flusher.hdfs.buffer.size 4m
celeborn.storage.hdfs.dir hdfs://<namenode>/celeborn
celeborn.worker.replicate.fastFail.duration 240s
# Either principal/keytab or valid TGT cache is required to access kerberized HDFS
celeborn.storage.hdfs.kerberos.principal user@REALM
celeborn.storage.hdfs.kerberos.keytab /path/to/user.keytab

# The disk monitor resolves each worker dir to its block device (LVM/device-mapper volumes as dm-N) by reading
# `dev`, `stat` and `inflight` under `celeborn.worker.monitor.disk.sys.block.dir` (default /sys/block); in
# containers, make sure that directory is visible and readable, including symlink targets. IO hang detection is
# opt-in, and does not cover mounts without a block device number of their own, such as btrfs, overlay or tmpfs.
# The Helm chart and the Docker Compose setup disable the disk monitor, so set both options there:
# celeborn.worker.monitor.disk.enabled true
# celeborn.worker.monitor.disk.checklist readwrite,diskusage,iohang
```   

EXAMPLE: HA cluster
```properties
# used by client and worker to connect to master
celeborn.master.endpoints clb-1:9097,clb-2:9097,clb-3:9097

# used by master nodes to bootstrap, every node should know the topology of whole cluster, for each node,
# `celeborn.master.ha.node.id` should be unique, and `celeborn.master.ha.node.<id>.host` is required.
celeborn.master.ha.enabled true
celeborn.master.ha.node.1.host clb-1
celeborn.master.ha.node.1.port 9097
celeborn.master.ha.node.1.ratis.port 9872
celeborn.master.ha.node.2.host clb-2
celeborn.master.ha.node.2.port 9097
celeborn.master.ha.node.2.ratis.port 9872
celeborn.master.ha.node.3.host clb-3
celeborn.master.ha.node.3.port 9097
celeborn.master.ha.node.3.ratis.port 9872
celeborn.master.ha.ratis.raft.server.storage.dir /mnt/disk1/celeborn_ratis/

celeborn.metrics.enabled true
# If you want to use HDFS as shuffle storage, make sure that flush buffer size is at least 4MB or larger.
celeborn.worker.flusher.buffer.size 256k

# If Celeborn workers have local disks and HDFS. Following configs should be added.
# Celeborn will use local disks until local disk become unavailable to gain the best performance.
# Increase Celeborn's off-heap memory if Celeborn write to HDFS.
# If Celeborn workers have local disks, use following config.
# Disk type is HDD by default.
celeborn.worker.storage.dirs /mnt/disk1:disktype=SSD,/mnt/disk2:disktype=SSD

# If Celeborn workers don't have local disks. You can use HDFS.
# Do not set `celeborn.worker.storage.dirs` and use following configs.
celeborn.storage.availableTypes HDFS
celeborn.worker.sortPartition.threads 64
celeborn.worker.commitFiles.timeout 240s
celeborn.worker.commitFiles.threads 128
celeborn.master.slot.assign.policy roundrobin
celeborn.rpc.askTimeout 240s
celeborn.worker.flusher.hdfs.buffer.size 4m
celeborn.storage.hdfs.dir hdfs://<namenode>/celeborn
celeborn.worker.replicate.fastFail.duration 240s

# The disk monitor resolves each worker dir to its block device (LVM/device-mapper volumes as dm-N) by reading
# `dev`, `stat` and `inflight` under `celeborn.worker.monitor.disk.sys.block.dir` (default /sys/block); in
# containers, make sure that directory is visible and readable, including symlink targets. IO hang detection is
# opt-in, and does not cover mounts without a block device number of their own, such as btrfs, overlay or tmpfs.
# The Helm chart and the Docker Compose setup disable the disk monitor, so set both options there:
# celeborn.worker.monitor.disk.enabled true
# celeborn.worker.monitor.disk.checklist readwrite,diskusage,iohang
```

Flink engine related configurations:
```properties
# If you are using Celeborn for flink, these settings will be needed.
celeborn.worker.directMemoryRatioForReadBuffer 0.4
celeborn.worker.directMemoryRatioToResume 0.5
# These setting will affect performance. 
# If there is enough off-heap memory, you can try to increase read buffers.
# Read buffer max memory usage for a data partition is `taskmanager.memory.segment-size * readBuffersMax`
celeborn.worker.partition.initial.readBuffersMin 512
celeborn.worker.partition.initial.readBuffersMax 1024
celeborn.worker.readBuffer.allocationWait 10ms
```

4. Copy Celeborn and configurations to all nodes.
5. Start all services. If you install Celeborn distribution in the same path on every node and your
   cluster can perform SSH login then you can fill `$CELEBORN_HOME/conf/hosts` and
   use `$CELEBORN_HOME/sbin/start-all.sh` to start all
   services. If the installation paths are not identical, you will need to start the service manually.  
   Start Celeborn master  
   `$CELEBORN_HOME/sbin/start-master.sh`  
   Start Celeborn worker  
   `$CELEBORN_HOME/sbin/start-worker.sh`
6. If Celeborn starts success, the output of the Master's log should be like this:
```
22/10/08 19:29:11,805 INFO [main] Dispatcher: Dispatcher numThreads: 64
22/10/08 19:29:11,875 INFO [main] TransportClientFactory: mode NIO threads 64
22/10/08 19:29:12,057 INFO [main] Utils: Successfully started service 'Master' on port 9097.
22/10/08 19:29:12,113 INFO [main] Master: Metrics system enabled.
22/10/08 19:29:12,125 INFO [main] HttpServer: master: HttpServer started on port 9098.
22/10/08 19:29:12,126 INFO [main] Master: Master started.
22/10/08 19:29:57,842 INFO [dispatcher-event-loop-19] Master: Registered worker
Host: 192.168.15.140
RpcPort: 37359
PushPort: 38303
FetchPort: 37569
ReplicatePort: 37093
SlotsUsed: 0()
LastHeartbeat: 0
Disks: {/mnt/disk1=DiskInfo(maxSlots: 6679, committed shuffles 0, running applications 0, shuffleAllocations: Map(), mountPoint: /mnt/disk1, usableSpace: 448284381184, avgFlushTime: 0, activeSlots: 0) status: HEALTHY dirs , /mnt/disk3=DiskInfo(maxSlots: 6716, committed shuffles 0, running applications 0, shuffleAllocations: Map(), mountPoint: /mnt/disk3, usableSpace: 450755608576, avgFlushTime: 0, activeSlots: 0) status: HEALTHY dirs , /mnt/disk2=DiskInfo(maxSlots: 6713, committed shuffles 0, running applications 0, shuffleAllocations: Map(), mountPoint: /mnt/disk2, usableSpace: 450532900864, avgFlushTime: 0, activeSlots: 0) status: HEALTHY dirs , /mnt/disk4=DiskInfo(maxSlots: 6712, committed shuffles 0, running applications 0, shuffleAllocations: Map(), mountPoint: /mnt/disk4, usableSpace: 450456805376, avgFlushTime: 0, activeSlots: 0) status: HEALTHY dirs }
WorkerRef: null
```

Shuffle OSS storage related configurations:
```properties
# If you are using Celeborn for shuffle OSS storage, these settings will be needed.
celeborn.storage.availableTypes OSS
celeborn.storage.oss.dir oss://<bucket_name>/
celeborn.storage.oss.access.key <oss_access_key>
celeborn.storage.oss.secret.key <oss_secret_key>
celeborn.storage.oss.endpoint oss-cn-<region>[-internal].aliyuncs.com
```

Shuffle ADLS Gen2 storage related configurations (requires a distribution built with `-Pazure`, such as binary releases starting with 1.0.0 or a custom build):
```properties
# ADLS Gen2 is accessed through the Hadoop ABFS connector, so it uses the HDFS storage type.
# The storage account must have hierarchical namespace enabled.
celeborn.storage.availableTypes HDFS
celeborn.storage.hdfs.dir abfss://<container>@<account>.dfs.core.windows.net/<path>
# Authentication, any `fs.azure.*` option of hadoop-azure can be passed with the `celeborn.hadoop.` prefix.
# Managed identity (recommended, no secret in the configuration; Hadoop 3.3.6 MsiTokenProvider requires
# both tenant and client ID, including for a system-assigned identity):
celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net OAuth
celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider
celeborn.hadoop.fs.azure.account.oauth2.msi.tenant.<account>.dfs.core.windows.net <tenant_id>
celeborn.hadoop.fs.azure.account.oauth2.client.id.<account>.dfs.core.windows.net <client_id>
# Or Azure Workload Identity on AKS, which gives the Celeborn pods their own identity instead of the node's
# (see the notes below):
# celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net Custom
# celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.celeborn.common.azure.AzureWorkloadIdentityTokenProvider
# Or a shared key stored in a Hadoop credential provider (`hadoop credential create fs.azure.account.key.<account>.dfs.core.windows.net -provider <provider_uri>`).
# Do not set `fs.azure.account.key.*` directly: the default Celeborn and Spark redaction rules do not mask it.
# celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net SharedKey
# celeborn.hadoop.hadoop.security.credential.provider.path <provider_uri, e.g. jceks://file/etc/celeborn/abfs.jceks>
# Creating a file on ADLS takes a network round trip, so creating writers in parallel is recommended:
celeborn.worker.writer.create.parallel.enabled true
```

Notes for ADLS Gen2:
- `AzureWorkloadIdentityTokenProvider` exchanges the service account token that the AKS workload identity webhook
  projects into the pod for a Microsoft Entra ID access token. Label the master and worker pods with
  `azure.workload.identity/use: "true"` and run them with a service account annotated with
  `azure.workload.identity/client-id`, federated with a managed identity or app registration that has the
  `Storage Blob Data Contributor` role on the storage account. The provider reads `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
  `AZURE_FEDERATED_TOKEN_FILE` and `AZURE_AUTHORITY_HOST`, which the webhook injects; each can be overridden with
  `fs.azure.account.oauth2.client.id`, `fs.azure.account.oauth2.msi.tenant`, `fs.azure.account.oauth2.token.file` and
  `fs.azure.account.oauth2.msi.authority` (optionally suffixed with `.<account>.dfs.core.windows.net`). The authority
  must be an `https` URL. Token responses larger than 64 KiB are rejected. When Microsoft Entra ID throttles token
  requests, the next attempt waits for its `Retry-After` interval, capped by
  `fs.azure.account.oauth2.workload.identity.max.retry.after.ms` (default `10000`); ABFS makes the attempts
  (`fs.azure.custom.token.fetch.retry.count`, default `3` retries). Connect and read timeouts are set with
  `fs.azure.account.oauth2.workload.identity.connect.timeout.ms` (default `10000`) and
  `fs.azure.account.oauth2.workload.identity.read.timeout.ms` (default `30000`).
- hadoop-azure 3.4.1 and later has its own `org.apache.hadoop.fs.azurebfs.oauth2.WorkloadIdentityTokenProvider`
  (HADOOP-18610). Switching to it also changes the auth type to `OAuth`, and it requires the tenant and client IDs as
  Hadoop properties instead of reading the webhook's environment variables, for example:
  ```properties
  celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net OAuth
  celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.hadoop.fs.azurebfs.oauth2.WorkloadIdentityTokenProvider
  celeborn.hadoop.fs.azure.account.oauth2.msi.tenant ${env.AZURE_TENANT_ID}
  celeborn.hadoop.fs.azure.account.oauth2.client.id ${env.AZURE_CLIENT_ID}
  celeborn.hadoop.fs.azure.account.oauth2.token.file ${env.AZURE_FEDERATED_TOKEN_FILE}
  ```
- Only `abfs://` / `abfss://` are supported. `wasb://` / `wasbs://` paths are accepted by the configuration, but the
  legacy WASB connector does not support `append` unless `fs.azure.enable.append.support` is set, so flushes fail.
- hadoop-azure buffers writes on local disk by default (`fs.azure.data.blocks.buffer=disk`, directory set by
  `fs.azure.buffer.dir`), so workers still need some local scratch space even when ADLS is the only storage.
- ABFS retries failed requests up to 30 times with backoff of up to 30 seconds (`fs.azure.io.retry.max.retries`,
  `fs.azure.io.retry.max.backoff.interval`). Keep Celeborn RPC timeouts in line with these, or lower the retry settings.
- Each append to ADLS has a much higher latency than a local disk write, so the default HDFS flushers may not drain pushed
  data fast enough: off-heap memory fills up and workers get excluded for high workload. Raise
  `celeborn.worker.flusher.hdfs.threads` (default `8`) and `celeborn.worker.flusher.hdfs.buffer.size` (default `4m`)
  well above their defaults, for example `64` and `8m`.

#### Deploy Celeborn on K8S
Please refer to our [website](https://celeborn.apache.org/docs/latest/deploy_on_k8s/)

### Deploy Spark client
Copy `$CELEBORN_HOME/spark/*.jar` to `$SPARK_HOME/jars/`.

#### Spark Configuration
To use Celeborn, the following spark configurations should be added.
```properties
# Shuffle manager class name changed in 0.3.0:
#    before 0.3.0: `org.apache.spark.shuffle.celeborn.RssShuffleManager`
#    since 0.3.0: `org.apache.spark.shuffle.celeborn.SparkShuffleManager`
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
# must use kryo serializer because java serializer do not support relocation
spark.serializer org.apache.spark.serializer.KryoSerializer

# celeborn master
spark.celeborn.master.endpoints clb-1:9097,clb-2:9097,clb-3:9097
# This is not necessary if your Spark external shuffle service is Spark 3.1 or newer
spark.shuffle.service.enabled false

# options: hash, sort
# Hash shuffle writer use (partition count) * (celeborn.push.buffer.max.size) * (spark.executor.cores) memory.
# Sort shuffle writer uses less memory than hash shuffle writer, if your shuffle partition count is large, try to use sort shuffle writer.
spark.celeborn.client.spark.shuffle.writer hash

# We recommend setting `spark.celeborn.client.push.replicate.enabled` to true to enable server-side data replication
# If you have only one worker, this setting must be false 
# If your Celeborn is using HDFS, it's recommended to set this setting to false
spark.celeborn.client.push.replicate.enabled true

# Support for Spark AQE only tested under Spark 3
# we recommend setting localShuffleReader to false for getting better performance of Celeborn
spark.sql.adaptive.localShuffleReader.enabled false

# If Celeborn is using HDFS
spark.celeborn.storage.availableTypes HDFS
spark.celeborn.storage.hdfs.dir hdfs://<namenode>/celeborn

# we recommend enabling aqe support to gain better performance
spark.sql.adaptive.enabled true
spark.sql.adaptive.skewJoin.enabled true

# Support Spark Dynamic Resource Allocation
# Required Spark version >= 3.5.0
spark.shuffle.sort.io.plugin.class org.apache.spark.shuffle.celeborn.CelebornShuffleDataIO
# Available since Spark 3.0; enabled by default since Spark 3.4.
# With AUTO (default) or ALWAYS fallback, keep tracking enabled to protect local-disk shuffle data.
spark.dynamicAllocation.shuffleTracking.enabled true

# Support ShuffleManager when defined in user jars
# Required Spark version < 4.0.0 or without SPARK-45762, highly recommended to false for ShuffleManager in user-defined jar specified by --jars or spark.jars
spark.executor.userClassPathFirst false
```

With DRA enabled, `AUTO` and `ALWAYS` fallback policies require shuffle tracking unless an external
shuffle service or Spark shuffle decommissioning is configured. Shuffle decommissioning requires
`spark.decommission.enabled=true` and `spark.storage.decommission.shuffleBlocks.enabled=true`;
also enable `spark.storage.decommission.enabled` to migrate stored blocks.
To keep all shuffle data on Celeborn, set `spark.celeborn.client.spark.shuffle.fallback.policy=NEVER`.
With `NEVER`, the application fails rather than falling back when Celeborn cannot serve a shuffle.
Shuffle tracking can then be disabled to release idle executors promptly, but only when Spark's
dynamic allocation check still passes without it: either use Spark 3.5 or later with
`spark.shuffle.sort.io.plugin.class=org.apache.spark.shuffle.celeborn.CelebornShuffleDataIO`, or
enable Spark shuffle decommissioning as described above. Otherwise, for example on Spark 3.4 without
an external shuffle service or shuffle decommissioning, Spark rejects dynamic allocation at startup.

Shuffle OSS storage related configurations:
```properties
# If you are using Celeborn for shuffle OSS storage, these settings will be needed.
spark.celeborn.storage.availableTypes OSS
spark.celeborn.storage.oss.dir oss://<bucket_name>/
spark.celeborn.storage.oss.access.key <oss_access_key>
spark.celeborn.storage.oss.secret.key <oss_secret_key>
spark.celeborn.storage.oss.endpoint oss-cn-<region>[-internal].aliyuncs.com
```

Shuffle ADLS Gen2 storage related configurations:
```properties
# Shuffle readers fetch data directly from ADLS, so the `hadoop-azure` jar matching Spark's Hadoop version
# (and its `azure-storage` dependency) must be on the Spark classpath.
spark.celeborn.storage.availableTypes HDFS
spark.celeborn.storage.hdfs.dir abfss://<container>@<account>.dfs.core.windows.net/<path>
# Managed identity (recommended, no secret in the configuration; Hadoop 3.3.6 MsiTokenProvider requires
# both tenant and client ID, including for a system-assigned identity):
spark.celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net OAuth
spark.celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider
spark.celeborn.hadoop.fs.azure.account.oauth2.msi.tenant.<account>.dfs.core.windows.net <tenant_id>
spark.celeborn.hadoop.fs.azure.account.oauth2.client.id.<account>.dfs.core.windows.net <client_id>
# Or Azure Workload Identity, for Spark pods on AKS set up for workload identity (the provider ships in the Celeborn client jar):
# spark.celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net Custom
# spark.celeborn.hadoop.fs.azure.account.oauth.provider.type.<account>.dfs.core.windows.net org.apache.celeborn.common.azure.AzureWorkloadIdentityTokenProvider
# Or keep the shared key in a Hadoop credential provider instead of the Spark configuration:
# spark.celeborn.hadoop.fs.azure.account.auth.type.<account>.dfs.core.windows.net SharedKey
# spark.celeborn.hadoop.hadoop.security.credential.provider.path <provider_uri>
# Recommended during evaluation: fail fast instead of silently falling back to Spark's built-in shuffle.
spark.celeborn.client.spark.shuffle.fallback.policy NEVER
```

### Deploy Flink client

**Important: Only Flink batch jobs are supported for now. Due to the Shuffle Service in Flink is cluster-granularity, if you want to use Celeborn in a session cluster, it will not be able to submit both streaming and batch job to the same cluster. We plan to get rid of this restriction for Hybrid Shuffle mode in a future release.**

Copy `$CELEBORN_HOME/flink/*.jar` to `$FLINK_HOME/lib/`.

#### Flink Configuration
Celeborn supports two Flink integration strategies: remote shuffle service (since Flink 1.18) and [hybrid shuffle](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/batch/batch_shuffle/#hybrid-shuffle) (since Flink 1.20).

To use Celeborn, you can choose one of them and add the following Flink configurations.

##### Flink Remote Shuffle Service Configuration
```properties
shuffle-service-factory.class: org.apache.celeborn.plugin.flink.RemoteShuffleServiceFactory
execution.batch-shuffle-mode: ALL_EXCHANGES_BLOCKING
celeborn.master.endpoints: clb-1:9097,clb-2:9097,clb-3:9097

celeborn.client.shuffle.batchHandleReleasePartition.enabled: true
celeborn.client.push.maxReqsInFlight: 128

# Network connections between peers
celeborn.data.io.numConnectionsPerPeer: 16
# threads number may vary according to your cluster but do not set to 1
celeborn.data.io.threads: 32
celeborn.client.shuffle.batchHandleCommitPartition.threads: 32
celeborn.rpc.dispatcher.numThreads: 32

# Floating buffers may need to change `taskmanager.network.memory.fraction` and `taskmanager.network.memory.max`
taskmanager.network.memory.floating-buffers-per-gate: 4096
taskmanager.network.memory.buffers-per-channel: 0
taskmanager.memory.task.off-heap.size: 512m
```
**Note**: The config option `execution.batch-shuffle-mode` should configure as `ALL_EXCHANGES_BLOCKING`.

##### Flink Hybrid Shuffle Configuration
```properties
shuffle-service-factory.class: org.apache.flink.runtime.io.network.NettyShuffleServiceFactory
taskmanager.network.hybrid-shuffle.external-remote-tier-factory.class: org.apache.celeborn.plugin.flink.tiered.CelebornTierFactory
execution.batch-shuffle-mode: ALL_EXCHANGES_HYBRID_FULL
jobmanager.partition.hybrid.partition-data-consume-constraint: ALL_PRODUCERS_FINISHED

celeborn.master.endpoints: clb-1:9097,clb-2:9097,clb-3:9097
celeborn.client.shuffle.batchHandleReleasePartition.enabled: true
celeborn.client.push.maxReqsInFlight: 128
# Network connections between peers
celeborn.data.io.numConnectionsPerPeer: 16
# threads number may vary according to your cluster but do not set to 1
celeborn.data.io.threads: 32
celeborn.client.shuffle.batchHandleCommitPartition.threads: 32
celeborn.rpc.dispatcher.numThreads: 32
```
**Note**: The config option `execution.batch-shuffle-mode` should configure as `ALL_EXCHANGES_HYBRID_FULL`.

### Deploy MapReduce client 
Copy `$CELEBORN_HOME/mr/*.jar` into `mapreduce.application.classpath` and `yarn.application.classpath`.
Meanwhile, configure the following settings in YARN and MapReduce config.
```bash
-Dyarn.app.mapreduce.am.job.recovery.enable=false
-Dmapreduce.job.reduce.slowstart.completedmaps=1
-Dmapreduce.celeborn.master.endpoints=<master-1-1>:9097
-Dyarn.app.mapreduce.am.command-opts=org.apache.celeborn.mapreduce.v2.app.MRAppMasterWithCeleborn
-Dmapreduce.job.map.output.collector.class=org.apache.hadoop.mapred.CelebornMapOutputCollector
-Dmapreduce.job.reduce.shuffle.consumer.plugin.class=org.apache.hadoop.mapreduce.task.reduce.CelebornShuffleConsumer
```
**Note**: `MRAppMasterWithCeleborn` supports setting `mapreduce.celeborn.master.endpoints` via environment variable `CELEBORN_MASTER_ENDPOINTS`.
Meanwhile, `MRAppMasterWithCeleborn` disables `yarn.app.mapreduce.am.job.recovery.enable` and sets `mapreduce.job.reduce.slowstart.completedmaps` to 1 by default.


### Deploy Tez client(Experimental)
Copy `$CELEBORN_HOME/tez/*.jar` into `mapreduce.application.classpath` and `yarn.application.classpath`.
Meanwhile, configure the following settings in hive-site config and append `org.apache.tez.dag.app.CelebornDagAppMaster` to your `tez.am.launch.cmd-opts` in the `tez-site.xml`  
```properties
tez.celeborn.master.endpoints <master-1-1>:9097
```
**Note**: `CelebornDagAppMaster` supports setting `tez.celeborn.master.endpoints` via environment variable `CELEBORN_MASTER_ENDPOINTS`.
Meanwhile, `CelebornDagAppMaster` will override following configs in tez-site.xml.

| config item                                              | override value |
|----------------------------------------------------------|----------------|
| tez.shuffle-vertex-manager.min-src-fraction              | 1.0f           |
| tez.shuffle-vertex-manager.max-src-fraction              | 1.0f           |
| tez.runtime.transfer.data-via-events.enabled             | false          |
| tez.runtime.transfer.data-via-events.support.in-mem.file | false          |
| tez.runtime.pipelined-shuffle.enabled                    | false          |
| tez.am.node-unhealthy-reschedule-tasks                   | false          |

### Best Practice
If you want to set up a production-ready Celeborn cluster, your cluster should have at least 3 masters and at least 4 workers.
Masters and works can be deployed on the same node but should not deploy multiple masters or workers on the same node.
See more detail in [CONFIGURATIONS](https://celeborn.apache.org/docs/latest/configuration/)

### Support Spark Dynamic Allocation
For Spark versions >= 3.5.0, Celeborn can be used with Dynamic Resource Allocation(DRA) 
when `spark.shuffle.sort.io.plugin.class` is set to `org.apache.spark.shuffle.celeborn.CelebornShuffleDataIO`.
Check [SPARK-42689](https://issues.apache.org/jira/browse/SPARK-42689) and [CELEBORN-911](https://issues.apache.org/jira/browse/CELEBORN-911)
for more details.

For Spark versions < 3.5.0, we provide a patch to enable users to use Spark with DRA and Celeborn.
- For Spark 3.0 check [Spark3.0 Patch](assets/spark-patch/Celeborn_Dynamic_Allocation_spark3_0.patch).
- For Spark 3.1 check [Spark3.1 Patch](assets/spark-patch/Celeborn_Dynamic_Allocation_spark3_1.patch).
- For Spark 3.2 check [Spark3.2 Patch](assets/spark-patch/Celeborn_Dynamic_Allocation_spark3_2.patch).
- For Spark 3.3 check [Spark3.3 Patch](assets/spark-patch/Celeborn_Dynamic_Allocation_spark3_3.patch).
- For Spark 3.4 check [Spark3.4 Patch](assets/spark-patch/Celeborn_Dynamic_Allocation_spark3_4.patch).

### Metrics
Celeborn has various metrics. [METRICS](https://celeborn.apache.org/docs/latest/monitoring/#metrics)

## Community and Support

### Subscribe Mailing Lists

Mail List is the most recognized form of communication in the Apache community.
Contact us through the following mailing list.

| Name                                                       | Scope                           |                                                          |                                                               |                                                                    |
|:-----------------------------------------------------------|:--------------------------------|:---------------------------------------------------------|:--------------------------------------------------------------|:-------------------------------------------------------------------|
| [dev@celeborn.apache.org](mailto:dev@celeborn.apache.org)  | Development-related discussions | [Subscribe](mailto:dev-subscribe@celeborn.apache.org)    | [Unsubscribe](mailto:dev-unsubscribe@celeborn.apache.org)     | [Archives](http://mail-archives.apache.org/mod_mbox/celeborn-dev/) |


### Report Issues or Submit Pull Request

If you meet any questions, feel free to file a 🔗[Jira Ticket](https://issues.apache.org/jira/projects/CELEBORN/issues) or connect us and fix it by submitting a 🔗[Pull Request](https://github.com/apache/celeborn/pulls).

| IM       | Contact Info                                                                                                                              | 
|:---------|:------------------------------------------------------------------------------------------------------------------------------------------|
| Slack    | 🔗[Slack](https://join.slack.com/t/apachecelebor-kw08030/shared_invite/zt-1ju3hd5j8-4Z5keMdzpcVMspe4UJzF4Q)                               | 
| DingTalk | 🔗[DingTalk](https://qr.dingtalk.com/action/joingroup?code=v1,k1,5rSjiwkE/hseP8CbLqiZUid6c3QKW1L6wnCbfHGnZu4=&_dt_no_comment=1&origin=11) | 


### How to Contribute

This is an active open-source project. We are always open to developers who want to use the system or contribute to it. 
See more detail in [Contributing](CONTRIBUTING.md).
