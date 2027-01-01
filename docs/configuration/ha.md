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

<!--begin-include-->
| Key | Default | isDynamic | Description | Since | Deprecated |
| --- | ------- | --------- | ----------- | ----- | ---------- |
| celeborn.master.ha.enabled | false | false | When true, master nodes run as Raft cluster mode. | 0.3.0 | celeborn.ha.enabled | 
| celeborn.master.ha.graceful.shutdown.enabled | false | false | When true, the master will transfer Raft leadership before shutting down gracefully. This reduces chances of client side failures by avoiding the Raft election window where no leader is available. | 0.7.0 |  | 
| celeborn.master.ha.graceful.shutdown.timeout | 30s | false | Timeout for the master graceful shutdown process including Raft leadership transfer. Used as the shutdown hook timeout and the transfer-leadership request timeout. | 0.7.0 |  | 
| celeborn.master.ha.heartbeat.batch.enabled | false | false | Whether to aggregate worker/app heartbeats on the raft leader and flush them periodically as a single BatchHeartbeat raft log entry, reducing raft log entries, fsyncs and state machine applies by roughly the number of heartbeats per flush window. | 1.0.0 |  | 
| celeborn.master.ha.heartbeat.batch.interval | 1s | false | The interval at which aggregated heartbeats are flushed as a single raft log entry. Heartbeat replies do not wait for raft replication when batching is enabled, so a larger interval only means the leader may lose at most one interval of heartbeat metadata on failover, which is negligible compared to the worker/app heartbeat timeouts (120s/300s by default). | 1.0.0 |  | 
| celeborn.master.ha.node.&lt;id&gt;.client.host | &lt;undefined&gt; | false | Externally-reachable host advertised to clients as the leader-redirect address for master node <id> in HA mode. Only the client-facing redirect hint uses it; Raft peer traffic keeps using celeborn.master.ha.node.<id>.ratis.host / celeborn.master.ha.node.<id>.host. Accepts a hostname, an IPv4 address or an IPv6 address, with or without []. If not provided, fallback to celeborn.master.ha.node.<id>.host. | 1.0.0 |  | 
| celeborn.master.ha.node.&lt;id&gt;.host | &lt;required&gt; | false | Host to bind of master node <id> in HA mode. | 0.3.0 | celeborn.ha.master.node.&lt;id&gt;.host | 
| celeborn.master.ha.node.&lt;id&gt;.internal.port | 8097 | false | Internal port for the workers and other masters to bind to a master node <id> in HA mode. | 0.5.0 |  | 
| celeborn.master.ha.node.&lt;id&gt;.port | 9097 | false | Port to bind of master node <id> in HA mode. | 0.3.0 | celeborn.ha.master.node.&lt;id&gt;.port | 
| celeborn.master.ha.node.&lt;id&gt;.ratis.port | 9872 | false | Ratis port to bind of master node <id> in HA mode. | 0.3.0 | celeborn.ha.master.node.&lt;id&gt;.ratis.port | 
| celeborn.master.ha.ratis.leader.progress.check.enabled | false | false | Enable automatic leader step-down when pending Raft submissions stall beyond celeborn.master.ha.ratis.leader.progress.stall.threshold, and let /healthz report a stalled leader as unhealthy. When disabled, stalls are only reported through metrics and logs. | 1.0.0 |  | 
| celeborn.master.ha.ratis.leader.progress.stall.threshold | 30s | false | Duration for which pending Raft submissions may remain uncompleted or fail to advance the Ratis applied index before the leader is considered stalled. Workers and applications do not expire while it is stalled. Keep it below celeborn.master.heartbeat.worker.timeout and celeborn.master.heartbeat.application.timeout. | 1.0.0 |  | 
| celeborn.master.ha.ratis.leader.step.down.cooldown | 60s | false | Minimum interval between consecutive automatic progress-stall leader step-downs on this master to prevent leadership flapping during cluster-wide storage stalls. | 1.0.0 |  | 
| celeborn.master.ha.ratis.leader.step.down.max.per.window | 3 | false | Maximum number of automatic progress-stall leader step-downs allowed within celeborn.master.ha.ratis.leader.step.down.rate.window on this master. | 1.0.0 |  | 
| celeborn.master.ha.ratis.leader.step.down.rate.window | 10m | false | Sliding time window for celeborn.master.ha.ratis.leader.step.down.max.per.window limiting automatic progress-stall leader step-downs. | 1.0.0 |  | 
| celeborn.master.ha.ratis.raft.rpc.type | netty | false | RPC type for Ratis, available options: netty, grpc. | 0.3.0 | celeborn.ha.master.ratis.raft.rpc.type | 
| celeborn.master.ha.ratis.raft.server.close.threshold | 60s | false | Threshold for the Ratis JvmPauseMonitor to close the local raft server after a JVM/host pause, e.g. long GC, VM live migration or jmap -F. Maps to Ratis raft.server.close.threshold. Once exceeded, the master leaves the raft group until the process is restarted. Takes precedence over the celeborn.ratis.raft.server.close.threshold passthrough when both are set. | 1.0.0 |  | 
| celeborn.master.ha.ratis.raft.server.storage.dir | /tmp/ratis | false | Root storage directory to hold RaftServer data. | 0.3.0 | celeborn.ha.master.ratis.raft.server.storage.dir | 
| celeborn.master.ha.ratis.raft.server.storage.startup.option | RECOVER | false | Startup option of RaftServer storage. Available options: RECOVER, FORMAT. | 0.5.0 |  | 
| celeborn.master.ha.ratis.request.submit.timeout | 30s | false | Maximum time to wait for a Ratis client request future in HARaftServer.submitRequest before failing the RPC with a retryable error. This does not bound the time Ratis takes to return the future. Keep it below celeborn.masterClient.rpc.askTimeout so clients receive the retryable error before their own ask times out. Set to 0 to disable the timeout and wait indefinitely. | 1.0.0 |  | 
| celeborn.master.ha.ratis.unexpected.close.action | exit | false | Action when the local raft server is closed unexpectedly, i.e. not via the master stop flow, e.g. closed by the Ratis JvmPauseMonitor after a JVM pause longer than raft.server.close.threshold. 'exit' logs a fatal message and exits the master process so that supervisors (systemd/K8s) can restart it and the node rejoins the raft group; 'none' only logs. | 1.0.0 |  | 
<!--end-include-->
