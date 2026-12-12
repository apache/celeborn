---
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at
    
      https://www.apache.org/licenses/LICENSE-2.0
    
  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

Decommissioning
===

## Worker Decommission

Celeborn provides support for decommissioning workers via a REST API, which enables administrators to
efficiently manage cluster resizing and the removal of unhealthy worker nodes without disrupting ongoing jobs.

## Decommission Process

Here's a detailed breakdown of how the decommissioning process works:

- Decommissioning Request: Administrators can send a decommission request through the REST API
to initiate the process for one or more worker nodes.

- Handling New Requests: Once the decommissioning process starts, the affected worker nodes will no longer
accept new shuffle slot requests or new data. This ensures that no new tasks are assigned to
the workers that are set to be decommissioned.

- Existing Data Handling: The worker nodes will continue to handle their existing shuffle partitions
until all the partitions have expired. This mechanism ensures that current jobs running on these nodes
can complete their data shuffle operations without interruption.

- Worker Exit: After all existing shuffle partitions on the worker nodes have expired,
the workers will gracefully exit. This ensures that the node is safely removed from the cluster
without causing data loss or job failures.

This decommissioning process is essential for maintaining cluster health and efficiency,
as it allows for the smooth removal of unhealthy nodes and enables dynamic resizing of the cluster
to meet varying workload demands.

## Decommission Configuration

| Key                                               | Value |
|---------------------------------------------------|-------| 
| celeborn.worker.decommission.forceExitTimeout     | 6h    |
| celeborn.worker.decommission.checkInterval        | 30s   |
| celeborn.worker.decommission.signal.checker       | org.apache.celeborn.service.deploy.worker.decommission.NoOpDecommissionSignalChecker |
| celeborn.worker.decommission.signal.checkInterval | 30s   |
| celeborn.worker.decommission.signal.file.path     | (none) |

> `forceExitTimeout` is read once at decommission start and is **not dynamically changeable**
> for the running decommission. You can override it **per decommission** via the `timeout`
> field/param of the worker `exit` API (see below) or the CLI `--exit-timeout` option, without
> restarting the worker or editing configuration.


## Perform Decommissioning

Administrators perform decommissioning operation in two approaches:

1. Via Celeborn Worker REST API endpoint:
  ```shell
  curl -X POST -H "Content-Type: application/json" -d '{"type":"Decommission"}' http://ip:port/api/v1/workers/exit
  ```
  You can override `celeborn.worker.decommission.forceExitTimeout` for this single decommission
  by passing an optional `timeout` duration (e.g. `600s`/`30m`/`1h`); if omitted, the config
  value (default `6h`) is used:
  ```shell
  curl -X POST -H "Content-Type: application/json" -d '{"type":"Decommission","timeout":"30m"}' http://ip:port/api/v1/workers/exit
  ```
2. Via Celeborn Master(Leader) REST API endpoint:
  ```shell
  curl -X POST -H "Content-Type: application/json" -d '{"eventType":"Decommission","workers":[{"host":"192.168.15.140","rpcPort":"37359","pushPort":"38303","fetchPort":"37569","replicatePort":"37093"},{"host":"192.168.15.141","rpcPort":"37359","pushPort":"38303","fetchPort":"37569","replicatePort":"37093"}]}' http://ip:port/api/v1/workers/events
  curl -X POST -H "Content-Type: application/json" -d '{"eventType":"DecommissionThenIdle","workers":[{"host":"192.168.15.140","rpcPort":"37359","pushPort":"38303","fetchPort":"37569","replicatePort":"37093"},{"host":"192.168.15.141","rpcPort":"37359","pushPort":"38303","fetchPort":"37569","replicatePort":"37093"}]}' http://ip:port/api/v1/workers/events
  ```

Details of decommissioning interface can refer to [REST API](../restapi/#rest-api)

## Self-decommission via external signal

A worker can decommission itself when something outside Celeborn says the host is going away,
such as a spot-instance interruption notice, a Kubernetes node drain, or a maintenance agent.
Set `celeborn.worker.decommission.signal.checker` to an implementation of
`org.apache.celeborn.common.decommission.DecommissionSignalChecker`, which is in the
`celeborn-common` module. The worker calls it every
`celeborn.worker.decommission.signal.checkInterval`. The first time it returns `true`, the worker
runs the same decommission as the worker REST API with type `Decommission`, and polling stops.

Things to know:

- The trigger is one-way. A later `false` does not recommission the worker.
- A signal changes nothing if the worker is already decommissioning or shutting down. A worker in
  `DecommissionThenIdle` moves to `Decommission`.
- An exception from the checker is logged and treated as "no signal".
- If the class can't be loaded, doesn't implement the interface, or its constructor throws, the
  worker fails to start with an error that names the config key and the class.
- The default `NoOpDecommissionSignalChecker` never signals, and the worker starts no polling
  thread for it.
- Clear the signal before restarting a decommissioned worker. If it's still there (for example,
  the marker file still exists), the restarted worker decommissions itself again after one check
  interval.

### File-based checker

Celeborn ships `FileDecommissionSignalChecker`, which signals once a regular file exists at
`celeborn.worker.decommission.signal.file.path`. A directory at that path doesn't count. For
example, with this in `celeborn-defaults.conf`, a spot-notice agent can run
`touch /var/run/celeborn/decommission`:

```properties
celeborn.worker.decommission.signal.checker org.apache.celeborn.service.deploy.worker.decommission.FileDecommissionSignalChecker
celeborn.worker.decommission.signal.file.path /var/run/celeborn/decommission
celeborn.worker.decommission.signal.checkInterval 10s
```

Whatever creates the file must be able to write to that directory, and the worker must be able to
see the file there. The default image runs as the non-root `celeborn` user and doesn't create
`/var/run/celeborn`, so on Kubernetes mount a writable volume there, such as an `emptyDir`. If a
sidecar creates the file, mount the same volume in the sidecar too.

Whatever creates the file also has to delete it once the event is over, for example when the
maintenance is cancelled or the node stays. A volume keeps the file when the worker container
restarts in the same pod, so a restarted worker that still sees it decommissions itself again.

On Kubernetes with the Helm chart, decommission a worker that Kubernetes is removing with the
chart's `worker.drain` instead of this checker. Its `preStop` hook
(`charts/celeborn/files/worker-drain.sh`) asks the worker to decommission through the REST API and
holds the pod while the worker drains. The file checker is for agents that can't reach the
worker's HTTP API, such as a spot-notice daemon on the node or a sidecar that shares only a volume
with the worker.

By default `worker.drain` only decommissions on a StatefulSet scale-in. A node drain or a rollout
takes the graceful-shutdown path, and if the worker's storage doesn't outlive the pod, its
in-flight shuffle data is lost. Set `worker.drain.alwaysDecommission=true` to decommission on
every termination. Also raise `worker.terminationGracePeriodSeconds` (30s by default) above
`celeborn.worker.decommission.forceExitTimeout` (6h by default), or Kubernetes kills the worker
mid-drain. The chart's `README.md` covers both settings.

A `preStop` hook that only touches the file isn't enough. Kubernetes sends SIGTERM as soon as the
hook returns, usually before the next check, and the worker then shuts down without
decommissioning.

### Custom checker

Put a class like the one below on the worker classpath. It needs a public constructor that takes
a `CelebornConf`. The worker calls the checker like this:

1. `shouldDecommission` runs every check interval on a single dedicated thread, so calls never
   overlap.
2. The first time it returns `true`, the worker triggers the decommission and stops polling.
3. When the worker stops, it interrupts the polling thread, waits up to 5s for an in-flight check,
   and then calls `close` once, waiting up to another 5s for it. A check that returns `true` after
   the worker began stopping is ignored.

Implementations must follow these rules:

- `shouldDecommission` and `close` must both return quickly and put their own timeouts on any
  I/O, such as an HTTP call to a metadata endpoint. The worker doesn't time out a check, and one
  that blocks forever means the signal is never acted on. A `close` still running after 5s is
  left behind on a daemon thread, and an exception from it is only logged.
- `close` can run while a `shouldDecommission` call is still in flight, if that call ignored the
  interrupt and outlived the 5s wait. No new call starts after the worker has stopped polling.
  So `close` must be thread-safe against that call and must not wait for it.
- `close` isn't guaranteed to run. If a check ignores the interrupt and
  `celeborn.worker.graceful.shutdown.timeout` is under 5s (600s by default), the JVM can exit
  during the 5s wait, before `close` is called.

```java
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.decommission.DecommissionSignalChecker;

public class SpotNoticeChecker implements DecommissionSignalChecker {
  public SpotNoticeChecker(CelebornConf conf) {
    // read settings from conf, open clients
  }

  @Override
  public boolean shouldDecommission() throws Exception {
    return spotInterruptionNoticed(); // e.g. query the instance metadata endpoint
  }
}
```

## Decommission Monitoring

Administrators can monitor the status of the workers to ensure they are gracefully exiting
after all tasks are complete.

Administrators can monitor the status of the workers under decommission through worker REST API [ip:port/isDecommissioning](../monitoring/#worker_1)
or worker metrics [IsDecommissioningWorker](../monitoring/#worker).
Also, administrator can monitor count of workers decommissioned through master metrics [DecommissionWorkerCount](../monitoring/#master).

By providing a REST API and metrics for decommissioning workers,
Celeborn ensures that cluster administrators have a robust and flexible tool
to manage cluster resources effectively, enhancing overall system stability and performance.
