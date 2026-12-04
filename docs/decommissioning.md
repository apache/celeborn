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
`org.apache.celeborn.service.deploy.worker.decommission.DecommissionSignalChecker`. The worker
calls it every `celeborn.worker.decommission.signal.checkInterval`. The first time it returns
`true`, the worker runs the same decommission as the worker REST API with type `Decommission`,
and polling stops.

Things to know:

- The trigger is one-way. A later `false` does not recommission the worker.
- The worker does not poll the checker while it is already decommissioning or shutting down.
  A worker in `DecommissionThenIdle` is still polled, and a signal moves it to `Decommission`.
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

On Kubernetes, a `preStop` hook that only touches the file is not enough. Kubernetes sends
SIGTERM as soon as the hook returns, usually before the next poll, and the worker then shuts down
without decommissioning. The hook must touch the file and then wait until the worker reports
`InDecommission`. The worker's `GET /api/v1/workers` REST API returns its state in the
`workerState` field. By default the worker's HTTP server binds to the pod address, not loopback,
so the hook calls it on the pod IP and `celeborn.worker.http.port`, like the Helm chart's
`worker-drain.sh` does. Sleeping for longer than the check interval also works if `curl` isn't
available. If the hook can't create the file, it exits right away. It also gives up after 60s so
an unreachable endpoint can't hold the pod for the whole grace period. Keep that limit a few check
intervals long.

When only the hook creates the file, keep it on the container's own filesystem, not on a volume.
Kubernetes also runs `preStop` before it restarts a container that failed its liveness probe. The
restarted container starts with a fresh filesystem, so the file is gone and the new worker doesn't
decommission itself. A volume, even an `emptyDir`, would still have the file. The example uses
`/tmp`, which needs a writable root filesystem. Set
`celeborn.worker.decommission.signal.file.path` to the same path.

```yaml
spec:
  # Longer than celeborn.worker.decommission.forceExitTimeout (6h by default) plus preStop time.
  terminationGracePeriodSeconds: 22200
  containers:
    - name: celeborn-worker
      env:
        - name: POD_IP
          valueFrom:
            fieldRef:
              fieldPath: status.podIP
        # Must match celeborn.worker.http.port.
        - name: WORKER_HTTP_PORT
          value: "9096"
      lifecycle:
        preStop:
          exec:
            command:
              - /bin/sh
              - -c
              - |
                # Must match celeborn.worker.decommission.signal.file.path.
                SIGNAL_FILE=/tmp/celeborn-decommission
                touch "$SIGNAL_FILE" || exit 1
                case "$POD_IP" in
                  *:*) HOST="[$POD_IP]" ;;
                  *) HOST="$POD_IP" ;;
                esac
                URL="http://$HOST:$WORKER_HTTP_PORT/api/v1/workers"
                DEADLINE=$(($(date +%s) + 60))
                while [ "$(date +%s)" -lt "$DEADLINE" ]; do
                  curl -s --connect-timeout 2 --max-time 5 "$URL" |
                    grep -Eq '"workerState" *: *"InDecommission"' && exit 0
                  sleep 1
                done
                exit 1
```

The decommission itself runs after SIGTERM and waits up to
`celeborn.worker.decommission.forceExitTimeout` for shuffle data to expire. Kubernetes kills the
pod once `terminationGracePeriodSeconds` runs out, so set it larger than that timeout.

### Custom checker

Put a class like the one below on the worker classpath. It needs a public constructor that takes
a `CelebornConf`. The worker calls the checker like this:

1. `shouldDecommission` runs every check interval on a single dedicated thread, so calls never
   overlap.
2. The first time it returns `true`, the worker triggers the decommission, stops polling, and then
   calls `getReason` once for its log. It skips that call if the worker has started stopping.
3. When the worker stops, it interrupts the polling thread, waits up to 5s for an in-flight check,
   and then calls `close` once.

Implementations must follow these rules:

- `shouldDecommission`, `getReason` and `close` must all return quickly and put their own timeouts
  on any I/O, such as an HTTP call to a metadata endpoint. The worker doesn't time them out, and a
  check that blocks forever means the signal is never acted on.
- `close` can run while a `shouldDecommission` or `getReason` call is still in flight, if that
  call ignored the interrupt and outlived the 5s wait. No new call starts once the worker begins
  stopping. So `close` must be thread-safe against that call and must not wait for it. The worker
  also stops waiting for `close` after 5s and keeps shutting down.

```java
import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.service.deploy.worker.decommission.DecommissionSignalChecker;

public class SpotNoticeChecker implements DecommissionSignalChecker {
  public SpotNoticeChecker(CelebornConf conf) {
    // read settings from conf, open clients
  }

  @Override
  public boolean shouldDecommission() throws Exception {
    return spotInterruptionNoticed(); // e.g. query the instance metadata endpoint
  }

  @Override
  public String getReason() {
    return "spot interruption notice";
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
