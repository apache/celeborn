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

# Deploy Celeborn on Kubernetes

Celeborn currently supports rapid deployment by using helm.

## Before Deploy

1. You should have a Running Kubernetes Cluster.
2. You should understand simple Kubernetes deploy related,
   e.g. [Kubernetes Resources](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/).
3. You have
   enough [permissions to create resources](https://kubernetes.io/docs/concepts/configuration/organize-cluster-access-kubeconfig/).
4. Installed [Helm](https://helm.sh/docs/intro/install/).

## Deploy

### 1. Get Celeborn Binary Package

You can find released version of Celeborn on [Downloading Page](https://celeborn.apache.org/download/).

Of course, you can build binary package from master branch or your own branch by using `./build/make-distribution.sh` in
source code.

> Notice: Celeborn supports automatic builds on linux aarch64 platform via `aarch64` profile. `aarch64` profile requires glibc version 3.4.21. There is potential problematic frame `C  [libc.so.6+0x8412a]` for other glibc version like 2.x etc.

Anyway, you should unzip and into binary package.

### 2. Modify Celeborn Configurations

> Notice: Celeborn Charts Template Files is in the experimental instability stage, the subsequent optimization will be
> adjusted.

The configuration in `./charts/celeborn/values.yaml` you should focus on modifying is:

* image repository - Get images from which repository
* image tag - Which version of image to use
* master.replicas - Number of celeborn master replicas
* worker.replicas - Number of celeborn worker replicas
* volumes - How and where to mount volumes
(For more information, [Volumes](https://kubernetes.io/docs/concepts/storage/volumes))

### [Optional] Build Celeborn Docker Image

Maybe you want to make your own celeborn docker image, you can use `docker build . -f docker/Dockerfile` in Celeborn
Binary.

### 3. Helm Install Celeborn Charts

More details in [Helm Install](https://helm.sh/docs/helm/helm_install/)

```
cd ./charts/celeborn

helm install celeborn -n <namespace> .
```

### 4. Check Celeborn

After the above operation, you should be able to find the corresponding Celeborn Master/Worker
by `kubectl get pods -n <namespace>`

Etc.

```
NAME                READY     STATUS             RESTARTS   AGE
celeborn-master-0   1/1       Running            0          1m
...
celeborn-worker-0   1/1       Running            0          1m
...
```

Given that Celeborn Master/Worker Pod takes time to start, you can see the following phenomenon:

```
** server can't find celeborn-master-0.celeborn-master-svc.default.svc.cluster.local: NXDOMAIN

waiting for master
Server:         172.17.0.10
Address:        172.17.0.10#53

...

Name:   celeborn-master-0.celeborn-master-svc.default.svc.cluster.local
Address: 10.225.139.80

Server:         172.17.0.10
Address:        172.17.0.10#53

starting org.apache.celeborn.service.deploy.master.Master, logging to /opt/celeborn/logs/celeborn--org.apache.celeborn.service.deploy.master.Master-1-celeborn-master-0.out

...

23/03/23 14:10:56,081 INFO [main] RaftServer: 0: start RPC server
23/03/23 14:10:56,132 INFO [nioEventLoopGroup-2-1] LoggingHandler: [id: 0x83032bf1] REGISTERED
23/03/23 14:10:56,132 INFO [nioEventLoopGroup-2-1] LoggingHandler: [id: 0x83032bf1] BIND: 0.0.0.0/0.0.0.0:9872
23/03/23 14:10:56,134 INFO [nioEventLoopGroup-2-1] LoggingHandler: [id: 0x83032bf1, L:/0:0:0:0:0:0:0:0:9872] ACTIVE
23/03/23 14:10:56,135 INFO [JvmPauseMonitor0] JvmPauseMonitor: JvmPauseMonitor-0: Started
23/03/23 14:10:56,208 INFO [main] Master: Metrics system enabled.
23/03/23 14:10:56,216 INFO [main] HttpServer: master: HttpServer started on port 9098.
23/03/23 14:10:56,216 INFO [main] Master: Master started.
```

### 5. Access Celeborn Service

The Celeborn Master/Worker nodes deployed via official Helm charts run as [StatefulSet](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/),
it can be accessed through Pod IP or [Stable Network ID (DNS name)](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#stable-network-id),
in above case, the Master/Worker nodes can be accessed through:

```
celeborn-master-0.celeborn-master-svc.default.svc.cluster.local`
...
celeborn-worker-0.celeborn-worker-svc.default.svc.cluster.local`
...
```

After a restart, the StatefulSet Pod IP changes but the DNS name remains, this is important for rolling upgrade.

When bind address is not set explicitly, Celeborn worker is going to find the first non-loopback address to bind. By default,
it uses IP address both for address binding and registering, that causes the Master and Client use the IP address to access the
Worker, it's problematic after Worker restart as explained above, especially when Graceful Shutdown is enabled.

You may want to set `celeborn.network.bind.preferIpAddress=false` to address such issue. Note that, depends on your Kubernetes
network infrastructure, this may cause pressure on DNS service or other network issues compared with using IP address directly.

### 6. Build Celeborn Client

Here, without going into detail on how to configure Spark/Flink/MapReduce to find celeborn master/worker, mention the key
configuration:

```
spark.celeborn.master.endpoints: celeborn-master-0.celeborn-master-svc.<namespace>:9097,celeborn-master-1.celeborn-master-svc.<namespace>:9097,celeborn-master-2.celeborn-master-svc.<namespace>:9097
```

You can find why config endpoints such way
in [Kubernetes DNS for Service And Pods](https://kubernetes.io/docs/concepts/services-networking/dns-pod-service/)

> Notice: You should ensure that Spark/Flink/MapReduce can find the Celeborn Master/Worker via IP or the Kubernetes DNS mentioned
> above

## Autoscaling with OpenKruise

`OpenKruiseScaleManager` manages an existing OpenKruise StatefulSet using
`apps.kruise.io/v1beta1`. Install OpenKruise and deploy Workers with that resource before
enabling this manager. The Helm chart's native Kubernetes StatefulSet is not managed by this implementation.
Binary distributions include the manager and its dependencies in `master-jars`.

Configure the Master with the Worker StatefulSet's namespace and name:

```properties
celeborn.scale.manager.class org.apache.celeborn.service.deploy.master.scale.OpenKruiseScaleManager
celeborn.scale.kubernetes.namespace celeborn
celeborn.scale.kubernetes.workerStatefulSet workers
celeborn.scale.up.enabled true
celeborn.scale.down.enabled true
celeborn.scale.workerNumber.min 2
celeborn.scale.workerNumber.max 10
```

The Worker StatefulSet requires `spec.ordinals.start` to be `0`. Omit the field to use the default.
Set `celeborn.worker.index` to the Pod ordinal for each managed Worker. With the default
StatefulSet Pod hostname, `celeborn-env.sh` can pass the ordinal to `start-worker.sh`:

```bash
export CELEBORN_WORKER_JAVA_OPTS="${CELEBORN_WORKER_JAVA_OPTS:-} -Dceleborn.worker.index=${HOSTNAME##*-}"
```

Leave `celeborn.worker.index` at its default of `-1` for static Workers. Enable metric
collection on every Worker:

```properties
celeborn.metrics.worker.scale.enabled true
```

The manager uses the Kubernetes client's standard credentials, including the Master's
ServiceAccount when running in a Pod. Bind a Role with the following rules in the Worker namespace
to that ServiceAccount:

```yaml
rules:
  - apiGroups: ["apps.kruise.io"]
    resources: ["statefulsets"]
    verbs: ["get", "patch"]
```

The default calculator uses memory pressure, normalized system load and disk usage to choose
the target Worker count. It supports the dynamic settings listed in
[Master configuration](configuration/master.md). The shared coordinator drains Workers before
removing their ordinals and recommissions draining or Idle Workers when more capacity is needed.

In HA deployments, enable autoscaling after all Masters support the scale checkpoint and
all managed Workers register their ordinals. The
leader records the target in Raft before updating the StatefulSet. After a leadership change,
the new leader waits for fresh Worker metrics and checks the StatefulSet before counting
the replacement capacity. Snapshots created before the checkpoint was introduced contain
no compensation history.

An operation completes after the controller observes its generation and reports the requested
replica count; ready replicas are not required. Conditions such as `FailedCreatePod` report
reconciliation failures, but the controller continues retrying. The manager keeps the operation
pending until it converges.
