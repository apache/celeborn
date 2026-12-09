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
| celeborn.client.metrics.appLabels |  | false | Custom metric labels sent from the client in each application heartbeat and applied to client metrics exposed on the master's Prometheus endpoint. Labels' pattern is: `<label1_key>=<label1_value>[,<label2_key>=<label2_value>]*`; e.g. `env=prod,version=1` | 0.7.0 |  | 
| celeborn.client.metrics.enabled | false | false | When true, the LifecycleManager collects client-side metrics. Requires `celeborn.metrics.enabled` to also be true. Note that client metrics are only emitted in application heartbeats when `celeborn.client.metrics.appLabels` is set. | 0.7.0 |  | 
| celeborn.client.metrics.finalHeartbeat.timeout | 5s | false | Maximum time to wait for the master to acknowledge the final application heartbeat sent on shutdown, which flushes the remaining client metrics. | 1.0.0 |  | 
| celeborn.metrics.capacity | 4096 | false | The maximum number of metrics which a source can use to generate output strings. | 0.2.0 |  | 
| celeborn.metrics.collectPerfCritical.enabled | false | false | It controls whether to collect metrics which may affect performance. When enable, Celeborn collects them. | 0.2.0 |  | 
| celeborn.metrics.conf | &lt;undefined&gt; | false | Custom metrics configuration file path. Default use `metrics.properties` in classpath. | 0.3.0 |  | 
| celeborn.metrics.enabled | true | false | When true, enable metrics system. | 0.2.0 |  | 
| celeborn.metrics.extraLabels |  | false | If default metric labels are not enough, extra metric labels can be customized. Labels' pattern is: `<label1_key>=<label1_value>[,<label2_key>=<label2_value>]*`; e.g. `env=prod,version=1` | 0.3.0 |  | 
| celeborn.metrics.json.path | /metrics/json | false | URI context path of json metrics HTTP server. | 0.4.0 |  | 
| celeborn.metrics.json.pretty.enabled | true | false | When true, view metrics in json pretty format | 0.4.0 |  | 
| celeborn.metrics.loggerSink.output.enabled | false | false | Whether to output scraped metrics to the logger. This config will have effect if you enabled logger sink.If you will not scrape metrics periodically, do add `org.apache.celeborn.common.metrics.sink.LoggerSink` to metrics.properties. | 0.6.0 |  | 
| celeborn.metrics.loggerSink.scrape.interval | 30min | false | The interval of logger sink to scrape its own metrics. This config will have effect if you enabled logger sink. If you will not scrape metrics periodically, do add `org.apache.celeborn.common.metrics.sink.LoggerSink` to metrics.properties. | 0.6.0 |  | 
| celeborn.metrics.master.clientMetrics.enabled | false | false | When true, the master exposes client-side metrics forwarded in application heartbeats on its Prometheus endpoint. | 0.7.0 |  | 
| celeborn.metrics.master.clientMetrics.removedApp.retention | 120s | false | How long to retain removed application IDs in the client metrics source to reject late heartbeats after an application is lost. Entries older than this are periodically evicted. | 0.7.0 |  | 
| celeborn.metrics.master.clientMetrics.seriesCardinality.warnThreshold | 1000 | false | Client metric series are keyed only by their (low-cardinality) label set and are only reclaimed when an application is lost, so a high-cardinality `celeborn.client.metrics.appLabels` configuration can grow the number of distinct series without bound. If the number of tracked series exceeds this threshold, the master logs a one-time warning. | 0.7.0 |  | 
| celeborn.metrics.prefix | metrics | false | Prefix metrics with this value. It must be a valid Prometheus metric name, matching the regex `[a-zA-Z_][a-zA-Z0-9_]*`. | 1.0.0 |  | 
| celeborn.metrics.prometheus.path | /metrics/prometheus | false | URI context path of prometheus metrics HTTP server. | 0.4.0 |  | 
| celeborn.metrics.sample.rate | 1.0 | false | It controls if Celeborn collect timer metrics for some operations. Its value should be in [0.0, 1.0]. | 0.2.0 |  | 
| celeborn.metrics.timer.slidingWindow.size | 4096 | false | The sliding window size of timer metric. | 0.2.0 |  | 
| celeborn.metrics.worker.app.topResourceConsumption.bytesWrittenThreshold | 0b | false | Threshold of bytes written for top resource consumption applications list of worker. The application which has bytes written less than this threshold will not be included in the top resource consumption list, including diskBytesWritten, hdfsBytesWritten, s3BytesWritten and ossBytesWritten. | 0.6.0 |  | 
| celeborn.metrics.worker.app.topResourceConsumption.count | 0 | false | Size for top items about top resource consumption applications list of worker. The top resource consumption is determined by sum of diskBytesWritten, hdfsBytesWritten, s3BytesWritten and ossBytesWritten. The top resource consumption count prevents the total number of metrics from exceeding the metrics capacity. Note: This will add applicationId as label which is considered as a high cardinality label, be careful enabling it on metrics systems that are not optimized for high cardinality columns. | 0.6.0 |  | 
| celeborn.metrics.worker.appLevel.enabled | true | false | When true, enable worker application level metrics. Note: applicationId is considered as a high cardinality label, be careful enabling it on metrics systems that are not optimized for high cardinality columns. | 0.6.0 |  | 
| celeborn.metrics.worker.pauseSpentTime.forceAppend.threshold | 10 | false | Force append worker pause spent time even if worker still in pause serving state. Help user can find worker pause spent time increase, when worker always been pause state. |  |  | 
| celeborn.metrics.worker.scale.collect.interval | 5s | false | Delay between collection tasks in the default worker scaling metric collector. The first sample is collected after this delay. Reporting follows the worker heartbeat schedule, independently of this interval. | 1.0.0 |  | 
| celeborn.metrics.worker.scale.collector.class | org.apache.celeborn.service.deploy.worker.metrics.DefaultScaleMetricCollector | false | Class name of the worker metric collector used by automatic scaling. | 1.0.0 |  | 
| celeborn.metrics.worker.scale.enabled | false | false | Whether to collect worker metrics for automatic scaling and report them through worker heartbeats. Independent of celeborn.metrics.enabled. When false, the collector is not created or started. | 1.0.0 |  | 
| celeborn.metrics.worker.scale.memory.slidingWindow.size | 6 | false | Number of memory usage samples averaged by the default worker scaling metric collector. Only MemoryPressureRatio uses this window; disk and system load metrics do not. Each sample follows MemoryManager pressure accounting: Netty-tracked direct memory plus memory reserved for sorting. The averaged value is divided by the worker's maximum direct memory. This is not a measurement of total actual direct memory usage. The collector reports NaN for memory pressure until the window fills. | 1.0.0 |  | 
<!--end-include-->
