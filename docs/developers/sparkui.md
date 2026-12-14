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

# Celeborn Spark UI

Celeborn ships a Spark plugin that adds a **Celeborn** tab to the Spark Web UI of applications using Celeborn for shuffle. The tab aggregates Celeborn shuffle metrics from task metrics, making it easy to check shuffle write/read throughput and the impact of shuffle on task duration at a glance.

The plugin classes are packaged in the shaded Celeborn client jars (`celeborn-client-spark-3-shaded` / `celeborn-client-spark-4-shaded`), so no extra jar is required — the shaded jar already on the classpath is enough.

## Enabling the Plugin

The UI extension is disabled by default. To enable it, set `spark.plugins` in the Spark configuration on top of the regular Celeborn shuffle settings (see [Deployment](../../deploy)):

```properties
spark.shuffle.manager org.apache.spark.shuffle.celeborn.SparkShuffleManager
...
spark.plugins org.apache.spark.shuffle.celeborn.CelebornPlugin
```

**Note**: `spark.plugins` accepts a comma-separated list; append `org.apache.spark.shuffle.celeborn.CelebornPlugin` if other Spark plugins are already configured.

## Using the Celeborn Tab

Once enabled, the Spark Web UI shows a **Celeborn** tab with a shuffle summary page. The summary covers overall shuffle write/read throughput and the share of task time spent on shuffle, followed by collapsible tables with details such as the effective `spark.celeborn.*` configuration (sensitive values are automatically redacted), shuffle slot assignments per shuffle and per worker, compression ratio, and the Celeborn client build information.

The **Registered Shuffles** table shows mapper and partition counts for each Spark shuffle, including Spark fallback. The producer Stage Attempt links to its Spark details while Spark retains them and appears as plain text after eviction. Where an attempt has a recorded Celeborn shuffle ID, the table also shows its available slot assignment details. Filter by Spark shuffle ID, sort by column, or use the page controls to browse retained records.

With Stage Rerun, a stage attempt can have rows for multiple Celeborn shuffle IDs. Attempts that reuse the same ID share its **Fetch Status**. With Stage Rerun disabled, the Spark shuffle ID identifies the physical shuffle. The status also appears on an assignment row after its stage attempts are evicted.

- **Pending** means the physical shuffle is awaiting final commit. This includes the interval after the last mapper finishes while workers are committing files.
- **Available** means the final commit completed successfully, or the shuffle completed with no files to commit.
- **Shuffle data lost** means the final commit lost data or a reducer file-group request returned `SHUFFLE_DATA_LOST`. If a worker was temporarily unavailable, a later successful file-group response restores **Available**.
- **Unavailable** means Celeborn invalidated or unregistered the physical shuffle. This status is final while its records are retained.

**Spark fallback** takes precedence over the Celeborn fetch status. The cell is blank when there is no recorded status and the shuffle did not fall back to Spark.

**Celeborn Commit Infos** shows the final commit for each retained Celeborn reduce shuffle ID. **Commit Time** measures the final parallel file commit, including retries. It excludes any additional time spent waiting for earlier commit batches to finish. Those batches still contribute to **Files (Total Size)** and the final data-loss check that determines **Result**.

Workers count primary and replica files at or above `celeborn.master.estimatedPartitionSize.minSize`, which defaults to 8 MiB.

**Min Partition Epoch** and **Max Partition Epoch** summarize the highest primary epoch for each partition in the final commit, including locations handled by earlier batches. For example, if one partition has epochs 2 and 7 and another has epoch 5, the table shows 5 and 7. Later allocations do not change these values. Both cells are blank if the commit has no primary locations.

A wide epoch range can help identify data skew because a hot partition may split more often. Reallocations after write failures can also increase epochs. Compare shuffle read sizes across reduce tasks and check for write failures before concluding that the data is skewed.

The table retains up to `spark.ui.retainedStages` commit results and shows the most recently reported results first. Fields missing from older event logs are blank.

## Spark History Server

The plugin also works with the Spark History Server. `CelebornHistoryServerPlugin` is registered through Spark's `AppHistoryServerPlugin` SPI, so finished applications are replayed with the same Celeborn tab. Make sure the shaded Celeborn client jar is on the History Server classpath.

**Note**: the application must have enabled `CelebornPlugin` and set `spark.eventLog.enabled=true` while it was running, so that the Celeborn UI data is recorded in the event log. Adding the jar only to the History Server will not add the Celeborn tab to applications that did not enable the plugin.
