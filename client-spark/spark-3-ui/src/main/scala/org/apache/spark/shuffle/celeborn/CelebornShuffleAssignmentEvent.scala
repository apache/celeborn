/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.shuffle.celeborn

import org.apache.spark.scheduler.SparkListenerEvent

/**
 * Slots reserved on each worker when a Celeborn shuffle is registered, keyed by the
 * worker's host:rpcPort:pushPort:fetchPort:replicatePort. Recorded in the event log;
 * the listener writes it to the KVStore both for the live UI and on History Server replay.
 * The time is absent from older event logs.
 */
private[celeborn] case class CelebornShuffleAssignmentEvent(
    shuffleId: Int,
    appShuffleId: Int,
    workerSlots: Map[String, Int],
    time: Option[java.lang.Long] = None)
  extends SparkListenerEvent
