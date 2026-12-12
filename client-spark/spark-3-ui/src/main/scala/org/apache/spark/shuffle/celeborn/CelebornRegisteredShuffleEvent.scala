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

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus

private[celeborn] case class CelebornRegisteredShuffleEvent(
    appShuffleId: Int,
    mappers: Int,
    partitions: Int,
    fallback: Boolean,
    stageRerun: Boolean) extends SparkListenerEvent

// Replay uses the stage snapshot. Only the driver's queues need to release registrations.
private[celeborn] case class CelebornShuffleRegistrationsRemoved(
    appShuffleIds: List[Int],
    onlyIfPending: Boolean)
  extends SparkListenerEvent {
  override protected[spark] def logEvent: Boolean = false
}

private[celeborn] case class CelebornShuffleStageEvent(
    appShuffleId: Int,
    stageId: Int,
    attempt: Int,
    shuffleId: Option[Int],
    available: Option[Boolean] = None,
    fetchStatus: Option[FetchStatus] = None,
    registration: Option[CelebornRegisteredShuffleEvent] = None) extends SparkListenerEvent

private[celeborn] case class CelebornShuffleFetchStatusEvent(
    appShuffleId: Int,
    shuffleId: Int,
    status: FetchStatus,
    fromReducerResponse: Boolean = false) extends SparkListenerEvent

private[celeborn] case class CelebornShuffleInvalidatedEvent(
    appShuffleId: Int,
    shuffleId: Int) extends SparkListenerEvent
