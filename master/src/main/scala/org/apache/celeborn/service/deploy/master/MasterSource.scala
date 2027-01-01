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

package org.apache.celeborn.service.deploy.master

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.metrics.source.{AbstractSource, Role}
import org.apache.celeborn.common.protocol.message.StatusCode

class MasterSource(conf: CelebornConf) extends AbstractSource(conf, Role.MASTER) {
  override val sourceName = "master"

  import MasterSource._
  RequestSlotsFailureStatuses.foreach { status =>
    addCounter(REQUEST_SLOTS_FAILED_COUNT, Map(STATUS_CODE_LABEL -> status.name()))
  }
  // add timers
  addTimer(OFFER_SLOTS_TIME)
  addTimer(UPDATE_RESOURCE_CONSUMPTION_TIME)
  // start cleaner
  startCleaner()

  def incRequestSlotsFailed(status: StatusCode): Unit = {
    if (RequestSlotsFailureStatuses.contains(status)) {
      incCounter(REQUEST_SLOTS_FAILED_COUNT, 1, Map(STATUS_CODE_LABEL -> status.name()))
    }
  }
}

object MasterSource {
  val STATUS_CODE_LABEL = "statusCode"

  val WORKER_COUNT = "WorkerCount"

  val LOST_WORKER_COUNT = "LostWorkerCount"

  val EXCLUDED_WORKER_COUNT = "ExcludedWorkerCount"

  val MANUALLY_EXCLUDED_WORKER_COUNT = "ManuallyExcludedWorkerCount"

  val SHUTDOWN_WORKER_COUNT = "ShutdownWorkerCount"

  val AVAILABLE_WORKER_COUNT = "AvailableWorkerCount"

  val DECOMMISSION_WORKER_COUNT = "DecommissionWorkerCount"

  val REGISTERED_SHUFFLE_COUNT = "RegisteredShuffleCount"
  val SHUFFLE_FALLBACK_COUNT = "ShuffleFallbackCount"
  // The total count including RegisteredShuffleCount(celeborn shuffle) and ShuffleFallbackCount(engine built-in shuffle).
  val SHUFFLE_TOTAL_COUNT = "ShuffleTotalCount"

  val RUNNING_APPLICATION_COUNT = "RunningApplicationCount"
  val APPLICATION_FALLBACK_COUNT = "ApplicationFallbackCount"
  // The total count including RunningApplicationCount(celeborn shuffle) and ApplicationFallbackCount(engine built-in shuffle).
  val APPLICATION_TOTAL_COUNT = "ApplicationTotalCount"

  val IS_ACTIVE_MASTER = "IsActiveMaster"

  val PARTITION_SIZE = "PartitionSize"

  val ACTIVE_SHUFFLE_SIZE = "ActiveShuffleSize"

  val ACTIVE_SHUFFLE_FILE_COUNT = "ActiveShuffleFileCount"

  val OFFER_SLOTS_TIME = "OfferSlotsTime"
  val REQUEST_SLOTS_FAILED_COUNT = "RequestSlotsFailed"

  val STEP_DOWN_REASON_LABEL = "reason"

  val RATIS_APPLY_COMPLETED_INDEX = "RatisApplyCompletedIndex"
  val RATIS_APPLY_LAG = "RatisApplyLag"

  val RATIS_PENDING_SUBMIT_COUNT = "RatisPendingSubmitCount"

  val RATIS_OLDEST_PENDING_SUBMIT_AGE_MS = "RatisOldestPendingSubmitAgeMs"

  val RATIS_SUBMIT_TIMEOUT_COUNT = "RatisSubmitTimeoutCount"

  val RATIS_LEADER_STEP_DOWN_COUNT = "RatisLeaderStepDownCount"

  // Capacity
  val DEVICE_CELEBORN_FREE_CAPACITY = "DeviceCelebornFreeBytes"
  val DEVICE_CELEBORN_TOTAL_CAPACITY = "DeviceCelebornTotalBytes"

  val UPDATE_RESOURCE_CONSUMPTION_TIME = "UpdateResourceConsumptionTime"

  private val RequestSlotsFailureStatuses =
    Seq(StatusCode.SLOT_NOT_AVAILABLE, StatusCode.WORKER_EXCLUDED)
}
