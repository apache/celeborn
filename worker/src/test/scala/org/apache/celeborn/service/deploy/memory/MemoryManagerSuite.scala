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

package org.apache.celeborn.service.deploy.memory

import java.io.IOException
import java.util.concurrent.{ConcurrentHashMap, TimeUnit}

import scala.concurrent.duration.DurationInt

import org.mockito.{Mockito, MockitoSugar}
import org.mockito.ArgumentMatchers.any
import org.mockito.MockitoSugar.mock
import org.scalatest.concurrent.Eventually.eventually
import org.scalatest.concurrent.Futures.{interval, timeout}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf.{WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE, WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER, WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE, WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE, WORKER_DIRECT_MEMORY_RATIO_RESUME}
import org.apache.celeborn.common.exception.CelebornIOException
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.{MemoryFileInfo, ReduceFileMeta}
import org.apache.celeborn.common.protocol.TransportModuleConstants
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager
import org.apache.celeborn.service.deploy.worker.memory.MemoryManager.{MemoryPressureListener, ServingState}
import org.apache.celeborn.service.deploy.worker.storage.PartitionDataWriter

class MemoryManagerSuite extends CelebornFunSuite {

  // reset the memory manager before each test
  override protected def beforeEach(): Unit = {
    super.beforeEach()
    MemoryManager.reset()
  }

  test("Init MemoryManager with invalid configuration") {
    val conf = new CelebornConf().set(WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE, 0.95)
      .set(WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE, 0.85)
    val caught =
      intercept[IllegalArgumentException] {
        MemoryManager.initialize(conf)
      }
    assert(
      caught.getMessage == s"Invalid config, ${WORKER_DIRECT_MEMORY_RATIO_PAUSE_REPLICATE.key}(0.85) " +
        s"should be greater than ${WORKER_DIRECT_MEMORY_RATIO_PAUSE_RECEIVE.key}(0.95)")
  }

  test("Init MemoryManager with too large memory file storage ratio") {
    // resume (0.7) must be greater than read buffer (0.35) + memory file storage (0.5)
    val conf = new CelebornConf().set(WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE, 0.5)
    val caught =
      intercept[IllegalArgumentException] {
        MemoryManager.initialize(conf)
      }
    assert(
      caught.getMessage == s"Invalid config, ${WORKER_DIRECT_MEMORY_RATIO_RESUME.key}(0.7) " +
        s"should be greater than ${WORKER_DIRECT_MEMORY_RATIO_FOR_READ_BUFFER.key}(0.35) + " +
        s"${WORKER_DIRECT_MEMORY_RATIO_FOR_MEMORY_FILE_STORAGE.key}(0.5)")
  }

  test("[CELEBORN-888] Test MemoryManager#currentServingState trigger case") {
    val conf = new CelebornConf()
    try {
      val memoryManager = MemoryManager.initialize(conf)
      val maxDirectorMemory = memoryManager.maxDirectMemory
      val pushThreshold =
        (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
      val replicateThreshold =
        (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectorMemory).longValue()
      val resumeThreshold = (conf.workerDirectMemoryRatioToResume * maxDirectorMemory).longValue()

      // use sortMemoryCounter to trigger each state
      val memoryCounter = memoryManager.getSortMemoryCounter

      // default state
      assert(ServingState.NONE_PAUSED == memoryManager.currentServingState())
      // reach pause push data threshold
      memoryCounter.set(pushThreshold + 1)
      assert(ServingState.PUSH_PAUSED == memoryManager.currentServingState())
      // reach pause replicate data threshold
      memoryCounter.set(replicateThreshold + 1)
      assert(ServingState.PUSH_AND_REPLICATE_PAUSED == memoryManager.currentServingState())
      // touch pause push data threshold again
      memoryCounter.set(pushThreshold + 1)
      assert(MemoryManager.ServingState.PUSH_PAUSED == memoryManager.currentServingState())
      // between pause push data threshold and resume data threshold
      memoryCounter.set(resumeThreshold + 2)
      assert(MemoryManager.ServingState.PUSH_PAUSED == memoryManager.currentServingState())
      // touch resume data threshold
      memoryCounter.set(0)
      assert(MemoryManager.ServingState.NONE_PAUSED == memoryManager.currentServingState())
    } catch {
      case e: Exception => throw e
    } finally {
      MemoryManager.reset()
    }
  }

  test("[CELEBORN-882] Test MemoryManager check memory thread logic") {
    val conf = new CelebornConf()
    val memoryManager = MemoryManager.initialize(conf)
    val maxDirectorMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
    val replicateThreshold =
      (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectorMemory).longValue()
    val memoryCounter = memoryManager.getSortMemoryCounter

    val pushListener = new MockMemoryPressureListener(TransportModuleConstants.PUSH_MODULE)
    val replicateListener =
      new MockMemoryPressureListener(TransportModuleConstants.REPLICATE_MODULE)
    memoryManager.registerMemoryListener(pushListener)
    memoryManager.registerMemoryListener(replicateListener)

    // NONE PAUSED -> PAUSE PUSH
    memoryCounter.set(pushThreshold + 1)
    // default check interval is 10ms and we need wait 30ms to make sure the listener is triggered
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(pushListener.isPause)
      assert(!replicateListener.isPause)
    }
    Thread.sleep(20)

    // PAUSE PUSH -> PAUSE PUSH AND REPLICATE
    memoryCounter.set(replicateThreshold + 1)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(pushListener.isPause)
      assert(replicateListener.isPause)
    }
    Thread.sleep(20)

    // PAUSE PUSH AND REPLICATE -> PAUSE PUSH
    memoryCounter.set(pushThreshold + 1)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(pushListener.isPause)
      assert(!replicateListener.isPause)
    }
    Thread.sleep(20)

    // PAUSE PUSH -> NONE PAUSED
    memoryCounter.set(0)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(!pushListener.isPause)
      assert(!replicateListener.isPause)
    }
    Thread.sleep(20)
    // [CELEBORN-882] Test record pause push time
    val lastPauseTime1 = memoryManager.getPausePushDataTime.longValue()
    val lastPauseReplicaTime1 = memoryManager.getPausePushDataAndReplicateTime.longValue()
    // PauseTime should count the actual waiting time
    assert(lastPauseTime1 >= 60)
    assert(lastPauseReplicaTime1 >= 20)
    logInfo(s"lastPauseTime1: $lastPauseTime1, lastPauseReplicaTime1: $lastPauseReplicaTime1")

    // NONE PAUSED -> PAUSE PUSH AND REPLICATE
    memoryCounter.set(replicateThreshold + 1)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(pushListener.isPause)
      assert(replicateListener.isPause)
    }

    Thread.sleep(20)

    // PAUSE PUSH AND REPLICATE -> NONE PAUSED
    memoryCounter.set(0)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(!pushListener.isPause)
      assert(!replicateListener.isPause)
    }

    // Wait for the check thread to update the metrics
    memoryManager.switchServingState()
    val lastPauseTime2 = memoryManager.getPausePushDataTime.longValue()
    val lastPauseReplicaTime2 = memoryManager.getPausePushDataAndReplicateTime.longValue()
    assert(lastPauseTime2 > lastPauseTime1)
    assert(lastPauseReplicaTime2 > lastPauseReplicaTime1)
    logInfo(s"lastPauseTime2: $lastPauseTime2, lastPauseReplicaTime2: $lastPauseReplicaTime2")

    // NONE PAUSED -> PAUSE PUSH
    memoryCounter.set(pushThreshold + 1)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(pushListener.isPause)
      assert(!replicateListener.isPause)
    }

    Thread.sleep(20)

    // PAUSE PUSH -> NONE PAUSED
    memoryCounter.set(0)
    eventually(timeout(30.second), interval(10.milliseconds)) {
      assert(!pushListener.isPause)
      assert(!replicateListener.isPause)
    }

    // Wait for the check thread to update the metrics
    memoryManager.switchServingState()
    val lastPauseTime3 = memoryManager.getPausePushDataTime.longValue()
    val lastPauseReplicaTime3 = memoryManager.getPausePushDataAndReplicateTime.longValue()
    assert(lastPauseTime3 > lastPauseTime2)
    assert(lastPauseReplicaTime3 == lastPauseReplicaTime2)
    logInfo(s"lastPauseTime3: $lastPauseTime3, lastPauseReplicaTime3: $lastPauseReplicaTime3")
  }

  test("[CELEBORN-1792] Test MemoryManager resume by pinned memory") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "0")
    MemoryManager.reset()
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectorMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
    val replicateThreshold =
      (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectorMemory).longValue()

    val pushListener = new MockMemoryPressureListener(TransportModuleConstants.PUSH_MODULE)
    val replicateListener =
      new MockMemoryPressureListener(TransportModuleConstants.REPLICATE_MODULE)
    memoryManager.registerMemoryListener(pushListener)
    memoryManager.registerMemoryListener(replicateListener)

    // NONE PAUSED -> PAUSE PUSH
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    // KEEP PAUSE PUSH
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    Mockito.when(memoryManager.getMemoryUsage).thenReturn(0L)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.NONE_PAUSED)

    // NONE PAUSED -> PAUSE PUSH AND REPLICATE
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(replicateThreshold + 1)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)

    // KEEP PAUSE PUSH AND REPLICATE
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(replicateThreshold + 1)
    memoryManager.switchServingState()
    assert(pushListener.isPause)
    assert(replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)

    Mockito.when(memoryManager.getMemoryUsage).thenReturn(0L)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.NONE_PAUSED)
    MemoryManager.reset()
  }

  test("Pinned memory includes memory file storage") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "0")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_RATIO_RESUME.key, "0.001")
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectorMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
    val pinnedMemoryResumeThreshold =
      (conf.workerPinnedMemoryRatioToResume * maxDirectorMemory).longValue()
    val pushListener = new MockMemoryPressureListener(TransportModuleConstants.PUSH_MODULE)
    memoryManager.registerMemoryListener(pushListener)
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)

    // Without memory files, pinned memory is only what the pooled allocators and sorter hold.
    assert(memoryManager.getPinnedMemory === 0L)

    // Memory files hold their data in unpooled buffers, which pooled allocators do not report.
    val memoryFileBytes = Math.toIntExact(pinnedMemoryResumeThreshold + 1)
    val memoryFileBuffer =
      memoryManager.getMemoryFileStorageAllocator.directBuffer(memoryFileBytes, memoryFileBytes)
    try {
      assert(memoryManager.getPinnedMemory === memoryFileBytes)
      memoryManager.switchServingState()
      assert(memoryManager.servingState == ServingState.PUSH_PAUSED)
      // Memory file data is held, so push must not resume by pinned memory.
      assert(pushListener.isPause)

      memoryFileBuffer.release()
      assert(memoryManager.getPinnedMemory === 0L)
      memoryManager.switchServingState()
      assert(memoryManager.servingState == ServingState.PUSH_PAUSED)
      assert(!pushListener.isPause)
    } finally {
      if (memoryFileBuffer.refCnt() > 0) {
        memoryFileBuffer.release()
      }
      MemoryManager.reset()
    }
  }

  test("[CELEBORN-1792] Test MemoryManager keep resume a while by pinned memory") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "1s")
    MemoryManager.reset()
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectorMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
    val pinnedMemoryResumeThreshold =
      (conf.workerPinnedMemoryRatioToResume * maxDirectorMemory).longValue()
    val channelsLimiter = new MockChannelsLimiter()
    memoryManager.registerMemoryListener(channelsLimiter)

    // NONE PAUSED -> PAUSE PUSH
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(channelsLimiter.isResume)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    // keep pause push, but channels keep resume when pinnedMemory still less than threshold
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(channelsLimiter.isResume)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    // exit keepResumeByPinnedMemory because pinnedMemory is greater than threshold
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(
      pinnedMemoryResumeThreshold + 1)
    memoryManager.switchServingState()
    assert(!channelsLimiter.isResume)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    Mockito.when(memoryManager.getMemoryUsage).thenReturn(0L)
    memoryManager.switchServingState()
    assert(channelsLimiter.isResume)
    assert(memoryManager.servingState == ServingState.NONE_PAUSED)

  }

  test("Test MemoryManager resume replicate by pinned memory") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "0")
    MemoryManager.reset()
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectorMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectorMemory).longValue()
    val replicateThreshold =
      (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectorMemory).longValue()
    val pinnedMemoryResumeThreshold =
      (conf.workerPinnedMemoryRatioToResume * maxDirectorMemory).longValue()

    val pushListener = new MockMemoryPressureListener(TransportModuleConstants.PUSH_MODULE)
    val replicateListener =
      new MockMemoryPressureListener(TransportModuleConstants.REPLICATE_MODULE)
    memoryManager.registerMemoryListener(pushListener)
    memoryManager.registerMemoryListener(replicateListener)

    // NONE_PAUSED -> PUSH_AND_REPLICATE_PAUSED, resumed by low pinned memory
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(replicateThreshold + 1)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)

    // KEEP PUSH_AND_REPLICATE_PAUSED, pinned memory rises, both get paused
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(
      pinnedMemoryResumeThreshold + 1)
    memoryManager.switchServingState()
    assert(pushListener.isPause)
    assert(replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)

    // PUSH_AND_REPLICATE_PAUSED -> PUSH_PAUSED, pinned memory low again
    // replicate must be resumed regardless of tryResumeByPinnedMemory
    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(!pushListener.isPause)
    assert(!replicateListener.isPause)
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)

    MemoryManager.reset()
  }

  test("sortMemoryReady allows sorting in PUSH_PAUSED but blocks in PUSH_AND_REPLICATE_PAUSED") {
    val conf = new CelebornConf()
    // Disable the automatic check thread so we drive state transitions manually
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "0")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_ENABLED.key, "false")
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectMemory).longValue()
    val replicateThreshold =
      (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectMemory).longValue()
    val maxSortMemory =
      (conf.workerPartitionSorterDirectMemoryRatioThreshold * maxDirectMemory).longValue()
    val sortMemoryCounter = memoryManager.getSortMemoryCounter

    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)

    // NONE_PAUSED: sort is allowed
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(0L)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.NONE_PAUSED)
    sortMemoryCounter.set(0)
    assert(memoryManager.sortMemoryReady())

    // PUSH_PAUSED: sort must be allowed so that fetch reads can proceed while push is
    // back-pressured (previously sorting was also blocked in this state).
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)
    sortMemoryCounter.set(0)
    assert(
      memoryManager.sortMemoryReady(),
      "sortMemoryReady must return true in PUSH_PAUSED: fetch reads of already-written " +
        "data should not be blocked by push back-pressure")

    // PUSH_PAUSED but sort budget exhausted: sort must be blocked
    sortMemoryCounter.set(maxSortMemory)
    assert(!memoryManager.sortMemoryReady())

    // PUSH_AND_REPLICATE_PAUSED: sort must be blocked regardless of sort budget
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(replicateThreshold + 1)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)
    sortMemoryCounter.set(0)
    assert(
      !memoryManager.sortMemoryReady(),
      "sortMemoryReady must return false in PUSH_AND_REPLICATE_PAUSED")
    MemoryManager.reset()
  }

  test("sortMemoryReady always returns true when sort memory threshold is disabled") {
    val conf = new CelebornConf()
    conf.set(CelebornConf.WORKER_DIRECT_MEMORY_CHECK_INTERVAL.key, "300s")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_INTERVAL.key, "0")
    conf.set(CelebornConf.WORKER_PINNED_MEMORY_CHECK_ENABLED.key, "false")
    conf.set(
      CelebornConf.WORKER_PARTITION_SORTER_DIRECT_MEMORY_RATIO_THRESHOLD.key,
      "0")
    val memoryManager = MockitoSugar.spy(MemoryManager.initialize(conf))
    val maxDirectMemory = memoryManager.maxDirectMemory
    val pushThreshold =
      (conf.workerDirectMemoryRatioToPauseReceive * maxDirectMemory).longValue()
    val replicateThreshold =
      (conf.workerDirectMemoryRatioToPauseReplicate * maxDirectMemory).longValue()

    Mockito.when(memoryManager.getNettyPinnedDirectMemory).thenReturn(0L)

    // PUSH_PAUSED, threshold=0 means skip all checks
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(0L)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.NONE_PAUSED)
    assert(
      memoryManager.sortMemoryReady(),
      "sortMemoryReady must return true when threshold is 0 regardless of serving state")

    // PUSH_PAUSED, threshold=0 means skip all checks
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(pushThreshold + 1)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.PUSH_PAUSED)
    assert(
      memoryManager.sortMemoryReady(),
      "sortMemoryReady must return true when threshold is 0 regardless of serving state")

    // PUSH_AND_REPLICATE_PAUSED, threshold=0 means skip all checks
    Mockito.when(memoryManager.getMemoryUsage).thenReturn(replicateThreshold + 1)
    memoryManager.switchServingState()
    assert(memoryManager.servingState == ServingState.PUSH_AND_REPLICATE_PAUSED)
    assert(
      memoryManager.sortMemoryReady(),
      "sortMemoryReady must return true when threshold is 0 regardless of serving state")
    MemoryManager.reset()
  }

  private def reporter(): MemoryManager.EvictionFailureReporter =
    new MemoryManager.EvictionFailureReporter(60000, () => 0L)

  private def memoryFile(length: Long): MemoryFileInfo = {
    val info = new MemoryFileInfo(UserIdentifier("tenant", "user"), false, new ReduceFileMeta(1))
    info.updateBytesFlushed(length)
    info
  }

  test("memory file eviction evicts the largest file first and goes on after a writer fails") {
    // A file to evict to may not be creatable for one location, e.g. when its application does not
    // allow the storage types of the evict policy.
    val noEvictFile = mock[PartitionDataWriter]
    val noEvictFileFailure = new CelebornIOException("Create file failed")
    Mockito.doThrow(noEvictFileFailure).when(noEvictFile).evict(true)
    // NotImplementedError is an Error, like the one evicting a disk tier writer used to throw.
    val failing = mock[PartitionDataWriter]
    val error = new NotImplementedError("injected")
    Mockito.doThrow(error).when(failing).evict(true)
    val healthy = mock[PartitionDataWriter]
    val writers = new ConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
    writers.put(memoryFile(1024), healthy)
    writers.put(memoryFile(3072), noEvictFile)
    writers.put(memoryFile(2048), failing)
    val failureReporter = MockitoSugar.spy(reporter())

    MemoryManager.evictMemoryWriters(writers, () => true, failureReporter)

    val order = Mockito.inOrder(noEvictFile, failing, healthy, failureReporter)
    order.verify(noEvictFile).evict(true)
    order.verify(failureReporter).record(noEvictFile, noEvictFileFailure)
    order.verify(failing).evict(true)
    order.verify(failureReporter).record(failing, error)
    order.verify(healthy).evict(true)
    order.verify(failureReporter).report()
  }

  test("memory file eviction stops once the memory pressure is gone") {
    val first = mock[PartitionDataWriter]
    val second = mock[PartitionDataWriter]
    val writers = new ConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
    writers.put(memoryFile(2048), first)
    writers.put(memoryFile(1024), second)
    var evicted = 0
    Mockito.doAnswer(_ => {
      evicted += 1
      null
    }).when(first).evict(true)

    MemoryManager.evictMemoryWriters(writers, () => evicted == 0, reporter())

    Mockito.verify(first).evict(true)
    Mockito.verify(second, Mockito.never()).evict(true)
  }

  test("memory file eviction failures are reported at most once per interval for each reason") {
    var now = 0L
    val failureReporter = new MemoryManager.EvictionFailureReporter(60000, () => now)
    val writer = mock[PartitionDataWriter]
    val noStorage = new CelebornIOException("No evict policy")
    val error = new IllegalStateException("injected")

    // The first failures of a reason are reported at once.
    failureReporter.record(writer, noStorage)
    failureReporter.record(writer, noStorage)
    assert(failureReporter.report() === 1)
    assert(failureReporter.report() === 0)
    // Within the interval, only the failures of a new reason are reported.
    now += 10
    failureReporter.record(writer, noStorage)
    failureReporter.record(writer, error)
    assert(failureReporter.report() === 1)
    now += 10
    failureReporter.record(writer, noStorage)
    failureReporter.record(writer, error)
    assert(failureReporter.report() === 0)
    // After the interval, the failures of each reason since its last report are reported.
    now += 60000
    assert(failureReporter.report() === 2)
    assert(failureReporter.report() === 0)
  }

  test("memory file eviction stops and keeps the interrupt status when interrupted") {
    val interrupted = mock[PartitionDataWriter]
    val next = mock[PartitionDataWriter]
    // Flusher.addTask throws a bare InterruptedException, waiting on pending writes wraps it.
    Seq(
      new InterruptedException("injected"),
      new IOException(new InterruptedException("injected")),
      // StoragePolicy wraps an interruption while creating the file to evict to.
      new CelebornIOException(
        "Interrupted",
        new RuntimeException(new InterruptedException()))).foreach { failure =>
      Mockito.reset(interrupted, next)
      Mockito.doAnswer(_ => throw failure).when(interrupted).evict(true)
      val writers = new ConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
      writers.put(memoryFile(2048), interrupted)
      writers.put(memoryFile(1024), next)
      try {
        MemoryManager.evictMemoryWriters(writers, () => true, reporter())
        assert(Thread.currentThread().isInterrupted)
      } finally {
        Thread.interrupted()
      }
      Mockito.verify(next, Mockito.never()).evict(true)
    }
  }

  test("memory file eviction stops when a rollback restores the interrupt status") {
    val interrupted = mock[PartitionDataWriter]
    val next = mock[PartitionDataWriter]
    // The rollback's InterruptedException is suppressed, not a cause.
    val failure = new IOException("Add flush task timeout.")
    failure.addSuppressed(new InterruptedException("injected"))
    Mockito.doAnswer(_ => {
      Thread.currentThread().interrupt()
      throw failure
    }).when(interrupted).evict(true)
    val writers = new ConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
    writers.put(memoryFile(2048), interrupted)
    writers.put(memoryFile(1024), next)
    val failureReporter = MockitoSugar.spy(reporter())
    try {
      MemoryManager.evictMemoryWriters(writers, () => true, failureReporter)
      assert(Thread.currentThread().isInterrupted)
    } finally {
      Thread.interrupted()
    }
    Mockito.verify(next, Mockito.never()).evict(true)
    Mockito.verify(failureReporter, Mockito.never()).record(any(), any())
  }

  Seq(false, true).foreach { interrupted =>
    test(s"memory file eviction rethrows a fatal error, interrupted: $interrupted") {
      val failing = mock[PartitionDataWriter]
      val next = mock[PartitionDataWriter]
      val fatal = new OutOfMemoryError("injected")
      Mockito.doAnswer(_ => {
        if (interrupted) Thread.currentThread().interrupt()
        throw fatal
      }).when(failing).evict(true)
      val writers = new ConcurrentHashMap[MemoryFileInfo, PartitionDataWriter]()
      writers.put(memoryFile(2048), failing)
      writers.put(memoryFile(1024), next)

      try {
        val thrown = intercept[OutOfMemoryError](
          MemoryManager.evictMemoryWriters(writers, () => true, reporter()))
        assert(thrown eq fatal)
        assert(Thread.currentThread().isInterrupted === interrupted)
      } finally {
        Thread.interrupted()
      }
      Mockito.verify(next, Mockito.never()).evict(true)
    }
  }

  class MockMemoryPressureListener(
      val belongModuleName: String,
      var isPause: Boolean = false) extends MemoryPressureListener {
    override def onPause(moduleName: String): Unit = {
      if (belongModuleName == moduleName) {
        isPause = true
      }
    }

    override def onResume(moduleName: String): Unit = {
      if (belongModuleName == moduleName) {
        isPause = false
      }
    }

    override def onTrim(): Unit = {
      // do nothing
    }
  }

  class MockChannelsLimiter(var isResume: Boolean = false) extends MemoryPressureListener {
    override def onPause(moduleName: String): Unit = {
      isResume = false
    }

    override def onResume(moduleName: String): Unit = {
      isResume = true
    }

    override def onTrim(): Unit = {
      // do nothing
    }
  }

}
