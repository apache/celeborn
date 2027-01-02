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

package org.apache.celeborn.tests.client

import java.nio.charset.StandardCharsets
import java.util.concurrent.CopyOnWriteArrayList
import java.util.function.Consumer

import scala.collection.JavaConverters._

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.client.{LifecycleManager, ShuffleClientImpl}
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.meta.DiskStatus
import org.apache.celeborn.service.deploy.MiniClusterFeature

/**
 * Covers the whole path of invalidating the shuffles lost after their commit, with real workers:
 * LifecycleManager asks the workers over RPC, the workers answer from their disk status.
 */
class LifecycleManagerCheckLostShufflesSuite extends CelebornFunSuite with MiniClusterFeature {

  private val conf = new CelebornConf()
  // more partitions than workers, so that every worker hosts files of every shuffle
  private val numPartitions = 9

  override def beforeAll(): Unit = {
    super.beforeAll()
    val (master, _) = setupMiniClusterWithRandomPorts()
    conf.set(CelebornConf.MASTER_ENDPOINTS.key, master.conf.get(CelebornConf.MASTER_ENDPOINTS.key))
    conf.set(CelebornConf.CLIENT_STAGE_RERUN_ENABLED.key, "true")
    conf.set(CelebornConf.CLIENT_STAGE_RERUN_INVALIDATE_DATA_LOST_SHUFFLES_ENABLED.key, "true")
  }

  override def afterAll(): Unit = {
    shutdownMiniCluster()
    super.afterAll()
  }

  private def setDiskStatus(status: DiskStatus): Unit = {
    workerInfos.keySet.foreach(_.storageManager.localDisksSnapshot().foreach(_.setStatus(status)))
  }

  /** Writes and commits a shuffle, returns its celeborn shuffle id. */
  private def writeAndCommit(
      lifecycleManager: LifecycleManager,
      shuffleClient: ShuffleClientImpl,
      appShuffleId: Int): Int = {
    lifecycleManager.registerAppShuffleDeterminate(appShuffleId, true)
    val shuffleId = shuffleClient.getShuffleId(appShuffleId, s"$appShuffleId-0-0", true, false)._1
    val data = s"data of shuffle $appShuffleId".getBytes(StandardCharsets.UTF_8)
    (0 until numPartitions).foreach { partitionId =>
      shuffleClient.pushData(shuffleId, 0, 0, partitionId, data, 0, data.length, 1, numPartitions)
    }
    shuffleClient.mapperEnd(shuffleId, 0, 0, 1, numPartitions)
    // waits for the stage end
    shuffleClient.updateFileGroup(shuffleId, 0)
    assert(lifecycleManager.commitManager.isStageEnd(shuffleId))
    shuffleId
  }

  test("committed shuffles on a failed disk are invalidated with the reported one") {
    val app = s"app-${java.util.UUID.randomUUID()}"
    val lifecycleManager = new LifecycleManager(app, conf)
    val invalidated = new CopyOnWriteArrayList[Int]()
    lifecycleManager.registerShuffleTrackerCallback(new Consumer[Integer] {
      override def accept(appShuffleId: Integer): Unit = invalidated.add(appShuffleId)
    })
    val shuffleClient = new ShuffleClientImpl(app, conf, UserIdentifier("mock", "mock"))
    shuffleClient.setupLifecycleManagerRef(lifecycleManager.self)
    try {
      val shuffleIds = (0 until 4).map(writeAndCommit(lifecycleManager, shuffleClient, _))

      // all disks are healthy: the workers are asked and report nothing
      assert(shuffleClient.reportShuffleFetchFailure(3, shuffleIds(3), 0L))
      assert(invalidated.asScala.toSeq == Seq(3))

      // the disks fail after the commit, LifecycleManager only gets to know from the workers
      setDiskStatus(DiskStatus.CRITICAL_ERROR)
      assert(shuffleClient.reportShuffleFetchFailure(0, shuffleIds(0), 1L))
      assert(invalidated.asScala.take(2) == Seq(3, 0))
      assert(invalidated.asScala.drop(2).sorted == Seq(1, 2))
      Seq(1, 2).foreach { appShuffleId =>
        assert(lifecycleManager.commitManager.getCommitHandler(shuffleIds(appShuffleId))
          .isStageDataLost(shuffleIds(appShuffleId)))
      }
    } finally {
      setDiskStatus(DiskStatus.HEALTHY)
      shuffleClient.shutdown()
      lifecycleManager.stop()
    }
  }
}
