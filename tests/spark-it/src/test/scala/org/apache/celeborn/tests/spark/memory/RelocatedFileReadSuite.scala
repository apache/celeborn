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

package org.apache.celeborn.tests.spark.memory

import scala.collection.JavaConverters._

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

import org.apache.celeborn.client.ShuffleClient
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.CelebornConf._
import org.apache.celeborn.common.meta.{DiskFileInfo, FileInfo, MemoryFileInfo}
import org.apache.celeborn.common.protocol.{ShuffleMode, StorageInfo}

/**
 * Reads a shuffle again after its committed memory files moved to another storage, as they do when
 * a worker shuts down gracefully.
 */
class RelocatedFileReadSuite extends MemorySparkTestBase {

  // The mini cluster depends on the test.
  override def beforeAll(): Unit = {}

  override def beforeEach(): Unit = {
    ShuffleClient.reset()
  }

  override def afterEach(): Unit = {
    stopActiveSparkSessions()
    shutdownMiniCluster()
    ShuffleClient.reset()
  }

  override def afterAll(): Unit = {}

  private def fileInfos: Seq[FileInfo] = {
    val storageManager = workerInfos.keys.head.storageManager
    storageManager.shuffleKeySet().asScala.toSeq.flatMap { shuffleKey =>
      (0 until 4).map(id => storageManager.getFileInfo(shuffleKey, s"$id-0-0"))
    }.filter(_ != null)
  }

  /** Reads the shuffle, moves its files with `evictPolicy`, and reads it again. */
  private def checkReadAfterMove(
      evictPolicy: String,
      movedTo: Set[StorageInfo.Type],
      clientConf: Map[String, String]): Unit = {
    setupMiniClusterWithRandomPorts(
      workerConf = Map(
        ACTIVE_STORAGE_TYPES.key -> "MEMORY,HDD",
        WORKER_STORAGE_CREATE_FILE_POLICY.key -> "MEMORY",
        WORKER_STORAGE_EVICT_POLICY.key -> evictPolicy,
        "celeborn.worker.directMemoryRatioForMemoryFileStorage" -> "0.2"),
      workerNum = 1)
    val sparkConf = updateSparkConf(
      new SparkConf().setAppName("celeborn-test").setMaster("local[2]"),
      ShuffleMode.HASH)
      .set(s"spark.${CLIENT_FETCH_TIMEOUT.key}", "20s")
      .set(s"spark.${ACTIVE_STORAGE_TYPES.key}", "MEMORY,HDD")
    clientConf.foreach { case (key, value) => sparkConf.set(s"spark.$key", value) }
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    val rows = 20000
    val shuffled = spark.sparkContext.parallelize(0 until rows, 4)
      .map(i => (i, i.toString * 10))
      .repartition(4)
    def read(): Seq[Int] = shuffled.map(_._1).collect().sorted.toSeq
    assert(read() == (0 until rows))

    assert(fileInfos.nonEmpty)
    assert(fileInfos.forall(_.isInstanceOf[MemoryFileInfo]))
    workerInfos.keys.head.storageManager.saveAllMemoryStorageFileInfosToDB()
    assert(fileInfos.forall {
      case info: DiskFileInfo => movedTo.contains(info.getStorageType)
      case _ => false
    })

    val start = System.nanoTime()
    assert(read() == (0 until rows))
    // A read that waits for data that never comes only goes on after the fetch timeout.
    assert((System.nanoTime() - start) / 1000000000L < 15)
  }

  Seq(true, false).foreach { readLocalShuffle =>
    test(
      s"read files that moved from memory to local disk, read local shuffle: $readLocalShuffle") {
      checkReadAfterMove(
        "MEMORY,HDD",
        Set(StorageInfo.Type.HDD, StorageInfo.Type.SSD),
        Map(READ_LOCAL_SHUFFLE_FILE.key -> readLocalShuffle.toString))
    }
  }
}
