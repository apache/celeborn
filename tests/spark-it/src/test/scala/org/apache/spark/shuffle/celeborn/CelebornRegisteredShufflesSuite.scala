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

import java.util.concurrent.ConcurrentLinkedQueue

import org.apache.spark.{ShuffleDependency, SparkConf, SparkContext}
import org.apache.spark.deploy.history.CelebornHistoryServerTestUtils
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.util.Utils
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime

import org.apache.celeborn.client.listener.ShuffleMappingListener.FetchStatus.{AVAILABLE, SHUFFLE_DATA_LOST, UNAVAILABLE}
import org.apache.celeborn.common.protocol.ShuffleMode
import org.apache.celeborn.tests.spark.SparkTestBase

class CelebornRegisteredShufflesSuite extends SparkTestBase {

  test("stage rerun replaces a lost shuffle in the live UI and History Server") {
    val logs = Utils.createTempDir()
    try {
      val conf = updateSparkConf(new SparkConf(), ShuffleMode.HASH)
        .setMaster("local[2,3]")
        .setAppName("CelebornRegisteredShufflesSuite")
        .set("spark.plugins", classOf[CelebornPlugin].getName)
        .set("spark.cleaner.referenceTracking", "false")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logs.toURI.toString)
        .set("spark.history.fs.logDirectory", logs.toURI.toString)
        .set("spark.celeborn.client.spark.shuffle.fallback.policy", "NEVER")
        .set("spark.celeborn.client.spark.stageRerun.enabled", "true")
        .set("spark.celeborn.test.client.mockShuffleLost", "true")
      val sc = new SparkContext(conf)
      val appId = sc.applicationId
      val (live, liveCommits) =
        try {
          val shuffled = sc.parallelize(Seq(1 -> 2, 2 -> 5, 1 -> 3, 2 -> 7), 2)
            .reduceByKey(_ + _, 2)
          val id = shuffled.dependencies.head.asInstanceOf[ShuffleDependency[_, _, _]].shuffleId
          val losses = new ConcurrentLinkedQueue[Int]()
          sc.addSparkListener(new SparkListener {
            override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
              case e: CelebornShuffleFetchStatusEvent
                  if e.appShuffleId == id && e.fromReducerResponse && e.status == SHUFFLE_DATA_LOST =>
                losses.add(e.shuffleId)
              case _ =>
            }
          })

          assert(shuffled.collect().sorted.toList == List(1 -> 5, 2 -> 12))
          val store = new CelebornStatusStore(sc.statusStore.store)
          val rows = eventually(timeout(10.seconds), interval(100.milliseconds)) {
            val current = store.registeredShuffles().sortBy(_.stage.map(_.attempt))
            assert(current.size == 2)
            assert(current.head.shuffleId.exists(old => losses.contains(old)))
            assert(current.map(_.fetchStatus) == Seq(Some(UNAVAILABLE), Some(AVAILABLE)))
            current
          }
          val registration = RegisteredShuffleUIData(id, 2, 2, fallback = false, stageRerun = true)
          assert(rows.forall(_.registration.contains(registration)))
          assert(rows.forall(r => r.assignment.map(_.shuffleId) == r.shuffleId))
          val Seq(original, replacement) = rows
          val stageId = original.stage.get.stageId
          assert(rows.flatMap(_.stage.map(s => s.stageId -> s.attempt)) ==
            Seq(stageId -> 0, stageId -> 1))
          val oldId = original.shuffleId.get
          val newId = replacement.shuffleId.get
          assert(oldId != newId)

          val manager = sc.env.shuffleManager.asInstanceOf[SparkShuffleManager]
          val mappings = manager.getLifecycleManager.getShuffleIdMapping.get(id)
          val attempts = mappings.synchronized { mappings.toMap }
          assert(attempts == Map(
            s"$id-$stageId-0" -> (oldId, false),
            s"$id-$stageId-1" -> (newId, true)))
          // The injected loss is observed on fetch, after a successful final commit.
          val commits = eventually(timeout(10.seconds), interval(100.milliseconds)) {
            val current = store.shuffleCommits()
            assert(current.map(_.shuffleId).sorted == Seq(oldId, newId).sorted)
            assert(!current.exists(_.dataLost))
            // Neither shuffle splits a partition. Epoch zero must survive the UI event.
            assert(current.forall(c => c.minEpoch.contains(0) && c.maxEpoch.contains(0)))
            current
          }
          (rows, commits)
        } finally {
          sc.stop()
        }

      CelebornHistoryServerTestUtils.withAppUI(conf, appId) { ui =>
        assert(ui.getTabs.exists(_.prefix == "celeborn"))
        val replayed = new CelebornStatusStore(ui.store.store)
        assert(replayed.registeredShuffles().sortBy(_.stage.map(_.attempt)) == live)
        assert(replayed.shuffleCommits() == liveCommits)
      }
    } finally {
      Utils.deleteRecursively(logs)
    }
  }
}
