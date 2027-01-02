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

package org.apache.celeborn.client

import java.util
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{Await, Promise}
import scala.concurrent.duration._

import org.scalatest.concurrent.Eventually._
import org.scalatest.time.{Seconds, Span}

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.{PartitionLocation, ReviveRequest}
import org.apache.celeborn.common.protocol.message.StatusCode
import org.apache.celeborn.common.write.DataBatches.DataBatch

class ReviveManagerSuite extends CelebornFunSuite {

  for (cleanupBeforeBatch <- Seq(true, false)) {
    test(
      s"revives for an active shuffle continue after cleanup (before batch: $cleanupBeforeBatch)") {
      val cleanedShuffle = 1
      val activeShuffle = 2
      val setupShuffle = 3
      val prepared = Promise[(ReviveRequest, ReviveRequest)]()
      val cleanedShuffleRpcs = new AtomicInteger()
      val location =
        new PartitionLocation(0, 0, "localhost", 1, 2, 3, 4, PartitionLocation.Mode.PRIMARY)
      val batches = new util.ArrayList[DataBatch]()
      batches.add(new DataBatch(location, 0, Array.empty[Byte]))

      def enqueue(client: ShuffleClientImpl, shuffleId: Int): ReviveRequest =
        client.addAndGetReviveRequests(shuffleId, 0, 0, batches, StatusCode.HARD_SPLIT)(0)

      val conf = new CelebornConf().set("celeborn.client.push.revive.batchSize", "8")
      val client = new ShuffleClientImpl("app", conf, UserIdentifier("tenant", "user")) {
        override def reviveBatch(
            shuffleId: Int,
            mapIds: util.Set[Integer],
            requests: util.Collection[ReviveRequest]): util.Map[Integer, Integer] = {
          if (shuffleId == setupShuffle) {
            // Enqueue both from the scheduler thread so the next drain takes them together.
            val stale = enqueue(this, cleanedShuffle)
            val active = enqueue(this, activeShuffle)
            if (cleanupBeforeBatch) cleanupShuffle(cleanedShuffle)
            prepared.success((stale, active))
          } else if (shuffleId == cleanedShuffle) {
            cleanedShuffleRpcs.incrementAndGet()
            // A stage-ended response can omit partition results. Cleanup clears the ended flag.
            cleanupShuffle(cleanedShuffle)
            return util.Collections.emptyMap[Integer, Integer]()
          }
          util.Collections.singletonMap[Integer, Integer](0, StatusCode.SUCCESS.getValue.toInt)
        }
      }

      try {
        Seq(cleanedShuffle, activeShuffle, setupShuffle).foreach { id =>
          client.reducePartitionMap.put(id, new ConcurrentHashMap[Integer, PartitionLocation]())
        }
        enqueue(client, setupShuffle)
        val (stale, active) = Await.result(prepared.future, 10.seconds)
        eventually(timeout(Span(10, Seconds))) {
          assert(stale.reviveStatus == StatusCode.REVIVE_FAILED.getValue)
          assert(active.reviveStatus == StatusCode.SUCCESS.getValue)
        }
        assert(cleanedShuffleRpcs.get() == (if (cleanupBeforeBatch) 0 else 1))
        val later = enqueue(client, activeShuffle)
        eventually(timeout(Span(10, Seconds))) {
          assert(later.reviveStatus == StatusCode.SUCCESS.getValue)
        }
      } finally {
        client.shutdown()
      }
    }
  }
}
