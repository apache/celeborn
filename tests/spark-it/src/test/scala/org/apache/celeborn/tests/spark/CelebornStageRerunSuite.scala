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

package org.apache.celeborn.tests.spark

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.{HashPartitioner, SparkConf, SparkException}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.client.ShuffleClient
import org.apache.celeborn.common.protocol.ShuffleMode

class CelebornStageRerunSuite extends AnyFunSuite
  with SparkTestBase
  with BeforeAndAfterEach {

  override def beforeEach(): Unit = {
    ShuffleClient.reset()
  }

  override def afterEach(): Unit = {
    System.gc()
  }

  test("stage rerun for data lost - hash") {
    val sparkConf = new SparkConf().setAppName("celeborn-demo").setMaster("local[2]")
    val sparkSession = SparkSession.builder().config(sparkConf).getOrCreate()
    val combineResult = combine(sparkSession)
    val groupbyResult = groupBy(sparkSession)
    val repartitionResult = repartition(sparkSession)
    val sqlResult = runsql(sparkSession)

    Thread.sleep(3000L)
    sparkSession.stop()

    val conf = updateSparkConf(sparkConf, ShuffleMode.HASH)
    conf.set("spark.celeborn.client.spark.stageRerun.enabled", "true")
    conf.set("spark.celeborn.test.client.mockShuffleLost", "true")

    val celebornSparkSession = SparkSession.builder()
      .config(conf)
      .getOrCreate()
    val celebornCombineResult = combine(celebornSparkSession)
    val celebornGroupbyResult = groupBy(celebornSparkSession)
    val celebornRepartitionResult = repartition(celebornSparkSession)
    val celebornSqlResult = runsql(celebornSparkSession)

    assert(combineResult.equals(celebornCombineResult))
    assert(groupbyResult.equals(celebornGroupbyResult))
    assert(repartitionResult.equals(celebornRepartitionResult))
    assert(combineResult.equals(celebornCombineResult))
    assert(sqlResult.equals(celebornSqlResult))

    celebornSparkSession.stop()
  }

  /**
   * A session in which the first three celeborn shuffles (0, 1, 2) are lost. A stage reading all
   * of them fails on the first one it reads, so without invalidating the lost shuffles together
   * it fails three times, once per shuffle.
   */
  private def sessionWithThreeLostShuffles(
      invalidateDataLostShuffles: Boolean,
      maxConsecutiveAttempts: Int,
      adaptive: Boolean = false): (SparkSession, AtomicInteger) = {
    val sparkConf = new SparkConf().setAppName("celeborn-demo").setMaster("local[2]")
    val conf = updateSparkConf(sparkConf, ShuffleMode.HASH)
    conf.set("spark.celeborn.client.spark.stageRerun.enabled", "true")
    conf.set(
      "spark.celeborn.client.spark.stageRerun.invalidateDataLostShuffles.enabled",
      invalidateDataLostShuffles.toString)
    conf.set("spark.celeborn.test.client.mockShuffleLost", "true")
    conf.set("spark.celeborn.test.client.mockShuffleLostShuffle", "0,1,2")
    conf.set("spark.stage.maxConsecutiveAttempts", maxConsecutiveAttempts.toString)
    conf.set("spark.sql.adaptive.enabled", adaptive.toString)
    conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    conf.set("spark.sql.shuffle.partitions", "4")
    val sparkSession = SparkSession.builder().config(conf).getOrCreate()
    val fetchFailedStages = new AtomicInteger()
    sparkSession.sparkContext.addSparkListener(new SparkListener {
      override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
        if (stageCompleted.stageInfo.failureReason.exists(_.contains("FetchFailed"))) {
          fetchFailedStages.incrementAndGet()
        }
      }
    })
    (sparkSession, fetchFailedStages)
  }

  /** One stage reading three shuffles, every task reads them in the same order. */
  private def cogroupThreeShuffles(sparkSession: SparkSession): Map[Int, (Int, Int, Int)] = {
    val sc = sparkSession.sparkContext
    def input(factor: Int) = sc.parallelize(1 to 1000, 2).map(i => (i % 10, i * factor))
    input(1).cogroup(input(2), input(3), new HashPartitioner(4))
      .mapValues { case (a, b, c) => (a.sum, b.sum, c.sum) }
      .collect().toMap
  }

  private def expectedCogroupResult: Map[Int, (Int, Int, Int)] = {
    (1 to 1000).groupBy(_ % 10).map { case (k, v) => k -> ((v.sum, v.sum * 2, v.sum * 3)) }
  }

  private def waitForListeners(sparkSession: SparkSession): Unit = {
    // the job end is posted after the stage events, an empty job flushes the listener bus
    sparkSession.sparkContext.parallelize(1 to 2, 1).count()
    Thread.sleep(1000L)
  }

  test("stage rerun fails once per lost shuffle without invalidateDataLostShuffles") {
    val (sparkSession, fetchFailedStages) =
      sessionWithThreeLostShuffles(invalidateDataLostShuffles = false, maxConsecutiveAttempts = 4)
    try {
      assert(cogroupThreeShuffles(sparkSession) == expectedCogroupResult)
      waitForListeners(sparkSession)
      assert(fetchFailedStages.get() == 3)
    } finally {
      sparkSession.stop()
    }
  }

  test(
    "stage is aborted when it reads more lost shuffles than spark.stage.maxConsecutiveAttempts") {
    val (sparkSession, _) =
      sessionWithThreeLostShuffles(invalidateDataLostShuffles = false, maxConsecutiveAttempts = 2)
    try {
      val e = intercept[SparkException] {
        cogroupThreeShuffles(sparkSession)
      }
      assert(e.getMessage.contains("has failed the maximum allowable number of times: 2"))
    } finally {
      sparkSession.stop()
    }
  }

  // A lost shuffle whose StageEnd is still being handled when the first fetch failure is reported
  // is not invalidated with it, it costs one more failure. All stage ends are done by then.
  test("stage rerun fails at most twice for three lost shuffles with invalidateDataLostShuffles") {
    val (sparkSession, fetchFailedStages) =
      sessionWithThreeLostShuffles(invalidateDataLostShuffles = true, maxConsecutiveAttempts = 3)
    try {
      assert(cogroupThreeShuffles(sparkSession) == expectedCogroupResult)
      waitForListeners(sparkSession)
      assert(fetchFailedStages.get() >= 1 && fetchFailedStages.get() <= 2)
    } finally {
      sparkSession.stop()
    }
  }

  test("stage rerun fails at most twice for three lost shuffles with invalidateDataLostShuffles" +
    " - AQE") {
    val (sparkSession, fetchFailedStages) = sessionWithThreeLostShuffles(
      invalidateDataLostShuffles = true,
      maxConsecutiveAttempts = 3,
      adaptive = true)
    try {
      import sparkSession.implicits._
      def counts(mod: Int) =
        (1 to 1000).map(i => (i % mod, i)).toDF("id", "v").groupBy("id").count()
      // each aggregation is a query stage with its own shuffle, the join stage reads all three
      val result = counts(10).join(counts(20), "id").join(counts(50), "id")
        .collect().map(r => (r.getInt(0), r.getLong(1), r.getLong(2), r.getLong(3))).toSet
      assert(result == (0 until 10).map(id => (id, 100L, 50L, 20L)).toSet)
      waitForListeners(sparkSession)
      assert(fetchFailedStages.get() >= 1 && fetchFailedStages.get() <= 2)
    } finally {
      sparkSession.stop()
    }
  }
}
