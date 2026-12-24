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

package org.apache.spark

import java.io.File

import scala.util.Random

package shuffle.celeborn {
  object CelebornTimelineDemoEvents {
    def write(logDir: File): Unit = {
      val sc = new SparkContext(new SparkConf()
        .setMaster("local[2]")
        .setAppName("Celeborn excluded workers timeline demo")
        .set("spark.plugins", classOf[CelebornPlugin].getName)
        .set("spark.ui.enabled", "false")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", logDir.toURI.toString))
      val random = new Random(7)
      val t0 = sc.startTime
      val minute = 60000L
      def at(minutes: Double): Long = t0 + (minutes * minute).toLong
      val bus = sc.listenerBus

      // A few real jobs so the Jobs and Stages tabs are not empty.
      (1 to 3).foreach(_ =>
        sc.parallelize(1 to 10000, 4).map(i => (i % 50, i)).reduceByKey(_ + _).count())

      // Twelve shuffles over 30 minutes, some overlapping; one loses data, one never commits.
      var start = 0.5
      (0 until 12).foreach { id =>
        val duration = 1.0 + random.nextDouble() * 5.0
        val workers = 4 + random.nextInt(12)
        bus.post(CelebornRegisteredShuffleEvent(id, 200, 400, false, false))
        bus.post(CelebornShuffleStageEvent(id, id * 2, 0, Some(id)))
        bus.post(CelebornShuffleAssignmentEvent(
          id,
          id,
          (1 to workers).map(w =>
            s"worker-$w:9097:9091:9092:9093" -> (10 + random.nextInt(40))).toMap,
          Some(at(start))))
        if (id != 11) {
          bus.post(CelebornShuffleCommitEvent(
            id,
            500L + random.nextInt(20000),
            dataLost = id == 7,
            Some(100L + random.nextInt(900)),
            Some((1L + random.nextInt(50)) << 30),
            Some(0),
            Some(random.nextInt(4)),
            Some(at(start + duration))))
        }
        start += 0.8 + random.nextDouble() * 2.5
      }

      // Excluded workers drift up and down; a rolling restart shuts workers down mid-run.
      var excluded = 0
      var shutting = 0
      var time = 1.0
      while (time < 30.0) {
        excluded = math.max(0, excluded + random.nextInt(5) - 2)
        shutting =
          if (time > 12 && time < 18) math.min(6, shutting + random.nextInt(3))
          else if (shutting > 0) shutting - 1
          else 0
        bus.post(CelebornExcludedWorkersEvent(at(time), excluded, shutting))
        time += 0.4 + random.nextDouble() * 1.6
      }
      bus.post(CelebornExcludedWorkersEvent(at(30.5), 0, 0))
      bus.waitUntilEmpty()
      sc.stop()
    }
  }
}

package deploy.history {

  /** Temporary demo: writes an event log with random Celeborn data and serves it. */
  object CelebornTimelineDemo {
    def main(args: Array[String]): Unit = {
      val logDir = new File("/tmp/celeborn-ui/events")
      logDir.mkdirs()
      logDir.listFiles().foreach(_.delete())
      org.apache.spark.shuffle.celeborn.CelebornTimelineDemoEvents.write(logDir)
      val conf = new SparkConf()
        .set("spark.history.fs.logDirectory", logDir.toURI.toString)
        .set("spark.history.fs.update.interval", "2s")
      val provider = new FsHistoryProvider(conf)
      val server = new HistoryServer(conf, provider, new SecurityManager(conf), 18081)
      server.bind()
      provider.start()
      // scalastyle:off println
      println(s"History Server ready on port ${server.boundPort}")
      // scalastyle:on println
      while (true) Thread.sleep(Long.MaxValue)
    }
  }
}
