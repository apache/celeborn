/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied.  See the License for the specific
 * language governing permissions and limitations under the License.
 */
package org.apache.spark.deploy.history

import org.apache.spark.SparkConf
import org.apache.spark.ui.SparkUI
import org.junit.Assert.assertTrue
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.{Millis, Seconds, Span}

private[spark] object CelebornHistoryServerTestUtils {
  def withAppUI(conf: SparkConf, appId: String)(check: SparkUI => Unit): Unit = {
    val history = new FsHistoryProvider(conf)
    try {
      history.start()
      eventually(timeout(Span(15, Seconds)), interval(Span(100, Millis))) {
        assertTrue(history.getListing().exists(_.id == appId))
      }
      check(history.getAppUI(appId, None).get.ui)
    } finally {
      history.stop()
    }
  }
}
