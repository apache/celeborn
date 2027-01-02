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

package org.apache.spark.shuffle.celeborn.ui

import org.apache.spark.SparkConf
import org.apache.spark.util.Utils
import org.junit.Assert.{assertEquals, assertNotNull, assertTrue}
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.JUnit4

@RunWith(classOf[JUnit4])
class SparkUiCompatSuite {

  @Test
  def defaultRedactionHidesSensitiveValues(): Unit = {
    val conf = new SparkConf(false)
    val kvs = Seq(
      "spark.celeborn.token" -> "my-token-value",
      "spark.celeborn.worker.address" -> "host1:9097")
    val redacted = SparkUiCompat.redact(conf, kvs)
    assertEquals(kvs.map(_._1), redacted.map(_._1))
    val values = redacted.toMap
    assertEquals(Utils.REDACTION_REPLACEMENT_TEXT, values("spark.celeborn.token"))
    assertEquals("host1:9097", values("spark.celeborn.worker.address"))
  }

  @Test
  def redactionAppliesWhenValueMatchesPattern(): Unit = {
    val conf = new SparkConf(false)
    val kvs = Seq("spark.celeborn.description" -> "please rotate password soon")
    val redacted = SparkUiCompat.redact(conf, kvs)
    assertEquals(1, redacted.size)
    assertEquals(Utils.REDACTION_REPLACEMENT_TEXT, redacted.head._2)
  }

  @Test
  def customRedactionRegexOverridesDefault(): Unit = {
    val conf = new SparkConf(false).set("spark.redaction.regex", "(?i)my_custom_secret")
    val kvs = Seq(
      "spark.celeborn.my_custom_secret" -> "v1",
      "spark.celeborn.password" -> "v2")
    val redacted = SparkUiCompat.redact(conf, kvs).toMap
    assertEquals(Utils.REDACTION_REPLACEMENT_TEXT, redacted("spark.celeborn.my_custom_secret"))
    assertEquals("v2", redacted("spark.celeborn.password"))
  }

  @Test
  def headerSparkPageMethodHandleResolvesWithExpectedArity(): Unit = {
    val (handle, arity) = SparkUiCompat.headerSparkPageHandle
    assertNotNull(handle)
    assertTrue("expected 7 or 8 headerSparkPage parameters, got " + arity, arity == 7 || arity == 8)
    assertEquals(arity, handle.`type`().parameterCount())
  }
}
