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

package org.apache.celeborn.common.metrics

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.metrics.source.AbstractSource

class MetricLabelsSuite extends CelebornFunSuite {

  test("labelString escapes backslash, double quote and line feed") {
    assert(MetricLabels.labelString(Map("a" -> "x")) === """{a="x"}""")
    assert(MetricLabels.labelString(Map("a" -> "x\\y")) === """{a="x\\y"}""")
    assert(MetricLabels.labelString(Map("a" -> """x"y""")) === """{a="x\"y"}""")
    assert(MetricLabels.labelString(Map("a" -> "x\ny")) === """{a="x\ny"}""")
    // backslash is escaped first: a literal \n stays distinct from a line feed
    assert(MetricLabels.labelString(Map("a" -> "x\\ny")) === """{a="x\\ny"}""")
    assert(
      MetricLabels.labelString(Map("a" -> "x\ny")) !==
        MetricLabels.labelString(Map("a" -> "x\\ny")))
    assert(MetricLabels.labelString(Map("a" -> "/mnt/shuffle 100%\"q\"\\\n")) ===
      """{a="/mnt/shuffle 100%\"q\"\\\n"}""")
  }

  test("label keys are not escaped, values in every label are") {
    assert(MetricLabels.labelString(Map("k1" -> "a\nb", "k2" -> "c")) ===
      """{k1="a\nb",k2="c"}""")
  }

  test("gauge registry keys stay consistent with escaped label strings") {
    val source = new AbstractSource(new CelebornConf(), "metrics") {
      override val sourceName = "test"
    }
    val labels = Map("mountpoint" -> "/mnt/a\nb")
    source.addGauge("g1", labels)(() => 1)
    assert(source.gaugeExists("g1", labels))
    assert(!source.gaugeExists("g1", Map("mountpoint" -> "/mnt/a\\nb")))
    source.removeGauge("g1", labels)
    assert(!source.gaugeExists("g1", labels))
  }
}
