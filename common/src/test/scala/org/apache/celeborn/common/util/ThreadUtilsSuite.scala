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

package org.apache.celeborn.common.util

import java.util.concurrent.{Callable, ExecutorService}

import org.apache.celeborn.CelebornFunSuite

class ThreadUtilsSuite extends CelebornFunSuite {

  test("namedThreadFactory keeps '%' in the prefix literal") {
    Seq(
      "pool" -> "pool-0",
      "a%b" -> "a%b-0",
      "a%d" -> "a%d-0",
      "a%%b" -> "a%%b-0",
      "a%-c" -> "a%-c-0",
      "a%n" -> "a%n-0",
      "a%" -> "a%-0").foreach { case (prefix, expected) =>
      val thread = ThreadUtils.namedThreadFactory(prefix).newThread(() => ())
      assert(thread.getName === expected, s"prefix $prefix")
      assert(thread.isDaemon)
    }
  }

  test("shutdown hook thread name has no format specifier") {
    val field = classOf[ShutdownHookManager].getDeclaredField("EXECUTOR")
    field.setAccessible(true)
    val name = field.get(null).asInstanceOf[ExecutorService].submit(new Callable[String] {
      override def call(): String = Thread.currentThread().getName
    }).get()
    assert(name === "celeborn-shutdown-hook-0")
  }

  test("namedSingleThreadFactory keeps '%' in the name literal") {
    Seq(
      "pool" -> "pool",
      "a%b" -> "a%b",
      "a%d" -> "a%d",
      "a%%b" -> "a%%b",
      "a%-c" -> "a%-c",
      "a%n" -> "a%n",
      "a%" -> "a%").foreach { case (name, expected) =>
      val thread = ThreadUtils.namedSingleThreadFactory(name).newThread(() => ())
      assert(thread.getName === expected, s"name $name")
      assert(thread.isDaemon)
    }
  }
}
