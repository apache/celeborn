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

package org.apache.celeborn.common.util;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Test;

public class ShutdownHookManagerSuite {

  @Test
  public void testPreparedHookRunsWithTheTimeoutSetByPrepare() throws Exception {
    AtomicBoolean finished = new AtomicBoolean(false);
    ShutdownHookManager.PreparedShutdownHook hook =
        new ShutdownHookManager.PreparedShutdownHook() {
          @Override
          public void prepare() {
            ShutdownHookTestUtils.setTimeout(this, 10000);
          }

          @Override
          public void run() {
            try {
              Thread.sleep(1500);
              finished.set(true);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, 500, TimeUnit.MILLISECONDS);
    try {
      Assert.assertTrue(ShutdownHookTestUtils.runRegisteredHook(hook));
      Assert.assertTrue(finished.get());
    } finally {
      ShutdownHookManager.get().removeShutdownHook(hook);
    }
  }

  @Test
  public void testStuckPrepareIsBoundedByTheRegisteredTimeout() {
    AtomicBoolean ran = new AtomicBoolean(false);
    ShutdownHookManager.PreparedShutdownHook hook =
        new ShutdownHookManager.PreparedShutdownHook() {
          @Override
          public void prepare() {
            try {
              Thread.sleep(60000);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }

          @Override
          public void run() {
            ran.set(true);
          }
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, 500, TimeUnit.MILLISECONDS);
    try {
      long start = System.nanoTime();
      Assert.assertFalse(ShutdownHookTestUtils.runRegisteredHook(hook));
      Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 10000);
      Assert.assertFalse(ran.get());
    } finally {
      ShutdownHookManager.get().removeShutdownHook(hook);
    }
  }
}
