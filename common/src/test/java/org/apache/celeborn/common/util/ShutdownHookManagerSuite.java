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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Test;

public class ShutdownHookManagerSuite {

  @Test
  public void testTimeoutRaisedWhileTheHookRunsExtendsTheWait() {
    AtomicBoolean finished = new AtomicBoolean(false);
    CountDownLatch never = new CountDownLatch(1);
    Runnable hook =
        new Runnable() {
          @Override
          public void run() {
            ShutdownHookTestUtils.setTimeout(this, 30000);
            try {
              // Outlives the original 500ms timeout. A wait that ignored the raise would cancel
              // this hook and interrupt it here.
              never.await(1500, TimeUnit.MILLISECONDS);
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
  public void testHookIsCancelledAtItsTimeout() throws InterruptedException {
    CountDownLatch interrupted = new CountDownLatch(1);
    CountDownLatch never = new CountDownLatch(1);
    Runnable hook =
        () -> {
          try {
            never.await();
          } catch (InterruptedException e) {
            interrupted.countDown();
          }
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, 500, TimeUnit.MILLISECONDS);
    try {
      Assert.assertFalse(ShutdownHookTestUtils.runRegisteredHook(hook));
      Assert.assertTrue(interrupted.await(30, TimeUnit.SECONDS));
    } finally {
      ShutdownHookManager.get().removeShutdownHook(hook);
    }
  }
}
