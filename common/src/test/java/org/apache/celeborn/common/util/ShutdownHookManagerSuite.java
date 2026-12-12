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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import org.junit.Assert;
import org.junit.Test;

public class ShutdownHookManagerSuite {

  @Test
  public void testTimeoutIsReadOnceWhenTheHookStarts() {
    AtomicLong timeoutMs = new AtomicLong(TimeUnit.HOURS.toMillis(1));
    AtomicInteger reads = new AtomicInteger();
    LongSupplier timeout =
        () -> {
          reads.incrementAndGet();
          return timeoutMs.get();
        };
    CountDownLatch never = new CountDownLatch(1);
    Runnable hook =
        () -> {
          // Too late: the wait already uses the timeout read at start.
          timeoutMs.set(TimeUnit.HOURS.toMillis(1));
          try {
            never.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, timeout, TimeUnit.MILLISECONDS);
    try {
      // Set after registration, like a decommission accepted before shutdown.
      timeoutMs.set(200);
      Assert.assertFalse(ShutdownHookTestUtils.runRegisteredHook(hook));
      Assert.assertEquals(1, reads.get());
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

  @Test
  public void testSubMillisecondTimeoutIsNotTruncated() {
    CountDownLatch never = new CountDownLatch(1);
    Runnable hook =
        () -> {
          try {
            never.await();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, 900, TimeUnit.MICROSECONDS);
    try {
      long start = System.nanoTime();
      Assert.assertFalse(ShutdownHookTestUtils.runRegisteredHook(hook));
      long waitedNs = System.nanoTime() - start;
      Assert.assertTrue(
          "waited " + waitedNs + "ns", waitedNs >= TimeUnit.MICROSECONDS.toNanos(900));
    } finally {
      ShutdownHookManager.get().removeShutdownHook(hook);
    }
  }

  @Test
  public void testHookStillRunsWhenItsTimeoutCannotBeRead() {
    AtomicBoolean ran = new AtomicBoolean(false);
    Runnable hook = () -> ran.set(true);
    LongSupplier broken =
        () -> {
          throw new IllegalStateException("timeout unavailable");
        };
    ShutdownHookManager.get().addShutdownHook(hook, 0, broken, TimeUnit.MILLISECONDS);
    try {
      Assert.assertTrue(ShutdownHookTestUtils.runRegisteredHook(hook));
      Assert.assertTrue(ran.get());
    } finally {
      ShutdownHookManager.get().removeShutdownHook(hook);
    }
  }
}
