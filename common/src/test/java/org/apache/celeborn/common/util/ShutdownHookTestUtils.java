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

/** Runs a hook registered with the real {@link ShutdownHookManager}, without a JVM shutdown. */
public final class ShutdownHookTestUtils {

  private ShutdownHookTestUtils() {}

  /** Returns false if the hook timed out. */
  public static boolean runRegisteredHook(Runnable hook) {
    return ShutdownHookManager.executeHook(entry(hook));
  }

  public static long timeoutMs(Runnable hook) {
    ShutdownHookManager.HookEntry e = entry(hook);
    return e.getTimeUnit().toMillis(e.getTimeout());
  }

  private static ShutdownHookManager.HookEntry entry(Runnable hook) {
    for (ShutdownHookManager.HookEntry e : ShutdownHookManager.get().getShutdownHooksInOrder()) {
      if (e.getHook() == hook) {
        return e;
      }
    }
    throw new IllegalArgumentException("Hook is not registered: " + hook);
  }
}
