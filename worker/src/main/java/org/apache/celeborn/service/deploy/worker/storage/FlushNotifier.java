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

package org.apache.celeborn.service.deploy.worker.storage;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class FlushNotifier {
  final AtomicInteger numPendingFlushes = new AtomicInteger();
  final AtomicReference<IOException> exception = new AtomicReference<>();

  // Shared across tiers so slot destruction cannot miss a memory-to-disk handoff.
  private int fileOperations;
  private boolean slotDestroying;
  private CompletableFuture<Void> completion;

  synchronized CompletableFuture<Void> prepareForSlotDestroy() {
    slotDestroying = true;
    return pendingFileIO();
  }

  synchronized CompletableFuture<Void> pendingFileIO() {
    if (fileOperations == 0) {
      return null;
    }
    if (completion == null) {
      completion = new CompletableFuture<>();
    }
    return completion;
  }

  synchronized boolean tryBeginFileIO() {
    // An admitted eviction or close may open its channel during the final flush.
    if (slotDestroying && fileOperations == 0) {
      return false;
    }
    fileOperations++;
    return true;
  }

  void endFileIO() {
    CompletableFuture<Void> done;
    synchronized (this) {
      if (--fileOperations != 0) {
        return;
      }
      done = completion;
      completion = null;
    }
    if (done != null) {
      done.complete(null);
    }
  }

  void setException(IOException e) {
    exception.set(e);
  }

  boolean hasException() {
    return exception.get() != null;
  }

  void checkException() throws IOException {
    IOException e = exception.get();
    if (e != null) {
      throw e;
    }
  }
}
