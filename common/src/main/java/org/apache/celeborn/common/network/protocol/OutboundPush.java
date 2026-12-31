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

package org.apache.celeborn.common.network.protocol;

import io.netty.util.AbstractReferenceCounted;

/** Owns the send reference until the push reaches the outbound encoder. */
public final class OutboundPush extends AbstractReferenceCounted {
  private RequestMessage request;

  public OutboundPush(RequestMessage request) {
    this.request = request;
  }

  static Object unwrap(Object msg) {
    if (!(msg instanceof OutboundPush)) {
      return msg;
    }
    OutboundPush push = (OutboundPush) msg;
    RequestMessage request = push.request;
    // The encoder now owns the send reference, just as for a directly encoded request.
    push.request = null;
    push.release();
    return request;
  }

  @Override
  protected void deallocate() {
    if (request != null && request.body() != null) {
      request.body().release();
    }
  }

  @Override
  public OutboundPush touch(Object hint) {
    return this;
  }
}
