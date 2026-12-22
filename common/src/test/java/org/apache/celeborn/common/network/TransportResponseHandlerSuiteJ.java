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

package org.apache.celeborn.common.network;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.local.LocalChannel;
import io.netty.util.concurrent.ImmediateEventExecutor;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.network.buffer.ManagedBuffer;
import org.apache.celeborn.common.network.buffer.NioManagedBuffer;
import org.apache.celeborn.common.network.client.ChunkReceivedCallback;
import org.apache.celeborn.common.network.client.RpcResponseCallback;
import org.apache.celeborn.common.network.client.TransportClient;
import org.apache.celeborn.common.network.client.TransportResponseHandler;
import org.apache.celeborn.common.network.protocol.*;
import org.apache.celeborn.common.protocol.TransportModuleConstants;
import org.apache.celeborn.common.protocol.message.StatusCode;
import org.apache.celeborn.common.read.FetchRequestInfo;
import org.apache.celeborn.common.util.Utils;
import org.apache.celeborn.common.write.PushRequestInfo;

public class TransportResponseHandlerSuiteJ {
  @Test
  public void handleSuccessfulFetch() throws Exception {
    StreamChunkSlice streamChunkSlice = new StreamChunkSlice(1, 0);

    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.FETCH_MODULE, 8),
            new LocalChannel());
    ChunkReceivedCallback callback = mock(ChunkReceivedCallback.class);
    FetchRequestInfo info = new FetchRequestInfo(System.currentTimeMillis() + 30000, callback);
    handler.addFetchRequest(streamChunkSlice, info);
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new ChunkFetchSuccess(streamChunkSlice, new TestManagedBuffer(123)));
    verify(callback, times(1)).onSuccess(eq(0), any());
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void handleFailedFetch() throws Exception {
    StreamChunkSlice streamChunkSlice = new StreamChunkSlice(1, 0);
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.FETCH_MODULE, 8),
            new LocalChannel());
    ChunkReceivedCallback callback = mock(ChunkReceivedCallback.class);
    FetchRequestInfo info = new FetchRequestInfo(System.currentTimeMillis() + 30000, callback);
    handler.addFetchRequest(streamChunkSlice, info);
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new ChunkFetchFailure(streamChunkSlice, "some error msg"));
    verify(callback, times(1)).onFailure(eq(0), any());
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void clearAllOutstandingRequests() throws Exception {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    ChunkReceivedCallback callback = mock(ChunkReceivedCallback.class);
    FetchRequestInfo info = new FetchRequestInfo(System.currentTimeMillis() + 30000, callback);
    handler.addFetchRequest(new StreamChunkSlice(1, 0), info);
    handler.addFetchRequest(new StreamChunkSlice(1, 1), info);
    handler.addFetchRequest(new StreamChunkSlice(1, 2), info);
    assertEquals(3, handler.numOutstandingRequests());

    handler.handle(new ChunkFetchSuccess(new StreamChunkSlice(1, 0), new TestManagedBuffer(12)));
    handler.exceptionCaught(new Exception("duh duh duhhhh"));

    // should fail both b2 and b3
    verify(callback, times(1)).onSuccess(eq(0), any());
    verify(callback, times(1)).onFailure(eq(1), any());
    verify(callback, times(1)).onFailure(eq(2), any());
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void handleSuccessfulRPC() throws Exception {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.RPC_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    handler.addRpcRequest(12345, callback);
    assertEquals(1, handler.numOutstandingRequests());

    // This response should be ignored.
    handler.handle(new RpcResponse(54321, new NioManagedBuffer(ByteBuffer.allocate(7))));
    assertEquals(1, handler.numOutstandingRequests());

    ByteBuffer resp = ByteBuffer.allocate(10);
    handler.handle(new RpcResponse(12345, new NioManagedBuffer(resp)));
    verify(callback, times(1)).onSuccess(eq(ByteBuffer.allocate(10)));
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void handleFailedRPC() throws Exception {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.RPC_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    handler.addRpcRequest(12345, callback);
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new RpcFailure(54321, "uh-oh!")); // should be ignored
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new RpcFailure(12345, "oh no"));
    verify(callback, times(1)).onFailure(any());
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void handleSuccessfulPush() throws Exception {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    PushRequestInfo info = new PushRequestInfo(System.currentTimeMillis() + 30000, callback);
    info.setChannelFuture(mock(ChannelFuture.class));
    handler.addPushRequest(12345, info);
    assertEquals(1, handler.numOutstandingRequests());

    // This response should be ignored.
    handler.handle(new RpcResponse(54321, new NioManagedBuffer(ByteBuffer.allocate(7))));
    assertEquals(1, handler.numOutstandingRequests());

    ByteBuffer resp = ByteBuffer.allocate(10);
    handler.handle(new RpcResponse(12345, new NioManagedBuffer(resp)));
    verify(callback, times(1)).onSuccess(eq(ByteBuffer.allocate(10)));
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void handleFailedPush() throws Exception {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    PushRequestInfo info = new PushRequestInfo(System.currentTimeMillis() + 30000L, callback);
    info.setChannelFuture(mock(ChannelFuture.class));
    handler.addPushRequest(12345, info);
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new RpcFailure(54321, "uh-oh!")); // should be ignored
    assertEquals(1, handler.numOutstandingRequests());

    handler.handle(new RpcFailure(12345, "oh no"));
    verify(callback, times(1)).onFailure(any());
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void invokeTimeoutHandlerBeforePushFailureCallback() {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(
                new CelebornConf(), TransportModuleConstants.REPLICATE_MODULE, 8),
            new LocalChannel());
    Runnable timeoutHandler = mock(Runnable.class);
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    PushRequestInfo info =
        new PushRequestInfo(System.currentTimeMillis() - 1, callback, timeoutHandler);
    ChannelFuture pushFuture = mock(ChannelFuture.class);
    info.setChannelFuture(pushFuture);
    handler.addPushRequest(12345, info);

    handler.failExpiredPushRequest();

    verify(pushFuture).cancel(true);
    InOrder timeoutOrder = inOrder(timeoutHandler, callback);
    timeoutOrder.verify(timeoutHandler).run();
    timeoutOrder
        .verify(callback)
        .onFailure(
            Mockito.<Throwable>argThat(
                error ->
                    error.getMessage().startsWith(StatusCode.PUSH_DATA_TIMEOUT_REPLICA.name())));
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void failOtherPushesWithTimeoutStatusWhenPushTimeoutClosesChannel() {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback expiredCallback = mock(RpcResponseCallback.class);
    RpcResponseCallback pendingCallback = mock(RpcResponseCallback.class);
    RpcResponseCallback writeFailedCallback = mock(RpcResponseCallback.class);
    handler.addPushRequest(
        1,
        new PushRequestInfo(
            System.currentTimeMillis() - 1, expiredCallback, handler::channelInactive));
    handler.addPushRequest(
        2,
        new PushRequestInfo(
            System.currentTimeMillis() + 30000L, pendingCallback, mock(Runnable.class)));

    handler.failExpiredPushRequest();

    verify(expiredCallback).onFailure(failureStartingWith(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY));
    verify(pendingCallback).onFailure(failureStartingWith(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY));
    assertEquals(0, handler.numOutstandingRequests());

    handler.addPushRequest(
        3,
        new PushRequestInfo(
            System.currentTimeMillis() + 30000L, writeFailedCallback, mock(Runnable.class)));
    handler.handlePushFailure(
        3, "Failed to send request PUSH 3 to <unknown remote>", new ClosedChannelException());
    verify(writeFailedCallback)
        .onFailure(failureStartingWith(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY));
  }

  @Test
  public void failOtherPushesWithTimeoutStatusWhenCancelledWriteClosesChannel() {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback expiredCallback = mock(RpcResponseCallback.class);
    RpcResponseCallback pendingCallback = mock(RpcResponseCallback.class);
    PushRequestInfo expiredInfo =
        new PushRequestInfo(System.currentTimeMillis() - 1, expiredCallback, mock(Runnable.class));
    // A still-queued write: cancelling it notifies the listener inline, which closes the channel
    // like PushChannelListener does on write failure.
    ChannelPromise pushFuture =
        new DefaultChannelPromise(new LocalChannel(), ImmediateEventExecutor.INSTANCE);
    pushFuture.addListener(
        future -> {
          if (!future.isSuccess()) {
            handler.channelInactive();
            handler.handlePushFailure(1, "Failed to send request PUSH 1", future.cause());
          }
        });
    expiredInfo.setChannelFuture(pushFuture);
    handler.addPushRequest(1, expiredInfo);
    handler.addPushRequest(
        2,
        new PushRequestInfo(
            System.currentTimeMillis() + 30000L, pendingCallback, mock(Runnable.class)));

    handler.failExpiredPushRequest();

    assertTrue(pushFuture.isCancelled());
    verify(expiredCallback).onFailure(failureStartingWith(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY));
    verify(pendingCallback).onFailure(failureStartingWith(StatusCode.PUSH_DATA_TIMEOUT_PRIMARY));
    assertEquals(0, handler.numOutstandingRequests());
  }

  @Test
  public void failPushesWithConnectionExceptionWhenChannelClosesWithoutPushTimeout() {
    TransportResponseHandler handler =
        new TransportResponseHandler(
            Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.DATA_MODULE, 8),
            new LocalChannel());
    RpcResponseCallback callback = mock(RpcResponseCallback.class);
    handler.addPushRequest(
        1,
        new PushRequestInfo(System.currentTimeMillis() + 30000L, callback, mock(Runnable.class)));

    handler.channelInactive();

    verify(callback)
        .onFailure(
            Mockito.<Throwable>argThat(
                error ->
                    error.getMessage().startsWith("Connection from ")
                        && error.getMessage().endsWith(" closed")));
  }

  private static Throwable failureStartingWith(StatusCode statusCode) {
    return Mockito.<Throwable>argThat(error -> error.getMessage().startsWith(statusCode.name()));
  }

  @Test
  public void failFetchWhenSuccessCallbackThrows() {
    for (Throwable error :
        new Throwable[] {
          new RuntimeException("boom"), new OutOfMemoryError("Direct buffer memory")
        }) {
      StreamChunkSlice streamChunkSlice = new StreamChunkSlice(1, 3);
      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.FETCH_MODULE, 8),
              new LocalChannel());
      ChunkReceivedCallback callback = mock(ChunkReceivedCallback.class);
      doThrow(error).when(callback).onSuccess(anyInt(), any());
      handler.addFetchRequest(
          streamChunkSlice, new FetchRequestInfo(System.currentTimeMillis() + 30000L, callback));
      ManagedBuffer body = spy(new NioManagedBuffer(ByteBuffer.allocate(8)));

      Throwable thrown =
          assertThrows(
              Throwable.class, () -> handler.handle(new ChunkFetchSuccess(streamChunkSlice, body)));
      assertSame(error, thrown);
      verify(callback, times(1)).onFailure(eq(3), same(error));
      verify(body, times(1)).release();
      assertEquals(0, handler.numOutstandingRequests());
    }
  }

  private static Throwable[] failureCallbackErrors(Throwable successCallbackError) {
    return new Throwable[] {
      new RuntimeException("onFailure"), new OutOfMemoryError("onFailure"), successCallbackError
    };
  }

  private static void assertSuppressedFailureCallbackError(
      Throwable successCallbackError, Throwable failureCallbackError) {
    Throwable[] expected =
        failureCallbackError == successCallbackError
            ? new Throwable[0]
            : new Throwable[] {failureCallbackError};
    assertArrayEquals(expected, successCallbackError.getSuppressed());
  }

  @Test
  public void rethrowSuccessCallbackErrorWhenFailureCallbackAlsoThrows() {
    for (int i = 0; i < 3; i++) {
      StreamChunkSlice streamChunkSlice = new StreamChunkSlice(1, 0);
      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.FETCH_MODULE, 8),
              new LocalChannel());
      ChunkReceivedCallback callback = mock(ChunkReceivedCallback.class);
      RuntimeException error = new RuntimeException("onSuccess");
      Throwable failureError = failureCallbackErrors(error)[i];
      doThrow(error).when(callback).onSuccess(anyInt(), any());
      doThrow(failureError).when(callback).onFailure(anyInt(), any());
      handler.addFetchRequest(
          streamChunkSlice, new FetchRequestInfo(System.currentTimeMillis() + 30000L, callback));
      ManagedBuffer body = spy(new NioManagedBuffer(ByteBuffer.allocate(8)));

      assertSame(
          error,
          assertThrows(
              RuntimeException.class,
              () -> handler.handle(new ChunkFetchSuccess(streamChunkSlice, body))));
      assertSuppressedFailureCallbackError(error, failureError);
      verify(body, times(1)).release();
      assertEquals(0, handler.numOutstandingRequests());
    }
  }

  @Test
  public void failRpcWhenSuccessCallbackThrows() {
    verifyRpcOrPushSuccessCallbackThrows(false);
  }

  @Test
  public void rethrowRpcSuccessCallbackErrorWhenFailureCallbackAlsoThrows() {
    verifyRpcOrPushRethrowsSuccessErrorWhenFailureCallbackThrows(false);
  }

  @Test
  public void failPushWhenSuccessCallbackThrows() {
    verifyRpcOrPushSuccessCallbackThrows(true);
  }

  @Test
  public void rethrowPushSuccessCallbackErrorWhenFailureCallbackAlsoThrows() {
    verifyRpcOrPushRethrowsSuccessErrorWhenFailureCallbackThrows(true);
  }

  private void verifyRpcOrPushSuccessCallbackThrows(boolean isPush) {
    String module =
        isPush ? TransportModuleConstants.DATA_MODULE : TransportModuleConstants.RPC_MODULE;
    for (Throwable error :
        new Throwable[] {new RuntimeException("boom"), new OutOfMemoryError("Java heap space")}) {
      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(new CelebornConf(), module, 8), new LocalChannel());
      try {
        RpcResponseCallback callback = mock(RpcResponseCallback.class);
        doThrow(error).when(callback).onSuccess(any());
        registerRpcOrPushRequest(handler, 12345, callback, isPush);
        ManagedBuffer body = spy(new NioManagedBuffer(ByteBuffer.allocate(8)));

        assertSame(
            error,
            assertThrows(Throwable.class, () -> handler.handle(new RpcResponse(12345, body))));
        verify(callback, times(1)).onFailure(same(error));
        verify(body, times(1)).release();
        assertEquals(0, handler.numOutstandingRequests());
      } finally {
        handler.channelInactive();
      }
    }
  }

  private void verifyRpcOrPushRethrowsSuccessErrorWhenFailureCallbackThrows(boolean isPush) {
    String module =
        isPush ? TransportModuleConstants.DATA_MODULE : TransportModuleConstants.RPC_MODULE;
    for (int i = 0; i < 3; i++) {
      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(new CelebornConf(), module, 8), new LocalChannel());
      try {
        RpcResponseCallback callback = mock(RpcResponseCallback.class);
        RuntimeException error = new RuntimeException("onSuccess");
        Throwable failureError = failureCallbackErrors(error)[i];
        doThrow(error).when(callback).onSuccess(any());
        doThrow(failureError).when(callback).onFailure(any());
        registerRpcOrPushRequest(handler, 12345, callback, isPush);
        ManagedBuffer body = spy(new NioManagedBuffer(ByteBuffer.allocate(8)));

        assertSame(
            error,
            assertThrows(
                RuntimeException.class, () -> handler.handle(new RpcResponse(12345, body))));
        assertSuppressedFailureCallbackError(error, failureError);
        verify(body, times(1)).release();
        assertEquals(0, handler.numOutstandingRequests());
      } finally {
        handler.channelInactive();
      }
    }
  }

  private static void registerRpcOrPushRequest(
      TransportResponseHandler handler,
      long requestId,
      RpcResponseCallback callback,
      boolean isPush) {
    if (isPush) {
      PushRequestInfo info = new PushRequestInfo(System.currentTimeMillis() + 30000L, callback);
      info.setChannelFuture(mock(ChannelFuture.class));
      handler.addPushRequest(requestId, info);
    } else {
      handler.addRpcRequest(requestId, callback);
    }
  }

  @Test
  public void testSendRpcSyncPreservesSuppressedExceptionAcrossThreads() throws Exception {
    for (int i = 0; i < 4; i++) {
      Channel channel = mock(Channel.class);
      TransportResponseHandler handler =
          new TransportResponseHandler(
              Utils.fromCelebornConf(new CelebornConf(), TransportModuleConstants.RPC_MODULE, 8),
              channel);
      TransportClient client = new TransportClient(channel, handler);
      RpcResponseCallback callback = mock(RpcResponseCallback.class);
      RuntimeException successError = new RuntimeException("onSuccess");
      Throwable failureError = i == 0 ? null : failureCallbackErrors(successError)[i - 1];
      doThrow(successError).when(callback).onSuccess(any());
      if (failureError != null) {
        doThrow(failureError).when(callback).onFailure(any());
      }
      ManagedBuffer body = spy(new NioManagedBuffer(ByteBuffer.allocate(8)));
      AtomicReference<Throwable> handlerThrown = new AtomicReference<>();
      ExecutorService ioExecutor = Executors.newSingleThreadExecutor();
      AtomicReference<Future<?>> handleFutureRef = new AtomicReference<>();
      ChannelPromise writeFuture =
          new DefaultChannelPromise(new LocalChannel(), ImmediateEventExecutor.INSTANCE);
      writeFuture.setSuccess();
      when(channel.writeAndFlush(any(RpcRequest.class)))
          .thenAnswer(
              invocation -> {
                RpcRequest request = invocation.getArgument(0);
                handleFutureRef.set(
                    ioExecutor.submit(
                        () -> {
                          try {
                            handler.handle(new RpcResponse(request.requestId, body));
                          } catch (Throwable t) {
                            handlerThrown.set(t);
                          }
                        }));
                return writeFuture;
              });

      try {
        if (failureError != null) {
          IOException ioException =
              assertThrows(
                  IOException.class,
                  () -> client.sendRpcSync(ByteBuffer.allocate(4), callback, 5000L));
          assertTrue(ioException.getCause() instanceof ExecutionException);
          Throwable callerCause = ioException.getCause().getCause();
          assertSame(successError, callerCause);
          assertSuppressedFailureCallbackError(callerCause, failureError);
        } else {
          client.sendRpcSync(ByteBuffer.allocate(4), callback, 5000L);
          assertEquals(0, successError.getSuppressed().length);
        }

        handleFutureRef.get().get(5, TimeUnit.SECONDS);
        assertSame(successError, handlerThrown.get());
        if (failureError != null) {
          assertSuppressedFailureCallbackError(successError, failureError);
        } else {
          assertEquals(0, successError.getSuppressed().length);
        }
        verify(callback, times(1)).onFailure(same(successError));
        verify(body, times(1)).release();
        assertEquals(0, handler.numOutstandingRequests());
      } finally {
        handler.channelInactive();
        ioExecutor.shutdownNow();
      }
    }
  }
}
