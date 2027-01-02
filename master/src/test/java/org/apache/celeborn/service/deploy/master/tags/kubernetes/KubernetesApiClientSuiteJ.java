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

package org.apache.celeborn.service.deploy.master.tags.kubernetes;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Test;

public class KubernetesApiClientSuiteJ {
  private HttpServer server;
  private final AtomicReference<String> uri = new AtomicReference<>();
  private final AtomicReference<String> auth = new AtomicReference<>();

  @After
  public void tearDown() {
    if (server != null) {
      server.stop(0);
    }
  }

  private KubernetesApiClient serve(int status, String body) throws IOException {
    AtomicInteger tokens = new AtomicInteger();
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          uri.set(exchange.getRequestURI().toString());
          auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
          byte[] b = body.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, b.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(b);
          }
        });
    server.start();
    return new KubernetesApiClient(
        "http://127.0.0.1:" + server.getAddress().getPort(),
        "my-ns",
        "topology.kubernetes.io/zone",
        () -> "tok-" + tokens.incrementAndGet(),
        null);
  }

  @Test
  public void listsPodsWithSelectorAndFreshToken() throws Exception {
    KubernetesApiClient client =
        serve(
            200,
            "{\"items\":["
                + "{\"metadata\":{\"name\":\"w-0\"},\"spec\":{\"nodeName\":\"n1\"},"
                + "\"status\":{\"podIP\":\"10.0.0.1\"}},"
                + "{\"metadata\":{\"name\":\"w-1\"},\"spec\":{},\"status\":{}}]}");
    List<PodInfo> pods = client.listPods("app.kubernetes.io/role=worker");
    assertEquals(
        "/api/v1/namespaces/my-ns/pods?labelSelector=app.kubernetes.io%2Frole%3Dworker", uri.get());
    assertEquals("Bearer tok-1", auth.get());
    assertEquals(2, pods.size());
    assertEquals("10.0.0.1", pods.get(0).ip);
    assertEquals("n1", pods.get(0).nodeName);
    assertEquals("", pods.get(1).ip);
    assertEquals("", pods.get(1).nodeName);
    client.listPods("a=b");
    assertEquals("Bearer tok-2", auth.get());
  }

  @Test
  public void readsNodeZone() throws Exception {
    KubernetesApiClient client =
        serve(200, "{\"metadata\":{\"labels\":{\"topology.kubernetes.io/zone\":\"us-east-1a\"}}}");
    assertEquals("us-east-1a", client.getNodeZone("n1"));
    assertEquals("/api/v1/nodes/n1", uri.get());
  }

  @Test
  public void nodeWithoutZoneLabelIsNull() throws Exception {
    assertNull(serve(200, "{\"metadata\":{\"labels\":{}}}").getNodeZone("n1"));
  }

  @Test
  public void missingNodeIsNull() throws Exception {
    assertNull(serve(404, "{}").getNodeZone("gone"));
  }

  @Test
  public void otherErrorsThrow() throws Exception {
    KubernetesApiClient client = serve(403, "{}");
    try {
      client.getNodeZone("n1");
      fail("expected IOException");
    } catch (IOException expected) {
    }
    try {
      client.listPods("a=b");
      fail("expected IOException");
    } catch (IOException expected) {
    }
  }

  @Test(expected = GeneralSecurityException.class)
  public void emptyCaFileIsRejected() throws Exception {
    Path ca = Files.createTempFile("ca", ".crt");
    try {
      KubernetesApiClient.trustOnly(ca);
    } finally {
      Files.delete(ca);
    }
  }
}
