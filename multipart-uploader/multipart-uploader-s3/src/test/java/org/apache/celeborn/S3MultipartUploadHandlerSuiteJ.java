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

package org.apache.celeborn;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.s3a.AWSCredentialProviderList;
import org.apache.hadoop.fs.s3a.Constants;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.util.CelebornHadoopUtils$;

public class S3MultipartUploadHandlerSuiteJ {

  private static final int BASE_DELAY_MS = 10;
  private static final int MAX_BACKOFF_MS = 20;

  private HttpServer server;
  private final AtomicInteger slowDownsLeft = new AtomicInteger();
  private final List<Long> createUploadNanos = Collections.synchronizedList(new ArrayList<>());
  private final Map<String, String> uploadPartHeaders = new ConcurrentHashMap<>();

  /** A minimal S3 endpoint: throttles CreateMultipartUpload a set number of times. */
  @Before
  public void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/",
        exchange -> {
          drain(exchange.getRequestBody());
          String method = exchange.getRequestMethod();
          String query = exchange.getRequestURI().getRawQuery();
          if ("POST".equals(method) && query != null && query.startsWith("uploads")) {
            createUploadNanos.add(System.nanoTime());
            if (slowDownsLeft.getAndDecrement() > 0) {
              respond(
                  exchange,
                  503,
                  "<Error><Code>SlowDown</Code><Message>Please reduce your request rate."
                      + "</Message></Error>");
            } else {
              respond(
                  exchange,
                  200,
                  "<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key>"
                      + "<UploadId>upload-1</UploadId></InitiateMultipartUploadResult>");
            }
          } else if ("PUT".equals(method)) {
            exchange
                .getRequestHeaders()
                .forEach((k, v) -> uploadPartHeaders.put(k.toLowerCase(), String.join(",", v)));
            exchange.getResponseHeaders().add("ETag", "\"etag-1\"");
            respond(exchange, 200, "");
          } else {
            respond(exchange, 400, "<Error><Code>InvalidRequest</Code></Error>");
          }
        });
    server.start();
  }

  @After
  public void stopServer() {
    server.stop(0);
  }

  private static void drain(InputStream in) throws IOException {
    byte[] buf = new byte[8192];
    while (in.read(buf) != -1) {}
  }

  private static void respond(HttpExchange exchange, int status, String body) throws IOException {
    byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/xml");
    exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
    if (bytes.length > 0) {
      exchange.getResponseBody().write(bytes);
    }
    exchange.close();
  }

  private S3MultipartUploadHandler.S3MultipartUploadHandlerSharedState newSharedState()
      throws Exception {
    Configuration conf = new Configuration(false);
    conf.set(Constants.ENDPOINT, "http://127.0.0.1:" + server.getAddress().getPort());
    conf.set(Constants.AWS_REGION, "us-east-1");
    conf.setBoolean(Constants.PATH_STYLE_ACCESS, true);
    conf.set(Constants.ACCESS_KEY, "access");
    conf.set(Constants.SECRET_KEY, "secret");
    conf.set(
        Constants.AWS_CREDENTIALS_PROVIDER,
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    FileSystem fs = FileSystem.newInstanceLocal(conf);
    return new S3MultipartUploadHandler.S3MultipartUploadHandlerSharedState(
        fs, "bucket", 5, BASE_DELAY_MS, MAX_BACKOFF_MS);
  }

  @Test
  public void testThrottlingRetriesHonorTheConfiguredBackoff() throws Exception {
    slowDownsLeft.set(3);
    try (S3MultipartUploadHandler.S3MultipartUploadHandlerSharedState state = newSharedState()) {
      new S3MultipartUploadHandler(state, "key").startUpload();
    }
    Assert.assertEquals(4, createUploadNanos.size());
    for (int i = 1; i < createUploadNanos.size(); i++) {
      long gapMs = (createUploadNanos.get(i) - createUploadNanos.get(i - 1)) / 1_000_000;
      // The SDK's own throttling backoff starts at about 500 ms; the configured one caps at 20 ms.
      Assert.assertTrue("retry " + i + " waited " + gapMs + " ms", gapMs < 400);
    }
  }

  @Test
  public void testUploadPartSendsNoChecksumTrailer() throws Exception {
    try (S3MultipartUploadHandler.S3MultipartUploadHandlerSharedState state = newSharedState()) {
      S3MultipartUploadHandler handler = new S3MultipartUploadHandler(state, "key");
      handler.startUpload();
      handler.putPart(new ByteArrayInputStream("data".getBytes(StandardCharsets.UTF_8)), 1, false);
    }
    Assert.assertFalse(uploadPartHeaders.isEmpty());
    Assert.assertFalse(
        uploadPartHeaders.toString(), uploadPartHeaders.containsKey("x-amz-trailer"));
    Assert.assertFalse(
        uploadPartHeaders.toString(), uploadPartHeaders.containsKey("x-amz-checksum-crc32"));
    Assert.assertFalse(
        uploadPartHeaders.toString(),
        uploadPartHeaders.containsKey("x-amz-sdk-checksum-algorithm"));
  }

  /**
   * The shaded client reads this list with the application's Hadoop, which on 3.3 only knows SDK v1
   * class names. Hadoop 3.4 maps those names to their v2 equivalents.
   */
  @Test
  public void testDefaultCredentialsProvidersLoadOnHadoop33And34() throws Exception {
    CelebornConf celebornConf = new CelebornConf();
    celebornConf.set("celeborn.storage.availableTypes", "S3");
    celebornConf.set("celeborn.storage.s3.dir", "s3a://bucket/dir");
    celebornConf.set("celeborn.storage.s3.endpoint.region", "us-east-1");
    Configuration conf = CelebornHadoopUtils$.MODULE$.newConfiguration(celebornConf);
    String providers = conf.get(Constants.AWS_CREDENTIALS_PROVIDER);
    Assert.assertFalse(providers, providers.contains("software.amazon.awssdk"));
    AWSCredentialProviderList list =
        S3MultipartUploadHandler.getCredentialsProvider(new URI("s3a://bucket"), conf);
    Assert.assertEquals(4, list.size());
  }

  @Test
  public void testGetCredentialsProviderShouldGiveDefaultProvidersOnEmptyConfig() throws Exception {
    Configuration conf = new Configuration();
    AWSCredentialProviderList providers =
        S3MultipartUploadHandler.getCredentialsProvider(null, conf);
    Assert.assertTrue(providers.size() != 0);
  }

  @Test
  public void testGetCredentialsProviderShouldReturnWebIdentityTokenFileCredentialsProvider()
      throws Exception {
    Configuration conf = new Configuration();
    conf.set(
        Constants.AWS_CREDENTIALS_PROVIDER,
        "software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider");
    AWSCredentialProviderList providers =
        S3MultipartUploadHandler.getCredentialsProvider(null, conf);
    Assert.assertEquals("WebIdentityTokenFileCredentialsProvider ", providers.listProviderNames());
  }

  @Test
  public void testIsRetryable() {
    Assert.assertTrue(
        S3MultipartUploadHandler.isRetryable(SdkClientException.create("connection reset")));
    Assert.assertTrue(
        S3MultipartUploadHandler.isRetryable(S3Exception.builder().statusCode(503).build()));
    Assert.assertFalse(
        S3MultipartUploadHandler.isRetryable(S3Exception.builder().statusCode(403).build()));
  }
}
