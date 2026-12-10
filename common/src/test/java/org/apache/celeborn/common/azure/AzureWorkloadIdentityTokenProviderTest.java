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

package org.apache.celeborn.common.azure;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.oauth2.AzureADToken;
import org.apache.hadoop.fs.azurebfs.oauth2.CustomTokenProviderAdapter;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class AzureWorkloadIdentityTokenProviderTest {

  private static final String ACCOUNT = "celebornacct.dfs.core.windows.net";
  private static final String TENANT = "00000000-0000-0000-0000-000000000001";
  private static final String CLIENT = "00000000-0000-0000-0000-000000000002";

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private HttpServer server;
  private final List<Map<String, String>> requests =
      Collections.synchronizedList(new ArrayList<>());
  private final List<String> paths = Collections.synchronizedList(new ArrayList<>());
  private volatile int responseStatus = 200;
  private volatile String responseBody =
      "{\"token_type\":\"Bearer\",\"expires_in\":3599,\"ext_expires_in\":3599,"
          + "\"access_token\":\"access-token-1\"}";
  private File tokenFile;

  @Before
  public void setUp() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          paths.add(exchange.getRequestURI().getPath());
          requests.add(parseForm(readAll(exchange.getRequestBody())));
          byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(responseStatus, body.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
          }
        });
    server.start();
    tokenFile = tmp.newFile("azure-identity-token");
    writeToken("federated-token-1\n");
  }

  @After
  public void tearDown() {
    server.stop(0);
  }

  private String authority() {
    return "http://127.0.0.1:" + server.getAddress().getPort() + "/";
  }

  private Map<String, String> webhookEnv() {
    Map<String, String> env = new HashMap<>();
    env.put("AZURE_CLIENT_ID", CLIENT);
    env.put("AZURE_TENANT_ID", TENANT);
    env.put("AZURE_FEDERATED_TOKEN_FILE", tokenFile.getAbsolutePath());
    env.put("AZURE_AUTHORITY_HOST", authority());
    return env;
  }

  private AzureWorkloadIdentityTokenProvider newProvider(
      Map<String, String> env, Configuration conf) throws IOException {
    AzureWorkloadIdentityTokenProvider provider = new AzureWorkloadIdentityTokenProvider(env);
    provider.initialize(conf, ACCOUNT);
    return provider;
  }

  @Test
  public void testExchangesFederatedTokenForAccessToken() throws IOException {
    AzureWorkloadIdentityTokenProvider provider =
        newProvider(webhookEnv(), new Configuration(false));
    long before = System.currentTimeMillis();
    assertEquals("access-token-1", provider.getAccessToken());
    long after = System.currentTimeMillis();

    assertEquals(1, requests.size());
    assertEquals("/" + TENANT + "/oauth2/v2.0/token", paths.get(0));
    Map<String, String> form = requests.get(0);
    assertEquals("client_credentials", form.get("grant_type"));
    assertEquals(CLIENT, form.get("client_id"));
    assertEquals("https://storage.azure.com/.default", form.get("scope"));
    assertEquals(
        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        form.get("client_assertion_type"));
    assertEquals("federated-token-1", form.get("client_assertion"));

    long expiry = provider.getExpiryTime().getTime();
    assertTrue(expiry >= before + 3599_000L && expiry <= after + 3599_000L);
  }

  @Test
  public void testRereadsRotatedTokenFile() throws IOException {
    AzureWorkloadIdentityTokenProvider provider =
        newProvider(webhookEnv(), new Configuration(false));
    provider.getAccessToken();
    writeToken("federated-token-2");
    provider.getAccessToken();
    assertEquals(2, requests.size());
    assertEquals("federated-token-1", requests.get(0).get("client_assertion"));
    assertEquals("federated-token-2", requests.get(1).get("client_assertion"));
  }

  @Test
  public void testConfigurationOverridesEnvironment() throws IOException {
    Map<String, String> env = webhookEnv();
    env.put("AZURE_AUTHORITY_HOST", "http://127.0.0.1:1/");
    Configuration conf = new Configuration(false);
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY, "generic-client");
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY + "." + ACCOUNT, "account-client");
    conf.set(AzureWorkloadIdentityTokenProvider.TENANT_ID_KEY, "other-tenant");
    // Without a trailing slash, as AZURE_AUTHORITY_HOST is sometimes set.
    conf.set(
        AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY,
        "http://127.0.0.1:" + server.getAddress().getPort());

    newProvider(env, conf).getAccessToken();
    assertEquals("/other-tenant/oauth2/v2.0/token", paths.get(0));
    assertEquals("account-client", requests.get(0).get("client_id"));
  }

  @Test
  public void testConfigurationWithoutEnvironment() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY, CLIENT);
    conf.set(AzureWorkloadIdentityTokenProvider.TENANT_ID_KEY, TENANT);
    conf.set(AzureWorkloadIdentityTokenProvider.TOKEN_FILE_KEY, tokenFile.getAbsolutePath());
    conf.set(AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY, authority());
    assertEquals(
        "access-token-1",
        newProvider(Collections.<String, String>emptyMap(), conf).getAccessToken());
  }

  @Test
  public void testMissingConfiguration() {
    Map<String, String> env = new HashMap<>();
    env.put("AZURE_CLIENT_ID", CLIENT);
    try {
      newProvider(env, new Configuration(false));
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("AZURE_TENANT_ID"));
      assertTrue(e.getMessage(), e.getMessage().contains("AZURE_FEDERATED_TOKEN_FILE"));
      assertFalse(e.getMessage(), e.getMessage().contains("AZURE_CLIENT_ID"));
    }
  }

  @Test
  public void testEntraErrorIsReported() throws IOException {
    responseStatus = 401;
    responseBody =
        "{\"error\":\"invalid_client\",\"error_description\":\"AADSTS700213: No matching "
            + "federated identity record found for presented assertion subject.\","
            + "\"error_codes\":[700213],\"timestamp\":\"2026-12-10 09:00:00Z\"}";
    AzureWorkloadIdentityTokenProvider provider =
        newProvider(webhookEnv(), new Configuration(false));
    try {
      provider.getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      String msg = e.getMessage();
      assertTrue(msg, msg.contains("HTTP 401"));
      assertTrue(msg, msg.contains("invalid_client"));
      assertTrue(msg, msg.contains("AADSTS700213"));
      assertTrue(msg, msg.contains(CLIENT));
      assertFalse(msg, msg.contains("federated-token-1"));
    }
  }

  @Test
  public void testNonJsonErrorIsReported() throws IOException {
    responseStatus = 503;
    responseBody = "<html>Service Unavailable</html>";
    try {
      newProvider(webhookEnv(), new Configuration(false)).getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("HTTP 503"));
    }
  }

  @Test
  public void testResponseWithoutAccessToken() throws IOException {
    responseBody = "{\"token_type\":\"Bearer\",\"expires_in\":3599}";
    try {
      newProvider(webhookEnv(), new Configuration(false)).getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("access_token"));
    }
  }

  @Test
  public void testEmptyTokenFile() throws IOException {
    writeToken("  \n");
    try {
      newProvider(webhookEnv(), new Configuration(false)).getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("is empty"));
    }
    assertTrue(requests.isEmpty());
  }

  @Test
  public void testWorksThroughAbfsCustomTokenProviderAdapter() throws IOException {
    CustomTokenProviderAdapter adapter =
        new CustomTokenProviderAdapter(newProvider(webhookEnv(), new Configuration(false)), 0);
    AzureADToken token = adapter.getToken();
    assertEquals("access-token-1", token.getAccessToken());
    assertNotNull(token.getExpiry());
    // A token that is far from expiry is cached by ABFS.
    adapter.getToken();
    assertEquals(1, requests.size());
  }

  @Test
  public void testParseJsonObject() {
    Map<String, Object> json =
        AzureWorkloadIdentityTokenProvider.parseJsonObject(
            " {\"a\":\"x\\\"y\\u0041\\n\", \"b\": 12, \"c\": [1, {\"d\": null}], \"e\": true} ");
    assertEquals("x\"yA\n", json.get("a"));
    assertEquals("12", json.get("b"));
    assertEquals(Boolean.TRUE, json.get("e"));
    for (String bad :
        new String[] {"", "[]", "{", "{\"a\":}", "{\"a\":1} x", "{\"a\":\"\\u12\"}"}) {
      try {
        AzureWorkloadIdentityTokenProvider.parseJsonObject(bad);
        fail("Expected a parse error for: " + bad);
      } catch (IllegalArgumentException e) {
        // expected
      }
    }
  }

  private void writeToken(String token) throws IOException {
    Files.write(tokenFile.toPath(), token.getBytes(StandardCharsets.UTF_8));
  }

  private static String readAll(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[4096];
    int n;
    while ((n = in.read(buffer)) != -1) {
      out.write(buffer, 0, n);
    }
    return new String(out.toByteArray(), StandardCharsets.UTF_8);
  }

  private static Map<String, String> parseForm(String body) throws IOException {
    Map<String, String> form = new HashMap<>();
    for (String pair : body.split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0) {
        form.put(
            URLDecoder.decode(pair.substring(0, eq), "UTF-8"),
            URLDecoder.decode(pair.substring(eq + 1), "UTF-8"));
      }
    }
    return form;
  }
}
