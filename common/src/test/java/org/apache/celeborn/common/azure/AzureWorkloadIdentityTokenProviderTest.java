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

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.oauth2.AzureADToken;
import org.apache.hadoop.fs.azurebfs.oauth2.CustomTokenProviderAdapter;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.celeborn.common.azure.AzureWorkloadIdentityTokenProvider.ResponseTooLargeException;
import org.apache.celeborn.common.azure.AzureWorkloadIdentityTokenProvider.TokenResponse;

/** Uses an in-memory token transport and clock: no network, TLS or real sleeps. */
public class AzureWorkloadIdentityTokenProviderTest {

  private static final String ACCOUNT = "celebornacct.dfs.core.windows.net";
  private static final String TENANT = "00000000-0000-0000-0000-000000000001";
  private static final String CLIENT = "00000000-0000-0000-0000-000000000002";
  private static final String AUTHORITY = "https://login.example.test/";
  private static final String OK_BODY =
      "{\"token_type\":\"Bearer\",\"expires_in\":3599,\"access_token\":\"access-token-1\"}";

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private final List<String> endpoints = new ArrayList<>();
  private final List<Map<String, String>> requests = new ArrayList<>();
  private final Deque<Object> responses = new ArrayDeque<>();
  private final AtomicLong now = new AtomicLong(System.currentTimeMillis() / 1000L * 1000L);
  private final List<Long> sleeps = new ArrayList<>();
  private File tokenFile;

  @Before
  public void setUp() throws IOException {
    tokenFile = tmp.newFile("azure-identity-token");
    writeToken("federated-token-1\n");
  }

  private AzureWorkloadIdentityTokenProvider.TokenTransport transport() {
    return (endpoint, body, connectTimeoutMs, readTimeoutMs) -> {
      endpoints.add(endpoint);
      requests.add(parseForm(body));
      Object next = responses.isEmpty() ? new TokenResponse(200, OK_BODY, null) : responses.poll();
      if (next instanceof IOException) {
        throw (IOException) next;
      }
      return (TokenResponse) next;
    };
  }

  private Map<String, String> webhookEnv() {
    Map<String, String> env = new HashMap<>();
    env.put("AZURE_CLIENT_ID", CLIENT);
    env.put("AZURE_TENANT_ID", TENANT);
    env.put("AZURE_FEDERATED_TOKEN_FILE", tokenFile.getAbsolutePath());
    env.put("AZURE_AUTHORITY_HOST", AUTHORITY);
    return env;
  }

  private AzureWorkloadIdentityTokenProvider newProvider(
      Map<String, String> env, Configuration conf) throws IOException {
    AzureWorkloadIdentityTokenProvider provider =
        new AzureWorkloadIdentityTokenProvider(
            env,
            transport(),
            now::get,
            millis -> {
              sleeps.add(millis);
              now.addAndGet(millis);
            });
    provider.initialize(conf, ACCOUNT);
    return provider;
  }

  private AzureWorkloadIdentityTokenProvider newProvider() throws IOException {
    return newProvider(webhookEnv(), new Configuration(false));
  }

  @Test
  public void testExchangesFederatedTokenForAccessToken() throws IOException {
    AzureWorkloadIdentityTokenProvider provider = newProvider();
    assertEquals("access-token-1", provider.getAccessToken());

    assertEquals(Collections.singletonList(AUTHORITY + TENANT + "/oauth2/v2.0/token"), endpoints);
    Map<String, String> form = requests.get(0);
    assertEquals("client_credentials", form.get("grant_type"));
    assertEquals(CLIENT, form.get("client_id"));
    assertEquals("https://storage.azure.com/.default", form.get("scope"));
    assertEquals(
        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        form.get("client_assertion_type"));
    assertEquals("federated-token-1", form.get("client_assertion"));
    assertEquals(now.get() + 3599_000L, provider.getExpiryTime().getTime());
    assertTrue(sleeps.isEmpty());
  }

  @Test
  public void testDefaultAuthority() throws IOException {
    Map<String, String> env = webhookEnv();
    env.remove("AZURE_AUTHORITY_HOST");
    newProvider(env, new Configuration(false)).getAccessToken();
    assertEquals(
        "https://login.microsoftonline.com/" + TENANT + "/oauth2/v2.0/token", endpoints.get(0));
  }

  @Test
  public void testRereadsRotatedTokenFile() throws IOException {
    AzureWorkloadIdentityTokenProvider provider = newProvider();
    provider.getAccessToken();
    writeToken("federated-token-2");
    provider.getAccessToken();
    assertEquals("federated-token-1", requests.get(0).get("client_assertion"));
    assertEquals("federated-token-2", requests.get(1).get("client_assertion"));
  }

  @Test
  public void testConfigurationOverridesEnvironment() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY, "generic-client");
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY + "." + ACCOUNT, "account-client");
    conf.set(AzureWorkloadIdentityTokenProvider.TENANT_ID_KEY, "other-tenant");
    // Without a trailing slash, as AZURE_AUTHORITY_HOST is sometimes set.
    conf.set(AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY, "https://login.other.test");

    newProvider(webhookEnv(), conf).getAccessToken();
    assertEquals("https://login.other.test/other-tenant/oauth2/v2.0/token", endpoints.get(0));
    assertEquals("account-client", requests.get(0).get("client_id"));
  }

  @Test
  public void testConfigurationWithoutEnvironment() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set(AzureWorkloadIdentityTokenProvider.CLIENT_ID_KEY, CLIENT);
    conf.set(AzureWorkloadIdentityTokenProvider.TENANT_ID_KEY, TENANT);
    conf.set(AzureWorkloadIdentityTokenProvider.TOKEN_FILE_KEY, tokenFile.getAbsolutePath());
    conf.set(AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY, AUTHORITY);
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
  public void testRequiresHttpsAuthorityFromEnvironmentAndConfiguration() {
    for (String bad :
        Arrays.asList(
            "http://login.example.test/",
            "login.example.test",
            "https://user@login.example.test/",
            "https://login.example.test/?x=1",
            "https:///",
            "ftp://login.example.test/")) {
      Map<String, String> env = webhookEnv();
      env.put("AZURE_AUTHORITY_HOST", bad);
      assertRejected(env, new Configuration(false));

      Configuration conf = new Configuration(false);
      conf.set(AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY + "." + ACCOUNT, bad);
      assertRejected(webhookEnv(), conf);
    }
    assertTrue("no request may be sent to a rejected authority", requests.isEmpty());
  }

  @Test
  public void testRejectedAuthorityIsNotEchoed() {
    String marker = "SYNTHETIC-MARKER";
    List<String> bad =
        Arrays.asList(
            "https://login.example.test/ bad path?key=" + marker,
            "https://" + marker + ":pw@login.example.test/",
            "https://login.example.test/?code=" + marker,
            "https://login.example.test/#" + marker,
            "http://" + marker + ".example.test/");
    for (String authority : bad) {
      Configuration conf = new Configuration(false);
      conf.set(AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY, authority);
      Map<String, String> env = webhookEnv();
      env.put("AZURE_AUTHORITY_HOST", authority);
      for (Configuration c : Arrays.asList(conf, new Configuration(false))) {
        try {
          newProvider(env, c);
          fail("Expected an IOException for " + authority);
        } catch (IOException e) {
          String source =
              c == conf ? AzureWorkloadIdentityTokenProvider.AUTHORITY_KEY : "AZURE_AUTHORITY_HOST";
          assertTrue(e.getMessage(), e.getMessage().contains("from " + source + " "));
          for (Throwable t = e; t != null; t = t.getCause()) {
            assertFalse(String.valueOf(t), String.valueOf(t).contains(marker));
          }
        }
      }
    }
    assertTrue(requests.isEmpty());
  }

  private void assertRejected(Map<String, String> env, Configuration conf) {
    try {
      newProvider(env, conf);
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("must be an https URL"));
    }
  }

  @Test
  public void testEntraErrorIsReported() throws IOException {
    responses.add(
        new TokenResponse(
            401,
            "{\"error\":\"invalid_client\",\"error_description\":\"AADSTS700213: No matching "
                + "federated identity record found for presented assertion subject.\","
                + "\"error_codes\":[700213]}",
            null));
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      String msg = e.getMessage();
      assertTrue(msg, msg.contains("HTTP 401"));
      assertTrue(msg, msg.contains("invalid_client"));
      assertTrue(msg, msg.contains("AADSTS700213"));
      assertTrue(msg, msg.contains(CLIENT));
      assertFalse(msg, msg.contains("federated-token-1"));
      assertFalse(msg, msg.contains("throttled"));
    }
  }

  @Test
  public void testNonJsonErrorIsReported() throws IOException {
    responses.add(new TokenResponse(502, "<html>Bad Gateway</html>", null));
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("HTTP 502"));
      assertFalse(e.getMessage(), e.getMessage().contains("Bad Gateway"));
    }
  }

  @Test
  public void testOversizedResponseIsRejectedWithStatus() throws IOException {
    responses.add(new ResponseTooLargeException("HTTP 502, body larger than 65536 bytes"));
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      String msg = e.getMessage();
      assertTrue(msg, msg.contains("HTTP 502"));
      assertTrue(msg, msg.contains("65536"));
      assertFalse(msg, msg.contains("federated-token-1"));
    }
  }

  @Test
  public void testReadBounded() throws IOException {
    int max = AzureWorkloadIdentityTokenProvider.MAX_RESPONSE_BYTES;
    assertEquals("", AzureWorkloadIdentityTokenProvider.readBounded(null, max));
    assertEquals(max, AzureWorkloadIdentityTokenProvider.readBounded(stream(max), max).length());
    try {
      AzureWorkloadIdentityTokenProvider.readBounded(stream(max + 1), max);
      fail("Expected a ResponseTooLargeException");
    } catch (ResponseTooLargeException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(String.valueOf(max)));
    }
  }

  @Test
  public void testNonFiniteExpiresInIsRejected() throws IOException {
    for (String expiresIn :
        new String[] {"\"NaN\"", "\"Infinity\"", "\"-Infinity\"", "-1", "\"soon\""}) {
      responses.add(
          new TokenResponse(
              200, "{\"access_token\":\"access-token-1\",\"expires_in\":" + expiresIn + "}", null));
      try {
        newProvider().getAccessToken();
        fail("Expected an IOException for expires_in " + expiresIn);
      } catch (IOException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("no valid expires_in"));
        assertFalse(e.getMessage(), e.getMessage().contains("access-token-1"));
      }
    }
  }

  @Test
  public void testOverflowingExpiresInSaturates() throws IOException {
    for (String expiresIn : new String[] {"9223372036854776", "\"9223372036854775807\"", "1e300"}) {
      responses.add(
          new TokenResponse(
              200, "{\"access_token\":\"access-token-1\",\"expires_in\":" + expiresIn + "}", null));
      AzureWorkloadIdentityTokenProvider provider = newProvider();
      assertEquals("access-token-1", provider.getAccessToken());
      assertEquals(expiresIn, Long.MAX_VALUE, provider.getExpiryTime().getTime());
    }
    assertEquals(
        Long.MAX_VALUE, AzureWorkloadIdentityTokenProvider.expiryMillis(Long.MAX_VALUE - 1L, 1L));
    assertEquals(
        now.get() + 3599_000L, AzureWorkloadIdentityTokenProvider.expiryMillis(now.get(), 3599L));
  }

  @Test
  public void testParseExpiresInSeconds() {
    assertEquals(3599L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("3599"));
    assertEquals(3599L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds(" 3599.9 "));
    assertEquals(0L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("0"));
    assertEquals(-1L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds(null));
    assertEquals(-1L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("NaN"));
    assertEquals(-1L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("Infinity"));
    assertEquals(-1L, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("-5"));
    assertEquals(Long.MAX_VALUE, AzureWorkloadIdentityTokenProvider.parseExpiresInSeconds("1e300"));
  }

  @Test
  public void testResponseWithoutAccessToken() throws IOException {
    responses.add(new TokenResponse(200, "{\"token_type\":\"Bearer\",\"expires_in\":3599}", null));
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("access_token"));
    }
  }

  @Test
  public void testEmptyTokenFile() throws IOException {
    writeToken("  \n");
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("is empty"));
    }
    assertTrue(requests.isEmpty());
  }

  @Test
  public void testWorksThroughAbfsCustomTokenProviderAdapter() throws IOException {
    CustomTokenProviderAdapter adapter = new CustomTokenProviderAdapter(newProvider(), 3);
    AzureADToken token = adapter.getToken();
    assertEquals("access-token-1", token.getAccessToken());
    assertNotNull(token.getExpiry());
    adapter.getToken();
    assertEquals("a token far from expiry is cached by ABFS", 1, requests.size());
  }

  @Test
  public void testThrottledThenSucceedsThroughAdapter() throws IOException {
    responses.add(new TokenResponse(429, "{\"error\":\"temporarily_unavailable\"}", "2"));
    // Hadoop 3.3.6 default fs.azure.custom.token.fetch.retry.count is 3.
    CustomTokenProviderAdapter adapter = new CustomTokenProviderAdapter(newProvider(), 3);
    assertEquals("access-token-1", adapter.getToken().getAccessToken());
    assertEquals(2, requests.size());
    assertEquals(Collections.singletonList(2000L), sleeps);
  }

  @Test
  public void testThrottlingAddsNoAttemptsAndCapsTheWait() throws IOException {
    for (int i = 0; i < 4; i++) {
      responses.add(new TokenResponse(429, "", "3600"));
    }
    CustomTokenProviderAdapter adapter = new CustomTokenProviderAdapter(newProvider(), 3);
    try {
      adapter.getToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("HTTP 429"));
    }
    assertEquals("1 attempt + 3 adapter retries", 4, requests.size());
    long cap = AzureWorkloadIdentityTokenProvider.DEFAULT_MAX_RETRY_AFTER_MS;
    assertEquals(Arrays.asList(cap, cap, cap), sleeps);
  }

  @Test
  public void testHugeRetryAfterIsCapped() throws IOException {
    long cap = AzureWorkloadIdentityTokenProvider.DEFAULT_MAX_RETRY_AFTER_MS;
    AzureWorkloadIdentityTokenProvider provider = newProvider();
    // 9223372036854776 * 1000 wraps a long; Long.MAX_VALUE is the largest valid value.
    assertEquals(cap, provider.throttleDelayMillis("9223372036854776"));
    assertEquals(cap, provider.throttleDelayMillis(String.valueOf(Long.MAX_VALUE)));

    responses.add(new TokenResponse(429, "", "9223372036854776"));
    CustomTokenProviderAdapter adapter = new CustomTokenProviderAdapter(provider, 3);
    assertEquals("access-token-1", adapter.getToken().getAccessToken());
    assertEquals(2, requests.size());
    assertEquals(Collections.singletonList(cap), sleeps);
  }

  @Test
  public void testRetryAfterDeadlineSaturates() throws IOException {
    Configuration conf = new Configuration(false);
    conf.setLong(AzureWorkloadIdentityTokenProvider.MAX_RETRY_AFTER_KEY, Long.MAX_VALUE);
    AzureWorkloadIdentityTokenProvider provider = newProvider(webhookEnv(), conf);
    responses.add(new TokenResponse(429, "", String.valueOf(Long.MAX_VALUE)));
    try {
      provider.getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("HTTP 429"));
    }
    provider.getAccessToken();
    assertEquals(1, sleeps.size());
    assertTrue(String.valueOf(sleeps), sleeps.get(0) > 0L);
  }

  @Test
  public void testRetryAfterFormats() throws IOException {
    Configuration conf = new Configuration(false);
    conf.setLong(AzureWorkloadIdentityTokenProvider.MAX_RETRY_AFTER_KEY, 5000L);
    AzureWorkloadIdentityTokenProvider provider = newProvider(webhookEnv(), conf);
    String inThreeSeconds =
        DateTimeFormatter.RFC_1123_DATE_TIME.format(
            Instant.ofEpochMilli(now.get() + 3000L).atZone(ZoneOffset.UTC));
    assertEquals(3000L, provider.throttleDelayMillis(inThreeSeconds));
    assertEquals(4000L, provider.throttleDelayMillis(" 4 "));
    assertEquals(5000L, provider.throttleDelayMillis("120"));
    assertEquals(0L, provider.throttleDelayMillis("-1"));
    long fallback = AzureWorkloadIdentityTokenProvider.DEFAULT_THROTTLE_BACKOFF_MS;
    assertEquals(fallback, provider.throttleDelayMillis(null));
    assertEquals(fallback, provider.throttleDelayMillis("soon"));
  }

  @Test
  public void testUnavailableWithoutRetryAfterIsNotThrottled() throws IOException {
    responses.add(new TokenResponse(503, "", null));
    CustomTokenProviderAdapter adapter = new CustomTokenProviderAdapter(newProvider(), 3);
    adapter.getToken();
    assertEquals(2, requests.size());
    assertTrue(sleeps.isEmpty());
  }

  @Test
  public void testJsonNestingLimit() {
    int max = AzureWorkloadIdentityTokenProvider.MAX_JSON_DEPTH;
    Map<String, Object> json = AzureWorkloadIdentityTokenProvider.parseJsonObject(nested(max));
    assertTrue(json.containsKey("a"));
    try {
      AzureWorkloadIdentityTokenProvider.parseJsonObject(nested(max + 1));
      fail("Expected a parse error for nesting deeper than " + max);
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("nesting deeper than " + max));
      assertFalse(e.getMessage(), e.getMessage().contains("SYNTHETIC-MARKER"));
    }
  }

  @Test
  public void testTooDeeplyNestedResponseIsRejected() throws IOException {
    int max = AzureWorkloadIdentityTokenProvider.MAX_JSON_DEPTH;
    responses.add(new TokenResponse(200, nested(max + 1), null));
    try {
      newProvider().getAccessToken();
      fail("Expected an IOException");
    } catch (IOException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("access_token"));
      assertFalse(e.getMessage(), e.getMessage().contains("SYNTHETIC-MARKER"));
    }
  }

  /** An object with {@code depth} levels of objects and arrays, ending in a marker string. */
  private static String nested(int depth) {
    StringBuilder sb = new StringBuilder("{\"a\":");
    for (int i = 1; i < depth; i++) {
      sb.append('[');
    }
    sb.append("\"SYNTHETIC-MARKER\"");
    for (int i = 1; i < depth; i++) {
      sb.append(']');
    }
    return sb.append('}').toString();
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

  private static ByteArrayInputStream stream(int size) {
    byte[] bytes = new byte[size];
    Arrays.fill(bytes, (byte) 'a');
    return new ByteArrayInputStream(bytes);
  }

  private void writeToken(String token) throws IOException {
    Files.write(tokenFile.toPath(), token.getBytes(StandardCharsets.UTF_8));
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
