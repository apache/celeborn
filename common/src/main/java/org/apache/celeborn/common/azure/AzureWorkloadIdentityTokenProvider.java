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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.azurebfs.extensions.CustomTokenProviderAdaptee;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gets Microsoft Entra ID access tokens for ADLS Gen2 with Azure Workload Identity, for example on
 * AKS, through the ABFS custom token provider extension.
 *
 * <p>hadoop-azure ships {@code WorkloadIdentityTokenProvider} only since Hadoop 3.4.1
 * (HADOOP-18610). This provider brings the same flow to the Hadoop 3.3.x line that Celeborn and
 * many Spark distributions use: it reads the federated service account token that the workload
 * identity webhook projects into the pod and exchanges it for an access token with the OAuth 2.0
 * client credentials grant. The token file is re-read on every refresh, because the kubelet rotates
 * it. ABFS caches the access token and refreshes it before it expires.
 *
 * <p>Enable it with:
 *
 * <pre>
 * fs.azure.account.auth.type.&lt;account&gt;.dfs.core.windows.net Custom
 * fs.azure.account.oauth.provider.type.&lt;account&gt;.dfs.core.windows.net
 *     org.apache.celeborn.common.azure.AzureWorkloadIdentityTokenProvider
 * </pre>
 *
 * <p>The client ID, tenant ID, token file and authority host come from the environment variables
 * that the workload identity webhook injects ({@code AZURE_CLIENT_ID}, {@code AZURE_TENANT_ID},
 * {@code AZURE_FEDERATED_TOKEN_FILE}, {@code AZURE_AUTHORITY_HOST}). Each can be overridden with
 * the same configuration keys as hadoop-azure 3.4.1+, optionally suffixed with the account name.
 * The authority must be an {@code https} URL, because the federated token is sent to it.
 *
 * <p>Token responses larger than {@value #MAX_RESPONSE_BYTES} bytes are rejected. When Entra
 * throttles a request (HTTP 429, or 503 with {@code Retry-After}), the next attempt waits for the
 * {@code Retry-After} interval, capped by {@value #MAX_RETRY_AFTER_KEY} (default {@value
 * #DEFAULT_MAX_RETRY_AFTER_MS} ms). The attempts themselves are made by ABFS's adapter, which
 * retries immediately up to {@code fs.azure.custom.token.fetch.retry.count} times, so this adds no
 * attempts of its own.
 */
public class AzureWorkloadIdentityTokenProvider implements CustomTokenProviderAdaptee {

  private static final Logger LOG =
      LoggerFactory.getLogger(AzureWorkloadIdentityTokenProvider.class);

  // Same keys as hadoop-azure 3.4.1+, which reads them for its WorkloadIdentityTokenProvider.
  // Switching to that provider also needs fs.azure.account.auth.type=OAuth, and it reads the
  // tenant and client IDs only from these keys, not from the environment.
  public static final String CLIENT_ID_KEY = "fs.azure.account.oauth2.client.id";
  public static final String TENANT_ID_KEY = "fs.azure.account.oauth2.msi.tenant";
  public static final String AUTHORITY_KEY = "fs.azure.account.oauth2.msi.authority";
  public static final String TOKEN_FILE_KEY = "fs.azure.account.oauth2.token.file";

  public static final String CONNECT_TIMEOUT_KEY =
      "fs.azure.account.oauth2.workload.identity.connect.timeout.ms";
  public static final String READ_TIMEOUT_KEY =
      "fs.azure.account.oauth2.workload.identity.read.timeout.ms";
  public static final String MAX_RETRY_AFTER_KEY =
      "fs.azure.account.oauth2.workload.identity.max.retry.after.ms";
  static final int DEFAULT_CONNECT_TIMEOUT_MS = 10000;
  static final int DEFAULT_READ_TIMEOUT_MS = 30000;
  static final long DEFAULT_MAX_RETRY_AFTER_MS = 10000L;
  // Used when a throttled response has no usable Retry-After header.
  static final long DEFAULT_THROTTLE_BACKOFF_MS = 1000L;
  /** Token responses are a few KB; anything larger is not a token response. */
  public static final int MAX_RESPONSE_BYTES = 64 * 1024;
  /**
   * Maximum nesting of JSON objects and arrays in a token response, which has at most two levels.
   * Checked before recursing, so a small but deeply nested body cannot exhaust the stack.
   */
  public static final int MAX_JSON_DEPTH = 16;

  static final String ENV_CLIENT_ID = "AZURE_CLIENT_ID";
  static final String ENV_TENANT_ID = "AZURE_TENANT_ID";
  static final String ENV_FEDERATED_TOKEN_FILE = "AZURE_FEDERATED_TOKEN_FILE";
  static final String ENV_AUTHORITY_HOST = "AZURE_AUTHORITY_HOST";

  static final String DEFAULT_AUTHORITY = "https://login.microsoftonline.com/";
  static final String SCOPE = "https://storage.azure.com/.default";
  static final String CLIENT_ASSERTION_TYPE =
      "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
  static final int HTTP_TOO_MANY_REQUESTS = 429;

  /** Sends the token request. Replaced in tests, so they need no network or TLS setup. */
  interface TokenTransport {
    TokenResponse post(String endpoint, String formBody, int connectTimeoutMs, int readTimeoutMs)
        throws IOException;
  }

  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  static final class TokenResponse {
    final int status;
    final String body;
    final String retryAfter;

    TokenResponse(int status, String body, String retryAfter) {
      this.status = status;
      this.body = body;
      this.retryAfter = retryAfter;
    }
  }

  static final class ResponseTooLargeException extends IOException {
    private static final long serialVersionUID = 1L;

    ResponseTooLargeException(String message) {
      super(message);
    }
  }

  private final Map<String, String> env;
  private final TokenTransport transport;
  private final LongSupplier clock;
  private final Sleeper sleeper;

  private String accountName;
  private String clientId;
  private String tokenFile;
  private String tokenEndpoint;
  private int connectTimeoutMs;
  private int readTimeoutMs;
  private long maxRetryAfterMs;
  private volatile Date expiryTime;
  // Earliest time of the next token request after a throttled response, 0 when not throttled.
  private volatile long notBeforeMillis;

  public AzureWorkloadIdentityTokenProvider() {
    this(
        System.getenv(),
        AzureWorkloadIdentityTokenProvider::httpsPost,
        System::currentTimeMillis,
        Thread::sleep);
  }

  AzureWorkloadIdentityTokenProvider(
      Map<String, String> env, TokenTransport transport, LongSupplier clock, Sleeper sleeper) {
    this.env = env == null ? Collections.<String, String>emptyMap() : env;
    this.transport = transport;
    this.clock = clock;
    this.sleeper = sleeper;
  }

  @Override
  public void initialize(Configuration conf, String accountName) throws IOException {
    this.accountName = accountName;
    clientId = resolve(conf, accountName, CLIENT_ID_KEY, ENV_CLIENT_ID);
    String tenantId = resolve(conf, accountName, TENANT_ID_KEY, ENV_TENANT_ID);
    tokenFile = resolve(conf, accountName, TOKEN_FILE_KEY, ENV_FEDERATED_TOKEN_FILE);
    String authority = resolve(conf, accountName, AUTHORITY_KEY, ENV_AUTHORITY_HOST);

    List<String> missing = new ArrayList<>();
    if (clientId == null) {
      missing.add(ENV_CLIENT_ID + " or " + CLIENT_ID_KEY);
    }
    if (tenantId == null) {
      missing.add(ENV_TENANT_ID + " or " + TENANT_ID_KEY);
    }
    if (tokenFile == null) {
      missing.add(ENV_FEDERATED_TOKEN_FILE + " or " + TOKEN_FILE_KEY);
    }
    if (!missing.isEmpty()) {
      throw new IOException(
          "Azure Workload Identity is not configured for account "
              + accountName
              + ", missing: "
              + String.join(", ", missing)
              + ". On AKS, the pod needs the label azure.workload.identity/use=true and a "
              + "service account annotated with azure.workload.identity/client-id.");
    }

    if (authority == null) {
      authority = DEFAULT_AUTHORITY;
    }
    validateAuthority(
        authority, describeSource(conf, accountName, AUTHORITY_KEY, ENV_AUTHORITY_HOST));
    if (!authority.endsWith("/")) {
      authority = authority + "/";
    }
    tokenEndpoint = authority + urlEncode(tenantId) + "/oauth2/v2.0/token";
    connectTimeoutMs = conf.getInt(CONNECT_TIMEOUT_KEY, DEFAULT_CONNECT_TIMEOUT_MS);
    readTimeoutMs = conf.getInt(READ_TIMEOUT_KEY, DEFAULT_READ_TIMEOUT_MS);
    maxRetryAfterMs = Math.max(0L, conf.getLong(MAX_RETRY_AFTER_KEY, DEFAULT_MAX_RETRY_AFTER_MS));
    LOG.info(
        "Using Azure Workload Identity for account {} with client id {}, token endpoint {}"
            + " and token file {}",
        accountName,
        clientId,
        tokenEndpoint,
        tokenFile);
  }

  @Override
  public String getAccessToken() throws IOException {
    waitIfThrottled();
    String assertion = readFederatedToken();
    String body =
        "grant_type=client_credentials"
            + "&client_id="
            + urlEncode(clientId)
            + "&scope="
            + urlEncode(SCOPE)
            + "&client_assertion_type="
            + urlEncode(CLIENT_ASSERTION_TYPE)
            + "&client_assertion="
            + urlEncode(assertion);

    TokenResponse response;
    try {
      response = transport.post(tokenEndpoint, body, connectTimeoutMs, readTimeoutMs);
    } catch (ResponseTooLargeException e) {
      throw new IOException(
          "The token response from " + tokenEndpoint + " was rejected: " + e.getMessage());
    } catch (IOException e) {
      throw new IOException(
          "Failed to request an access token from " + tokenEndpoint + ": " + e, e);
    }
    int status = response.status;

    Map<String, Object> json;
    try {
      json = parseJsonObject(response.body);
    } catch (IllegalArgumentException e) {
      json = Collections.emptyMap();
    }
    if (status != HttpURLConnection.HTTP_OK) {
      StringBuilder msg =
          new StringBuilder("Failed to get an access token with Azure Workload Identity from ")
              .append(tokenEndpoint)
              .append(" for client id ")
              .append(clientId)
              .append(": HTTP ")
              .append(status);
      Object error = json.get("error");
      if (error != null) {
        msg.append(", error ").append(error);
      }
      Object description = json.get("error_description");
      if (description != null) {
        msg.append(": ").append(description);
      }
      if (status == HTTP_TOO_MANY_REQUESTS
          || (status == HttpURLConnection.HTTP_UNAVAILABLE && response.retryAfter != null)) {
        long delay = throttleDelayMillis(response.retryAfter);
        long now = clock.getAsLong();
        notBeforeMillis = delay > Long.MAX_VALUE - now ? Long.MAX_VALUE : now + delay;
        msg.append(" (throttled, next attempt in ").append(delay).append(" ms)");
      }
      throw new IOException(msg.toString());
    }
    notBeforeMillis = 0L;

    Object accessToken = json.get("access_token");
    if (!(accessToken instanceof String) || ((String) accessToken).isEmpty()) {
      throw new IOException(
          "The token response from "
              + tokenEndpoint
              + " has no access_token (HTTP "
              + status
              + ")");
    }
    long expiresInSeconds = parseExpiresInSeconds(json.get("expires_in"));
    if (expiresInSeconds < 0) {
      throw new IOException(
          "The token response from " + tokenEndpoint + " has no valid expires_in");
    }
    expiryTime = new Date(expiryMillis(clock.getAsLong(), expiresInSeconds));
    LOG.debug("Got an access token for account {}, valid until {}", accountName, expiryTime);
    return (String) accessToken;
  }

  @Override
  public Date getExpiryTime() {
    return expiryTime;
  }

  private void waitIfThrottled() throws IOException {
    long wait = Math.min(notBeforeMillis - clock.getAsLong(), maxRetryAfterMs);
    if (wait <= 0) {
      return;
    }
    LOG.info("Token requests for account {} are throttled, waiting {} ms", accountName, wait);
    try {
      sleeper.sleep(wait);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      InterruptedIOException ioe =
          new InterruptedIOException("Interrupted while waiting for a throttled token request");
      ioe.initCause(e);
      throw ioe;
    }
  }

  /** Retry-After is either delta-seconds or an HTTP date (RFC 9110, section 10.2.3). */
  long throttleDelayMillis(String retryAfter) {
    long delay = DEFAULT_THROTTLE_BACKOFF_MS;
    String value = trimToNull(retryAfter);
    if (value != null) {
      try {
        long seconds = Long.parseLong(value);
        // Saturate before multiplying, so a huge value cannot wrap below the cap.
        delay = seconds >= Long.MAX_VALUE / 1000L ? Long.MAX_VALUE : seconds * 1000L;
      } catch (NumberFormatException e) {
        try {
          long at =
              ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
                  .toInstant()
                  .toEpochMilli();
          delay = at - clock.getAsLong();
        } catch (DateTimeParseException ignored) {
          // keep the default
        }
      }
    }
    return Math.max(0L, Math.min(delay, maxRetryAfterMs));
  }

  /**
   * Rejects an authority that is not a plain https URL. The rejected value is never included in the
   * error, because user info or a query string may hold credentials.
   */
  static void validateAuthority(String authority, String source) throws IOException {
    String problem;
    URI uri = null;
    try {
      uri = new URI(authority);
      problem = null;
    } catch (URISyntaxException e) {
      problem = "it is not a valid URI";
    }
    if (uri != null) {
      String scheme = uri.getScheme();
      if (scheme == null || !"https".equals(scheme.toLowerCase(Locale.ROOT))) {
        problem = "its scheme is not https";
      } else if (uri.getRawUserInfo() != null) {
        problem = "it has user info";
      } else if (uri.getHost() == null) {
        problem = "it has no host";
      } else if (uri.getRawQuery() != null) {
        problem = "it has a query";
      } else if (uri.getRawFragment() != null) {
        problem = "it has a fragment";
      }
    }
    if (problem != null) {
      throw new IOException(
          "The Azure authority host from "
              + source
              + " must be an https URL with a host and no user info, query or fragment, but "
              + problem);
    }
  }

  private static String describeSource(
      Configuration conf, String account, String key, String envName) {
    if (account != null
        && !account.isEmpty()
        && trimToNull(conf.get(key + "." + account)) != null) {
      return key + "." + account;
    }
    if (trimToNull(conf.get(key)) != null) {
      return key;
    }
    return envName;
  }

  private String resolve(Configuration conf, String account, String key, String envName) {
    String value = null;
    if (account != null && !account.isEmpty()) {
      value = trimToNull(conf.get(key + "." + account));
    }
    if (value == null) {
      value = trimToNull(conf.get(key));
    }
    if (value == null) {
      value = trimToNull(env.get(envName));
    }
    return value;
  }

  private String readFederatedToken() throws IOException {
    String token;
    try {
      token = new String(Files.readAllBytes(Paths.get(tokenFile)), StandardCharsets.UTF_8).trim();
    } catch (IOException e) {
      throw new IOException("Failed to read the federated token file " + tokenFile + ": " + e, e);
    }
    if (token.isEmpty()) {
      throw new IOException("The federated token file " + tokenFile + " is empty");
    }
    return token;
  }

  private static TokenResponse httpsPost(
      String endpoint, String formBody, int connectTimeoutMs, int readTimeoutMs)
      throws IOException {
    HttpURLConnection conn = (HttpURLConnection) new URL(endpoint).openConnection();
    try {
      conn.setRequestMethod("POST");
      conn.setConnectTimeout(connectTimeoutMs);
      conn.setReadTimeout(readTimeoutMs);
      conn.setUseCaches(false);
      conn.setInstanceFollowRedirects(false);
      conn.setDoOutput(true);
      conn.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      conn.setRequestProperty("Accept", "application/json");
      try (OutputStream out = conn.getOutputStream()) {
        out.write(formBody.getBytes(StandardCharsets.UTF_8));
      }
      int status = conn.getResponseCode();
      InputStream in = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String body;
      try {
        body = readBounded(in, MAX_RESPONSE_BYTES);
      } catch (ResponseTooLargeException e) {
        throw new ResponseTooLargeException("HTTP " + status + ", " + e.getMessage());
      }
      return new TokenResponse(status, body, conn.getHeaderField("Retry-After"));
    } finally {
      conn.disconnect();
    }
  }

  static String readBounded(InputStream in, int maxBytes) throws IOException {
    if (in == null) {
      return "";
    }
    try (InputStream input = in) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buffer = new byte[4096];
      int n;
      while ((n = input.read(buffer)) != -1) {
        if (out.size() + n > maxBytes) {
          throw new ResponseTooLargeException("body larger than " + maxBytes + " bytes");
        }
        out.write(buffer, 0, n);
      }
      return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
  }

  private static String trimToNull(String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  private static String urlEncode(String value) throws IOException {
    return URLEncoder.encode(value, "UTF-8");
  }

  /**
   * Returns {@code expires_in} as whole seconds, or -1 when it is missing, not a number, not finite
   * ("NaN", "Infinity") or negative. Values too large for a long saturate at Long.MAX_VALUE.
   */
  static long parseExpiresInSeconds(Object value) {
    if (value == null) {
      return -1L;
    }
    double parsed;
    try {
      parsed = Double.parseDouble(value.toString().trim());
    } catch (NumberFormatException e) {
      return -1L;
    }
    if (!Double.isFinite(parsed) || parsed < 0) {
      return -1L;
    }
    return parsed >= Long.MAX_VALUE ? Long.MAX_VALUE : (long) parsed;
  }

  /** {@code nowMillis + seconds * 1000}, saturating at Long.MAX_VALUE instead of wrapping. */
  static long expiryMillis(long nowMillis, long seconds) {
    long millis = seconds >= Long.MAX_VALUE / 1000L ? Long.MAX_VALUE : seconds * 1000L;
    return millis > Long.MAX_VALUE - nowMillis ? Long.MAX_VALUE : nowMillis + millis;
  }

  /**
   * Parses a JSON object into maps, lists, strings (also used for numbers), booleans and nulls. The
   * token response is a small flat object, so this avoids a JSON library dependency: the shaded
   * Spark and Flink client jars do not bundle Jackson. Nesting deeper than {@value #MAX_JSON_DEPTH}
   * levels is rejected with an IllegalArgumentException that does not include the input.
   */
  static Map<String, Object> parseJsonObject(String text) {
    JsonReader reader = new JsonReader(text == null ? "" : text);
    reader.skipWhitespace();
    if (reader.peek() != '{') {
      throw new IllegalArgumentException("Not a JSON object");
    }
    @SuppressWarnings("unchecked")
    Map<String, Object> result = (Map<String, Object>) reader.readValue();
    reader.skipWhitespace();
    if (reader.pos != reader.text.length()) {
      throw new IllegalArgumentException("Trailing data after JSON object");
    }
    return result;
  }

  private static final class JsonReader {
    private final String text;
    private int pos;
    private int depth;

    JsonReader(String text) {
      this.text = text;
    }

    Object readValue() {
      skipWhitespace();
      char c = peek();
      switch (c) {
        case '{':
          enter();
          try {
            return readObject();
          } finally {
            depth--;
          }
        case '[':
          enter();
          try {
            return readArray();
          } finally {
            depth--;
          }
        case '"':
          return readString();
        case 't':
          expect("true");
          return Boolean.TRUE;
        case 'f':
          expect("false");
          return Boolean.FALSE;
        case 'n':
          expect("null");
          return null;
        default:
          return readNumber();
      }
    }

    private Map<String, Object> readObject() {
      pos++;
      Map<String, Object> map = new HashMap<>();
      skipWhitespace();
      if (peek() == '}') {
        pos++;
        return map;
      }
      while (true) {
        skipWhitespace();
        if (peek() != '"') {
          throw error();
        }
        String key = readString();
        skipWhitespace();
        if (next() != ':') {
          throw error();
        }
        map.put(key, readValue());
        skipWhitespace();
        char c = next();
        if (c == '}') {
          return map;
        }
        if (c != ',') {
          throw error();
        }
      }
    }

    private List<Object> readArray() {
      pos++;
      List<Object> list = new ArrayList<>();
      skipWhitespace();
      if (peek() == ']') {
        pos++;
        return list;
      }
      while (true) {
        list.add(readValue());
        skipWhitespace();
        char c = next();
        if (c == ']') {
          return list;
        }
        if (c != ',') {
          throw error();
        }
      }
    }

    private String readString() {
      pos++;
      StringBuilder sb = new StringBuilder();
      while (true) {
        char c = next();
        if (c == '"') {
          return sb.toString();
        }
        if (c != '\\') {
          sb.append(c);
          continue;
        }
        char escaped = next();
        switch (escaped) {
          case '"':
          case '\\':
          case '/':
            sb.append(escaped);
            break;
          case 'b':
            sb.append('\b');
            break;
          case 'f':
            sb.append('\f');
            break;
          case 'n':
            sb.append('\n');
            break;
          case 'r':
            sb.append('\r');
            break;
          case 't':
            sb.append('\t');
            break;
          case 'u':
            if (pos + 4 > text.length()) {
              throw error();
            }
            sb.append((char) Integer.parseInt(text.substring(pos, pos + 4), 16));
            pos += 4;
            break;
          default:
            throw error();
        }
      }
    }

    private String readNumber() {
      int start = pos;
      while (pos < text.length() && "+-0123456789.eE".indexOf(text.charAt(pos)) >= 0) {
        pos++;
      }
      if (start == pos) {
        throw error();
      }
      return text.substring(start, pos);
    }

    private void enter() {
      if (++depth > MAX_JSON_DEPTH) {
        throw new IllegalArgumentException(
            "JSON nesting deeper than " + MAX_JSON_DEPTH + " levels at position " + pos);
      }
    }

    private void expect(String literal) {
      if (!text.startsWith(literal, pos)) {
        throw error();
      }
      pos += literal.length();
    }

    void skipWhitespace() {
      while (pos < text.length() && Character.isWhitespace(text.charAt(pos))) {
        pos++;
      }
    }

    char peek() {
      if (pos >= text.length()) {
        throw error();
      }
      return text.charAt(pos);
    }

    private char next() {
      char c = peek();
      pos++;
      return c;
    }

    private IllegalArgumentException error() {
      return new IllegalArgumentException("Malformed JSON at position " + pos);
    }
  }
}
