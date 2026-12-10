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
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
 * the hadoop-azure 3.4 configuration keys, optionally suffixed with the account name.
 */
public class AzureWorkloadIdentityTokenProvider implements CustomTokenProviderAdaptee {

  private static final Logger LOG =
      LoggerFactory.getLogger(AzureWorkloadIdentityTokenProvider.class);

  // Same keys as hadoop-azure 3.4's WorkloadIdentityTokenProvider, so a configuration can be
  // moved to it by changing only the provider class.
  public static final String CLIENT_ID_KEY = "fs.azure.account.oauth2.client.id";
  public static final String TENANT_ID_KEY = "fs.azure.account.oauth2.msi.tenant";
  public static final String AUTHORITY_KEY = "fs.azure.account.oauth2.msi.authority";
  public static final String TOKEN_FILE_KEY = "fs.azure.account.oauth2.token.file";

  public static final String CONNECT_TIMEOUT_KEY =
      "fs.azure.account.oauth2.workload.identity.connect.timeout.ms";
  public static final String READ_TIMEOUT_KEY =
      "fs.azure.account.oauth2.workload.identity.read.timeout.ms";
  static final int DEFAULT_CONNECT_TIMEOUT_MS = 10000;
  static final int DEFAULT_READ_TIMEOUT_MS = 30000;

  static final String ENV_CLIENT_ID = "AZURE_CLIENT_ID";
  static final String ENV_TENANT_ID = "AZURE_TENANT_ID";
  static final String ENV_FEDERATED_TOKEN_FILE = "AZURE_FEDERATED_TOKEN_FILE";
  static final String ENV_AUTHORITY_HOST = "AZURE_AUTHORITY_HOST";

  static final String DEFAULT_AUTHORITY = "https://login.microsoftonline.com/";
  static final String SCOPE = "https://storage.azure.com/.default";
  static final String CLIENT_ASSERTION_TYPE =
      "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";

  private final Map<String, String> env;

  private String accountName;
  private String clientId;
  private String tokenFile;
  private String tokenEndpoint;
  private int connectTimeoutMs;
  private int readTimeoutMs;
  private volatile Date expiryTime;

  public AzureWorkloadIdentityTokenProvider() {
    this(System.getenv());
  }

  AzureWorkloadIdentityTokenProvider(Map<String, String> env) {
    this.env = env == null ? Collections.<String, String>emptyMap() : env;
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
    if (!authority.endsWith("/")) {
      authority = authority + "/";
    }
    tokenEndpoint = authority + urlEncode(tenantId) + "/oauth2/v2.0/token";
    connectTimeoutMs = conf.getInt(CONNECT_TIMEOUT_KEY, DEFAULT_CONNECT_TIMEOUT_MS);
    readTimeoutMs = conf.getInt(READ_TIMEOUT_KEY, DEFAULT_READ_TIMEOUT_MS);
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

    int status;
    String response;
    HttpURLConnection conn = null;
    try {
      conn = (HttpURLConnection) new URL(tokenEndpoint).openConnection();
      conn.setRequestMethod("POST");
      conn.setConnectTimeout(connectTimeoutMs);
      conn.setReadTimeout(readTimeoutMs);
      conn.setUseCaches(false);
      conn.setDoOutput(true);
      conn.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      conn.setRequestProperty("Accept", "application/json");
      try (OutputStream out = conn.getOutputStream()) {
        out.write(body.getBytes(StandardCharsets.UTF_8));
      }
      status = conn.getResponseCode();
      InputStream in = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
      response = readFully(in);
    } catch (IOException e) {
      throw new IOException(
          "Failed to request an access token from " + tokenEndpoint + ": " + e, e);
    } finally {
      if (conn != null) {
        conn.disconnect();
      }
    }

    Map<String, Object> json;
    try {
      json = parseJsonObject(response);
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
      throw new IOException(msg.toString());
    }

    Object accessToken = json.get("access_token");
    if (!(accessToken instanceof String) || ((String) accessToken).isEmpty()) {
      throw new IOException(
          "The token response from "
              + tokenEndpoint
              + " has no access_token (HTTP "
              + status
              + ")");
    }
    long expiresInSeconds = parseLong(json.get("expires_in"), -1);
    if (expiresInSeconds < 0) {
      throw new IOException(
          "The token response from " + tokenEndpoint + " has no valid expires_in");
    }
    expiryTime = new Date(System.currentTimeMillis() + expiresInSeconds * 1000L);
    LOG.debug("Got an access token for account {}, valid until {}", accountName, expiryTime);
    return (String) accessToken;
  }

  @Override
  public Date getExpiryTime() {
    return expiryTime;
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

  private static String readFully(InputStream in) throws IOException {
    if (in == null) {
      return "";
    }
    try (InputStream input = in) {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buffer = new byte[4096];
      int n;
      while ((n = input.read(buffer)) != -1) {
        out.write(buffer, 0, n);
      }
      return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }
  }

  private static long parseLong(Object value, long defaultValue) {
    if (value == null) {
      return defaultValue;
    }
    try {
      return (long) Double.parseDouble(value.toString().trim());
    } catch (NumberFormatException e) {
      return defaultValue;
    }
  }

  /**
   * Parses a JSON object into maps, lists, strings (also used for numbers), booleans and nulls. The
   * token response is a small flat object, so this avoids a JSON library dependency: the shaded
   * Spark and Flink client jars do not bundle Jackson.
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

    JsonReader(String text) {
      this.text = text;
    }

    Object readValue() {
      skipWhitespace();
      char c = peek();
      switch (c) {
        case '{':
          return readObject();
        case '[':
          return readArray();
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
