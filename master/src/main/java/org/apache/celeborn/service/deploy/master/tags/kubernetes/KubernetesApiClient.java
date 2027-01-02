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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A minimal in-cluster Kubernetes API client: lists pods by label selector and reads one node's
 * zone label. It authenticates with the pod's service account and trusts only its CA.
 */
final class KubernetesApiClient implements KubernetesApi {
  static final String SERVICE_ACCOUNT_DIR = "/var/run/secrets/kubernetes.io/serviceaccount/";

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int CONNECT_TIMEOUT_MS = 5000;
  private static final int READ_TIMEOUT_MS = 10000;

  private final String baseUrl;
  private final String namespace;
  private final String zoneLabel;
  private final Supplier<String> token;
  private final SSLSocketFactory sslFactory;

  KubernetesApiClient(
      String baseUrl,
      String namespace,
      String zoneLabel,
      Supplier<String> token,
      SSLSocketFactory sslFactory) {
    this.baseUrl = baseUrl;
    this.namespace = namespace;
    this.zoneLabel = zoneLabel;
    this.token = token;
    this.sslFactory = sslFactory;
  }

  /** Re-reads the service account token on every request, since the kubelet rotates it. */
  static KubernetesApiClient inCluster(String namespace, String zoneLabel)
      throws IOException, GeneralSecurityException {
    String host = System.getenv("KUBERNETES_SERVICE_HOST");
    String port = System.getenv("KUBERNETES_SERVICE_PORT");
    if (host == null || host.isEmpty() || port == null || port.isEmpty()) {
      throw new IOException(
          "KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are not set: not running in a pod");
    }
    if (host.indexOf(':') >= 0) {
      host = "[" + host + "]";
    }
    Path tokenFile = Paths.get(SERVICE_ACCOUNT_DIR + "token");
    Supplier<String> token =
        () -> {
          try {
            return new String(Files.readAllBytes(tokenFile), StandardCharsets.UTF_8).trim();
          } catch (IOException e) {
            throw new IllegalStateException("Cannot read the service account token", e);
          }
        };
    return new KubernetesApiClient(
        "https://" + host + ":" + port,
        namespace,
        zoneLabel,
        token,
        trustOnly(Paths.get(SERVICE_ACCOUNT_DIR + "ca.crt")));
  }

  /** The namespace of the pod's service account, or null when it cannot be read. */
  static String podNamespace() {
    try {
      String ns =
          new String(
                  Files.readAllBytes(Paths.get(SERVICE_ACCOUNT_DIR + "namespace")),
                  StandardCharsets.UTF_8)
              .trim();
      return ns.isEmpty() ? null : ns;
    } catch (IOException e) {
      return null;
    }
  }

  static SSLSocketFactory trustOnly(Path caFile) throws IOException, GeneralSecurityException {
    byte[] pem = Files.readAllBytes(caFile);
    KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
    keyStore.load(null, null);
    int i = 0;
    for (Certificate c :
        CertificateFactory.getInstance("X.509")
            .generateCertificates(new ByteArrayInputStream(pem))) {
      keyStore.setCertificateEntry("ca-" + i++, c);
    }
    if (i == 0) {
      throw new GeneralSecurityException("No certificate found in " + caFile);
    }
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(keyStore);
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(null, tmf.getTrustManagers(), null);
    return context.getSocketFactory();
  }

  @Override
  public List<PodInfo> listPods(String labelSelector) throws IOException {
    return parsePods(
        get(
            "/api/v1/namespaces/"
                + encode(namespace)
                + "/pods?labelSelector="
                + encode(labelSelector)));
  }

  @Override
  public String getNodeZone(String nodeName) throws IOException {
    try {
      return parseNodeZone(get("/api/v1/nodes/" + encode(nodeName)), zoneLabel);
    } catch (HttpStatusException e) {
      if (e.status == HttpURLConnection.HTTP_NOT_FOUND) {
        return null;
      }
      throw e;
    }
  }

  static List<PodInfo> parsePods(JsonNode root) {
    List<PodInfo> pods = new ArrayList<>();
    for (JsonNode item : root.path("items")) {
      pods.add(
          new PodInfo(
              item.path("metadata").path("name").asText(""),
              item.path("status").path("podIP").asText(""),
              item.path("spec").path("nodeName").asText("")));
    }
    return pods;
  }

  static String parseNodeZone(JsonNode node, String zoneLabel) {
    String zone = node.path("metadata").path("labels").path(zoneLabel).asText("");
    return zone.isEmpty() ? null : zone;
  }

  static final class HttpStatusException extends IOException {
    private static final long serialVersionUID = 1L;
    final int status;

    HttpStatusException(String message, int status) {
      super(message);
      this.status = status;
    }
  }

  private JsonNode get(String path) throws IOException {
    HttpURLConnection conn = (HttpURLConnection) new URL(baseUrl + path).openConnection();
    try {
      if (conn instanceof HttpsURLConnection && sslFactory != null) {
        ((HttpsURLConnection) conn).setSSLSocketFactory(sslFactory);
      }
      conn.setConnectTimeout(CONNECT_TIMEOUT_MS);
      conn.setReadTimeout(READ_TIMEOUT_MS);
      conn.setRequestProperty("Accept", "application/json");
      conn.setRequestProperty("Authorization", "Bearer " + token.get());
      int status = conn.getResponseCode();
      if (status != HttpURLConnection.HTTP_OK) {
        throw new HttpStatusException(
            "Kubernetes API " + path + " returned HTTP status " + status, status);
      }
      try (InputStream in = conn.getInputStream()) {
        return MAPPER.readTree(in);
      }
    } finally {
      conn.disconnect();
    }
  }

  private static String encode(String s) {
    try {
      return URLEncoder.encode(s, "UTF-8");
    } catch (UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }
}
