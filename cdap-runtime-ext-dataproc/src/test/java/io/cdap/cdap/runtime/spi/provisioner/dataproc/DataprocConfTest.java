/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.cdap.runtime.spi.provisioner.dataproc;

import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Unit tests for {@link DataprocConf} credential loading and validation.
 */
public class DataprocConfTest {

  private static final URI CANONICAL_TOKEN_URI = URI.create("https://oauth2.googleapis.com/token");
  private static final String LEGACY_TOKEN_URI = "https://accounts.google.com/o/oauth2/token";
  private static final String CLIENT_EMAIL = "test-sa@test-project.iam.gserviceaccount.com";
  private static final String PRIVATE_KEY_PEM = generatePrivateKeyPem();
  private static final InetAddress IPV4_LOOPBACK = createIpv4LoopbackAddress();

  @Rule
  public final TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void testValidServiceAccountWithCanonicalTokenUri() throws Exception {
    DataprocConf conf = createConf(createValidServiceAccountJson());
    assertValidNormalizedCredentials(conf.getComputeCredential());
  }

  @Test
  public void testValidServiceAccountWithLegacyTokenUriNormalizesToCanonical() throws Exception {
    String json = buildServiceAccountJson(
        jsonString(LEGACY_TOKEN_URI), jsonString(Credentials.GOOGLE_DEFAULT_UNIVERSE));
    DataprocConf conf = createConf(json);
    assertValidNormalizedCredentials(conf.getComputeCredential());
  }

  @Test
  public void testValidServiceAccountWithOmittedTokenUriAndUniverseDomain() throws Exception {
    String json = buildServiceAccountJson(null, null);
    DataprocConf conf = createConf(json);
    assertValidNormalizedCredentials(conf.getComputeCredential());
  }

  @Test
  public void testRejectsNullTokenUriAndUniverseDomain() {
    // google-auth-library's JsonObjectParser decodes explicit JSON null as Data.NULL_OBJECT,
    // which triggers ClassCastException in ServiceAccountCredentials.fromJson and fails closed.
    String nullTokenUriJson = buildServiceAccountJson(
        "null", jsonString(Credentials.GOOGLE_DEFAULT_UNIVERSE));
    assertParseRejected(createConf(nullTokenUriJson), ClassCastException.class);

    String nullUniverseJson = buildServiceAccountJson(jsonString(CANONICAL_TOKEN_URI), "null");
    assertParseRejected(createConf(nullUniverseJson), ClassCastException.class);
  }

  @Test
  public void testValidServiceAccountWithEmptyUniverseDomainNormalizesToDefault() throws Exception {
    // google-auth-library normalizes empty universe_domain to googleapis.com during parsing.
    String json = buildServiceAccountJson(jsonString(CANONICAL_TOKEN_URI), jsonString(""));
    DataprocConf conf = createConf(json);
    assertValidNormalizedCredentials(conf.getComputeCredential());
  }

  @Test
  public void testAutoDetectEmptyAndNullFallbackToComputeEngineCredentials() throws Exception {
    assertFallbackToComputeEngineCredentials(DataprocConf.AUTO_DETECT, "/token/auto-detect");
    assertFallbackToComputeEngineCredentials("", "/token/empty");
    assertFallbackToComputeEngineCredentials(null, "/token/null");
  }

  @Test
  public void testRejectsExternalAccountWithImdsUrlWithoutNetworkCalls() throws Exception {
    try (CountingHttpServer imdsServer = new CountingHttpServer("/", "imds-secret-token");
        LoopbackCaptureListener captureListener = new LoopbackCaptureListener()) {
      String imdsUrl = imdsServer.url("/computeMetadata/v1/instance/service-accounts/default/token");
      String tokenUrl = "https://127.0.0.1:" + captureListener.getPort() + "/sts-canary";
      String externalAccountJson = "{"
          + "\"type\":\"external_account\","
          + "\"audience\":\"//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/p\","
          + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
          + "\"token_url\":" + jsonString(tokenUrl) + ","
          + "\"credential_source\":{"
          + "\"url\":" + jsonString(imdsUrl) + ","
          + "\"headers\":{\"Metadata-Flavor\":\"Google\"},"
          + "\"format\":{\"type\":\"text\"}"
          + "}}";

      DataprocConf conf = createConf(externalAccountJson);
      assertParseRejected(conf, IOException.class);
      Assert.assertEquals(0, imdsServer.getRequestCount());
      Assert.assertEquals(0, captureListener.getConnectionCount());
    }
  }

  @Test
  public void testRejectsExternalAccountWithLocalCanaryFileWithoutNetworkCalls() throws Exception {
    String canarySecret = "CANARY_LOCAL_SECRET_DO_NOT_EXFILTRATE_98765";
    Path canaryFile = tempFolder.newFile("dataproc-conf-canary.txt").toPath();
    Files.writeString(canaryFile, canarySecret);

    try (LoopbackCaptureListener captureListener = new LoopbackCaptureListener()) {
      String tokenUrl = "https://127.0.0.1:" + captureListener.getPort() + "/sts-canary";
      String externalAccountJson = "{"
          + "\"type\":\"external_account\","
          + "\"audience\":\"//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/p\","
          + "\"subject_token_type\":\"urn:ietf:params:oauth:token-type:jwt\","
          + "\"token_url\":" + jsonString(tokenUrl) + ","
          + "\"credential_source\":{\"file\":" + jsonString(canaryFile) + "}"
          + "}";

      DataprocConf conf = createConf(externalAccountJson);
      assertParseRejected(conf, IOException.class, canarySecret);
      Assert.assertEquals(0, captureListener.getConnectionCount());
    }
  }

  @Test
  public void testRejectsDisallowedCredentialTypes() throws Exception {
    String canarySecret = "CANARY_GDCH_CERT_SECRET_54321";
    Path canaryCertFile = tempFolder.newFile("dataproc-conf-ca-cert.pem").toPath();
    Files.writeString(canaryCertFile, canarySecret);

    List<String> disallowedPayloads = List.of(
        "{\"type\":\"external_account_authorized_user\","
            + "\"audience\":\"//iam.googleapis.com/projects/123/locations/global/workforcePools/p/providers/p\","
            + "\"refresh_token\":\"rt\","
            + "\"token_url\":\"https://sts.googleapis.com/v1/oauthtoken\"}",
        "{\"type\":\"impersonated_service_account\","
            + "\"delegates\":[],"
            + "\"service_account_impersonation_url\":\"https://iamcredentials.googleapis.com/v1/"
            + "projects/-/serviceAccounts/a@b.iam.gserviceaccount.com:generateAccessToken\","
            + "\"source_credentials\":{\"type\":\"authorized_user\",\"client_id\":\"id\","
            + "\"client_secret\":\"secret\",\"refresh_token\":\"rt\"}}",
        "{\"type\":\"authorized_user\",\"client_id\":\"id\","
            + "\"client_secret\":\"secret\",\"refresh_token\":\"rt\"}",
        "{\"type\":\"gdch_service_account\","
            + "\"format_version\":\"1\","
            + "\"private_key_id\":\"key-id\","
            + "\"private_key\":" + jsonString(PRIVATE_KEY_PEM) + ","
            + "\"name\":\"sa-name\","
            + "\"project\":\"proj\","
            + "\"token_uri\":\"https://gdch.example.com/token\","
            + "\"ca_cert_path\":" + jsonString(canaryCertFile) + "}"
    );

    for (String payload : disallowedPayloads) {
      assertParseRejected(createConf(payload), IOException.class, canarySecret);
    }
  }

  @Test
  public void testRejectsUntrustedTokenUris() {
    List<String> untrustedTokenUris = List.of(
        "https://evil.example.com/token",
        "http://127.0.0.1:8080/token",
        "http://169.254.169.254/computeMetadata/v1/",
        "http://oauth2.googleapis.com/token",
        "https://oauth2.googleapis.com.evil.com/token",
        "https://oauth2.googleapis.com@evil.com/token",
        "https://oauth2.googleapis.com/token?x=1",
        "https://oauth2.googleapis.com/token/extra",
        "https://oauth2.googleapis.com/token#frag",
        ""
    );

    for (String tokenUri : untrustedTokenUris) {
      String json = buildServiceAccountJson(
          jsonString(tokenUri), jsonString(Credentials.GOOGLE_DEFAULT_UNIVERSE));
      assertRejected(createConf(json), "untrusted token_uri",
          tokenUri.isEmpty() ? null : tokenUri);
    }

    List<String> invalidTokenUriJsonValues = List.of(
        jsonString("not a valid uri"),
        "12345",
        "[\"https://oauth2.googleapis.com/token\"]"
    );
    for (String tokenUriJson : invalidTokenUriJsonValues) {
      String json = buildServiceAccountJson(
          tokenUriJson, jsonString(Credentials.GOOGLE_DEFAULT_UNIVERSE));
      assertParseRejected(createConf(json), Exception.class);
    }
  }

  @Test
  public void testRejectsUnsupportedUniverseDomains() {
    List<String> unsupportedDomains = List.of(
        "evil.example.com",
        "googleapis.com.evil.com",
        "GOOGLEAPIS.COM",
        " googleapis.com "
    );

    for (String domain : unsupportedDomains) {
      String json = buildServiceAccountJson(jsonString(CANONICAL_TOKEN_URI), jsonString(domain));
      // Skip leak check for " googleapis.com " since it appears verbatim in the static error text.
      String forbidden = Credentials.GOOGLE_DEFAULT_UNIVERSE.equals(domain.trim()) ? null : domain;
      assertRejected(createConf(json), "unsupported universe_domain", forbidden);
    }

    List<String> nonStringDomains = List.of("123", "true");
    for (String domainJson : nonStringDomains) {
      String json = buildServiceAccountJson(jsonString(CANONICAL_TOKEN_URI), domainJson);
      assertParseRejected(createConf(json), ClassCastException.class);
    }
  }

  @Test
  public void testRejectsMalformedJsonAndSanitizesErrors() {
    String canaryPrivateKey = "SUPER_SECRET_PRIVATE_KEY_MATERIAL_CANARY";
    List<String> malformedPayloads = List.of(
        "{not-json " + canaryPrivateKey,
        "null",
        "[]",
        "{}",
        "{\"client_email\":" + jsonString(CLIENT_EMAIL)
            + ",\"private_key\":" + jsonString(canaryPrivateKey) + "}",
        "{\"type\":123,\"private_key\":" + jsonString(canaryPrivateKey) + "}",
        "{\"type\":\"service_account\",\"project_id\":\"test-project\","
            + "\"private_key_id\":\"key-id\","
            + "\"private_key\":\"-----BEGIN PRIVATE KEY-----\\n" + canaryPrivateKey
            + "\\n-----END PRIVATE KEY-----\\n\","
            + "\"client_email\":" + jsonString(CLIENT_EMAIL) + ",\"client_id\":\"12345\"}"
    );

    for (String payload : malformedPayloads) {
      assertParseRejected(createConf(payload), Exception.class, canaryPrivateKey);
    }
  }

  @Test
  public void testTokenEndpointSendsAuthHeadersRefreshesLazilyAndDoesNotPoisonCache()
      throws Exception {
    List<String> observedTokens = new CopyOnWriteArrayList<>();
    HttpServer server = HttpServer.create(new InetSocketAddress(IPV4_LOOPBACK, 0), 0);
    server.createContext("/worker-token-auth", exchange -> {
      String tokenHeader = exchange.getRequestHeaders().getFirst("X-CDAP-Worker-Client-Token");
      if (tokenHeader == null || !tokenHeader.startsWith("CDAP-Internal dispatch-")) {
        byte[] forbidden = "forbidden".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(403, forbidden.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(forbidden);
        }
        return;
      }
      observedTokens.add(tokenHeader);
      byte[] body = ("{\"access_token\":\"sa-token-" + observedTokens.size()
          + "\",\"expires_in\":3600}").getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(body);
      }
    });
    server.start();
    try {
      String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/worker-token-auth";
      Map<String, String> props = new HashMap<>();
      props.put(DataprocConf.PROJECT_ID_KEY, "test-project");
      props.put("region", "us-central1");
      props.put(DataprocConf.TOKEN_ENDPOINT_KEY, endpoint);
      props.put("compute.credentials.max.retries", "1");

      // Unauthenticated 1-arg create fails against the auth-gated endpoint and must NOT poison
      // subsequent authenticated callers targeting the exact same endpoint.
      try {
        DataprocConf.create(props);
        Assert.fail("Expected unauthenticated DataprocConf.create to fail");
      } catch (IllegalArgumentException expected) {
        // expected
      }

      AtomicInteger minted = new AtomicInteger();
      DataprocConf conf = DataprocConf.create(props, () -> Collections.singletonMap(
          "X-CDAP-Worker-Client-Token", "CDAP-Internal dispatch-" + minted.incrementAndGet()));
      GoogleCredentials credentials = conf.getComputeCredential();

      Assert.assertEquals("sa-token-1", credentials.getAccessToken().getTokenValue());
      Assert.assertEquals("create + getComputeCredential must make exactly 1 initial fetch",
          Collections.singletonList("CDAP-Internal dispatch-1"), observedTokens);

      Assert.assertEquals("sa-token-2", credentials.refreshAccessToken().getTokenValue());
      Assert.assertEquals(2, observedTokens.size());
      Assert.assertEquals("CDAP-Internal dispatch-2", observedTokens.get(1));
    } finally {
      server.stop(0);
    }
  }

  static String createValidServiceAccountJson() {
    return buildServiceAccountJson(
        jsonString(CANONICAL_TOKEN_URI), jsonString(Credentials.GOOGLE_DEFAULT_UNIVERSE));
  }

  private static void assertFallbackToComputeEngineCredentials(@Nullable String accountKey,
      String endpointPath) throws Exception {
    try (CountingHttpServer tokenServer = new CountingHttpServer(
        endpointPath, "{\"access_token\":\"mock-token\",\"expires_in\":3600}")) {
      Map<String, String> props = new HashMap<>();
      props.put(DataprocConf.PROJECT_ID_KEY, "test-project");
      props.put("region", "us-central1");
      props.put(DataprocConf.TOKEN_ENDPOINT_KEY, tokenServer.url(endpointPath));
      if (accountKey != null) {
        props.put(DataprocConf.ACCOUNT_KEY, accountKey);
      }

      DataprocConf conf = DataprocConf.create(props);
      GoogleCredentials computeCreds = conf.getComputeCredential();

      Assert.assertTrue("Expected ComputeEngineCredentials, got: " + computeCreds,
          computeCreds instanceof ComputeEngineCredentials);
      Assert.assertEquals("mock-token", computeCreds.getAccessToken().getTokenValue());
      Assert.assertEquals(1, tokenServer.getRequestCount());
    }
  }

  private static void assertValidNormalizedCredentials(GoogleCredentials credentials)
      throws IOException {
    Assert.assertTrue("Expected ServiceAccountCredentials, got: " + credentials,
        credentials instanceof ServiceAccountCredentials);
    ServiceAccountCredentials saCreds = (ServiceAccountCredentials) credentials;
    Assert.assertEquals(Collections.singleton(DataprocConf.CLOUD_PLATFORM_SCOPE),
        saCreds.getScopes());
    Assert.assertEquals(CANONICAL_TOKEN_URI, saCreds.getTokenServerUri());
    Assert.assertEquals(Credentials.GOOGLE_DEFAULT_UNIVERSE, saCreds.getUniverseDomain());
    Assert.assertEquals(CLIENT_EMAIL, saCreds.getClientEmail());
  }

  private static void assertParseRejected(DataprocConf conf,
      Class<? extends Exception> expectedException) {
    assertParseRejected(conf, expectedException, null);
  }

  private static void assertParseRejected(DataprocConf conf,
      Class<? extends Exception> expectedException, @Nullable String forbiddenSubstring) {
    Exception exception = Assert.assertThrows(expectedException, conf::getComputeCredential);
    if (forbiddenSubstring != null) {
      for (Throwable current = exception; current != null; current = current.getCause()) {
        String message = current.getMessage();
        if (message != null) {
          Assert.assertFalse("Sensitive substring leaked in error message: " + message,
              message.contains(forbiddenSubstring));
        }
      }
    }
  }

  private static void assertRejected(DataprocConf conf, String expectedMessageSubstring,
      @Nullable String forbiddenSubstring) {
    IOException exception = Assert.assertThrows(IOException.class, conf::getComputeCredential);
    Assert.assertNull(exception.getCause());
    Assert.assertNotNull(exception.getMessage());
    Assert.assertTrue(
        "Expected message containing '" + expectedMessageSubstring + "', got: "
            + exception.getMessage(),
        exception.getMessage().contains(expectedMessageSubstring));
    if (forbiddenSubstring != null) {
      Assert.assertFalse("Sensitive substring leaked in error message: " + exception.getMessage(),
          exception.getMessage().contains(forbiddenSubstring));
    }
  }

  private static DataprocConf createConf(String accountKey) {
    Map<String, String> props = new HashMap<>();
    props.put(DataprocConf.PROJECT_ID_KEY, "test-project");
    props.put("region", "us-central1");
    props.put(DataprocConf.ACCOUNT_KEY, accountKey);
    return DataprocConf.create(props);
  }

  private static String buildServiceAccountJson(@Nullable String tokenUriJson,
      @Nullable String universeDomainJson) {
    StringBuilder sb = new StringBuilder();
    sb.append("{")
        .append("\"type\":\"service_account\",")
        .append("\"project_id\":\"test-project\",")
        .append("\"private_key_id\":\"key-id\",")
        .append("\"private_key\":").append(jsonString(PRIVATE_KEY_PEM)).append(",")
        .append("\"client_email\":").append(jsonString(CLIENT_EMAIL)).append(",")
        .append("\"client_id\":\"12345\"");
    if (tokenUriJson != null) {
      sb.append(",\"token_uri\":").append(tokenUriJson);
    }
    if (universeDomainJson != null) {
      sb.append(",\"universe_domain\":").append(universeDomainJson);
    }
    sb.append("}");
    return sb.toString();
  }

  private static String jsonString(Object value) {
    return "\"" + escapeJson(String.valueOf(value)) + "\"";
  }

  private static String escapeJson(String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
  }

  private static String generatePrivateKeyPem() {
    try {
      KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
      generator.initialize(2048);
      String encoded = Base64.getEncoder()
          .encodeToString(generator.generateKeyPair().getPrivate().getEncoded());
      return "-----BEGIN PRIVATE KEY-----\n" + encoded + "\n-----END PRIVATE KEY-----\n";
    } catch (GeneralSecurityException e) {
      throw new AssertionError("Failed to generate RSA keypair for test", e);
    }
  }

  private static InetAddress createIpv4LoopbackAddress() {
    try {
      return InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    } catch (UnknownHostException e) {
      throw new AssertionError("Failed to create IPv4 loopback address", e);
    }
  }

  /**
   * Minimal loopback HTTP server that counts requests and serves a fixed UTF-8 response body.
   */
  private static final class CountingHttpServer implements AutoCloseable {

    private final HttpServer server;
    private final AtomicInteger requestCount = new AtomicInteger();

    CountingHttpServer(String path, String responseBody) throws IOException {
      byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
      this.server = HttpServer.create(new InetSocketAddress(IPV4_LOOPBACK, 0), 0);
      this.server.createContext(path, exchange -> {
        requestCount.incrementAndGet();
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream os = exchange.getResponseBody()) {
          os.write(body);
        }
      });
      this.server.start();
    }

    String url(String path) {
      return "http://127.0.0.1:" + server.getAddress().getPort() + path;
    }

    int getRequestCount() {
      return requestCount.get();
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  /**
   * Minimal loopback TCP listener that counts any incoming connection attempts (including TLS/HTTPS
   * connections before handshake) so tests can assert zero outbound requests reached {@code token_url}.
   */
  private static final class LoopbackCaptureListener implements AutoCloseable {

    private final ServerSocket serverSocket;
    private final AtomicInteger connectionCount = new AtomicInteger();
    private final Thread acceptThread;

    LoopbackCaptureListener() throws IOException, InterruptedException {
      this.serverSocket = new ServerSocket(0, 50, IPV4_LOOPBACK);
      CountDownLatch started = new CountDownLatch(1);
      this.acceptThread = new Thread(() -> {
        started.countDown();
        while (!serverSocket.isClosed()) {
          try (Socket ignored = serverSocket.accept()) {
            connectionCount.incrementAndGet();
          } catch (IOException e) {
            if (serverSocket.isClosed()) {
              break;
            }
          }
        }
      }, "dataproc-conf-test-capture-listener");
      this.acceptThread.setDaemon(true);
      this.acceptThread.start();
      Assert.assertTrue("Capture listener thread did not start in time",
          started.await(5, TimeUnit.SECONDS));
    }

    int getPort() {
      return serverSocket.getLocalPort();
    }

    int getConnectionCount() {
      return connectionCount.get();
    }

    @Override
    public void close() throws IOException {
      serverSocket.close();
      try {
        acceptThread.join(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
