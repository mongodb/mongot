package com.xgen.mongot.embedding.providers.clients;

import static com.xgen.mongot.embedding.providers.clients.VoyageClient.VOYAGE_API_FLEX_TIER;
import static com.xgen.mongot.embedding.providers.clients.VoyageClient.VOYAGE_HEADER_MODEL;
import static com.xgen.mongot.embedding.providers.clients.VoyageClient.VOYAGE_HEADER_TIER;
import static com.xgen.mongot.embedding.providers.clients.VoyageClient.getOutputDataType;
import static com.xgen.mongot.util.bson.FloatVector.OriginalType.NATIVE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.embedding.EmbeddingRequestContext;
import com.xgen.mongot.embedding.VectorOrError;
import com.xgen.mongot.embedding.exceptions.EmbeddingProviderBatchingException;
import com.xgen.mongot.embedding.exceptions.EmbeddingProviderRateLimitException;
import com.xgen.mongot.embedding.exceptions.EmbeddingProviderTransientException;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelConfig.ConsolidatedWorkloadParams;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig.InferenceScope;
import com.xgen.mongot.embedding.providers.congestion.AimdCongestionControl;
import com.xgen.mongot.embedding.providers.congestion.DynamicSemaphore;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.UserFacingException;
import com.xgen.mongot.util.bson.Vector;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import org.bson.BsonDocument;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class VoyageClientTest {
  private static EmbeddingRequestContext dummyContext() {
    return new EmbeddingRequestContext(
        "testdb", "testIndex", "testCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
  }

  private static HttpClient createMockHttpClient() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    return mockClient;
  }

  private static EmbeddingServiceConfig.EmbeddingConfig createDedicatedClusterConfig(
      String apiToken) {
    EmbeddingServiceConfig.VoyageEmbeddingCredentials creds =
        new EmbeddingServiceConfig.VoyageEmbeddingCredentials(apiToken, "2024-10-15T22:32:20.925Z");

    EmbeddingServiceConfig.WorkloadParams queryParams =
        new EmbeddingServiceConfig.WorkloadParams(
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(creds));

    return new EmbeddingServiceConfig.EmbeddingConfig(
        Optional.empty(),
        new EmbeddingServiceConfig.VoyageModelConfig(
            Optional.of(1024),
            Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
            Optional.of(100),
            Optional.of(120_000)),
        RETRY_CONFIG,
        creds,
        Optional.of(queryParams),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        true,
        Optional.empty(),
        false,
        Optional.empty());
  }

  private static EmbeddingServiceConfig.EmbeddingConfig createMtmClusterConfig(
      Map<String, EmbeddingServiceConfig.TenantWorkloadCredentials> perTenantCredentials) {
    return new EmbeddingServiceConfig.EmbeddingConfig(
        Optional.empty(), // region
        new EmbeddingServiceConfig.VoyageModelConfig(
            Optional.of(1024),
            Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
            Optional.of(100),
            Optional.of(120_000)),
        RETRY_CONFIG,
        new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
            "default-token", "2024-10-15T22:32:20.925Z"),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.of(perTenantCredentials),
        false,
        Optional.empty(),
        false,
        Optional.empty());
  }

  /** Helper to create tenant credentials for a specific tenant. */
  private static EmbeddingServiceConfig.TenantWorkloadCredentials createTenantCredentials(
      String apiToken) {
    EmbeddingServiceConfig.VoyageEmbeddingCredentials creds =
        new EmbeddingServiceConfig.VoyageEmbeddingCredentials(apiToken, "2024-10-15T22:32:20.925Z");
    return new EmbeddingServiceConfig.TenantWorkloadCredentials(
        Optional.of(creds), Optional.empty(), Optional.empty());
  }

  /** Helper to create and inject a VoyageClient with mocked HTTP client. */
  private static VoyageClient createMockedVoyageClient(
      EmbeddingServiceConfig.EmbeddingConfig config, HttpClient mockClient) {
    return createMockedVoyageClient(config, mockClient, false);
  }

  private static VoyageClient createMockedVoyageClient(
      EmbeddingServiceConfig.EmbeddingConfig config,
      HttpClient mockClient,
      boolean attachBillingMetadata) {
    EmbeddingModelConfig modelConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large", EmbeddingServiceConfig.EmbeddingProvider.VOYAGE, config);

    VoyageClient voyageClient =
        new VoyageClient(
            modelConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            modelConfig.query(),
            METRICS_FACTORY,
            Optional.empty(),
            attachBillingMetadata,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);
    return voyageClient;
  }

  private static final EmbeddingServiceConfig.ErrorHandlingConfig RETRY_CONFIG =
      new EmbeddingServiceConfig.ErrorHandlingConfig(3, 10L, 10L, 0.1);
  private static final MetricsFactory METRICS_FACTORY =
      new MetricsFactory("test", new SimpleMeterRegistry());
  private static final EmbeddingModelConfig VOYAGE_3_LARGE =
      EmbeddingModelConfig.create(
          "voyage-3-large",
          EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
          new EmbeddingServiceConfig.EmbeddingConfig(
              Optional.empty(),
              new EmbeddingServiceConfig.VoyageModelConfig(
                  Optional.of(1024),
                  Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
                  Optional.of(100),
                  Optional.of(120_000)),
              RETRY_CONFIG,
              new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                  "token123", "2024-10-15T22:32:20.925Z"),
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              true,
              Optional.empty(),
              false,
              Optional.empty()));

  /** Same workload credentials as {@link #VOYAGE_3_LARGE}; model id supports Voyage flex tier. */
  private static final EmbeddingModelConfig VOYAGE_4 =
      EmbeddingModelConfig.create(
          "voyage-4",
          EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
          new EmbeddingServiceConfig.EmbeddingConfig(
              Optional.empty(),
              new EmbeddingServiceConfig.VoyageModelConfig(
                  Optional.of(1024),
                  Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
                  Optional.of(100),
                  Optional.of(120_000)),
              RETRY_CONFIG,
              new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                  "token123", "2024-10-15T22:32:20.925Z"),
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              Optional.empty(),
              true,
              Optional.empty(),
              false,
              Optional.empty()));

  @Test
  public void supportsFlexTierForModel_onlyListedModels() {
    assertTrue(VoyageClient.supportsFlexTierForModel("voyage-4"));
    assertTrue(VoyageClient.supportsFlexTierForModel("VOYAGE-4-LITE"));
    assertTrue(VoyageClient.supportsFlexTierForModel("voyage-4-large"));
    assertTrue(VoyageClient.supportsFlexTierForModel("voyage-code-3"));
    assertFalse(VoyageClient.supportsFlexTierForModel("voyage-3-large"));
    assertFalse(VoyageClient.supportsFlexTierForModel(null));
  }

  @Test
  public void testEmbed_okStatus() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(
            "{\"object\":\"list\",\"data\":"
                + "[{\"object\": \"embedding\", \"embedding\":"
                + "\"ACBNvQDAAj0AIOQ8AGA1vA==\", "
                + "\"index\":0},"
                + "{\"object\": \"embedding\", \"embedding\":"
                + "\"AKBEPACgSbwAwKi8AMBdvA==\", "
                + "\"index\":1},"
                + "{\"object\": \"embedding\", \"embedding\":"
                + "\"AGAFPQBA0Tsi+I081GAavQ==\", "
                + "\"index\":2}],"
                + "\"model\": \"voyage-large-3\","
                + "\"usage\": {\"total_tokens\": 10}"
                + "}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);

    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertEquals(
        voyageClient.embed(List.of("one", "two", "three"), dummyContext()),
        List.of(
            new VectorOrError(
                Vector.fromFloats(
                    new float[] {-0.050079346f, 0.031921387f, 0.02784729f, -0.011070251f}, NATIVE)),
            new VectorOrError(
                Vector.fromFloats(
                    new float[] {0.012001038f, -0.012306213f, -0.020599365f, -0.013534546f},
                    NATIVE)),
            new VectorOrError(
                Vector.fromFloats(
                    new float[] {0.032562256f, 0.006385803f, 0.0173302338f, -0.03769f}, NATIVE))));
  }

  @Test
  public void testEmbed_error() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("failed test intentionally"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);
    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("one", "two", "three"), dummyContext()));
    assertEquals("failed test intentionally", ex.getCause().getMessage());
  }

  @Test
  public void testEmbed_skipEmptyStrings() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(
            "{\"object\":\"list\",\"data\":"
                + "[{\"object\": \"embedding\", \"embedding\":"
                + "\"ACBNvQDAAj0AIOQ8AGA1vA==\", "
                + "\"index\":0},"
                + "{\"object\": \"embedding\", \"embedding\":"
                + "\"AGAFPQBA0Tsi+I081GAavQ==\", "
                + "\"index\":1}],"
                + "\"model\": \"voyage-large-3\","
                + "\"usage\": {\"total_tokens\": 6}"
                + "}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertEquals(
        voyageClient.embed(List.of("one", "", "three"), dummyContext()),
        List.of(
            new VectorOrError(
                Vector.fromFloats(
                    new float[] {-0.050079346f, 0.031921387f, 0.02784729f, -0.011070251f}, NATIVE)),
            VectorOrError.EMPTY_INPUT_ERROR,
            new VectorOrError(
                Vector.fromFloats(
                    new float[] {0.032562256f, 0.006385803f, 0.0173302338f, -0.03769f}, NATIVE))));

    assertEquals(
        voyageClient.embed(List.of("", "", ""), dummyContext()),
        List.of(
            VectorOrError.EMPTY_INPUT_ERROR,
            VectorOrError.EMPTY_INPUT_ERROR,
            VectorOrError.EMPTY_INPUT_ERROR));
  }

  @Test
  public void embed_invalidRequest_hasHttpInvalidRequestReason() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn("some error occurred").when(mockResponse).body();
    doReturn(400).when(mockResponse).statusCode();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("invalid input"), dummyContext()));
    assertEquals(EmbeddingProviderTransientException.Reason.HTTP_INVALID_REQUEST, ex.getReason());
  }

  @Test
  public void embed_invalidRequest_truncatesLongResponseBodyInMessage() throws Exception {
    // The response body can echo request input, and the exception message ends up in a
    // rate-limited log line (EmbeddingIndexingWorkScheduler), so it must be bounded rather than
    // embedding the full, potentially large and sensitive provider body.
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    String longBody = "x".repeat(2000);
    doReturn(longBody).when(mockResponse).body();
    doReturn(400).when(mockResponse).statusCode();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("invalid input"), dummyContext()));
    assertTrue(ex.getMessage().length() < longBody.length());
    assertFalse(ex.getMessage().contains(longBody));
  }

  @Test
  public void embed_invalidRequest_queryTierReturnsErrorInsteadOfThrowing() throws Exception {
    // Query-time embedding is synchronous and not retried, and its caller (VectorSearchCommand)
    // translates a VectorOrError.errorMessage into its own query error. This tier must preserve
    // the pre-fix swallow behavior instead of throwing, unlike indexing tiers (see above).
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn("some error occurred").when(mockResponse).body();
    doReturn(400).when(mockResponse).statusCode();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    List<VectorOrError> results = voyageClient.embed(List.of("invalid input"), dummyContext());
    assertEquals(1, results.size());
    assertTrue(results.get(0).errorMessage.isPresent());
    assertTrue(results.get(0).vector.isEmpty());
  }

  @Test
  public void embed_invalidRequest_recordsHttpInvalidRequestMetric() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, httpResponseClient(400, "some error occurred"));

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("invalid input"), dummyContext()));

    double count =
        registry
            .find("test.embeddingProviderErrors")
            .tags(
                Tags.of(
                    "exceptionType", "EmbeddingProviderTransientException",
                    "reason", "http_invalid_request",
                    "errorCode", "400"))
            .counter()
            .count();
    assertEquals(1.0, count, 1E-7);
  }

  @Test
  public void embed_invalidRequest_queryTierRecordsHttpInvalidRequestMetric() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, httpResponseClient(400, "some error occurred"));

    // QUERY tier swallows this into a VectorOrError instead of throwing (see
    // embed_invalidRequest_queryTierReturnsErrorInsteadOfThrowing), but must still record the
    // failure reason so the SLO can tell it apart from rate limits and oversized batches.
    List<VectorOrError> results = voyageClient.embed(List.of("invalid input"), dummyContext());
    assertTrue(results.get(0).errorMessage.isPresent());

    double count =
        registry
            .find("test.embeddingProviderErrors")
            .tags(
                Tags.of(
                    "exceptionType", "EmbeddingProviderTransientException",
                    "reason", "http_invalid_request",
                    "errorCode", "400"))
            .counter()
            .count();
    assertEquals(1.0, count, 1E-7);
  }

  @Test
  public void embed_batchingException_recordsPayloadTooLargeMetric() throws Exception {
    HttpClient mockClient =
        httpResponseClient(400, "Please lower the number of tokens in the batch, and try again.");
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertThrows(
        EmbeddingProviderBatchingException.class,
        () -> voyageClient.embed(List.of("too many tokens"), dummyContext()));

    double count =
        registry
            .find("test.embeddingProviderErrors")
            .tags(
                Tags.of(
                    "exceptionType", "EmbeddingProviderTransientException",
                    "reason", "payload_too_large",
                    "errorCode", "400",
                    "rebatchAttempt", "false"))
            .counter()
            .count();
    assertEquals(1.0, count, 1E-7);
  }

  @Test
  public void embed_batchingException_rebatchAttempt_tagsMetricRebatchAttemptTrue()
      throws Exception {
    HttpClient mockClient =
        httpResponseClient(400, "Please lower the number of tokens in the batch, and try again.");
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    // Simulates the sub-batch call EmbeddingServiceManager.handleBatchingException makes after an
    // original batch already hit payload_too_large — a payload_too_large here means rebatching at
    // the smaller size didn't help, unlike the original attempt.
    assertThrows(
        EmbeddingProviderBatchingException.class,
        () ->
            voyageClient.embed(
                List.of("still too many tokens"), dummyContext().withRebatchAttempt()));

    double count =
        registry
            .find("test.embeddingProviderErrors")
            .tags(
                Tags.of(
                    "exceptionType", "EmbeddingProviderTransientException",
                    "reason", "payload_too_large",
                    "errorCode", "400",
                    "rebatchAttempt", "true"))
            .counter()
            .count();
    assertEquals(1.0, count, 1E-7);
  }

  @Test
  public void embed_success_tokensAtThreshold_recordsQueryTierLatency() throws Exception {
    assertLatencyTierRecorded(512, "query");
  }

  @Test
  public void embed_success_tokensOverThreshold_recordsDocumentTierLatency() throws Exception {
    assertLatencyTierRecorded(513, "document");
  }

  @Test
  public void embed_collectionScanUnderThreshold_stillRecordsDocumentTierLatency()
      throws Exception {
    // COLLECTION_SCAN always declares "document" in the X-Voyage-Tier header, regardless of
    // token count - the token-based override to "document" only applies when we declared
    // "query" in the first place. A short indexing-tier input must not be mislabeled "query".
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    assertNull(
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags(Tags.of("tier", "query"))
            .summary());
    long documentTierCount =
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags(Tags.of("tier", "document"))
            .summary()
            .count();
    assertEquals(1, documentTierCount);
  }

  @Test
  public void embed_responseMissingDataEntries_recordsNoLatencySample() throws Exception {
    // A schema-valid 200 with fewer data entries than non-empty inputs makes iterator.next()
    // throw while building results, after totalTokens is known but before a response can be
    // considered genuinely successful; it must not be recorded as a successful latency sample.
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertThrows(
        NoSuchElementException.class, () -> voyageClient.embed(List.of("test"), dummyContext()));

    // The histogram is only registered on a successful record() call, so with no successful
    // request at all in this test, neither tier's meter exists in the registry yet.
    assertNull(
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags(Tags.of("tier", "query"))
            .summary());
    assertNull(
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags(Tags.of("tier", "document"))
            .summary());
  }

  /**
   * Drives a single successful embed() call whose response reports {@code totalTokens}, and asserts
   * the {@code embeddingRequestLatencySeconds} histogram recorded exactly one sample under the
   * {@code tier} tag. The token-count routing threshold (512) is an implicit agreement with Voyage,
   * not something mongot can discover dynamically.
   */
  private static void assertLatencyTierRecorded(int totalTokens, String expectedTier)
      throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":"
                + totalTokens
                + "}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    long count =
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags(Tags.of("tier", expectedTier))
            .summary()
            .count();
    assertEquals(1, count);
  }

  @Test
  public void customEndpoint_usesProvidedEndpoint() throws Exception {
    // Create config with custom endpoint
    String customEndpoint = "https://custom.voyageai.com/v1/embeddings";
    EmbeddingModelConfig customConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            new EmbeddingServiceConfig.EmbeddingConfig(
                Optional.empty(),
                new EmbeddingServiceConfig.VoyageModelConfig(
                    Optional.of(1024),
                    Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
                    Optional.of(100),
                    Optional.of(120_000)),
                RETRY_CONFIG,
                new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                    "token123", "2024-10-15T22:32:20.925Z"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.of(customEndpoint),
                false,
                Optional.empty()));

    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(
            "{\"object\":\"list\",\"data\":"
                + "[{\"object\": \"embedding\", \"embedding\":"
                + "\"ACBNvQDAAj0AIOQ8AGA1vA==\", "
                + "\"index\":0}],"
                + "\"model\": \"voyage-large-3\","
                + "\"usage\": {\"total_tokens\": 5}"
                + "}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            customConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            customConfig.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    // Verify the request was sent to the custom endpoint
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(customEndpoint, requestCaptor.getValue().uri().toString());
  }

  @Test
  public void defaultEndpoint_usedWhenNotProvided() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(
            "{\"object\":\"list\",\"data\":"
                + "[{\"object\": \"embedding\", \"embedding\":"
                + "\"ACBNvQDAAj0AIOQ8AGA1vA==\", "
                + "\"index\":0}],"
                + "\"model\": \"voyage-large-3\","
                + "\"usage\": {\"total_tokens\": 5}"
                + "}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    // Verify the request was sent to the default endpoint
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(VoyageClient.DEFAULT_ENDPOINT, requestCaptor.getValue().uri().toString());
  }

  @Test
  public void updateConfig_updatesEndpoint() throws Exception {
    // Start with default endpoint
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(
            "{\"object\":\"list\",\"data\":"
                + "[{\"object\": \"embedding\", \"embedding\":"
                + "\"ACBNvQDAAj0AIOQ8AGA1vA==\", "
                + "\"index\":0}],"
                + "\"model\": \"voyage-large-3\","
                + "\"usage\": {\"total_tokens\": 5}"
                + "}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    // Update config with new endpoint
    String newEndpoint = "https://updated.voyageai.com/v1/embeddings";
    EmbeddingModelConfig updatedConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            new EmbeddingServiceConfig.EmbeddingConfig(
                Optional.empty(),
                new EmbeddingServiceConfig.VoyageModelConfig(
                    Optional.of(1024),
                    Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
                    Optional.of(100),
                    Optional.of(120_000)),
                RETRY_CONFIG,
                new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                    "newtoken", "2024-10-15T22:32:20.925Z"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.of(newEndpoint),
                false,
                Optional.empty()));

    voyageClient.updateConfig(updatedConfig.query());
    voyageClient.embed(List.of("test"), dummyContext());

    // Verify the request was sent to the updated endpoint
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(newEndpoint, requestCaptor.getValue().uri().toString());
  }

  @Test
  public void testDedicatedCluster_usesDefaultCredentials() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config =
        createDedicatedClusterConfig("dedicated-token-123");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient);

    EmbeddingRequestContext dedicatedContext =
        new EmbeddingRequestContext(
            "tenant123_mydb",
            "testIndex",
            "testCollection",
            1024,
            VectorAutoEmbedQuantization.FLOAT);

    voyageClient.embed(List.of("test"), dedicatedContext);

    // Verify the correct credentials were used
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    HttpRequest capturedRequest = requestCaptor.getValue();
    List<String> authHeaders = capturedRequest.headers().allValues("Authorization");
    assertEquals(1, authHeaders.size());
    assertEquals("Bearer dedicated-token-123", authHeaders.getFirst());
  }

  @Test
  public void testMtmCluster_usesPerTenantCredentials() throws Exception {
    Map<String, EmbeddingServiceConfig.TenantWorkloadCredentials> perTenantCreds =
        Map.of("tenant1", createTenantCredentials("tenant1-query-token"));
    EmbeddingServiceConfig.EmbeddingConfig config = createMtmClusterConfig(perTenantCreds);
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient);

    EmbeddingRequestContext mtmContext =
        new EmbeddingRequestContext(
            "tenant1_mydb", "testIndex", "testCollection", 1024, VectorAutoEmbedQuantization.FLOAT);

    voyageClient.embed(List.of("test"), mtmContext);

    // Verify the correct tenant-specific credentials were used
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    HttpRequest capturedRequest = requestCaptor.getValue();
    List<String> authHeaders = capturedRequest.headers().allValues("Authorization");
    assertEquals(1, authHeaders.size());
    assertEquals("Bearer tenant1-query-token", authHeaders.get(0));
  }

  @Test
  public void testMtmCluster_throwsWhenTenantCredentialsNotFound() {
    // MTM cluster with credentials for tenant1 only
    Map<String, EmbeddingServiceConfig.TenantWorkloadCredentials> perTenantCreds =
        Map.of("tenant1", createTenantCredentials("tenant1-query-token"));
    EmbeddingServiceConfig.EmbeddingConfig config = createMtmClusterConfig(perTenantCreds);
    VoyageClient voyageClient =
        createMockedVoyageClient(config, mock(HttpClient.class)); // No need for response

    // Request with tenant2 (which has no credentials)
    EmbeddingRequestContext unknownTenantContext =
        new EmbeddingRequestContext(
            "tenant2_mydb", "testIndex", "testCollection", 1024, VectorAutoEmbedQuantization.FLOAT);

    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("test"), unknownTenantContext));

    assertEquals("Unable to find credentials for tenant: tenant2", ex.getMessage());
  }

  @Test
  public void testExtractTenantId_fromDatabaseString() throws Exception {
    Map<String, EmbeddingServiceConfig.TenantWorkloadCredentials> perTenantCreds =
        Map.of("tenant123", createTenantCredentials("tenant123-query-token"));
    EmbeddingServiceConfig.EmbeddingConfig config = createMtmClusterConfig(perTenantCreds);
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "tenant123_mydb",
            "testIndex",
            "testCollection",
            1024,
            VectorAutoEmbedQuantization.FLOAT);

    // Should successfully extract tenant ID and embed
    voyageClient.embed(List.of("test"), context);
  }

  @Test
  public void testNoTenantIdExtracted_whenDedicatedCluster() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("dedicated-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient);

    // Database looks like MTM format, but dedicated cluster ignores it
    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "tenant123_mydb",
            "testIndex",
            "testCollection",
            1024,
            VectorAutoEmbedQuantization.FLOAT);

    voyageClient.embed(List.of("test"), context);

    // Verify dedicated credentials were used
    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));
    HttpRequest capturedRequest = requestCaptor.getValue();
    List<String> authHeaders = capturedRequest.headers().allValues("Authorization");
    assertEquals("Bearer dedicated-token", authHeaders.get(0));
  }

  @Test
  public void testNoTenantId_whenNoPrefixInDatabase() {
    Map<String, EmbeddingServiceConfig.TenantWorkloadCredentials> perTenantCreds =
        Map.of("tenant1", createTenantCredentials("tenant1-query-token"));
    EmbeddingServiceConfig.EmbeddingConfig config = createMtmClusterConfig(perTenantCreds);
    VoyageClient voyageClient =
        createMockedVoyageClient(config, mock(HttpClient.class)); // No need for response

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "mydb", "testIndex", "testCollection", 1024, VectorAutoEmbedQuantization.FLOAT);

    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("test"), context));

    assertEquals(
        "Unable to extract tenant ID from database name for MTM cluster. "
            + "Database name must be in format 'tenantId_dbName'.",
        ex.getMessage());
  }

  @Test
  public void collectionScanTier_includesServiceTierFlex() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String requestBody = extractRequestBody(requestCaptor.getValue());
    assertTrue(
        "Request body should contain service_tier for COLLECTION_SCAN tier with flex model",
        requestBody.contains("\"service_tier\""));
    assertTrue(
        "service_tier should be 'flex' for COLLECTION_SCAN tier with flex model",
        requestBody.contains("\"" + VOYAGE_API_FLEX_TIER + "\""));
  }

  @Test
  public void collectionScan_useFlexUnsupportedModel_omitsServiceTierFlex() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    voyageClient.embed(List.of("test"), dummyContext());

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String requestBody = extractRequestBody(requestCaptor.getValue());
    assertFalse(
        "Flex is unsupported for voyage-3-large; body must not request flex service_tier",
        requestBody.contains("\"service_tier\""));
  }

  @Test
  public void queryAndChangeStreamTiers_doNotIncludeServiceTier() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    // Test QUERY tier
    VoyageClient queryClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(queryClient, mockClient);

    queryClient.embed(List.of("test"), dummyContext());

    @Var ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    @Var String requestBody = extractRequestBody(requestCaptor.getValue());
    assertFalse(
        "Request body should NOT contain service_tier for QUERY tier",
        requestBody.contains("service_tier"));

    // Test CHANGE_STREAM tier
    VoyageClient changeStreamClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.CHANGE_STREAM,
            VOYAGE_3_LARGE.changeStream(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(changeStreamClient, mockClient);

    changeStreamClient.embed(List.of("test"), dummyContext());

    requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient, org.mockito.Mockito.times(2))
        .send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    requestBody = extractRequestBody(requestCaptor.getValue());
    assertFalse(
        "Request body should NOT contain service_tier for CHANGE_STREAM tier",
        requestBody.contains("service_tier"));
  }

  /** CLOUDP-390933: short timeout for query embeddings; long for document / indexing workloads. */
  @Test
  public void httpRequestTimeout_query30Seconds_documentWorkloads310Seconds() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient queryClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(queryClient, mockClient);
    queryClient.embed(List.of("test"), dummyContext());

    ArgumentCaptor<HttpRequest> captor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(Optional.of(Duration.ofSeconds(30)), captor.getValue().timeout());

    VoyageClient changeStreamClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.CHANGE_STREAM,
            VOYAGE_3_LARGE.changeStream(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(changeStreamClient, mockClient);
    changeStreamClient.embed(List.of("test"), dummyContext());

    verify(mockClient, times(2)).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(Optional.of(Duration.ofSeconds(310)), captor.getValue().timeout());

    VoyageClient queryWithFlexTier =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_4.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(queryWithFlexTier, mockClient);
    queryWithFlexTier.embed(List.of("test"), dummyContext());

    verify(mockClient, times(3)).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    assertEquals(
        "Flex tier uses long HTTP timeout even if ServiceTier is QUERY",
        Optional.of(Duration.ofSeconds(310)),
        captor.getValue().timeout());
  }

  /** CLOUDP-392208: X-Voyage-Model and X-Voyage-Tier for GLB routing (no route-override header). */
  @Test
  public void voyageLoadBalancerHeaders_modelAndTierMatchWorkload() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(200).when(mockResponse).statusCode();
    doReturn(
            "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
                + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
                + "\"usage\":{\"total_tokens\":1}}")
        .when(mockResponse)
        .body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient queryClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(queryClient, mockClient);
    queryClient.embed(List.of("test"), dummyContext());

    ArgumentCaptor<HttpRequest> captor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    HttpRequest q = captor.getValue();
    assertEquals(List.of("voyage-3-large"), q.headers().allValues(VOYAGE_HEADER_MODEL));
    assertEquals(List.of("query"), q.headers().allValues(VOYAGE_HEADER_TIER));
    assertTrue(q.headers().allValues("X-Voyage-Route-Override").isEmpty());

    VoyageClient changeStreamClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.CHANGE_STREAM,
            VOYAGE_3_LARGE.changeStream(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(changeStreamClient, mockClient);
    changeStreamClient.embed(List.of("test"), dummyContext());

    verify(mockClient, times(2)).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    HttpRequest cs = captor.getValue();
    assertEquals(List.of("voyage-3-large"), cs.headers().allValues(VOYAGE_HEADER_MODEL));
    assertEquals(List.of("document"), cs.headers().allValues(VOYAGE_HEADER_TIER));

    VoyageClient flexClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(flexClient, mockClient);
    flexClient.embed(List.of("test"), dummyContext());

    verify(mockClient, times(3)).send(captor.capture(), any(HttpResponse.BodyHandler.class));
    HttpRequest flex = captor.getValue();
    assertEquals(List.of("voyage-4"), flex.headers().allValues(VOYAGE_HEADER_MODEL));
    assertEquals(List.of(VOYAGE_API_FLEX_TIER), flex.headers().allValues(VOYAGE_HEADER_TIER));
    assertEquals(Optional.of(Duration.ofSeconds(310)), flex.timeout());
  }

  private static String extractRequestBody(HttpRequest request) {
    return request
        .bodyPublisher()
        .map(
            publisher -> {
              java.util.concurrent.CompletableFuture<String> future =
                  new java.util.concurrent.CompletableFuture<>();
              List<java.nio.ByteBuffer> buffers =
                  java.util.Collections.synchronizedList(new ArrayList<>());
              publisher.subscribe(
                  new java.util.concurrent.Flow.Subscriber<java.nio.ByteBuffer>() {
                    @Override
                    public void onSubscribe(java.util.concurrent.Flow.Subscription subscription) {
                      subscription.request(Long.MAX_VALUE);
                    }

                    @Override
                    public void onNext(java.nio.ByteBuffer item) {
                      buffers.add(item);
                    }

                    @Override
                    public void onError(Throwable throwable) {
                      future.completeExceptionally(throwable);
                    }

                    @Override
                    public void onComplete() {
                      java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                      for (java.nio.ByteBuffer buf : buffers) {
                        byte[] bytes = new byte[buf.remaining()];
                        buf.get(bytes);
                        out.writeBytes(bytes);
                      }
                      future.complete(out.toString(java.nio.charset.StandardCharsets.UTF_8));
                    }
                  });
              return future.join();
            })
        .orElse("");
  }

  @Test
  public void testEmbed_includesBillingMetadata() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, true);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "myDb", "myIndex", "myCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    assertTrue(doc.containsKey("metadata"));
    BsonDocument metadata = doc.getDocument("metadata");
    assertEquals("myCollection", metadata.getString("collectionName").getValue());
    assertEquals("myDb", metadata.getString("database").getValue());
    assertEquals("myIndex", metadata.getString("indexName").getValue());
  }

  @Test
  public void testEmbed_includesOutputShapeFromEmbeddingRequestContext() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, false);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "myDb", "myIndex", "myCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    assertTrue(doc.containsKey("output_dimension"));
    assertEquals(1024, doc.get("output_dimension").asNumber().intValue());
    assertTrue(doc.containsKey("output_dtype"));
    assertEquals("float", doc.getString("output_dtype").getValue());
  }

  @Test
  public void testEmbed_propagatesScalarInt8FromEmbeddingRequestContext() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, false);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "myDb", "myIndex", "myCollection", 512, VectorAutoEmbedQuantization.SCALAR);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    assertEquals(512, doc.get("output_dimension").asNumber().intValue());
    assertEquals("int8", doc.getString("output_dtype").getValue());
  }

  @Test
  public void testEmbed_noBillingMetadataWhenDisabled() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, false);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "myDb", "myIndex", "myCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    assertFalse(doc.containsKey("metadata"));
  }

  @Test
  public void testEmbed_billingMetadataHasDeterministicKeyOrdering() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, true);

    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "myDb", "myIndex", "myCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    BsonDocument metadata = doc.getDocument("metadata");
    List<String> keys = new ArrayList<>(metadata.keySet());
    assertEquals(List.of("database", "collectionName", "indexName"), keys);
  }

  @Test
  public void testEmbed_billingMetadataTruncatesLongIndexName() throws Exception {
    EmbeddingServiceConfig.EmbeddingConfig config = createDedicatedClusterConfig("test-token");
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient, true);

    String longName = "a".repeat(257);
    EmbeddingRequestContext context =
        new EmbeddingRequestContext(
            "db", longName, "coll", 1024, VectorAutoEmbedQuantization.FLOAT);
    voyageClient.embed(List.of("test"), context);

    ArgumentCaptor<HttpRequest> requestCaptor = ArgumentCaptor.forClass(HttpRequest.class);
    verify(mockClient).send(requestCaptor.capture(), any(HttpResponse.BodyHandler.class));

    String body = extractRequestBody(requestCaptor.getValue());
    BsonDocument doc = BsonDocument.parse(body);
    BsonDocument metadata = doc.getDocument("metadata");
    assertEquals(256, metadata.getString("indexName").getValue().length());
  }

  @Test
  public void embed_withCongestionSemaphore_incrementsSuccessCounter() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);

    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    AimdCongestionControl aimd = new AimdCongestionControl();
    DynamicSemaphore semaphore = new DynamicSemaphore(aimd);
    voyageClient.setCongestionSemaphore(semaphore);

    voyageClient.embed(List.of("test"), dummyContext());

    assertEquals(1.0, registry.find("test.aimdSuccessfulRequests").counter().count(), 1E-7);
    assertEquals(0.0, registry.find("test.aimdCongestionEvents").counter().count(), 1E-7);
  }

  @Test
  public void embed_withCongestionSemaphore_incrementsCongestionCounterOn429() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);

    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(429).when(mockResponse).statusCode();
    doReturn("Rate limit exceeded").when(mockResponse).body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    AimdCongestionControl aimd = new AimdCongestionControl();
    DynamicSemaphore semaphore = new DynamicSemaphore(aimd);
    voyageClient.setCongestionSemaphore(semaphore);

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("test"), dummyContext()));

    assertEquals(0.0, registry.find("test.aimdSuccessfulRequests").counter().count(), 1E-7);
    assertEquals(1.0, registry.find("test.aimdCongestionEvents").counter().count(), 1E-7);
  }

  @Test
  public void embed_withoutCongestionSemaphore_worksNormally() throws Exception {
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            METRICS_FACTORY,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    List<VectorOrError> result = voyageClient.embed(List.of("test"), dummyContext());
    assertEquals(1, result.size());
    assertTrue(result.getFirst().vector.isPresent());
  }

  @Test
  public void embed_withCongestionSemaphore_handlesIoErrorAsNonAck() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("network error"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));

    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);

    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    AimdCongestionControl aimd = new AimdCongestionControl();
    DynamicSemaphore semaphore = new DynamicSemaphore(aimd);
    voyageClient.setCongestionSemaphore(semaphore);

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("test"), dummyContext()));

    // IO errors should not increment either counter (isAck = null)
    assertEquals(0.0, registry.find("test.aimdSuccessfulRequests").counter().count(), 1E-7);
    assertEquals(0.0, registry.find("test.aimdCongestionEvents").counter().count(), 1E-7);
    assertEquals(0, semaphore.getUsedPermits());
  }

  @Test
  public void embed_interruptedWhileAcquiringCongestionPermit_doesNotReleaseAnotherPermit()
      throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mock(HttpClient.class));

    // The initial window is a single permit, held here by another request.
    DynamicSemaphore semaphore = new DynamicSemaphore(new AimdCongestionControl());
    voyageClient.setCongestionSemaphore(semaphore);
    semaphore.acquire();

    AtomicReference<Throwable> thrown = new AtomicReference<>();
    Thread caller =
        new Thread(
            () -> {
              try {
                voyageClient.embed(List.of("test"), dummyContext());
              } catch (Throwable t) {
                thrown.set(t);
              }
            });
    caller.start();
    // Wait until the caller is blocked acquiring, then interrupt it.
    while (caller.getState() != Thread.State.WAITING) {
      Thread.sleep(10);
    }
    caller.interrupt();
    caller.join(5000);

    assertTrue(thrown.get() instanceof EmbeddingProviderTransientException);
    // The permit held by the other request must still be accounted for.
    assertEquals(1, semaphore.getUsedPermits());
  }

  @Test
  public void embed_withCongestionSemaphore_handlesEmptyInputWithoutSignaling() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);

    // No need to mock HTTP client since we won't make any HTTP calls
    HttpClient mockClient = mock(HttpClient.class);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_4,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_4.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            true);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    AimdCongestionControl aimd = new AimdCongestionControl();
    DynamicSemaphore semaphore = new DynamicSemaphore(aimd);
    voyageClient.setCongestionSemaphore(semaphore);

    double initialCwnd = aimd.getCwnd();

    // Call with all empty strings
    List<VectorOrError> result = voyageClient.embed(List.of("", "", ""), dummyContext());

    // Should return empty input errors
    assertEquals(3, result.size());
    assertEquals(VectorOrError.EMPTY_INPUT_ERROR, result.get(0));
    assertEquals(VectorOrError.EMPTY_INPUT_ERROR, result.get(1));
    assertEquals(VectorOrError.EMPTY_INPUT_ERROR, result.get(2));

    // Semaphore should be properly released
    assertEquals(0, semaphore.getUsedPermits());

    // No counters should be incremented (isAck = null for early return)
    assertEquals(0.0, registry.find("test.aimdSuccessfulRequests").counter().count(), 1E-7);
    assertEquals(0.0, registry.find("test.aimdCongestionEvents").counter().count(), 1E-7);

    // Window should not change
    assertEquals(initialCwnd, aimd.getCwnd(), 1e-7);
  }

  @Test
  public void embed_withUseFlexTierFalse_ignoresCongestionSemaphore() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);

    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            metricsFactory,
            Optional.empty(),
            false,
            false); // useFlexTier = false: congestion control should not run
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    AimdCongestionControl aimd = new AimdCongestionControl();
    DynamicSemaphore semaphore = new DynamicSemaphore(aimd);
    voyageClient.setCongestionSemaphore(semaphore);

    List<VectorOrError> result = voyageClient.embed(List.of("test"), dummyContext());

    assertEquals(1, result.size());
    assertTrue(result.getFirst().vector.isPresent());
    // Congestion control is disabled when useFlexTier is false: no acquire, no counters
    assertEquals(0, semaphore.getUsedPermits());
    assertEquals(0.0, registry.find("test.aimdSuccessfulRequests").counter().count(), 1E-7);
    assertEquals(0.0, registry.find("test.aimdCongestionEvents").counter().count(), 1E-7);
  }

  @Test
  public void renewHttpClientIfStale_beforeInterval_keepsInjectedClient() throws Exception {
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    voyageClient.renewHttpClientIfStaleForTesting();
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, never()).shutdown();
  }

  @Test
  public void renewHttpClientIfStale_afterTenMinuteInterval_replacesHttpClient() throws Exception {
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    Field epochField = VoyageClient.class.getDeclaredField("voyageHttpClientCreatedEpochMs");
    epochField.setAccessible(true);
    epochField.set(voyageClient, System.currentTimeMillis() - Duration.ofMinutes(11).toMillis());
    voyageClient.renewHttpClientIfStaleForTesting();
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertNotSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, timeout(1000)).shutdown();
  }

  @Test
  public void renewHttpClientAfterConnectionFailure_skipsWhenCulpritNoLongerCurrent()
      throws Exception {
    HttpClient mockClient = createMockHttpClient();
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    Field epochField = VoyageClient.class.getDeclaredField("voyageHttpClientCreatedEpochMs");
    epochField.setAccessible(true);
    epochField.set(voyageClient, System.currentTimeMillis() - Duration.ofMinutes(11).toMillis());
    voyageClient.renewHttpClientIfStaleForTesting();
    verify(mockClient, timeout(1000)).shutdown();
    voyageClient.renewHttpClientAfterConnectionFailureForTesting(
        new SSLHandshakeException("stale culprit"), mockClient);
    verify(mockClient, times(1)).shutdown();
  }

  @Test
  public void embed_sslHandshakeException_renewsHttpClientBeforeRethrow() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new SSLHandshakeException("PKIX path validation failed"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertNotSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, timeout(1000)).shutdown();
  }

  @Test
  public void embed_ioExceptionWithSslCause_renewsHttpClient() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("wrapper", new SSLHandshakeException("cert")))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertNotSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, timeout(1000)).shutdown();
  }

  @Test
  public void embed_connectionResetMessage_renewsHttpClient() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("Connection reset"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertNotSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, timeout(1000)).shutdown();
  }

  @Test
  public void embed_genericIoException_doesNotRenewHttpClient() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("downstream parse error"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, never()).shutdown();
  }

  @Test
  public void embed_httpConnectTimeout_renewsHttpClient() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new HttpConnectTimeoutException("connect timed out"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));
    Field httpClientField = VoyageClient.class.getDeclaredField("voyageHttpClient");
    httpClientField.setAccessible(true);
    assertNotSame(mockClient, httpClientField.get(voyageClient));
    verify(mockClient, timeout(1000)).shutdown();
  }

  @Test
  public void embed_ioException_hasHttpIoExceptionReason() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("connection reset"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("hi"), dummyContext()));
    assertEquals(EmbeddingProviderTransientException.Reason.HTTP_IO_EXCEPTION, ex.getReason());
  }

  @Test
  public void embed_timeout_hasHttpTimeoutReason() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new HttpTimeoutException("timed out"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    doReturn(true).when(mockClient).awaitTermination(any(Duration.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("hi"), dummyContext()));
    assertEquals(EmbeddingProviderTransientException.Reason.HTTP_TIMEOUT, ex.getReason());
  }

  @Test
  public void embed_nonOkStatus_hasHttpNonOkStatusReason() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(500).when(mockResponse).statusCode();
    doReturn("Internal Server Error").when(mockResponse).body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    VoyageClient voyageClient =
        createMockedVoyageClient(createDedicatedClusterConfig("token"), mockClient);
    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("hi"), dummyContext()));
    assertEquals(EmbeddingProviderTransientException.Reason.HTTP_NON_OK_STATUS, ex.getReason());
  }

  @Test
  public void embed_tenantCredentialsFailure_hasTenantCredentialsFailureReason() throws Exception {
    HttpClient mockClient = createMockHttpClient();
    // MTM config with no matching tenant credentials
    var config =
        createMtmClusterConfig(Map.of("other_tenant", createTenantCredentials("other-token")));
    VoyageClient voyageClient = createMockedVoyageClient(config, mockClient);
    // Use a database name with a tenant prefix that doesn't match
    EmbeddingRequestContext mtmContext =
        new EmbeddingRequestContext(
            "missing_tenant_dbname",
            "testIndex",
            "testCollection",
            1024,
            VectorAutoEmbedQuantization.FLOAT);
    EmbeddingProviderTransientException ex =
        assertThrows(
            EmbeddingProviderTransientException.class,
            () -> voyageClient.embed(List.of("hi"), mtmContext));
    assertEquals(
        EmbeddingProviderTransientException.Reason.TENANT_CREDENTIALS_FAILURE, ex.getReason());
  }

  @Test
  public void embed_408Status_recordsErrorCode408() throws Exception {
    assertErrorCodeRecorded(httpResponseClient(408, "request timeout"), "http_timeout", "408");
  }

  @Test
  public void embed_429Status_recordsErrorCode429() throws Exception {
    assertErrorCodeRecorded(httpResponseClient(429, "rate limited"), "rate_limit_exceeded", "429");
  }

  @Test
  public void embed_429Status_throwsUserFacingRateLimitException() throws Exception {
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            new MetricsFactory("test", new SimpleMeterRegistry()),
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(
        voyageClient, httpResponseClient(429, "raw voyage internal detail"));

    EmbeddingProviderRateLimitException ex =
        assertThrows(
            EmbeddingProviderRateLimitException.class,
            () -> voyageClient.embed(List.of("hi"), dummyContext()));
    assertTrue(UserFacingException.isUserFacing(ex));
    // Message is user-facing — must not contain the raw provider response body.
    assertEquals("Embedding provider rate limit exceeded, retry later", ex.getMessage());
  }

  @Test
  public void embed_500Status_recordsErrorCode500() throws Exception {
    assertErrorCodeRecorded(httpResponseClient(500, "server error"), "http_non_ok_status", "500");
  }

  @Test
  public void embed_clientTimeout_recordsErrorCode408() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new HttpTimeoutException("client side timeout"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    assertErrorCodeRecorded(mockClient, "http_timeout", "408");
  }

  @Test
  public void embed_ioException_recordsErrorCodeNone() throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    doThrow(new IOException("network error"))
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    assertErrorCodeRecorded(mockClient, "http_io_exception", "none");
  }

  /**
   * Drives a single embed() attempt against {@code mockClient}, expects a transient failure, and
   * asserts the {@code embeddingProviderErrors} counter was incremented exactly once for the given
   * (reason, errorCode) tag pair (with {@code exceptionType} pinned to guard against tag-name
   * regressions).
   */
  private static void assertErrorCodeRecorded(
      HttpClient mockClient, String expectedReason, String expectedErrorCode) {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            VOYAGE_3_LARGE.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hi"), dummyContext()));

    double count =
        registry
            .find("test.embeddingProviderErrors")
            .tags(
                Tags.of(
                    "exceptionType", "EmbeddingProviderTransientException",
                    "reason", expectedReason,
                    "errorCode", expectedErrorCode))
            .counter()
            .count();
    assertEquals(1.0, count, 1E-7);
  }

  /** Mock HttpClient that returns a single response with the given status code and body. */
  private static HttpClient httpResponseClient(int statusCode, String body) throws Exception {
    HttpClient mockClient = mock(HttpClient.class);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(statusCode).when(mockResponse).statusCode();
    doReturn(body).when(mockResponse).body();
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    return mockClient;
  }

  @Test
  public void getOutputDataType_mapsQuantization() {
    assertEquals("float", getOutputDataType(VectorAutoEmbedQuantization.FLOAT));
    assertEquals("int8", getOutputDataType(VectorAutoEmbedQuantization.SCALAR));
    assertEquals("float", getOutputDataType(VectorAutoEmbedQuantization.BINARY));
    assertEquals("binary", getOutputDataType(VectorAutoEmbedQuantization.BINARY_NO_RESCORE));
  }

  @Test
  public void embed_recordsAutoEmbeddingTokenAndRequestCounters() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    EmbeddingModelConfig modelConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            createDedicatedClusterConfig("test-token"));
    VoyageClient voyageClient =
        new VoyageClient(
            modelConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            modelConfig.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, createMockHttpClient());

    voyageClient.embed(List.of("hello"), dummyContext());

    // QUERY tier maps to phase "query"; the mock response reports total_tokens=1.
    Tags tags = Tags.of("provider", "VOYAGE", "canonicalModel", "voyage-3-large", "phase", "query");
    assertEquals(1.0, registry.get("autoEmbedding.tokenUsage").tags(tags).counter().count(), 0.0);
    assertEquals(
        1.0,
        registry
            .get("autoEmbedding.embeddingRequests")
            .tags(tags.and("status", "success"))
            .counter()
            .count(),
        0.0);
  }

  @Test
  public void embed_failedRequest_recordsFailedEmbeddingRequestCounter() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    EmbeddingModelConfig modelConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            createDedicatedClusterConfig("test-token"));
    VoyageClient voyageClient =
        new VoyageClient(
            modelConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            modelConfig.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    HttpClient throwingClient = mock(HttpClient.class);
    doThrow(new HttpTimeoutException("timed out"))
        .when(throwingClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    VoyageClient.injectVoyageClient(voyageClient, throwingClient);

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hello"), dummyContext()));

    Tags tags = Tags.of("provider", "VOYAGE", "canonicalModel", "voyage-3-large", "phase", "query");
    assertEquals(
        1.0,
        registry
            .get("autoEmbedding.embeddingRequests")
            .tags(tags.and("status", "failed").and("errorCode", "408"))
            .counter()
            .count(),
        0.0);
    assertEquals(
        0.0,
        registry
            .get("autoEmbedding.embeddingRequests")
            .tags(tags.and("status", "success"))
            .counter()
            .count(),
        0.0);
  }

  @Test
  public void embed_nonOkStatus_recordsFailedEmbeddingRequestCounterWithHttpCode()
      throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    EmbeddingModelConfig modelConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            createDedicatedClusterConfig("test-token"));
    VoyageClient voyageClient =
        new VoyageClient(
            modelConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            modelConfig.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);
    HttpResponse<String> mockResponse = mock(HttpResponse.class);
    doReturn(500).when(mockResponse).statusCode();
    doReturn("Internal Server Error").when(mockResponse).body();
    HttpClient mockClient = mock(HttpClient.class);
    doReturn(mockResponse)
        .when(mockClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    VoyageClient.injectVoyageClient(voyageClient, mockClient);

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hello"), dummyContext()));

    // The 5xx status is surfaced on the rethrown exception, so the failed series is tagged 500.
    Tags tags = Tags.of("provider", "VOYAGE", "canonicalModel", "voyage-3-large", "phase", "query");
    assertEquals(
        1.0,
        registry
            .get("autoEmbedding.embeddingRequests")
            .tags(tags.and("status", "failed").and("errorCode", "500"))
            .counter()
            .count(),
        0.0);
  }

  @Test
  public void embed_successAndFailure_shareTagKeysOnPrometheusRegistry() throws Exception {
    // Prometheus requires all series of a metric name to share one tag-key set. The success
    // counter registers eagerly (constructor) and a failure lazily adds the status=failed series;
    // if the two carried different keys, the failed registration/scrape would throw. This guards
    // that both series carry the errorCode key (success -> "none"). SimpleMeterRegistry does not
    // enforce this, so the check needs a real PrometheusMeterRegistry.
    PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    MetricsFactory metricsFactory = new MetricsFactory("test", registry);
    EmbeddingModelConfig modelConfig =
        EmbeddingModelConfig.create(
            "voyage-3-large",
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            createDedicatedClusterConfig("test-token"));
    VoyageClient voyageClient =
        new VoyageClient(
            modelConfig,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            modelConfig.query(),
            metricsFactory,
            Optional.empty(),
            false,
            false);

    VoyageClient.injectVoyageClient(voyageClient, createMockHttpClient());
    voyageClient.embed(List.of("hello"), dummyContext());

    HttpClient throwingClient = mock(HttpClient.class);
    doThrow(new HttpTimeoutException("timed out"))
        .when(throwingClient)
        .send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
    VoyageClient.injectVoyageClient(voyageClient, throwingClient);
    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("hello"), dummyContext()));

    // Scrape succeeds (no uniform-tag-key violation) and exposes both series.
    String scrape = registry.scrape();
    assertTrue(scrape.contains("status=\"success\""));
    assertTrue(scrape.contains("status=\"failed\""));
    assertTrue(scrape.contains("errorCode=\"none\""));
    assertTrue(scrape.contains("errorCode=\"408\""));
  }

  @Test
  public void embed_inferenceScopeChanges_tagsLatencyWithCurrentScope() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.QUERY,
            withInferenceScope(VOYAGE_3_LARGE.query(), new InferenceScope("ANY", "EU")),
            new MetricsFactory("test", registry),
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, httpResponseClient(200, ONE_EMBEDDING_RESPONSE));

    voyageClient.embed(List.of("test"), dummyContext());
    voyageClient.embed(List.of("test"), dummyContext());
    voyageClient.updateConfig(
        withInferenceScope(VOYAGE_3_LARGE.query(), new InferenceScope("ANY", "US")));
    voyageClient.embed(List.of("test"), dummyContext());

    assertEquals(
        2,
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags("inferenceCloud", "ANY", "inferenceGeography", "EU")
            .summary()
            .count());
    assertEquals(
        1,
        registry
            .find("test.embeddingRequestLatencySeconds")
            .tags("inferenceCloud", "ANY", "inferenceGeography", "US")
            .summary()
            .count());
  }

  @Test
  public void embed_failureWithoutInferenceScope_tagsProviderErrorUnknown() throws Exception {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    VoyageClient voyageClient =
        new VoyageClient(
            VOYAGE_3_LARGE,
            EmbeddingServiceConfig.ServiceTier.COLLECTION_SCAN,
            VOYAGE_3_LARGE.collectionScan(),
            new MetricsFactory("test", registry),
            Optional.empty(),
            false,
            false);
    VoyageClient.injectVoyageClient(voyageClient, httpResponseClient(400, "some error occurred"));

    assertThrows(
        EmbeddingProviderTransientException.class,
        () -> voyageClient.embed(List.of("invalid input"), dummyContext()));

    assertEquals(
        1.0,
        registry
            .find("test.embeddingProviderErrors")
            .tags("inferenceCloud", "UNKNOWN", "inferenceGeography", "UNKNOWN")
            .counter()
            .count(),
        1E-7);
  }

  private static final String ONE_EMBEDDING_RESPONSE =
      "{\"object\":\"list\",\"data\":[{\"object\":\"embedding\","
          + "\"embedding\":\"AKBEPACgSbw=\",\"index\":0}],\"model\":\"voyage-3-large\","
          + "\"usage\":{\"total_tokens\":1}}";

  private static ConsolidatedWorkloadParams withInferenceScope(
      ConsolidatedWorkloadParams params, InferenceScope inferenceScope) {
    return new ConsolidatedWorkloadParams(
        params.modelConfig(),
        params.errorHandlingConfig(),
        params.credentials(),
        params.providerEndpoint(),
        params.rpsPerProvider(),
        params.tenantCredentials(),
        params.perTenantCredentials(),
        params.isDedicatedCluster(),
        inferenceScope);
  }
}
