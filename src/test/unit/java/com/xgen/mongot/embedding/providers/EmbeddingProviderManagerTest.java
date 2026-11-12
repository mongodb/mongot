package com.xgen.mongot.embedding.providers;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig.ServiceTier.CHANGE_STREAM;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.embedding.EmbeddingRequestContext;
import com.xgen.mongot.embedding.VectorOrError;
import com.xgen.mongot.embedding.exceptions.EmbeddingProviderTransientException;
import com.xgen.mongot.embedding.providers.clients.ClientInterface;
import com.xgen.mongot.embedding.providers.clients.EmbeddingClientFactory;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig;
import com.xgen.mongot.embedding.providers.congestion.DynamicSemaphore;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.DeploymentEnvironment;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.NamedScheduledExecutorService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.After;
import org.junit.Test;

public class EmbeddingProviderManagerTest {

  private interface Embedder {
    List<VectorOrError> embed(List<String> inputs, EmbeddingRequestContext context);
  }

  private static final Duration ATTEMPT_DEADLINE = Duration.ofMillis(100);

  private static final EmbeddingServiceConfig.EmbeddingConfig VOYAGE_CONFIG =
      new EmbeddingServiceConfig.EmbeddingConfig(
          Optional.empty(),
          new EmbeddingServiceConfig.VoyageModelConfig(
              Optional.of(1024),
              Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
              Optional.of(100),
              Optional.of(120_000)),
          new EmbeddingServiceConfig.ErrorHandlingConfig(2, 10L, 20L, 0.1),
          new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
              "token123", "2024-10-15T22:32:20.925Z"),
          Optional.empty(),
          Optional.empty(),
          Optional.empty(),
          Optional.empty(),
          true,
          Optional.empty(),
          false,
          Optional.empty());

  private final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
  private final NamedScheduledExecutorService executor =
      Executors.fixedSizeThreadScheduledExecutor("test", 4, this.meterRegistry);
  private final CountDownLatch releaseHungCalls = new CountDownLatch(1);

  @After
  public void tearDown() {
    this.releaseHungCalls.countDown();
    Executors.shutdownOrFail(this.executor);
  }

  @Test
  public void embedAsync_callThatNeverReturns_failsWithTransientErrorAfterDeadline()
      throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    EmbeddingProviderManager manager =
        createManager(
            (inputs, context) -> {
              attempts.incrementAndGet();
              awaitInterruptibly(this.releaseHungCalls);
              return List.of();
            });

    var future = manager.embedAsync(List.of("a"), CHANGE_STREAM, context());

    ExecutionException thrown =
        assertThrows(ExecutionException.class, () -> future.get(10, TimeUnit.SECONDS));
    assertThat(thrown).hasCauseThat().isInstanceOf(EmbeddingProviderTransientException.class);
    assertThat(((EmbeddingProviderTransientException) thrown.getCause()).getReason())
        .isEqualTo(EmbeddingProviderTransientException.Reason.HTTP_TIMEOUT);
    // Initial attempt plus the configured retries.
    assertThat(attempts.get()).isEqualTo(3);
    assertThat(
            this.meterRegistry.find("test.attemptDeadlineExceeded").counters().stream()
                .mapToDouble(c -> c.count())
                .sum())
        .isEqualTo(3.0);
  }

  @Test
  public void embedAsync_firstCallHangs_retrySucceedsWithoutRestart() throws Exception {
    AtomicInteger attempts = new AtomicInteger();
    EmbeddingProviderManager manager =
        createManager(
            (inputs, context) -> {
              if (attempts.incrementAndGet() == 1) {
                awaitInterruptibly(this.releaseHungCalls);
              }
              return List.of(VectorOrError.EMPTY_INPUT_ERROR);
            });

    List<VectorOrError> result =
        manager.embedAsync(List.of("a"), CHANGE_STREAM, context()).get(10, TimeUnit.SECONDS);

    assertThat(result).containsExactly(VectorOrError.EMPTY_INPUT_ERROR);
    assertThat(attempts.get()).isEqualTo(2);
  }

  private EmbeddingProviderManager createManager(Embedder embedder) {
    EmbeddingClientFactory factory =
        new EmbeddingClientFactory(this.meterRegistry, DeploymentEnvironment.TEST) {
          @Override
          public ClientInterface createEmbeddingClient(
              EmbeddingModelConfig modelConfig,
              EmbeddingServiceConfig.ServiceTier tier,
              EmbeddingModelConfig.ConsolidatedWorkloadParams params,
              Optional<DynamicSemaphore> semaphore) {
            return new ClientInterface() {
              @Override
              public List<VectorOrError> embed(
                  List<String> inputs, EmbeddingRequestContext context) {
                return embedder.embed(inputs, context);
              }

              @Override
              public void updateConfig(EmbeddingModelConfig.ConsolidatedWorkloadParams params) {}
            };
          }
        };
    return new EmbeddingProviderManager(
        EmbeddingModelConfig.create(
            "voyage-3-large", EmbeddingServiceConfig.EmbeddingProvider.VOYAGE, VOYAGE_CONFIG),
        factory,
        this.executor,
        new MetricsFactory("test", this.meterRegistry),
        Optional.empty(),
        Optional.empty(),
        ATTEMPT_DEADLINE);
  }

  /** Parks until released, translating interrupts as VoyageClient does for a blocked send(). */
  private static void awaitInterruptibly(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new EmbeddingProviderTransientException(
          e, EmbeddingProviderTransientException.Reason.THREAD_INTERRUPTED);
    }
  }

  private static EmbeddingRequestContext context() {
    return new EmbeddingRequestContext(
        "testdb", "testIndex", "testCollection", 1024, VectorAutoEmbedQuantization.FLOAT);
  }
}
