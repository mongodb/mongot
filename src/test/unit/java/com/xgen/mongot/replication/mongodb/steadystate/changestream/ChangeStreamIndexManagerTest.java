package com.xgen.mongot.replication.mongodb.steadystate.changestream;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_DEFINITION;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_GENERATION_ID;
import static com.xgen.testing.mongot.replication.mongodb.ChangeStreamUtils.POST_BATCH_RESUME_TOKEN;
import static com.xgen.testing.mongot.replication.mongodb.ChangeStreamUtils.toRawBsonDocuments;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.common.base.Supplier;
import com.google.common.collect.Lists;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.OperationType;
import com.mongodb.client.model.changestream.UpdateDescription;
import com.xgen.mongot.index.DocumentEvent;
import com.xgen.mongot.index.DocumentMetadata;
import com.xgen.mongot.index.ExceededLimitsException;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.ViewDefinition;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamBatch;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamDocumentUtils.ChangeStreamEventCheckException;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamMongoClient;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamPartition;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamResumeInfo;
import com.xgen.mongot.replication.mongodb.common.DecodingWorkScheduler;
import com.xgen.mongot.replication.mongodb.common.DocumentIndexer;
import com.xgen.mongot.replication.mongodb.common.IndexCommitUserData;
import com.xgen.mongot.replication.mongodb.common.IndexingWorkScheduler;
import com.xgen.mongot.replication.mongodb.common.IndexingWorkSchedulerFactory;
import com.xgen.mongot.replication.mongodb.common.PartitionedChangeStreamClient;
import com.xgen.mongot.replication.mongodb.common.PartitionedChangeStreamProgressTracker;
import com.xgen.mongot.replication.mongodb.common.ResumeTokenUtils;
import com.xgen.mongot.replication.mongodb.common.SteadyStateException;
import com.xgen.mongot.replication.mongodb.common.SteadyStateException.Type;
import com.xgen.mongot.replication.mongodb.steadystate.changestream.ChangeStreamIndexManager.BatchInfo;
import com.xgen.mongot.replication.mongodb.steadystate.changestream.ChangeStreamIndexManager.DocumentMetricsUpdater;
import com.xgen.mongot.util.Condition;
import com.xgen.mongot.util.FutureUtils;
import com.xgen.mongot.util.mongodb.BatchMongoClient;
import com.xgen.mongot.util.regex.RegexInterruptedException;
import com.xgen.mongot.util.regex.RegexLimitExceededException;
import com.xgen.testing.mongot.index.IndexMetricsUpdaterBuilder;
import com.xgen.testing.mongot.index.version.GenerationIdBuilder;
import com.xgen.testing.mongot.mock.index.IndexMetricsSupplier;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import com.xgen.testing.mongot.replication.mongodb.ChangeStreamUtils;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.RawBsonDocument;
import org.junit.Assert;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

@RunWith(Enclosed.class)
public class ChangeStreamIndexManagerTest {

  private enum TestParameter {
    DECODING_SCHEDULER
  }

  private static final IndexMetricsUpdater IGNORE_METRICS =
      IndexMetricsUpdaterBuilder.builder()
          .metricsFactory(SearchIndex.mockMetricsFactory())
          .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
          .build();

  private static final DocumentMetricsUpdater NOOP_DOCUMENT_METRICS_UPDATER = batch -> {};

  private static final Timer NOOP_TIMER =
      Timer.builder("dummy").register(new SimpleMeterRegistry());

  @RunWith(Parameterized.class)
  public static class SharedTests {

    @Test
    public void indexBatch_regexLimit_translatesWithoutAdvancingResumeInfo() throws Exception {
      assertRegexFailureTranslation(
          new RegexLimitExceededException(), Type.ANALYSIS_LIMIT_EXCEEDED);
    }

    @Test
    public void indexBatch_regexInterrupted_translatesToShutdown() throws Exception {
      assertRegexFailureTranslation(new RegexInterruptedException(), Type.SHUT_DOWN);
    }

    private void assertRegexFailureTranslation(RuntimeException failure, Type expectedType)
        throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.failedFuture(failure));
      AtomicReference<ChangeStreamResumeInfo> resumeInfo = new AtomicReference<>();
      // Shutdown must interrupt the real Thread, not a Mockito spy with copied Thread state.
      var decodingScheduler = DecodingWorkScheduler.create(2, new SimpleMeterRegistry());
      ChangeStreamIndexManager manager =
          ChangeStreamManager.indexManagerFactoryWithDecodingScheduler(decodingScheduler)
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfo::set,
                  IGNORE_METRICS,
                  new CompletableFuture<>(),
                  GenerationIdBuilder.create(),
                  Optional.empty());
      try {
        var future =
            manager.indexBatch(
                    new ChangeStreamBatch(
                        List.of(), POST_BATCH_RESUME_TOKEN, Optional.of(new BsonTimestamp())),
                    NOOP_DOCUMENT_METRICS_UPDATER,
                    NOOP_TIMER)
                .indexingFuture;

        var exception =
            Assert.assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));

        assertThat(exception.getCause()).isInstanceOf(SteadyStateException.class);
        assertThat(((SteadyStateException) exception.getCause()).getType()).isEqualTo(expectedType);
        assertThat(resumeInfo.get()).isNull();
      } finally {
        try {
          manager.shutdown().get(5, TimeUnit.SECONDS);
        } finally {
          decodingScheduler.shutdown().get(5, TimeUnit.SECONDS);
        }
      }
    }

    @Parameters(name = "{0}")
    public static List<TestParameter> params() {
      return List.of(TestParameter.DECODING_SCHEDULER);
    }

    @Parameter() public TestParameter testParameter;

    private Optional<DecodingWorkScheduler> decodingScheduler;

    private ChangeStreamIndexManagerFactory getChangeStreamIndexManagerFactory() {
      var scheduler = spy(DecodingWorkScheduler.create(2, new SimpleMeterRegistry()));
      this.decodingScheduler = Optional.of(scheduler);
      return ChangeStreamManager.indexManagerFactoryWithDecodingScheduler(scheduler);
    }

    @Test
    public void testEmptyBatchEnqueuesIndexingButUpdatesResumeInfoAndCompletesFuture()
        throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      DocumentIndexer indexer = indexer();

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      Collections.emptyList(),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      verifyNoMoreInteractions(indexer);
      indexFuture.get(300, TimeUnit.MILLISECONDS);
      assertTrue(indexFuture.isDone());
      Assert.assertFalse(indexFuture.isCompletedExceptionally());
      Assert.assertFalse(future.isDone());

      Assert.assertEquals(ChangeStreamUtils.POST_BATCH_RESUME_INFO, resumeInfoReference.get());
      Assert.assertEquals(
          ResumeTokenUtils.opTimeFromResumeToken(resumeInfoReference.get().getResumeToken())
              .getValue(),
          metricsUpdater
              .getIndexingMetricsUpdater()
              .getMetricsFactory()
              .get("replicationOpTime")
              .gauge()
              .value(),
          0);
    }

    private static final ChangeStreamPartition PARTITION_0 = new ChangeStreamPartition(0, 2);
    private static final ChangeStreamPartition PARTITION_1 = new ChangeStreamPartition(1, 2);
    private static final BsonDocument SEED_TOKEN = ChangeStreamUtils.POST_BATCH_RESUME_TOKEN;

    private static PartitionedChangeStreamProgressTracker twoPartitionTracker() {
      return new PartitionedChangeStreamProgressTracker(
          Map.of(PARTITION_0, SEED_TOKEN, PARTITION_1, SEED_TOKEN));
    }

    private static ChangeStreamBatch emptyBatch(
        ChangeStreamPartition partition, BsonDocument postBatchResumeToken) {
      return new ChangeStreamBatch(
          Collections.emptyList(),
          postBatchResumeToken,
          Optional.of(new BsonTimestamp()),
          Optional.of(partition));
    }

    /** Captures each scheduled batch's commit data; readable from the test thread. */
    private static IndexingWorkScheduler capturingScheduler(
        List<Optional<IndexCommitUserData>> committed, CompletableFuture<Void> schedulerFuture) {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                // Batches with no safe position schedule with empty commit data.
                committed.add(invocation.<Optional<IndexCommitUserData>>getArgument(5));
                return schedulerFuture;
              });
      return scheduler;
    }

    /**
     * Waits for {@link #capturingScheduler} to record a scheduled batch. Mockito registers an
     * invocation before running its stubbing answer, so a {@code timeout()} verification can return
     * before the answer has captured the commit data; reading the captured list directly races
     * (CLOUDP-460171).
     */
    private static Optional<IndexCommitUserData> awaitCapturedCommitData(
        List<Optional<IndexCommitUserData>> committed) throws InterruptedException {
      long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
      while (committed.isEmpty() && System.nanoTime() < deadline) {
        Thread.sleep(10);
      }
      return committed.stream()
          .findFirst()
          .orElseThrow(() -> new AssertionError("timed out waiting for the batch to be scheduled"));
    }

    private ChangeStreamIndexManager partitionedManager(
        IndexingWorkScheduler scheduler,
        AtomicReference<ChangeStreamResumeInfo> resumeInfoReference,
        Optional<PartitionedChangeStreamProgressTracker> tracker) {
      return getChangeStreamIndexManagerFactory()
          .create(
              MOCK_INDEX_DEFINITION,
              scheduler,
              indexer(),
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              resumeInfoReference::set,
              IGNORE_METRICS,
              new CompletableFuture<>(),
              GenerationIdBuilder.create(),
              tracker);
    }

    @Test
    public void indexBatch_partitionedBatch_acksOnlyAfterIndexingCompletes() throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      CompletableFuture<Void> schedulerFuture = new CompletableFuture<>();
      IndexingWorkScheduler scheduler = capturingScheduler(committed, schedulerFuture);
      var tracker = twoPartitionTracker();
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, new AtomicReference<>(), Optional.of(tracker));
      var partitionToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(2, 0));

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  emptyBatch(PARTITION_1, partitionToken),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;
      verify(scheduler, timeout(1000)).schedule(any(), any(), any(), any(), any(), any(), any());

      // Scheduled but not yet indexed: nothing is confirmed past the seed positions.
      Assert.assertEquals(
          Map.of(PARTITION_0, SEED_TOKEN, PARTITION_1, SEED_TOKEN), tracker.snapshot());
      IndexCommitUserData commitData = awaitCapturedCommitData(committed).orElseThrow();
      Assert.assertEquals(SEED_TOKEN, commitData.resumeInfo().orElseThrow().getResumeToken());

      schedulerFuture.complete(null);
      indexFuture.get(300, TimeUnit.MILLISECONDS);

      Assert.assertEquals(partitionToken, tracker.snapshot().get(PARTITION_1));
      Assert.assertEquals(SEED_TOKEN, tracker.snapshot().get(PARTITION_0));
    }

    @Test
    public void indexBatch_partitionsAtDifferentPositions_commitsMinimumPosition()
        throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      IndexingWorkScheduler scheduler =
          capturingScheduler(committed, CompletableFuture.completedFuture(null));
      var tracker = twoPartitionTracker();
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, new AtomicReference<>(), Optional.of(tracker));
      var aheadToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(5, 0));
      var behindToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(3, 0));

      // Partition 1 indexes and advances first; partition 0 then commits.
      manager
          .indexBatch(
              emptyBatch(PARTITION_1, aheadToken), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);
      manager
          .indexBatch(
              emptyBatch(PARTITION_0, behindToken), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);

      // The checkpoint is the minimum: partition 0 had not confirmed past the seed when the
      // second batch was scheduled, even though partition 1 is ahead.
      IndexCommitUserData secondCommit = committed.get(1).orElseThrow();
      Assert.assertEquals(SEED_TOKEN, secondCommit.resumeInfo().orElseThrow().getResumeToken());

      // Both acked: each partition at its own position, not the seed.
      Assert.assertEquals(
          Map.of(PARTITION_0, behindToken, PARTITION_1, aheadToken), tracker.snapshot());

      // A third batch commits the minimum of the two advanced positions (3, not the seed and not
      // 5) — which a "commit the seed" or "commit one partition's token" implementation can't.
      manager
          .indexBatch(
              emptyBatch(PARTITION_1, ChangeStreamUtils.resumeToken(new BsonTimestamp(7, 0))),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);
      IndexCommitUserData thirdCommit = committed.get(2).orElseThrow();
      Assert.assertEquals(behindToken, thirdCommit.resumeInfo().orElseThrow().getResumeToken());
    }

    @Test
    public void indexBatch_partitionedBatchIndexed_reportsLowWaterMarkNotPartitionToken()
        throws Exception {
      IndexingWorkScheduler scheduler =
          capturingScheduler(
              Collections.synchronizedList(new ArrayList<>()),
              CompletableFuture.completedFuture(null));
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, resumeInfoReference, Optional.of(twoPartitionTracker()));
      var aheadToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(5, 0));

      manager
          .indexBatch(
              emptyBatch(PARTITION_1, aheadToken), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);

      // Partition 0 is still at the seed, so reporting partition 1's token would skip its
      // events on a transient restart.
      Assert.assertEquals(SEED_TOKEN, resumeInfoReference.get().getResumeToken());

      // Once partition 0 advances, the retry position moves to the new minimum (3, not 5) —
      // proving it tracks the low-water mark rather than staying at the seed.
      var behindToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(3, 0));
      manager
          .indexBatch(
              emptyBatch(PARTITION_0, behindToken), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);
      Assert.assertEquals(behindToken, resumeInfoReference.get().getResumeToken());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void indexBatch_partitionedMixedLifecycleBatch_handlesCheckpointAndLifecycle()
        throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      var scheduler = capturingScheduler(committed, CompletableFuture.completedFuture(null));
      var anchor = ChangeStreamUtils.invalidateResumeToken(new BsonTimestamp(1, 2));
      var tracker =
          new PartitionedChangeStreamProgressTracker(
              Map.of(PARTITION_0, anchor, PARTITION_1, anchor));
      var resumeInfoReference = new AtomicReference<ChangeStreamResumeInfo>();
      var generationId = GenerationIdBuilder.create();
      var decodingScheduler = DecodingWorkScheduler.create(1, new SimpleMeterRegistry());
      var manager =
          ChangeStreamManager.indexManagerFactoryWithDecodingScheduler(decodingScheduler)
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.NAMESPACE,
                  resumeInfoReference::set,
                  IGNORE_METRICS,
                  new CompletableFuture<>(),
                  generationId,
                  Optional.of(tracker));
      var firstDocument = ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION);
      var lastDocument = ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION);
      var rename = ChangeStreamUtils.renameEvent(49);
      var invalidate = ChangeStreamUtils.invalidateEvent(51);
      ChangeStreamMongoClient<SteadyStateException> first = mock(ChangeStreamMongoClient.class);
      ChangeStreamMongoClient<SteadyStateException> last = mock(ChangeStreamMongoClient.class);
      when(first.getNext())
          .thenReturn(
              new ChangeStreamBatch(
                  toRawBsonDocuments(List.of(firstDocument, rename, invalidate)),
                  invalidate.getResumeToken(),
                  Optional.empty()));
      when(last.getNext())
          .thenReturn(
              new ChangeStreamBatch(
                  toRawBsonDocuments(List.of(lastDocument, rename, invalidate)),
                  invalidate.getResumeToken(),
                  Optional.empty()));
      var readers = List.of(first, last);

      try (var client =
          PartitionedChangeStreamClient.resume(
              2,
              anchor,
              mock(BatchMongoClient.class),
              (mongoClient, partition, start) -> readers.get(partition.partitionId()),
              Runnable::run,
              SteadyStateException::wrapIfThrows)) {
        var firstInfo =
            manager.indexBatch(client.getNext(), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);
        firstInfo.indexingFuture.get(5, TimeUnit.SECONDS);

        var finalBatch = client.getNext();
        assertThat(finalBatch.getRawEvents())
            .containsExactlyElementsIn(
                toRawBsonDocuments(List.of(lastDocument, rename, invalidate)))
            .inOrder();
        // The last ordinary event is a safe transient restart position because it precedes the
        // rename and invalidate suffix. The durable commit still uses the low-water mark captured
        // before this batch is acknowledged.
        assertThat(manager.getResumeInfo(finalBatch).orElseThrow().getResumeToken())
            .isEqualTo(lastDocument.getResumeToken());
        var finalInfo = manager.indexBatch(finalBatch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);
        finalInfo.indexingFuture.get(5, TimeUnit.SECONDS);

        assertThat(firstInfo.lifecycleEvent).isEmpty();
        var lifecycle = finalInfo.lifecycleEvent.orElseThrow();
        assertThat(lifecycle.getType()).isEqualTo(Type.RENAMED);
        assertThat(lifecycle.getResumeInfo())
            .isEqualTo(
                ChangeStreamResumeInfo.create(
                    ChangeStreamUtils.OTHER_NAMESPACE, invalidate.getResumeToken()));
        assertThat(tracker.snapshot())
            .containsExactly(PARTITION_0, anchor, PARTITION_1, lastDocument.getResumeToken());
        assertThat(tracker.getLowWaterMark()).isEqualTo(lastDocument.getResumeToken());
        assertThat(resumeInfoReference.get().getResumeToken())
            .isEqualTo(lastDocument.getResumeToken());
        assertThat(committed.get(1).orElseThrow().resumeInfo().orElseThrow().getResumeToken())
            .isEqualTo(anchor);
        var failure =
            Assert.assertThrows(
                ExecutionException.class, () -> manager.lifecycleFuture.get(5, TimeUnit.SECONDS));
        assertThat(failure.getCause()).isSameInstanceAs(lifecycle);
        Assert.assertThrows(IllegalStateException.class, client::getNext);
        verify(first).getNext();
        verify(last).getNext();
      } finally {
        try {
          // Indexing can finish before decoding removes its batch from the scheduler.
          decodingScheduler
              .cancel(generationId, Optional.empty(), SteadyStateException.createShutDown())
              .get(5, TimeUnit.SECONDS);
        } finally {
          decodingScheduler.shutdown().get(5, TimeUnit.SECONDS);
        }
      }
    }

    @Test
    public void indexBatch_partitionedEmptyBatchAfterRename_keepsCheckpointBeforeRename()
        throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      var scheduler = capturingScheduler(committed, CompletableFuture.completedFuture(null));
      var tracker = twoPartitionTracker();
      var resumeInfoReference = new AtomicReference<ChangeStreamResumeInfo>();
      var manager = partitionedManager(scheduler, resumeInfoReference, Optional.of(tracker));
      var firstDocument = ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION);
      var lastDocument = ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION);
      var rename = ChangeStreamUtils.renameEvent(49);
      var invalidate = ChangeStreamUtils.invalidateEvent(51);
      var emptyBatchToken = ChangeStreamUtils.resumeToken(new BsonTimestamp(1, 50));

      // The first reader returns only its documents and stays stopped at rename.
      manager
          .indexBatch(
              new ChangeStreamBatch(
                  toRawBsonDocuments(List.of(firstDocument)),
                  firstDocument.getResumeToken(),
                  Optional.empty(),
                  Optional.of(PARTITION_0)),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER)
          .indexingFuture
          .get(5, TimeUnit.SECONDS);
      var renameInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  toRawBsonDocuments(List.of(lastDocument, rename)),
                  rename.getResumeToken(),
                  Optional.empty(),
                  Optional.of(PARTITION_1)),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);
      renameInfo.indexingFuture.get(5, TimeUnit.SECONDS);
      assertThat(renameInfo.lifecycleEvent).isEmpty();

      var emptyInfo =
          manager.indexBatch(
              emptyBatch(PARTITION_1, emptyBatchToken), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);
      emptyInfo.indexingFuture.get(5, TimeUnit.SECONDS);

      // The final reader advances past rename, but the stopped reader pins the shared checkpoint.
      assertThat(emptyInfo.lifecycleEvent).isEmpty();
      assertThat(tracker.snapshot())
          .containsExactly(
              PARTITION_0, firstDocument.getResumeToken(), PARTITION_1, emptyBatchToken);
      assertThat(resumeInfoReference.get().getResumeToken())
          .isEqualTo(firstDocument.getResumeToken());
      assertThat(committed.get(2).orElseThrow().resumeInfo().orElseThrow().getResumeToken())
          .isEqualTo(firstDocument.getResumeToken());

      var invalidateInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  toRawBsonDocuments(List.of(invalidate)),
                  invalidate.getResumeToken(),
                  Optional.empty(),
                  Optional.of(PARTITION_1)),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);
      invalidateInfo.indexingFuture.get(5, TimeUnit.SECONDS);

      var lifecycle = invalidateInfo.lifecycleEvent.orElseThrow();
      assertThat(lifecycle.getType()).isEqualTo(Type.RENAMED);
      assertThat(lifecycle.getResumeInfo())
          .isEqualTo(
              ChangeStreamResumeInfo.create(
                  ChangeStreamUtils.OTHER_NAMESPACE, invalidate.getResumeToken()));
    }

    @Test
    public void indexBatch_partitionedIndexingFails_doesNotAdvanceConfirmedPosition()
        throws Exception {
      CompletableFuture<Void> schedulerFuture = new CompletableFuture<>();
      IndexingWorkScheduler scheduler =
          capturingScheduler(Collections.synchronizedList(new ArrayList<>()), schedulerFuture);
      var tracker = twoPartitionTracker();
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, new AtomicReference<>(), Optional.of(tracker));

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  emptyBatch(PARTITION_1, ChangeStreamUtils.resumeToken(new BsonTimestamp(2, 0))),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;
      RuntimeException indexingFailure = new RuntimeException("indexing failed");
      schedulerFuture.completeExceptionally(indexingFailure);

      ExecutionException failure =
          Assert.assertThrows(
              ExecutionException.class, () -> indexFuture.get(300, TimeUnit.MILLISECONDS));
      Assert.assertEquals("indexing failed", failure.getCause().getMessage());
      Assert.assertEquals(
          Map.of(PARTITION_0, SEED_TOKEN, PARTITION_1, SEED_TOKEN), tracker.snapshot());
    }

    @Test
    public void indexBatch_partitionedBatchWithoutTracker_commitsSingleReaderResumeInfo()
        throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      IndexingWorkScheduler scheduler =
          capturingScheduler(committed, CompletableFuture.completedFuture(null));
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, new AtomicReference<>(), Optional.empty());
      var token = ChangeStreamUtils.resumeToken(new BsonTimestamp(2, 0));

      manager
          .indexBatch(emptyBatch(PARTITION_1, token), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);

      IndexCommitUserData commitData = committed.get(0).orElseThrow();
      Assert.assertEquals(token, commitData.resumeInfo().orElseThrow().getResumeToken());
    }

    @Test
    public void indexBatch_partitionedAllInvalidatingBatch_doesNotRegisterWithTracker()
        throws Exception {
      List<Optional<IndexCommitUserData>> committed =
          Collections.synchronizedList(new ArrayList<>());
      IndexingWorkScheduler scheduler =
          capturingScheduler(committed, CompletableFuture.completedFuture(null));
      var tracker = twoPartitionTracker();
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      ChangeStreamIndexManager manager =
          partitionedManager(scheduler, resumeInfoReference, Optional.of(tracker));
      ChangeStreamBatch batch =
          new ChangeStreamBatch(
              toRawBsonDocuments(List.of(ChangeStreamUtils.dropEvent(0))),
              ChangeStreamUtils.resumeToken(new BsonTimestamp(2, 0)),
              Optional.of(new BsonTimestamp()),
              Optional.of(PARTITION_1));

      manager
          .indexBatch(batch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER)
          .indexingFuture
          .get(1, TimeUnit.SECONDS);

      // No safe position, so nothing to confirm and no commit data: the drop ends this attempt,
      // and the in-memory resume info must not move to this batch's (unsafe) token.
      Assert.assertEquals(1, committed.size());
      Assert.assertTrue(committed.get(0).isEmpty());
      Assert.assertNull(resumeInfoReference.get());
      Assert.assertEquals(
          Map.of(PARTITION_0, SEED_TOKEN, PARTITION_1, SEED_TOKEN), tracker.snapshot());
    }

    @Test
    public void testBatchEnqueuesIndexingThenUpdatesResumeInfoAndCompletesFuture()
        throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      CompletableFuture<Void> schedulerFuture = new CompletableFuture<>();
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(schedulerFuture);

      DocumentIndexer indexer = indexer();

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          List.of(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
                              ChangeStreamUtils.updateNoDataEvent(2, null),
                              ChangeStreamUtils.updateEventWithEmptyMetadata(
                                  3, null, MOCK_INDEX_DEFINITION))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      Assert.assertThrows(
          TimeoutException.class, () -> indexFuture.get(250, TimeUnit.MILLISECONDS));
      assertNull(resumeInfoReference.get());

      Assert.assertTrue(
          metricsUpdater
              .getIndexingMetricsUpdater()
              .getReplicationOpTimeInfo()
              .snapshot()
              .isEmpty());

      schedulerFuture.complete(null);

      indexFuture.get(5, TimeUnit.SECONDS);
      assertThat(
              metricsUpdater
                  .getIndexingMetricsUpdater()
                  .getMetricsFactory()
                  .get("changeStreamUpdateToDelete")
                  .tag("reason", "missing_full_document")
                  .counter()
                  .count())
          .isEqualTo(1.0);
      assertThat(
              metricsUpdater
                  .getIndexingMetricsUpdater()
                  .getMetricsFactory()
                  .get("changeStreamUpdateToDelete")
                  .tag("reason", "missing_document_id")
                  .counter()
                  .count())
          .isEqualTo(1.0);
      Assert.assertEquals(ChangeStreamUtils.POST_BATCH_RESUME_INFO, resumeInfoReference.get());
      Assert.assertEquals(
          ResumeTokenUtils.opTimeFromResumeToken(resumeInfoReference.get().getResumeToken())
              .getValue(),
          metricsUpdater
              .getIndexingMetricsUpdater()
              .getReplicationOpTimeInfo()
              .snapshotOrThrow()
              .replicationOpTime(),
          0);

      Assert.assertFalse(future.isDone());
    }

    @Test
    public void indexBatch_updateWithoutFullDocumentBeforeRename_marksRecentConversion()
        throws Exception {
      IndexMetricsUpdater metricsUpdater = newMetricsUpdater();
      CompletableFuture<Void> future = new CompletableFuture<>();
      ChangeStreamIndexManager manager = newManager(metricsUpdater, future);
      Assert.assertFalse(
          metricsUpdater
              .getIndexingMetricsUpdater()
              .hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30)));

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          List.of(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
                              ChangeStreamUtils.updateNoDataEvent(2, null),
                              ChangeStreamUtils.renameEvent(3),
                              ChangeStreamUtils.invalidateEvent(4))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      indexFuture.get(5, TimeUnit.SECONDS);
      assertFutureCompletesWithSteadyStateException(future, SteadyStateException.Type.RENAMED);
      Assert.assertTrue(
          metricsUpdater
              .getIndexingMetricsUpdater()
              .hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30)));
    }

    @Test
    public void indexBatch_renameWithoutUpdateMissingFullDocument_doesNotMarkConversion()
        throws Exception {
      IndexMetricsUpdater metricsUpdater = newMetricsUpdater();
      CompletableFuture<Void> future = new CompletableFuture<>();
      ChangeStreamIndexManager manager = newManager(metricsUpdater, future);

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          List.of(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
                              ChangeStreamUtils.renameEvent(2),
                              ChangeStreamUtils.invalidateEvent(3))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      indexFuture.get(5, TimeUnit.SECONDS);
      assertFutureCompletesWithSteadyStateException(future, SteadyStateException.Type.RENAMED);
      Assert.assertFalse(
          metricsUpdater
              .getIndexingMetricsUpdater()
              .hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30)));
    }

    private static IndexMetricsUpdater newMetricsUpdater() {
      return IndexMetricsUpdaterBuilder.builder()
          .metricsFactory(SearchIndex.mockMetricsFactory())
          .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
          .build();
    }

    private ChangeStreamIndexManager newManager(
        IndexMetricsUpdater metricsUpdater, CompletableFuture<Void> lifecycleFuture) {
      return getChangeStreamIndexManagerFactory()
          .create(
              MOCK_INDEX_DEFINITION,
              scheduler(),
              indexer(),
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              ignoreResumeInfo -> {},
              metricsUpdater,
              lifecycleFuture,
              GenerationIdBuilder.create(),
              Optional.empty());
    }

    @Test
    public void testRecordsEventSizesOnDecodingPath() throws Exception {
      // The per-event size metric must be recorded from the decoding task (CLOUDP-353521), not
      // synchronously on the IO/dispatch thread that calls indexBatch. To guard that behavior
      // (rather than merely that recording happens at all), capture the thread each
      // recordDocumentSizeBytes call runs on and assert it is a decoding-executor thread, distinct
      // from the thread that invoked indexBatch. If the recording were done synchronously in
      // indexBatch, it would run on the caller thread here and this test would fail.
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      CompletableFuture<Void> future = new CompletableFuture<>();

      DocumentIndexer indexer = indexer();

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater realUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();
      var spyIndexingMetricsUpdater = spy(realUpdater.getIndexingMetricsUpdater());
      IndexMetricsUpdater metricsUpdater = spy(realUpdater);
      doReturn(spyIndexingMetricsUpdater).when(metricsUpdater).getIndexingMetricsUpdater();

      // Record the thread that each recordDocumentSizeBytes call runs on (still exercising the real
      // recording logic).
      List<String> recordingThreads = Collections.synchronizedList(new ArrayList<>());
      doAnswer(
              invocation -> {
                recordingThreads.add(Thread.currentThread().getName());
                return invocation.callRealMethod();
              })
          .when(spyIndexingMetricsUpdater)
          .recordDocumentSizeBytes(anyInt());

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfo -> {},
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      List<ChangeStreamDocument<RawBsonDocument>> events =
          Arrays.asList(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION));

      String indexBatchThread = Thread.currentThread().getName();
      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(events),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      indexFuture.get(5, TimeUnit.SECONDS);

      // One recording per raw event in the batch, performed on the decoding task.
      verify(spyIndexingMetricsUpdater, timeout(5000).times(events.size()))
          .recordDocumentSizeBytes(anyInt());

      // Every recording ran on a decoding-executor thread, not the thread that called indexBatch.
      assertEquals(events.size(), recordingThreads.size());
      for (String recordingThread : recordingThreads) {
        assertNotEquals(
            "event size metric was recorded on the indexBatch (IO/dispatch) thread",
            indexBatchThread,
            recordingThread);
        assertTrue(
            "expected event size metric to be recorded on a decoding thread but was "
                + recordingThread,
            recordingThread.contains("decoding"));
      }
    }

    @Test
    public void testExceptionalBatchIndexingFailsIndexingFuture() throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.failedFuture(new RuntimeException()));

      DocumentIndexer indexer = indexer();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          Collections.singletonList(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      FutureUtils.swallowedFuture(indexFuture).get();
      Assert.assertFalse(future.isDone());
    }

    @Test
    public void testRenameBatchNoInvalidateUsesPriorEventsResumeInfo() throws Exception {
      ChangeStreamDocument<RawBsonDocument> insertEvent =
          ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION);
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Arrays.asList(insertEvent, ChangeStreamUtils.renameEvent(1)),
          Optional.of(insertEvent.getResumeToken()));
    }

    @Test
    public void testRenameBatchNoInvalidateNoPriorEventDoesNotUpdateResumeInfo() throws Exception {
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Collections.singletonList(ChangeStreamUtils.renameEvent(0)), Optional.empty());
    }

    @Test
    public void testDropBatchNoInvalidateUsesPriorEventsResumeInfo() throws Exception {
      ChangeStreamDocument<RawBsonDocument> insertEvent =
          ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION);
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Arrays.asList(insertEvent, ChangeStreamUtils.dropEvent(1)),
          Optional.of(insertEvent.getResumeToken()));
    }

    @Test
    public void testDropBatchNoInvalidateNoPriorEventDoesNotUpdateResumeInfo() throws Exception {
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Collections.singletonList(ChangeStreamUtils.dropEvent(0)), Optional.empty());
    }

    @Test
    public void testDropDatabaseBatchNoInvalidateUsesPriorEventsResumeInfo() throws Exception {
      ChangeStreamDocument<RawBsonDocument> insertEvent =
          ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION);
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Arrays.asList(insertEvent, ChangeStreamUtils.dropDatabaseEvent(1)),
          Optional.of(insertEvent.getResumeToken()));
    }

    @Test
    public void testDropDatabaseBatchNoInvalidateNoPriorEventDoesNotUpdateResumeInfo()
        throws Exception {
      testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
          Collections.singletonList(ChangeStreamUtils.dropDatabaseEvent(0)), Optional.empty());
    }

    @Test
    public void testShutDownCompletesFutureAndDoesNotEnqueueNextBatch() {
      CompletableFuture<Void> future = new CompletableFuture<>();
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.cancel(any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  ignoredResumeInfo -> {},
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> shutdownFuture = manager.shutdown();

      assertTrue(shutdownFuture.isDone());
      Assert.assertFalse(shutdownFuture.isCompletedExceptionally());
      assertTrue(future.isCompletedExceptionally());
      assertFutureCompletesWithSteadyStateException(future, SteadyStateException.Type.SHUT_DOWN);

      // Offering a batch after shutting down should ignore the batch.
      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          Collections.singletonList(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      verify(scheduler, never()).schedule(any(), any(), any(), any(), any(), any(), any());
      this.decodingScheduler.ifPresent(
          ds -> verify(ds, never()).schedule(any(), any(), any(), any(), any(), any()));
      assertFutureCompletesWithSteadyStateException(
          indexFuture, SteadyStateException.Type.SHUT_DOWN);
    }

    @Test
    public void testShutDownCompletesOnlyAfterInFlightBatchesAreProcessed() {
      CompletableFuture<Void> future = new CompletableFuture<>();
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);

      CompletableFuture<Void> inFlightBatchFuture = new CompletableFuture<>();
      when(scheduler.cancel(any(), any(), any())).thenReturn(inFlightBatchFuture);

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  ignoreResumeInfo -> {},
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> shutdownFuture = manager.shutdown();

      // check that manager is not shut down while batches are processing
      assertFalse(shutdownFuture.isDone());

      // complete processing and check that manager is shut down
      inFlightBatchFuture.complete(null);
      assertTrue(shutdownFuture.isDone());
    }

    @Test
    public void testShutDownDuringIndexingCompletesShutdownFutureWhenDone() throws Exception {
      IndexingWorkScheduler scheduler = scheduler();
      CompletableFuture<Void> future = new CompletableFuture<>();

      CountDownLatch finishIndexing = new CountDownLatch(1);
      Answer<Void> hang =
          invocation -> {
            finishIndexing.await();
            return null;
          };

      DocumentIndexer indexer = indexer();
      doAnswer(hang).when(indexer).indexDocumentEvent(any());

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  ignoreResumeInfo -> {},
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          Collections.singletonList(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      // Ensure schedule is called before shutting down the manager. Needed for async decoding flow.
      this.decodingScheduler.ifPresent(
          ds ->
              verify(ds, timeout(5000).times(1))
                  .schedule(any(), any(), any(), any(), any(), any()));
      testScheduleCallsWithTimeout(scheduler, 1, 5000);

      // Shut down the manager. The future should not complete until after indexing completes.
      CompletableFuture<Void> shutdownFuture = manager.shutdown();

      Assert.assertThrows(
          TimeoutException.class, () -> indexFuture.get(250, TimeUnit.MILLISECONDS));
      Assert.assertTrue(
          metricsUpdater
              .getIndexingMetricsUpdater()
              .getReplicationOpTimeInfo()
              .snapshot()
              .isEmpty());
      Assert.assertFalse(shutdownFuture.isDone());
      Assert.assertFalse(future.isDone());

      finishIndexing.countDown();
      indexFuture.get(5, TimeUnit.SECONDS);

      // Shutdown future should complete successfully.
      shutdownFuture.get(5, TimeUnit.SECONDS);

      // Future should complete with a SHUT_DOWN SteadyStateException.
      assertFutureCompletesWithSteadyStateException(future, SteadyStateException.Type.SHUT_DOWN);
    }

    private static void assertFutureCompletesWithSteadyStateException(
        CompletableFuture<Void> future, SteadyStateException.Type type) {
      ExecutionException executionException =
          Assert.assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
      assertThat(executionException.getCause()).isInstanceOf(SteadyStateException.class);
      Assert.assertSame(type, ((SteadyStateException) executionException.getCause()).getType());
    }

    private void testInvalidatingEventSplitBatchProperlyUpdatesResumeToken(
        List<ChangeStreamDocument<RawBsonDocument>> events,
        Optional<BsonDocument> expectedResumeToken)
        throws Exception {
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

      CompletableFuture<Void> future = new CompletableFuture<>();

      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(SearchIndex.mockMetricsFactory())
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler(),
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(events),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      try {
        indexFuture.get(5, TimeUnit.SECONDS);
      } catch (ExecutionException ex) {
        throw new AssertionError("indexFuture completed exceptionally");
      }

      // Ensure that the ChangeStreamResumeInfo was updated properly.
      Assert.assertEquals(
          expectedResumeToken
              .map(
                  resumeToken ->
                      ChangeStreamResumeInfo.create(
                          ChangeStreamUtils.POST_BATCH_RESUME_INFO.getNamespace(), resumeToken))
              .orElse(null),
          resumeInfoReference.get());
    }

    @Test
    public void testHandlesDropEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.dropEvent(1),
              ChangeStreamUtils.invalidateEvent(2));
      testThrowsLifecycleException(events, SteadyStateException.Type.DROPPED);
    }

    /**
     * Our collection may be dropped when a different collection is renamed to our namespace with
     * dropTarget=true, the change-stream event in this case will be a rename and not a drop for the
     * dropped collection! This may happen as a result of an $out stage too:
     * https://docs.mongodb.com/v4.2/reference/operator/aggregation/out/index.html#replace-existing-collection
     */
    @Test
    public void testCollectionDroppedDueToRenameEventHandledAsDrop() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(
                  1, ChangeStreamUtils.OTHER_NAMESPACE, ChangeStreamUtils.NAMESPACE),
              ChangeStreamUtils.invalidateEvent(2));
      testThrowsLifecycleException(events, SteadyStateException.Type.DROPPED);
    }

    @Test
    public void testNonInvalidatingResyncExceptionThrownDueToRenameEventWithNoDestination() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(1, ChangeStreamUtils.OTHER_NAMESPACE, null),
              ChangeStreamUtils.invalidateEvent(2));
      testThrowsLifecycleException(events, Type.NON_INVALIDATING_RESYNC);
    }

    @Test
    public void testHandlesDropDatabaseEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.dropDatabaseEvent(1),
              ChangeStreamUtils.invalidateEvent(2));
      testThrowsLifecycleException(events, SteadyStateException.Type.DROPPED);
    }

    @Test
    public void testHandlesRenameEvent() {

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(1),
              ChangeStreamUtils.invalidateEvent(2));
      var rename = testThrowsLifecycleException(events, SteadyStateException.Type.RENAMED);
      Assert.assertEquals(ChangeStreamUtils.OTHER_NAMESPACE, rename.getResumeInfo().getNamespace());
    }

    @Test
    public void testHandlesRenameEventWithCorrectResumeInfo_3Events() throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      DocumentIndexer indexer = indexer();

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          List.of(
                              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
                              ChangeStreamUtils.renameEvent(1),
                              ChangeStreamUtils.invalidateEvent(2))),
                      ChangeStreamUtils.PRE_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      verifyNoMoreInteractions(indexer);
      indexFuture.get(300, TimeUnit.MILLISECONDS);
      assertTrue(indexFuture.isDone());
      assertTrue(future.isCompletedExceptionally());

      // Should be the resume token of the insert event
      Assert.assertEquals(
          ChangeStreamUtils.resumeToken(new BsonTimestamp(1, 0)),
          resumeInfoReference.get().getResumeToken());
    }

    @Test
    public void testHandlesRenameEventWithCorrectResumeInfo_2Events() throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      DocumentIndexer indexer = indexer();

      var metricsFactory = SearchIndex.mockMetricsFactory();
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer,
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  metricsUpdater,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          List.of(
                              ChangeStreamUtils.renameEvent(1),
                              ChangeStreamUtils.invalidateEvent(2))),
                      ChangeStreamUtils.PRE_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      verifyNoMoreInteractions(indexer);
      indexFuture.get(300, TimeUnit.MILLISECONDS);
      assertTrue(indexFuture.isDone());
      assertTrue(future.isCompletedExceptionally());

      // Should be the resume info before the rename (pre-batch), so empty resume info
      assertNull(resumeInfoReference.get());
    }

    @Test
    public void testHandlesRenameEventNotFollowedByInvalidate() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(1),
              ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION));

      // Lifecycle events at the *middle* of a change stream batch (unexpected) are detected while
      // preparing the batch for indexing. This leads to the indexing future failing exceptionally,
      // which will fail the lifecycle future in ChangeStreamManager exception handling stage.
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesRenameEventSplitFromInvalidate() throws Exception {
      List<RawBsonDocument> events =
          toRawBsonDocuments(
              Arrays.asList(
                  ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
                  ChangeStreamUtils.renameEvent(1)));

      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

      CompletableFuture<Void> future = new CompletableFuture<>();

      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      events,
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      indexFuture.get(5, TimeUnit.SECONDS);

      ChangeStreamDocument<RawBsonDocument> invalidateEvent = ChangeStreamUtils.invalidateEvent(2);
      manager.indexBatch(
          new ChangeStreamBatch(
              toRawBsonDocuments(List.of(invalidateEvent)),
              invalidateEvent.getResumeToken(),
              Optional.of(new BsonTimestamp())),
          NOOP_DOCUMENT_METRICS_UPDATER,
          NOOP_TIMER);

      try {
        future.get(5, TimeUnit.SECONDS);
      } catch (ExecutionException ex) {
        assertThat(ex.getCause()).isInstanceOf(SteadyStateException.class);
        SteadyStateException steady = (SteadyStateException) ex.getCause();
        assertSame(SteadyStateException.Type.RENAMED, steady.getType());
        return;
      }

      throw new AssertionError("Expected an exception of type %s, but nothing was thrown!");
    }

    @Test
    public void testHandlesInvalidateEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.invalidateEvent(1));
      var invalidate = testThrowsLifecycleException(events, SteadyStateException.Type.INVALIDATED);
      Assert.assertEquals(ChangeStreamUtils.NAMESPACE, invalidate.getResumeInfo().getNamespace());
    }

    /**
     * When the work scheduler throws a {@link ExceededLimitsException}, it should be wrapped with
     * an FIELD_EXCEEDED SteadyStateException.
     */
    @Test
    public void testIndexingLimitExceededThrowsExceededSteadyStateException() {
      CompletableFuture<Void> lifecycleFuture = new CompletableFuture<>();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler(),
                  com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer
                      .mockFieldLimitsExceeded(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  ignoreResumeInfo -> {},
                  IGNORE_METRICS,
                  lifecycleFuture,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      Collections.emptyList(),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      var ex =
          Assert.assertThrows(ExecutionException.class, () -> indexFuture.get(5, TimeUnit.SECONDS));
      assertThat(ex.getCause()).isInstanceOf(SteadyStateException.class);
      assertSame(
          SteadyStateException.Type.FIELD_EXCEEDED,
          ((SteadyStateException) ex.getCause()).getType());
    }

    @Test
    public void testHandlesOther() {

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.otherEvent(1));
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void indexBatch_otherBeforeRenameAndInvalidate_requiresResync() {
      var events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.otherEvent(1),
              ChangeStreamUtils.renameEvent(2),
              ChangeStreamUtils.invalidateEvent(3));

      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesOtherOnView() {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, indexDefinition), ChangeStreamUtils.otherEvent(1));
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesInsert() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createInsert(
                  DocumentMetadata.fromOriginalDocument(Optional.of(document)), document)),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesInsertOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(ChangeStreamUtils.insertEvent(0, indexDefinition));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createInsert(
                  DocumentMetadata.fromMetadataNamespace(
                      Optional.of(document), indexDefinition.getIndexId()),
                  document)),
          indexDefinition);
    }

    @Test
    public void testHandlesUpdate() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEvent(
                  0, new UpdateDescription(List.of("a"), null), MOCK_INDEX_DEFINITION));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createUpdate(
                  DocumentMetadata.fromOriginalDocument(Optional.of(document)), document)),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesUpdateOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEvent(
                  0, new UpdateDescription(List.of("a"), null), indexDefinition));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createUpdate(
                  DocumentMetadata.fromMetadataNamespace(
                      Optional.of(document), indexDefinition.getIndexId()),
                  document)),
          indexDefinition);
    }

    @Test
    public void testHandlesUpdateNoData() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateNoDataEvent(0, new UpdateDescription(List.of("a"), null)));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesUpdateNoDataOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateNoDataEvent(0, new UpdateDescription(List.of("a"), null)));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesUpdateWithEmptyMetadata() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEventWithEmptyMetadata(
                  0, new UpdateDescription(List.of("a"), null), MOCK_INDEX_DEFINITION));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesUpdateWithEmptyMetadataOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEventWithEmptyMetadata(
                  0, new UpdateDescription(List.of("a"), null), indexDefinition));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesUpdateWithNoMetadata() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEventWithNoMetadata(
                  0, new UpdateDescription(List.of("a"), null)));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesUpdateWithNoMetadataOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEventWithNoMetadata(
                  0, new UpdateDescription(List.of("a"), null)));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesInsertWithNoMetadata() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(ChangeStreamUtils.insertEventWithNoMetadata(0));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createInsert(
                  DocumentMetadata.fromOriginalDocument(Optional.of(document)), document)),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesInsertWithNoMetadataOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(
                  OperationType.INSERT,
                  0,
                  null,
                  new BsonDocument()
                      .append("_id", new BsonInt32(0))
                      .append("field", new BsonString("test"))));
      var document = events.get(0);
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesInsertWithVirtualDeleteOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(
                  OperationType.INSERT,
                  0,
                  null,
                  new BsonDocument()
                      .append("_id", new BsonInt32(0))
                      .append(
                          indexDefinition.getIndexId().toString(),
                          new BsonDocument()
                              .append("_id", new BsonInt32(0))
                              .append("deleted", new BsonBoolean(true)))));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesUpdateWithVirtualDeleteOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(
                  OperationType.UPDATE,
                  0,
                  null,
                  new BsonDocument()
                      .append("_id", new BsonInt32(0))
                      .append(
                          indexDefinition.getIndexId().toString(),
                          new BsonDocument()
                              .append("_id", new BsonInt32(0))
                              .append("deleted", new BsonBoolean(true)))));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testHandlesReplaceWithVirtualDeleteOnView() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(
                  OperationType.REPLACE,
                  0,
                  null,
                  new BsonDocument()
                      .append("_id", new BsonInt32(0))
                      .append(
                          indexDefinition.getIndexId().toString(),
                          new BsonDocument()
                              .append("_id", new BsonInt32(0))
                              .append("deleted", new BsonBoolean(true)))));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testVirtualDeleteIsIgnoredForLifecycleEvents() throws Exception {

      IndexDefinition indexDefinition =
          SearchIndex.mockDefinitionBuilder()
              .view(ViewDefinition.existing("test", List.of()))
              .build();

      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(
                  OperationType.REPLACE,
                  0,
                  null,
                  new BsonDocument()
                      .append("_id", new BsonInt32(0))
                      .append(
                          indexDefinition.getIndexId().toString(),
                          new BsonDocument()
                              .append("_id", new BsonInt32(0))
                              .append("deleted", new BsonBoolean(true)))));
      var document = events.get(0);

      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(DocumentMetadata.extractId(document.getDocumentKey()))),
          indexDefinition);
    }

    @Test
    public void testFiltersUpdates() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.updateEvent(
                  0, new UpdateDescription(List.of(), null), MOCK_INDEX_DEFINITION));

      // no changes, as our only change does not apply to our index
      testSuccessfulBatch(events, List.of(), MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testFiltersUpdatesWithOthers() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(
                  0, new UpdateDescription(List.of(), null), MOCK_INDEX_DEFINITION));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createInsert(
                  DocumentMetadata.fromOriginalDocument(Optional.of(document)), document)),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesReplace() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(ChangeStreamUtils.replaceEvent(0, MOCK_INDEX_DEFINITION));
      RawBsonDocument document = events.get(0).getFullDocument();
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createUpdate(
                  DocumentMetadata.fromOriginalDocument(Optional.of(document)), document)),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testHandlesDelete() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(ChangeStreamUtils.deleteEvent(0, MOCK_INDEX_DEFINITION));
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(
                  DocumentMetadata.extractId(events.get(0).getDocumentKey()))),
          MOCK_INDEX_DEFINITION);
    }

    @Test
    public void testLastEventPerDocument() throws Exception {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(
                  0, new UpdateDescription(List.of("a"), null), MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.deleteEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(
                  2, new UpdateDescription(List.of(), null), MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(
                  2, new UpdateDescription(List.of(), null), MOCK_INDEX_DEFINITION));
      testSuccessfulBatch(
          events,
          List.of(
              DocumentEvent.createDelete(
                  DocumentMetadata.extractId(events.get(2).getDocumentKey())),
              DocumentEvent.createUpdate(
                  DocumentMetadata.fromOriginalDocument(
                      Optional.of(events.get(1).getFullDocument())),
                  events.get(1).getFullDocument())),
          MOCK_INDEX_DEFINITION);
    }

    private SteadyStateException testThrowsLifecycleException(
        List<ChangeStreamDocument<RawBsonDocument>> events, SteadyStateException.Type expected) {
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

      CompletableFuture<Void> future = new CompletableFuture<>();

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  MOCK_INDEX_DEFINITION,
                  scheduler(),
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      manager.indexBatch(
          new ChangeStreamBatch(
              toRawBsonDocuments(events),
              ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
              Optional.of(new BsonTimestamp())),
          NOOP_DOCUMENT_METRICS_UPDATER,
          NOOP_TIMER);

      ExecutionException ex =
          Assert.assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
      assertTrue(ex.getCause() instanceof SteadyStateException);
      SteadyStateException steady = (SteadyStateException) ex.getCause();
      assertSame(expected, steady.getType());
      return steady;
    }

    private void testSuccessfulBatch(
        List<ChangeStreamDocument<RawBsonDocument>> events,
        List<DocumentEvent> batch,
        IndexDefinition indexDefinition)
        throws Exception {
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

      CompletableFuture<Void> future = new CompletableFuture<>();

      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));

      ChangeStreamIndexManager manager =
          getChangeStreamIndexManagerFactory()
              .create(
                  indexDefinition,
                  scheduler,
                  indexer(),
                  ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
                  resumeInfoReference::set,
                  IGNORE_METRICS,
                  future,
                  GenerationIdBuilder.create(),
                  Optional.empty());

      CompletableFuture<Void> indexFuture =
          manager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(events),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      indexFuture.get(5, TimeUnit.SECONDS);

      verify(scheduler, times(1))
          .schedule(argThat(batch::equals), any(), any(), any(), any(), any(), any());
    }
  }

  @RunWith(Parameterized.class)
  public static class PartitionedLifecycleTests {
    @Parameter public String scenario;

    @Parameter(1)
    public List<ChangeStreamDocument<RawBsonDocument>> boundary;

    @Parameter(2)
    public List<ChangeStreamDocument<RawBsonDocument>> continuation;

    @Parameter(3)
    public Type expectedType;

    @Parameter(4)
    public Optional<ChangeStreamResumeInfo> expectedResumeInfo;

    @Parameter(5)
    public List<Integer> expectedDocumentIds;

    @Parameters(name = "{0}")
    public static List<Object[]> cases() {
      var invalidate = ChangeStreamUtils.invalidateEvent(11);
      var renamed =
          Optional.of(
              ChangeStreamResumeInfo.create(
                  ChangeStreamUtils.OTHER_NAMESPACE, invalidate.getResumeToken()));
      return List.of(
          new Object[] {
            "drop",
            List.of(ChangeStreamUtils.dropEvent(10), invalidate),
            List.of(),
            Type.DROPPED,
            Optional.empty(),
            List.of(0, 1, 2)
          },
          new Object[] {
            "dropDatabase",
            List.of(ChangeStreamUtils.dropDatabaseEvent(10), invalidate),
            List.of(),
            Type.DROPPED,
            Optional.empty(),
            List.of(0, 1, 2)
          },
          new Object[] {
            "renameOverTarget",
            List.of(
                ChangeStreamUtils.renameEvent(
                    10, ChangeStreamUtils.OTHER_NAMESPACE, ChangeStreamUtils.NAMESPACE)),
            List.of(invalidate),
            Type.DROPPED,
            Optional.empty(),
            List.of(0, 1, 2)
          },
          new Object[] {
            "renameMissingDestination",
            List.of(ChangeStreamUtils.renameEvent(10, ChangeStreamUtils.NAMESPACE, null)),
            List.of(invalidate),
            Type.NON_INVALIDATING_RESYNC,
            Optional.empty(),
            List.of(0, 1, 2)
          },
          new Object[] {
            "rename",
            List.of(ChangeStreamUtils.renameEvent(10), invalidate),
            List.of(),
            Type.RENAMED,
            renamed,
            List.of(0, 1, 2)
          },
          new Object[] {
            "otherBeforeRename",
            List.of(ChangeStreamUtils.otherEvent(9), ChangeStreamUtils.renameEvent(10), invalidate),
            List.of(),
            Type.REQUIRES_RESYNC,
            Optional.empty(),
            List.of()
          },
          new Object[] {
            "splitRename",
            List.of(ChangeStreamUtils.renameEvent(10)),
            List.of(invalidate),
            Type.RENAMED,
            renamed,
            List.of(0, 1, 2)
          },
          new Object[] {
            "otherBeforeSplitRename",
            List.of(ChangeStreamUtils.otherEvent(9), ChangeStreamUtils.renameEvent(10)),
            List.of(invalidate),
            Type.REQUIRES_RESYNC,
            Optional.empty(),
            List.of()
          },
          new Object[] {
            "invalidate",
            List.of(invalidate),
            List.of(),
            Type.INVALIDATED,
            Optional.of(
                ChangeStreamResumeInfo.create(
                    ChangeStreamUtils.NAMESPACE, invalidate.getResumeToken())),
            List.of(0, 1, 2)
          });
    }

    @Test(timeout = 30000)
    public void indexBatch_partitionedLifecycle_indexesDocumentsBeforeTypedException()
        throws Exception {
      var lifecycleFuture = new CompletableFuture<Void>();
      var indexed = new ArrayList<DocumentEvent>();
      var scheduled = new LinkedBlockingQueue<CompletableFuture<Void>>();
      var scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenAnswer(
              invocation -> {
                indexed.addAll(invocation.<List<DocumentEvent>>getArgument(0));
                var completion = new CompletableFuture<Void>();
                scheduled.add(completion);
                return completion;
              });
      when(scheduler.cancel(any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      var seed = ChangeStreamUtils.resumeToken(new BsonTimestamp(0, 0));
      var tracker =
          new PartitionedChangeStreamProgressTracker(
              Map.of(
                  new ChangeStreamPartition(0, 3), seed,
                  new ChangeStreamPartition(1, 3), seed,
                  new ChangeStreamPartition(2, 3), seed));
      var generationId = GenerationIdBuilder.create();
      var decodingScheduler = DecodingWorkScheduler.create(1, new SimpleMeterRegistry());
      try (var executor = Executors.newFixedThreadPool(3);
          var client =
              PartitionedChangeStreamClient.resume(
                  3,
                  seed,
                  mock(BatchMongoClient.class),
                  (mongoClient, partition, start) -> reader(partition.partitionId()),
                  executor,
                  SteadyStateException::wrapIfThrows)) {
        var manager =
            ChangeStreamManager.indexManagerFactoryWithDecodingScheduler(decodingScheduler)
                .create(
                    MOCK_INDEX_DEFINITION,
                    scheduler,
                    indexer(),
                    ChangeStreamUtils.NAMESPACE,
                    ignored -> {},
                    IGNORE_METRICS,
                    lifecycleFuture,
                    generationId,
                    Optional.of(tracker));

        var lifecycle = deliverThroughLifecycle(client, manager, scheduled, lifecycleFuture);

        assertThat(lifecycle.getType()).isEqualTo(this.expectedType);
        this.expectedResumeInfo.ifPresent(
            expected -> assertThat(lifecycle.getResumeInfo()).isEqualTo(expected));
        assertThat(
                indexed.stream().map(event -> event.getDocumentId().asInt32().getValue()).toList())
            .containsExactlyElementsIn(this.expectedDocumentIds)
            .inOrder();
        var failure =
            Assert.assertThrows(
                ExecutionException.class, () -> lifecycleFuture.get(5, TimeUnit.SECONDS));
        assertThat(failure.getCause()).isSameInstanceAs(lifecycle);
      } finally {
        try {
          // Indexing can finish before decoding removes its batch from the scheduler.
          decodingScheduler
              .cancel(generationId, Optional.empty(), SteadyStateException.createShutDown())
              .get(5, TimeUnit.SECONDS);
        } finally {
          decodingScheduler.shutdown().get(5, TimeUnit.SECONDS);
        }
      }
    }

    private ChangeStreamMongoClient<SteadyStateException> reader(int partitionId) {
      var events = new ArrayList<ChangeStreamDocument<RawBsonDocument>>();
      events.add(ChangeStreamUtils.insertEvent(partitionId, MOCK_INDEX_DEFINITION));
      events.addAll(this.boundary);
      var remaining = new ArrayDeque<ChangeStreamBatch>();
      remaining.add(batch(events));
      if (!this.continuation.isEmpty()) {
        remaining.add(batch(this.continuation));
      }
      return new ChangeStreamMongoClient<>() {
        @Override
        public ChangeStreamBatch getNext() {
          // Exhaustion fails the test instead of silently replaying a final batch.
          return remaining.remove();
        }

        @Override
        public void close() {}
      };
    }

    private static ChangeStreamBatch batch(List<ChangeStreamDocument<RawBsonDocument>> events) {
      return new ChangeStreamBatch(
          toRawBsonDocuments(events),
          events.getLast().getResumeToken(),
          Optional.of(new BsonTimestamp(1, 20)));
    }

    private static SteadyStateException deliverThroughLifecycle(
        ChangeStreamMongoClient<SteadyStateException> client,
        ChangeStreamIndexManager manager,
        BlockingQueue<CompletableFuture<Void>> scheduled,
        CompletableFuture<Void> lifecycleFuture)
        throws Exception {
      // Stop fetching on a reported lifecycle event or a decoding failure, as the dispatcher does.
      while (true) {
        var info = manager.indexBatch(client.getNext(), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);
        info.indexingFuture.whenComplete(
            (unused, failure) -> {
              if (failure != null) {
                // Decoding can fail before indexing is scheduled; wake the helper in that case.
                scheduled.add(info.indexingFuture);
              }
            });
        var completion = scheduled.poll(5, TimeUnit.SECONDS);
        assertThat(completion).isNotNull();
        assertThat(lifecycleFuture.isDone()).isFalse();
        completion.complete(null);
        try {
          info.indexingFuture.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
          assertThat(failure.getCause()).isInstanceOf(SteadyStateException.class);
          var lifecycle = (SteadyStateException) failure.getCause();
          manager.failLifecycle(lifecycle);
          return lifecycle;
        }
        if (info.lifecycleEvent.isPresent()) {
          return info.lifecycleEvent.get();
        }
        assertThat(lifecycleFuture.isDone()).isFalse();
      }
    }
  }

  @RunWith(Parameterized.class)
  public static class PartitionedOtherEventTests {
    @Parameter public String scenario;

    @Parameter(1)
    public List<ChangeStreamDocument<RawBsonDocument>> events;

    @Parameters(name = "{0}")
    public static List<Object[]> cases() {
      return List.of(
          new Object[] {"onlyEvent", List.of(ChangeStreamUtils.otherEvent(10))},
          new Object[] {
            "trailingEvent",
            List.of(
                ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
                ChangeStreamUtils.otherEvent(10))
          });
    }

    @Test(timeout = 30000)
    @SuppressWarnings("unchecked")
    public void indexBatch_partitionedOtherEvent_requiresResyncWithoutWaitingForOtherReader()
        throws Exception {
      ChangeStreamMongoClient<SteadyStateException> readyReader =
          mock(ChangeStreamMongoClient.class);
      ChangeStreamMongoClient<SteadyStateException> stalledReader =
          mock(ChangeStreamMongoClient.class);
      when(readyReader.getNext())
          .thenReturn(
              new ChangeStreamBatch(
                  toRawBsonDocuments(this.events),
                  this.events.getLast().getResumeToken(),
                  Optional.of(new BsonTimestamp(1, 20))));
      var readers = List.of(readyReader, stalledReader);
      var fetches = new LinkedBlockingQueue<Runnable>();
      var lifecycleFuture = new CompletableFuture<Void>();
      var scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      when(scheduler.cancel(any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));
      var seed = ChangeStreamUtils.resumeToken(new BsonTimestamp(0, 0));
      var tracker =
          new PartitionedChangeStreamProgressTracker(
              Map.of(new ChangeStreamPartition(0, 2), seed, new ChangeStreamPartition(1, 2), seed));
      var generationId = GenerationIdBuilder.create();
      var decodingScheduler = DecodingWorkScheduler.create(1, new SimpleMeterRegistry());
      try (var caller = Executors.newSingleThreadExecutor();
          var client =
              PartitionedChangeStreamClient.resume(
                  2,
                  seed,
                  mock(BatchMongoClient.class),
                  (mongoClient, partition, start) -> readers.get(partition.partitionId()),
                  fetches::add,
                  SteadyStateException::wrapIfThrows)) {
        var manager =
            ChangeStreamManager.indexManagerFactoryWithDecodingScheduler(decodingScheduler)
                .create(
                    MOCK_INDEX_DEFINITION,
                    scheduler,
                    indexer(),
                    ChangeStreamUtils.NAMESPACE,
                    ignored -> {},
                    IGNORE_METRICS,
                    lifecycleFuture,
                    generationId,
                    Optional.of(tracker));
        var next = caller.submit(client::getNext);
        var readyFetch = fetches.poll(5, TimeUnit.SECONDS);
        assertThat(readyFetch).isNotNull();

        // Leave the other partition's fetch queued while delivering the unknown event.
        readyFetch.run();
        var info =
            manager.indexBatch(
                next.get(5, TimeUnit.SECONDS), NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);

        assertThat(info.lifecycleEvent).isEmpty();
        var indexingFailure =
            Assert.assertThrows(
                ExecutionException.class, () -> info.indexingFuture.get(5, TimeUnit.SECONDS));
        assertThat(indexingFailure.getCause()).isInstanceOf(SteadyStateException.class);
        var lifecycle = (SteadyStateException) indexingFailure.getCause();
        assertThat(lifecycle.getType()).isEqualTo(Type.REQUIRES_RESYNC);
        assertThat(lifecycleFuture.isDone()).isFalse();
        // The dispatcher propagates decoding failures to the lifecycle future.
        manager.failLifecycle(lifecycle);
        var failure =
            Assert.assertThrows(
                ExecutionException.class, () -> lifecycleFuture.get(5, TimeUnit.SECONDS));
        assertThat(failure.getCause()).isSameInstanceAs(lifecycle);
        assertThat(tracker.getLowWaterMark()).isEqualTo(seed);
        verify(scheduler, never()).schedule(any(), any(), any(), any(), any(), any(), any());
        verify(stalledReader, never()).getNext();
      } finally {
        try {
          // Indexing can finish before decoding removes its batch from the scheduler.
          decodingScheduler
              .cancel(generationId, Optional.empty(), SteadyStateException.createShutDown())
              .get(5, TimeUnit.SECONDS);
        } finally {
          decodingScheduler.shutdown().get(5, TimeUnit.SECONDS);
        }
      }
    }
  }

  public static class DecodingWorkSchedulerTests {

    @Test
    public void testHandlesRenameEventNotFollowedByInvalidate() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.dataEvent(OperationType.INSERT, 0, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(1),
              ChangeStreamUtils.dataEvent(OperationType.INSERT, 2, null, MOCK_INDEX_DEFINITION));
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesOtherInBatch() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.otherEvent(1),
              ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION));
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void indexBatch_onlyOther_requiresResyncDuringDecoding() {
      testIndexingFutureEndsExceptionally(
          List.of(ChangeStreamUtils.otherEvent(0)), Type.REQUIRES_RESYNC);
    }

    @Test
    public void indexBatch_otherBeforeDropAndInvalidate_requiresResyncDuringDecoding() {
      var events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.otherEvent(1),
              ChangeStreamUtils.dropEvent(2),
              ChangeStreamUtils.invalidateEvent(3));

      testIndexingFutureEndsExceptionally(events, Type.REQUIRES_RESYNC);
    }

    @Test
    public void indexBatch_otherAfterRename_requiresResyncDuringDecoding() {
      var events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(1),
              ChangeStreamUtils.otherEvent(2));

      testIndexingFutureEndsExceptionally(events, Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesInvalidateInBatch() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.invalidateEvent(1),
              ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION));
      testIndexingFutureEndsExceptionally(events, SteadyStateException.Type.REQUIRES_RESYNC);
    }

    @Test
    public void testHandlesDropInBatch() {
      List<ChangeStreamDocument<RawBsonDocument>> events =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.dropEvent(1),
              ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION));
      testIndexingFutureEndsExceptionally(events, Type.DROPPED);
    }

    @Test
    public void testGetIndexableChangeStreamEvents() {
      DecodingExecutorChangeStreamIndexManager indexManager = createDecodingIndexManager();

      List<ChangeStreamDocument<RawBsonDocument>> allIndexable =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.deleteEvent(3, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(4, MOCK_INDEX_DEFINITION));

      {
        var decodedEventsView =
            indexManager.getIndexableChangeStreamEvents(
                ChangeStreamUtils.toRawBsonDocuments(allIndexable), false);

        Assert.assertEquals(allIndexable, decodedEventsView);
      }

      {
        // Split rename at end
        List<ChangeStreamDocument<RawBsonDocument>> renameAtEnd = new ArrayList<>(allIndexable);
        renameAtEnd.add(ChangeStreamUtils.renameEvent(5));

        Assert.assertEquals(
            allIndexable,
            indexManager.getIndexableChangeStreamEvents(
                ChangeStreamUtils.toRawBsonDocuments(renameAtEnd), true));

        Assert.assertEquals(
            List.of(),
            indexManager.getIndexableChangeStreamEvents(
                ChangeStreamUtils.toRawBsonDocuments(List.of(ChangeStreamUtils.invalidateEvent(6))),
                true));
      }

      {
        // RENAME + INVALIDATE at end
        List<ChangeStreamDocument<RawBsonDocument>> renameAtEnd = new ArrayList<>(allIndexable);
        renameAtEnd.addAll(
            List.of(ChangeStreamUtils.renameEvent(5), ChangeStreamUtils.invalidateEvent(6)));

        Assert.assertEquals(
            allIndexable,
            indexManager.getIndexableChangeStreamEvents(
                ChangeStreamUtils.toRawBsonDocuments(renameAtEnd), true));
      }

      {
        // empty list with lifecycle event
        Assert.assertEquals(
            List.of(), indexManager.getIndexableChangeStreamEvents(List.of(), true));
      }

      {
        // empty list without lifecycle event
        Assert.assertEquals(
            List.of(), indexManager.getIndexableChangeStreamEvents(List.of(), false));
      }
    }

    @Test
    public void testGetIndexableChangeStreamEvents_throwsOnOtherEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> otherInMiddle =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.otherEvent(3),
              ChangeStreamUtils.deleteEvent(4, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(5, MOCK_INDEX_DEFINITION));

      testDecodedListViewValidation(otherInMiddle, Type.REQUIRES_RESYNC);
    }

    @Test
    public void testGetIndexableChangeStreamEvents_throwsOnRenameEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> otherInMiddle =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.renameEvent(3),
              ChangeStreamUtils.deleteEvent(4, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(5, MOCK_INDEX_DEFINITION));

      testDecodedListViewValidation(otherInMiddle, Type.REQUIRES_RESYNC);
    }

    @Test
    public void testGetIndexableChangeStreamEvents_throwsOnInvalidateEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> otherInMiddle =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.invalidateEvent(3),
              ChangeStreamUtils.deleteEvent(4, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(5, MOCK_INDEX_DEFINITION));

      testDecodedListViewValidation(otherInMiddle, Type.REQUIRES_RESYNC);
    }

    @Test
    public void testGetIndexableChangeStreamEvents_throwsOnDropEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> otherInMiddle =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.dropEvent(3),
              ChangeStreamUtils.deleteEvent(4, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(5, MOCK_INDEX_DEFINITION));

      testDecodedListViewValidation(otherInMiddle, Type.DROPPED);
    }

    @Test
    public void testGetIndexableChangeStreamEvents_throwsOnDropDatabaseEvent() {
      List<ChangeStreamDocument<RawBsonDocument>> otherInMiddle =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.updateEvent(2, null, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.dropDatabaseEvent(3),
              ChangeStreamUtils.deleteEvent(4, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.replaceEvent(5, MOCK_INDEX_DEFINITION));

      testDecodedListViewValidation(otherInMiddle, Type.DROPPED);
    }

    @Test
    public void testBatchesAreDecodedAndEnqueuedForIndexingInOrder() throws Exception {
      CompletableFuture<Void> future = new CompletableFuture<>();
      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.completedFuture(null));

      var decodingScheduler = spy(DecodingWorkScheduler.create(4, new SimpleMeterRegistry()));

      ChangeStreamIndexManager manager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler,
              indexer(),
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              resumeInfoReference::set,
              IGNORE_METRICS,
              future,
              MOCK_INDEX_GENERATION_ID,
              decodingScheduler);

      var preBatchBarrier = new CountDownLatch(1);
      var postBatchBarrier = new CountDownLatch(1);

      List<ChangeStreamDocument<RawBsonDocument>> firstBatchEvents =
          List.of(
              ChangeStreamUtils.insertEvent(0, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION));

      // Inject pause in getRawEvents() just before async decoding, allowing indexManager to look
      // up for lifecycle events prior to decoding.
      AtomicBoolean blockFirstBatch = new AtomicBoolean(false);
      doAnswer(
              invocation -> {
                blockFirstBatch.set(true);
                return invocation.callRealMethod();
              })
          .when(decodingScheduler)
          .schedule(any(), any(), any(), any(), any(), any());

      var firstBatch = mock(ChangeStreamBatch.class);
      when(firstBatch.getCommandOperationTime()).thenReturn(Optional.of(new BsonTimestamp()));
      when(firstBatch.getPostBatchResumeToken())
          .thenReturn(ChangeStreamUtils.resumeToken(new BsonTimestamp(3, 0)));
      when(firstBatch.getRawEvents())
          .thenAnswer(
              ignored -> {
                if (blockFirstBatch.get()) {
                  preBatchBarrier.countDown();
                  postBatchBarrier.await();
                }
                return toRawBsonDocuments(firstBatchEvents);
              });

      List<ChangeStreamDocument<RawBsonDocument>> secondBatchEvents =
          List.of(
              ChangeStreamUtils.insertEvent(2, MOCK_INDEX_DEFINITION),
              ChangeStreamUtils.insertEvent(3, MOCK_INDEX_DEFINITION));

      var secondBatch =
          new ChangeStreamBatch(
              toRawBsonDocuments(secondBatchEvents),
              ChangeStreamUtils.resumeToken(new BsonTimestamp(5, 0)),
              Optional.of(new BsonTimestamp()));

      // Call index on first batch
      CompletableFuture<Void> indexFuture1 =
          manager.indexBatch(firstBatch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER).indexingFuture;

      // Wait for decoding on first batch to start and ensure is blocked
      verify(decodingScheduler)
          .schedule(eq(MOCK_INDEX_GENERATION_ID), any(), any(), any(), any(), any());
      Assert.assertTrue(preBatchBarrier.await(5, TimeUnit.SECONDS));

      // Schedule a second batch for indexing
      CompletableFuture<Void> indexFuture2 =
          manager.indexBatch(secondBatch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER).indexingFuture;
      verify(decodingScheduler, times(2))
          .schedule(eq(MOCK_INDEX_GENERATION_ID), any(), any(), any(), any(), any());

      // Wait for 5 seconds to ensure 1. the first index is not complete and 2. the second index
      // is not scheduled for indexing.
      Assert.assertThrows(TimeoutException.class, () -> indexFuture1.get(5, TimeUnit.SECONDS));
      verify(scheduler, never()).schedule(any(), any(), any(), any(), any(), any(), any());

      // Release the first batch. Verify it got scheduled.
      var inOrder = Mockito.inOrder(scheduler);
      postBatchBarrier.countDown();
      indexFuture1.get(5, TimeUnit.SECONDS);
      inOrder
          .verify(scheduler, times(1))
          .schedule(
              argThat(
                  (scheduledEvents) ->
                      scheduledEvents.equals(
                          Lists.reverse(
                              firstBatchEvents.stream()
                                  .map(
                                      e ->
                                          DocumentEvent.createInsert(
                                              DocumentMetadata.fromMetadataNamespace(
                                                  Optional.of(e.getFullDocument()),
                                                  MOCK_INDEX_DEFINITION.getIndexId()),
                                              e.getFullDocument()))
                                  .collect(Collectors.toList())))),
              any(),
              any(),
              any(),
              any(),
              any(),
              any());

      // Verify the second batch is scheduled.
      indexFuture2.get(5, TimeUnit.SECONDS);
      inOrder
          .verify(scheduler, times(1))
          .schedule(
              argThat(
                  (scheduledEvents) ->
                      scheduledEvents.equals(
                          Lists.reverse(
                              secondBatchEvents.stream()
                                  .map(
                                      e ->
                                          DocumentEvent.createInsert(
                                              DocumentMetadata.fromMetadataNamespace(
                                                  Optional.of(e.getFullDocument()),
                                                  MOCK_INDEX_DEFINITION.getIndexId()),
                                              e.getFullDocument()))
                                  .collect(Collectors.toList())))),
              any(),
              any(),
              any(),
              any(),
              any(),
              any());
    }

    @Test
    public void testExceptionalBatchDecodingFailsIndexingFuture() throws Exception {
      IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
      DecodingWorkScheduler decodingScheduler = mock(DecodingWorkScheduler.class);

      AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();
      CompletableFuture<Void> future = new CompletableFuture<>();

      when(decodingScheduler.schedule(any(), any(), any(), any(), any(), any()))
          .thenReturn(CompletableFuture.failedFuture(new RuntimeException()));

      DocumentIndexer indexer = indexer();

      DecodingExecutorChangeStreamIndexManager indexManager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler,
              indexer,
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              resumeInfoReference::set,
              IGNORE_METRICS,
              future,
              GenerationIdBuilder.create(),
              decodingScheduler);

      CompletableFuture<Void> indexFuture =
          indexManager.indexBatch(
                  new ChangeStreamBatch(
                      toRawBsonDocuments(
                          Collections.singletonList(
                              ChangeStreamUtils.insertEvent(1, MOCK_INDEX_DEFINITION))),
                      ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                      Optional.of(new BsonTimestamp())),
                  NOOP_DOCUMENT_METRICS_UPDATER,
                  NOOP_TIMER)
              .indexingFuture;

      FutureUtils.swallowedFuture(indexFuture).get();
      Assert.assertFalse(future.isDone());
    }

    @Test
    public void testShutdownWaitsUntilAllScheduledBatchesComplete() throws Exception {
      SimpleMeterRegistry registry = new SimpleMeterRegistry();
      IndexingWorkScheduler scheduler = scheduler();
      DecodingWorkScheduler decodingScheduler = spy(DecodingWorkScheduler.create(2, registry));

      CyclicBarrier finishIndexing = new CyclicBarrier(2);
      CyclicBarrier finishDecoding = new CyclicBarrier(2);

      DocumentIndexer indexer = mock(DocumentIndexer.class);

      // allow block indexing
      doAnswer(
              invocation -> {
                finishIndexing.await();
                return null;
              })
          .when(indexer)
          .indexDocumentEvent(any());

      // create an hanging change-stream for second batch
      ChangeStreamBatch hangingBatch = mock(ChangeStreamBatch.class);
      when(hangingBatch.getCommandOperationTime()).thenReturn(Optional.of(new BsonTimestamp()));
      when(hangingBatch.getPostBatchResumeToken())
          .thenReturn(ChangeStreamUtils.resumeToken(new BsonTimestamp(3, 0)));

      // allow calls `getRawEvents()` in pre-processing by this thread (total 5 calls), after hang.
      // The event-size metric no longer calls getRawEvents() on this (IO) thread; it is recorded on
      // the decoding thread instead (CLOUDP-353521).
      AtomicInteger blockDecoding = new AtomicInteger(-5);
      when(hangingBatch.getRawEvents())
          .thenAnswer(
              invocation -> {
                if (blockDecoding.getAndIncrement() >= 0) {
                  finishDecoding.await();
                }
                return ChangeStreamUtils.toRawBsonDocuments(
                    List.of(ChangeStreamUtils.insertEvent(9, MOCK_INDEX_DEFINITION)));
              });

      CompletableFuture<Void> lifecycleFuture = new CompletableFuture<>();

      ChangeStreamIndexManager manager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler,
              indexer,
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              ignoreResumeInfo -> {},
              IGNORE_METRICS,
              lifecycleFuture,
              GenerationIdBuilder.create(),
              decodingScheduler);

      BatchInfo firstBatchInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  ChangeStreamUtils.toRawBsonDocuments(
                      List.of(ChangeStreamUtils.insertEvent(6, MOCK_INDEX_DEFINITION))),
                  POST_BATCH_RESUME_TOKEN,
                  Optional.of(new BsonTimestamp())),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);

      BatchInfo secondBatchInfo =
          manager.indexBatch(hangingBatch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);

      verify(decodingScheduler, times(2)).schedule(any(), any(), any(), any(), any(), any());
      testScheduleCallsWithTimeout(scheduler, 1, 500);
      verify(indexer, timeout(500).times(1)).indexDocumentEvent(any());

      // call shutdown
      CompletableFuture<Void> shutdownFuture = manager.shutdown();

      // finish indexing of first batch and decoding of second
      finishIndexing.await(5, TimeUnit.SECONDS);
      finishDecoding.await(5, TimeUnit.SECONDS);

      // wait for the second batch to be scheduled for indexing
      testScheduleCallsWithTimeout(scheduler, 2, 500);
      verify(indexer, timeout(500).times(2)).indexDocumentEvent(any());

      // check that manager is not shut down while batches are processing
      assertFalse(shutdownFuture.isDone());

      // finish indexing of second batch
      finishIndexing.await(5, TimeUnit.SECONDS);
      shutdownFuture.get(5, TimeUnit.SECONDS);
      assertTrue(shutdownFuture.isDone());

      // verify both batches completed successfully
      firstBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS);
      secondBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS);

      // should end with shutdown steady-state exception
      assertTrue(lifecycleFuture.isCompletedExceptionally());
    }

    @Test
    public void testFailLifecycleCompletesInFlightIndexing() throws Exception {
      SimpleMeterRegistry registry = new SimpleMeterRegistry();
      IndexingWorkScheduler scheduler = scheduler();
      DecodingWorkScheduler decodingScheduler = spy(DecodingWorkScheduler.create(2, registry));

      Semaphore finishIndexing = new Semaphore(0);
      Semaphore finishDecoding = new Semaphore(0);

      DocumentIndexer indexer = mock(DocumentIndexer.class);

      // allow block indexing
      doAnswer(
              invocation -> {
                finishIndexing.acquire();
                return null;
              })
          .when(indexer)
          .indexDocumentEvent(any());

      // create an hanging change-stream for second batch
      ChangeStreamBatch hangingBatch = mock(ChangeStreamBatch.class);
      when(hangingBatch.getCommandOperationTime()).thenReturn(Optional.of(new BsonTimestamp()));
      when(hangingBatch.getPostBatchResumeToken())
          .thenReturn(ChangeStreamUtils.resumeToken(new BsonTimestamp(3, 0)));

      // allow calls `getRawEvents()` in pre-processing by this thread (total 5 calls), after hang.
      // The event-size metric no longer calls getRawEvents() on this (IO) thread; it is recorded on
      // the decoding thread instead (CLOUDP-353521).
      AtomicInteger blockDecoding = new AtomicInteger(-5);
      when(hangingBatch.getRawEvents())
          .thenAnswer(
              invocation -> {
                if (blockDecoding.getAndIncrement() >= 0) {
                  finishDecoding.acquire();
                }
                return ChangeStreamUtils.toRawBsonDocuments(
                    List.of(ChangeStreamUtils.insertEvent(9, MOCK_INDEX_DEFINITION)));
              });

      CompletableFuture<Void> lifecycleFuture = new CompletableFuture<>();

      ChangeStreamIndexManager manager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler,
              indexer,
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              ignoreResumeInfo -> {},
              IGNORE_METRICS,
              lifecycleFuture,
              GenerationIdBuilder.create(),
              decodingScheduler);

      BatchInfo firstBatchInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  ChangeStreamUtils.toRawBsonDocuments(
                      List.of(ChangeStreamUtils.insertEvent(6, MOCK_INDEX_DEFINITION))),
                  POST_BATCH_RESUME_TOKEN,
                  Optional.of(new BsonTimestamp())),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);

      BatchInfo secondBatchInfo =
          manager.indexBatch(hangingBatch, NOOP_DOCUMENT_METRICS_UPDATER, NOOP_TIMER);

      verify(decodingScheduler, times(2)).schedule(any(), any(), any(), any(), any(), any());
      testScheduleCallsWithTimeout(scheduler, 1, 500);
      verify(indexer, timeout(500).times(1)).indexDocumentEvent(any());

      // terminate indexing
      Throwable lifecycleException = new RuntimeException();
      manager.failLifecycle(lifecycleException);

      // finish indexing of first batch and decoding of second
      finishIndexing.release();
      finishDecoding.release();

      Assert.assertThrows(ExecutionException.class, () -> lifecycleFuture.get(5, TimeUnit.SECONDS));

      // verify first completes successfully, second should get canceled with `lifecycleException`
      firstBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS);
      Assert.assertThrows(
          ExecutionException.class, () -> secondBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS));

      // second batch should not get scheduled for indexing and fail with `lifecycleException`
      assertThat(scheduler.getEnqueueCount()).isEqualTo(1);
      verify(indexer, times(1)).indexDocumentEvent(any());
    }

    @Test
    public void testDecodingPerIndexNotBlockedOnIndexing() throws Exception {
      SimpleMeterRegistry registry = new SimpleMeterRegistry();
      IndexingWorkScheduler scheduler = scheduler();
      DecodingWorkScheduler decodingScheduler = spy(DecodingWorkScheduler.create(2, registry));

      CountDownLatch finishIndexing = new CountDownLatch(1);
      DocumentIndexer hangingIndexer = mock(DocumentIndexer.class);
      doAnswer(
              invocation -> {
                finishIndexing.await();
                return null;
              })
          .when(hangingIndexer)
          .indexDocumentEvent(any());

      CompletableFuture<Void> lifecycleFuture = new CompletableFuture<>();

      ChangeStreamIndexManager manager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler,
              hangingIndexer,
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              ignoreResumeInfo -> {},
              IGNORE_METRICS,
              lifecycleFuture,
              GenerationIdBuilder.create(),
              decodingScheduler);

      BatchInfo firstBatchInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  ChangeStreamUtils.toRawBsonDocuments(
                      List.of(ChangeStreamUtils.insertEvent(6, MOCK_INDEX_DEFINITION))),
                  POST_BATCH_RESUME_TOKEN,
                  Optional.of(new BsonTimestamp())),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);

      BatchInfo secondBatchInfo =
          manager.indexBatch(
              new ChangeStreamBatch(
                  ChangeStreamUtils.toRawBsonDocuments(
                      List.of(ChangeStreamUtils.insertEvent(6, MOCK_INDEX_DEFINITION))),
                  POST_BATCH_RESUME_TOKEN,
                  Optional.of(new BsonTimestamp())),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);

      // verify that both batches were scheduled for decoding
      verify(decodingScheduler, times(2)).schedule(any(), any(), any(), any(), any(), any());

      // check that the first batch started indexing
      verify(hangingIndexer, timeout(500).times(1)).indexDocumentEvent(any());

      // indexing of first batch is blocked, verify that we can decode and schedule the second batch
      // while first batch is being indexed
      testScheduleCallsWithTimeout(scheduler, 2, 500);

      // sanity check that both indexing futures did not complete
      Assert.assertThrows(
          TimeoutException.class, () -> firstBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS));
      Assert.assertThrows(
          TimeoutException.class, () -> secondBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS));

      // allow indexing for first batch to complete
      finishIndexing.countDown();

      // check that the second batch started indexing
      verify(hangingIndexer, timeout(500).times(2)).indexDocumentEvent(any());

      // check that both indexing futures eventually completes
      finishIndexing.countDown();
      firstBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS);
      secondBatchInfo.indexingFuture.get(5, TimeUnit.SECONDS);
    }

    private void testDecodedListViewValidation(
        List<ChangeStreamDocument<RawBsonDocument>> events, SteadyStateException.Type expected) {
      DecodingExecutorChangeStreamIndexManager indexManager = createDecodingIndexManager();

      var decodedEventsView =
          indexManager.getIndexableChangeStreamEvents(
              ChangeStreamUtils.toRawBsonDocuments(events), false);

      var ex =
          Assert.assertThrows(
              ChangeStreamEventCheckException.class,
              () -> {
                for (var event : decodedEventsView) {
                  Assert.assertNotNull(event);
                }
              });

      assertNotNull(ex.getCause());
      assertTrue(ex.getCause() instanceof SteadyStateException);
      var steady = (SteadyStateException) ex.getCause();
      assertEquals(expected, steady.getType());
    }

    private DecodingExecutorChangeStreamIndexManager createDecodingIndexManager() {
      return DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
          MOCK_INDEX_DEFINITION,
          mock(IndexingWorkScheduler.class),
          com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer
              .mockFieldLimitsExceeded(),
          ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
          ignoreResumeInfo -> {},
          IGNORE_METRICS,
          new CompletableFuture<>(),
          GenerationIdBuilder.create(),
          mock(DecodingWorkScheduler.class));
    }
  }

  private static void testIndexingFutureEndsExceptionally(
      List<ChangeStreamDocument<RawBsonDocument>> events, SteadyStateException.Type expected) {
    AtomicReference<ChangeStreamResumeInfo> resumeInfoReference = new AtomicReference<>();

    CompletableFuture<Void> lifecycleFuture = new CompletableFuture<>();

    var decodingScheduler = DecodingWorkScheduler.create(4, new SimpleMeterRegistry());

    try {
      GenerationId generationId = GenerationIdBuilder.create();
      ChangeStreamIndexManager manager =
          DecodingExecutorChangeStreamIndexManager.createWithDecodingScheduler(
              MOCK_INDEX_DEFINITION,
              scheduler(),
              indexer(),
              ChangeStreamUtils.PRE_BATCH_RESUME_INFO.getNamespace(),
              resumeInfoReference::set,
              IGNORE_METRICS,
              lifecycleFuture,
              generationId,
              decodingScheduler);

      BatchInfo info =
          manager.indexBatch(
              new ChangeStreamBatch(
                  toRawBsonDocuments(events),
                  ChangeStreamUtils.POST_BATCH_RESUME_TOKEN,
                  Optional.of(new BsonTimestamp())),
              NOOP_DOCUMENT_METRICS_UPDATER,
              NOOP_TIMER);

      CompletableFuture<Void> indexingFuture = info.indexingFuture;

      ExecutionException indexingEx =
          Assert.assertThrows(
              ExecutionException.class, () -> indexingFuture.get(5, TimeUnit.SECONDS));
      assertTrue(indexingEx.getCause() instanceof SteadyStateException);
      SteadyStateException indexingSteadyStateEx = (SteadyStateException) indexingEx.getCause();
      assertSame(expected, indexingSteadyStateEx.getType());
      assertFalse(lifecycleFuture.isDone());

      // cancel failed decoding batch before shutdown
      manager.failLifecycle(indexingSteadyStateEx);
      ExecutionException lifecycleEx =
          Assert.assertThrows(
              ExecutionException.class, () -> lifecycleFuture.get(5, TimeUnit.SECONDS));
      assertTrue(lifecycleEx.getCause() instanceof SteadyStateException);
      assertSame(expected, ((SteadyStateException) lifecycleEx.getCause()).getType());
      assertTrue(lifecycleFuture.isDone());
    } finally {
      decodingScheduler.shutdown();
    }
  }

  private static void testScheduleCallsWithTimeout(
      IndexingWorkScheduler scheduler, int numCalls, int timeoutMillis) {
    Condition.await()
        .atMost(Duration.ofMillis(timeoutMillis))
        .withTimeoutCause(
            new Throwable(
                "IndexingWorkScheduler did not call schedule() "
                    + numCalls
                    + " times before "
                    + timeoutMillis
                    + "ms"))
        .until(() -> scheduler.getEnqueueCount() == numCalls);
  }

  private static DocumentIndexer indexer() {
    return com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer
        .mockDocumentIndexer();
  }

  private static IndexingWorkScheduler scheduler() {
    IndexingWorkSchedulerFactory dispatcher =
        IndexingWorkSchedulerFactory.create(
            2, mock(Supplier.class), new SimpleMeterRegistry(), true);
    return dispatcher.getIndexingWorkScheduler(MOCK_INDEX_DEFINITION);
  }
}
