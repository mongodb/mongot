package com.xgen.mongot.replication.mongodb.initialsync;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.index.SearchIndex.IGNORE_METRICS;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer.mockDocumentIndexer;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.monitor.ToggleGate;
import com.xgen.mongot.replication.mongodb.common.BufferlessParallelNaturalOrderInitialSyncResumeInfo;
import com.xgen.mongot.replication.mongodb.common.CollectionScanMongoClient;
import com.xgen.mongot.replication.mongodb.common.DocumentIndexer;
import com.xgen.mongot.replication.mongodb.common.IndexCommitUserData;
import com.xgen.mongot.replication.mongodb.common.IndexingWorkScheduler;
import com.xgen.mongot.replication.mongodb.common.InitialSyncException;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.mongodb.CollectionScanAggregateCommand;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonTimestamp;
import org.bson.RawBsonDocument;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.ArgumentCaptor;

@RunWith(JUnit4.class)
public class ParallelCollectionScanSessionTest {

  private static final BsonTimestamp HIGH_WATER_MARK = new BsonTimestamp(10, 1);
  private static final BsonTimestamp LATER_HIGH_WATER_MARK = new BsonTimestamp(20, 1);
  private static final UUID INITIAL_SYNC_ID =
      UUID.fromString("390a604a-4979-4d10-9f4f-3d2552224aee");
  private static final Duration SCAN_TIME = Duration.ofMinutes(5);
  private static final Clock FIXED_CLOCK = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
  private static final String AFTER_CLUSTER_TIME = "afterClusterTime";

  private final DocumentIndexer indexer = mockDocumentIndexer();

  private final ParallelCollectionScanDispatcher dispatcher =
      mock(ParallelCollectionScanDispatcher.class);

  /**
   * Installing the supplier is what makes a periodic commit persist the whole session's position. A
   * blob captured at install time would freeze the position the session started at.
   */
  @Test
  public void createInstallsASupplierThatReadsTheSessionsLivePosition() {
    ParallelCollectionScanResumeState resumeState = resumeState(HIGH_WATER_MARK);

    try (ParallelCollectionScanSession ignored =
        ParallelCollectionScanSession.create(
            FIXED_CLOCK,
            context(),
            mock(InitialSyncMongoClient.class),
            resumeState,
            SCAN_TIME,
            metricsFactory(),
            new SimpleMeterRegistry())) {

      ArgumentCaptor<Supplier<IndexCommitUserData>> installed = ArgumentCaptor.captor();
      verify(this.indexer).updateCommitUserDataSupplier(installed.capture());

      resumeState.getPartitions().getFirst().advanceResumeRecordId(42L);
      resumeState.advanceHighWaterMark(LATER_HIGH_WATER_MARK);
      BufferlessParallelNaturalOrderInitialSyncResumeInfo persisted =
          (BufferlessParallelNaturalOrderInitialSyncResumeInfo)
              installed.getValue().get().initialSyncResumeInfo().orElseThrow();

      assertThat(persisted.getResumeOperationTime()).isEqualTo(LATER_HIGH_WATER_MARK);
      assertThat(persisted.getPartitions().getFirst().getResumeRecordId()).hasValue(42L);
    }
  }

  /**
   * Each window has to read at the floor the applier left it, not the one the session started at,
   * or a window would scan a snapshot older than the events already indexed.
   */
  @Test
  public void scanWindowHoldsEachWindowToTheSessionsCurrentFreshnessFloor() throws Exception {
    ParallelCollectionScanResumeState resumeState = resumeState(HIGH_WATER_MARK);
    ParallelCollectionScanSession session = session(resumeState);
    when(this.dispatcher.dispatch(any(), any())).thenReturn(true);

    session.scanWindow();
    resumeState.advanceHighWaterMark(LATER_HIGH_WATER_MARK);
    session.scanWindow();

    ArgumentCaptor<BsonTimestamp> floors = ArgumentCaptor.captor();
    verify(this.dispatcher, times(2)).dispatch(floors.capture(), eq(resumeState.getPartitions()));
    assertThat(floors.getAllValues())
        .containsExactly(HIGH_WATER_MARK, LATER_HIGH_WATER_MARK)
        .inOrder();
  }

  @Test
  public void scanWindowReportsWhetherAnyRangeIsLeft() throws Exception {
    ParallelCollectionScanSession session = session(resumeState(HIGH_WATER_MARK));
    when(this.dispatcher.dispatch(any(), any())).thenReturn(true, false);

    assertThat(session.scanWindow()).isTrue();
    assertThat(session.scanWindow()).isFalse();
  }

  @Test
  public void signalShutdownAsksTheRunningWindowToStop() {
    session(resumeState(HIGH_WATER_MARK)).signalShutdown();

    verify(this.dispatcher).signalShutdown();
  }

  /** Nothing else reclaims the partition pool, so closing the session has to release it. */
  @Test
  public void closeReleasesTheWindowMachinery() {
    session(resumeState(HIGH_WATER_MARK)).close();

    verify(this.dispatcher).close();
  }

  /**
   * A scanner takes its {@code afterClusterTime} from the context it was built with, so handing
   * every window the session's own context would pin all of them to the floor the sync opened at.
   */
  @Test
  public void scannerFactoryOpensCursorsAtTheWindowsFreshnessFloor() throws Exception {
    CollectionScanMongoClient<InitialSyncException> cursor = mock(CollectionScanMongoClient.class);
    when(cursor.hasNext()).thenReturn(false);

    ArgumentCaptor<CollectionScanAggregateCommand> command = ArgumentCaptor.captor();
    InitialSyncMongoClient mongoClient = mock(InitialSyncMongoClient.class);
    when(mongoClient.getCollectionAggregateCommandMongoClient(
            command.capture(), any(), any(), any()))
        .thenReturn(cursor);

    ParallelCollectionScanResumeState resumeState = resumeState(HIGH_WATER_MARK);
    ParallelCollectionScanner scanner =
        ParallelCollectionScanSession.scannerFactory(
                FIXED_CLOCK, context(), mongoClient, resumeState, metricsFactory())
            .create(LATER_HIGH_WATER_MARK, resumeState.getPartitions().getFirst(), () -> false);

    scanner.scanUntil(Instant.EPOCH.plus(SCAN_TIME));

    assertThat(command.getValue().getReadConcernDocument().orElseThrow().get(AFTER_CLUSTER_TIME))
        .isEqualTo(LATER_HIGH_WATER_MARK);
  }

  /**
   * The partitions of one index run in separate scanners, so the limit on its concurrent batches
   * only holds if the factory hands them the same permits.
   */
  @Test
  public void scannersOfOneSessionShareTheLimitOnConcurrentBatches() throws Exception {
    IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
    List<CompletableFuture<Void>> concurrentBatches = new CopyOnWriteArrayList<>();
    when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any(), eq(true)))
        .thenAnswer(
            invocation -> {
              CompletableFuture<Void> indexed = new CompletableFuture<>();
              concurrentBatches.add(indexed);
              return indexed;
            });

    Scans scans = startScans(contextWith(2, scheduler), 3);

    awaitBatches(concurrentBatches, 2);
    // The third partition waits for a permit, though its batch is ready.
    Thread.sleep(300);
    assertThat(concurrentBatches).hasSize(2);

    concurrentBatches.get(0).complete(null);
    awaitBatches(concurrentBatches, 3);

    concurrentBatches.forEach(batch -> batch.complete(null));
    scans.join();
  }

  /** With a limit of 1 the scheduler already runs an index's batches one at a time. */
  @Test
  public void scannersDoNotWaitForPermitsWhenBatchesAreNotConcurrent() throws Exception {
    IndexingWorkScheduler scheduler = mock(IndexingWorkScheduler.class);
    List<CompletableFuture<Void>> batches = new CopyOnWriteArrayList<>();
    when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              CompletableFuture<Void> indexed = new CompletableFuture<>();
              batches.add(indexed);
              return indexed;
            });

    Scans scans = startScans(contextWith(1, scheduler), 3);

    awaitBatches(batches, 3);
    verify(scheduler, never()).schedule(any(), any(), any(), any(), any(), any(), any(), eq(true));

    batches.forEach(batch -> batch.complete(null));
    scans.join();
  }

  /** Starts one scanner per partition, each scanning a single batch over its own cursor. */
  private Scans startScans(InitialSyncContext context, int partitions) throws Exception {
    InitialSyncMongoClient mongoClient = mock(InitialSyncMongoClient.class);
    when(mongoClient.getCollectionAggregateCommandMongoClient(any(), any(), any(), any()))
        .thenAnswer(invocation -> oneBatchCursor());

    ParallelCollectionScanResumeState resumeState = resumeState(HIGH_WATER_MARK, partitions);
    ParallelCollectionScannerFactory factory =
        ParallelCollectionScanSession.scannerFactory(
            FIXED_CLOCK, context, mongoClient, resumeState, metricsFactory());

    AtomicReference<Throwable> failure = new AtomicReference<>();
    List<Thread> threads = new ArrayList<>();
    for (ParallelCollectionScanPartitionState partition : resumeState.getPartitions()) {
      ParallelCollectionScanner scanner = factory.create(HIGH_WATER_MARK, partition, () -> false);
      Thread scan =
          new Thread(
              () -> {
                try {
                  scanner.scanUntil(Instant.EPOCH.plus(SCAN_TIME));
                } catch (Throwable t) {
                  failure.set(t);
                }
              });
      scan.start();
      threads.add(scan);
    }
    return new Scans(threads, failure);
  }

  /** The running scanner threads and the first failure any of them hit. */
  private record Scans(List<Thread> threads, AtomicReference<Throwable> failure) {
    void join() throws InterruptedException {
      for (Thread thread : this.threads) {
        thread.join(TimeUnit.SECONDS.toMillis(5));
        Assert.assertFalse("a scanner did not finish", thread.isAlive());
      }
      Assert.assertNull(this.failure.get());
    }
  }

  private static void awaitBatches(List<CompletableFuture<Void>> batches, int expected)
      throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (batches.size() < expected) {
      Assert.assertTrue("timed out waiting for batches", System.nanoTime() < deadline);
      Thread.sleep(10);
    }
  }

  /** A cursor that yields one batch and is then exhausted. */
  private static CollectionScanMongoClient<InitialSyncException> oneBatchCursor() throws Exception {
    CollectionScanMongoClient<InitialSyncException> cursor = mock(CollectionScanMongoClient.class);
    when(cursor.hasNext()).thenReturn(true).thenReturn(false);
    List<RawBsonDocument> documents =
        List.of(BsonUtils.documentToRaw(new BsonDocument("_id", new BsonInt32(1))));
    when(cursor.getNext()).thenReturn(documents);
    when(cursor.getPostBatchResumeToken())
        .thenReturn(
            Optional.of(
                new BsonDocument()
                    .append("$recordId", new BsonInt64(1))
                    .append("$initialSyncId", new BsonBinary(INITIAL_SYNC_ID))));
    return cursor;
  }

  private InitialSyncContext contextWith(
      int parallelScanMaxConcurrentBatches, IndexingWorkScheduler scheduler) {
    return InitialSyncContext.create(
        MOCK_INDEX_DEFINITION_GENERATION,
        scheduler,
        this.indexer,
        IGNORE_METRICS,
        Optional.empty(),
        false,
        true,
        true,
        3,
        parallelScanMaxConcurrentBatches,
        ToggleGate.opened(),
        Optional.empty(),
        FeatureFlags.getDefault(),
        new InitialSyncPauseState());
  }

  private ParallelCollectionScanSession session(ParallelCollectionScanResumeState resumeState) {
    return new ParallelCollectionScanSession(context(), resumeState, this.dispatcher);
  }

  private InitialSyncContext context() {
    return InitialSyncContext.create(
        MOCK_INDEX_DEFINITION_GENERATION,
        mock(IndexingWorkScheduler.class),
        this.indexer,
        IGNORE_METRICS,
        Optional.empty(),
        false,
        true,
        true,
        2,
        ToggleGate.opened());
  }

  private static MetricsFactory metricsFactory() {
    return new MetricsFactory("test", new SimpleMeterRegistry());
  }

  private static ParallelCollectionScanResumeState resumeState(
      BsonTimestamp highWaterMark, int partitionCount) {
    List<ParallelCollectionScanPartitionState> partitions = new ArrayList<>();
    for (int i = 0; i < partitionCount; i++) {
      partitions.add(
          new ParallelCollectionScanPartitionState(
              i,
              i == 0 ? Optional.empty() : Optional.of(i * 100L),
              i == partitionCount - 1 ? Optional.empty() : Optional.of((i + 1) * 100L),
              Optional.empty(),
              false));
    }
    return new ParallelCollectionScanResumeState(
        IndexFormatVersion.CURRENT.versionNumber,
        INITIAL_SYNC_ID,
        Optional.of("shard0-0:27017"),
        highWaterMark,
        partitions);
  }

  private static ParallelCollectionScanResumeState resumeState(BsonTimestamp highWaterMark) {
    return new ParallelCollectionScanResumeState(
        IndexFormatVersion.CURRENT.versionNumber,
        INITIAL_SYNC_ID,
        Optional.of("shard0-0:27017"),
        highWaterMark,
        List.of(
            new ParallelCollectionScanPartitionState(
                0, Optional.empty(), Optional.of(100L), Optional.empty(), false),
            new ParallelCollectionScanPartitionState(
                1, Optional.of(100L), Optional.empty(), Optional.empty(), false)));
  }
}
