package com.xgen.mongot.replication.mongodb.initialsync;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.index.SearchIndex.IGNORE_METRICS;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.index.VectorIndex.MOCK_AUTO_EMBEDDING_INDEX_DEFINITION_GENERATION;
import static com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer.mockDocumentIndexer;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.definition.IndexDefinitionGeneration;
import com.xgen.mongot.monitor.ToggleGate;
import com.xgen.mongot.replication.mongodb.common.DocumentIndexer;
import com.xgen.mongot.replication.mongodb.common.IndexCommitUserData;
import com.xgen.mongot.replication.mongodb.common.IndexingWorkScheduler;
import com.xgen.mongot.replication.mongodb.common.InitialSyncException;
import com.xgen.mongot.replication.mongodb.common.PauseInitialSyncException;
import com.xgen.mongot.replication.mongodb.common.SchedulerQueue;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.bson.BsonTimestamp;
import org.bson.types.ObjectId;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class InitialSyncContextTest {
  private static final SchedulerQueue.Priority SCAN =
      SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN;

  private final IndexingWorkScheduler scanScheduler = mock(IndexingWorkScheduler.class);

  @Test
  public void schedule_livePause_blocksProgressContexts() {
    var scheduler = mock(IndexingWorkScheduler.class);
    when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    var state = new InitialSyncPauseState();
    var context = createContext(scheduler, ToggleGate.opened(), state);
    var resumed = context.withProgress(new BsonTimestamp(1, 1));
    var buffered = context.withProgress(new BsonTimestamp(1, 1), new BsonTimestamp(2, 1));

    context
        .scheduleWithoutCommitUserData(
            List.of(), SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN)
        .join();
    state.updatePausedIndexIds(List.of(context.getIndexId()));
    assertPaused(resumed, "Initial sync for index " + context.getIndexId() + " is paused");
    assertPaused(buffered, "Initial sync for index " + context.getIndexId() + " is paused");
    assertThrows(
        CompletionException.class,
        () ->
            context
                .scheduleWithoutCommitUserData(
                    List.of(), SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN)
                .join());
    verify(scheduler).schedule(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void schedule_livePauseClears_resumesProgressContexts() {
    var scheduler = mock(IndexingWorkScheduler.class);
    when(scheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    var state = new InitialSyncPauseState();
    var context = createContext(scheduler, ToggleGate.opened(), state);
    var resumed = context.withProgress(new BsonTimestamp(1, 1));
    var buffered = context.withProgress(new BsonTimestamp(1, 1), new BsonTimestamp(2, 1));

    state.updatePausedIndexIds(List.of(context.getIndexId()));
    assertPaused(resumed, "Initial sync for index " + context.getIndexId() + " is paused");
    assertPaused(buffered, "Initial sync for index " + context.getIndexId() + " is paused");
    verifyNoInteractions(scheduler);

    state.updatePausedIndexIds(List.of(new ObjectId()));
    resumed
        .scheduleWithoutCommitUserData(
            List.of(), SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN)
        .join();
    state.updatePausedIndexIds(List.of());
    buffered
        .scheduleWithoutCommitUserData(
            List.of(), SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN)
        .join();
    verify(scheduler, times(2)).schedule(any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void schedule_closedGate_remainsBlockedAfterLivePauseClears() {
    var scheduler = mock(IndexingWorkScheduler.class);
    var state = new InitialSyncPauseState();
    var context = createContext(scheduler, ToggleGate.closed(), state);
    state.updatePausedIndexIds(List.of(context.getIndexId()));

    assertPaused(context, "Initial syncs are paused");
    state.updatePausedIndexIds(List.of());
    assertPaused(context, "Initial syncs are paused");

    verifyNoInteractions(scheduler);
  }

  @Test
  public void testScanBatchIsAnOrdinaryBatchWhenItCannotRunConcurrently() {
    when(this.scanScheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    // A limit of 1, and an auto-embedding index whatever the limit.
    context(1).scheduleParallelScanBatch(List.of(), SCAN);
    context(MOCK_AUTO_EMBEDDING_INDEX_DEFINITION_GENERATION, 2)
        .scheduleParallelScanBatch(List.of(), SCAN);

    verify(this.scanScheduler, times(2))
        .schedule(any(), any(), any(), any(), any(), eq(Optional.empty()), any());
    verify(this.scanScheduler, never())
        .schedule(any(), any(), any(), any(), any(), any(), any(), eq(true));
  }

  @Test
  public void testScanBatchesAreConcurrentWhenTheLimitAllowsIt() {
    when(this.scanScheduler.schedule(any(), any(), any(), any(), any(), any(), any(), eq(true)))
        .thenReturn(CompletableFuture.completedFuture(null));

    context(2).scheduleParallelScanBatch(List.of(), SCAN);

    verify(this.scanScheduler)
        .schedule(any(), any(), any(), any(), any(), eq(Optional.empty()), any(), eq(true));
  }

  @Test
  public void testBatchesAndCancelOfOneSyncAttemptShareAnAttemptId() {
    when(this.scanScheduler.schedule(any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    when(this.scanScheduler.schedule(any(), any(), any(), any(), any(), any(), any(), eq(true)))
        .thenReturn(CompletableFuture.completedFuture(null));
    when(this.scanScheduler.cancel(any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    InitialSyncContext context = context(2);

    context.scheduleWithoutCommitUserData(List.of(), SCAN);
    context.scheduleParallelScanBatch(List.of(), SCAN);
    // The change stream phase runs on a context derived from the scan's.
    InitialSyncContext applier = context.withProgress(new BsonTimestamp(1, 1));
    applier.scheduleWithoutCommitUserData(List.of(), SCAN);
    applier.cancel(new RuntimeException("cancelled"));
    context(2).cancel(new RuntimeException("another sync attempt"));

    ArgumentCaptor<Optional<ObjectId>> ordinary = attemptIdCaptor();
    verify(this.scanScheduler, times(2))
        .schedule(any(), any(), any(), any(), ordinary.capture(), any(), any());
    ArgumentCaptor<Optional<ObjectId>> concurrent = attemptIdCaptor();
    verify(this.scanScheduler)
        .schedule(any(), any(), any(), any(), concurrent.capture(), any(), any(), eq(true));
    ArgumentCaptor<Optional<ObjectId>> cancelled = attemptIdCaptor();
    verify(this.scanScheduler, times(2)).cancel(any(), cancelled.capture(), any());

    Optional<ObjectId> attemptId = cancelled.getAllValues().get(0);
    assertThat(attemptId).isPresent();
    assertThat(ordinary.getAllValues()).containsExactly(attemptId, attemptId);
    assertThat(concurrent.getValue()).isEqualTo(attemptId);
    assertThat(cancelled.getAllValues().get(1)).isNotEqualTo(attemptId);
  }

  @SuppressWarnings("unchecked")
  private static ArgumentCaptor<Optional<ObjectId>> attemptIdCaptor() {
    return ArgumentCaptor.forClass((Class<Optional<ObjectId>>) (Class<?>) Optional.class);
  }

  private InitialSyncContext context(int parallelScanMaxConcurrentBatches) {
    return context(MOCK_INDEX_DEFINITION_GENERATION, parallelScanMaxConcurrentBatches);
  }

  private InitialSyncContext context(
      IndexDefinitionGeneration indexDefinitionGeneration, int parallelScanMaxConcurrentBatches) {
    return InitialSyncContext.create(
        indexDefinitionGeneration,
        this.scanScheduler,
        mockDocumentIndexer(),
        IGNORE_METRICS,
        Optional.empty(),
        false,
        true,
        true,
        4,
        parallelScanMaxConcurrentBatches,
        ToggleGate.opened(),
        Optional.empty(),
        FeatureFlags.getDefault(),
        new InitialSyncPauseState());
  }

  private static void assertPaused(InitialSyncContext context, String message) {
    var exception =
        assertThrows(
            CompletionException.class,
            () ->
                context
                    .schedule(
                        List.of(),
                        SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN,
                        IndexCommitUserData.EMPTY)
                    .join());
    assertThat(exception).hasCauseThat().isInstanceOf(InitialSyncException.class);
    var pause = (InitialSyncException) exception.getCause();
    assertThat(pause.getType()).isEqualTo(InitialSyncException.Type.RESUMABLE_TRANSIENT);
    assertThat(pause).hasCauseThat().isInstanceOf(PauseInitialSyncException.class);
    assertThat(pause).hasCauseThat().hasMessageThat().isEqualTo(message);
  }

  private static InitialSyncContext createContext(
      IndexingWorkScheduler scheduler, ToggleGate gate, InitialSyncPauseState state) {
    return InitialSyncContext.create(
        MOCK_INDEX_DEFINITION_GENERATION,
        scheduler,
        mock(DocumentIndexer.class),
        IGNORE_METRICS,
        Optional.empty(),
        false,
        false,
        false,
        1,
        1,
        gate,
        Optional.empty(),
        FeatureFlags.getDefault(),
        state);
  }
}
