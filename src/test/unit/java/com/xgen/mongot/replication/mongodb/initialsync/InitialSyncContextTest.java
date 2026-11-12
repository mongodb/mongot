package com.xgen.mongot.replication.mongodb.initialsync;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.index.SearchIndex.IGNORE_METRICS;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_DEFINITION_GENERATION;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.xgen.mongot.featureflag.FeatureFlags;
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

public class InitialSyncContextTest {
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
