package com.xgen.mongot.replication.mongodb.common;

import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.version.Generation;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.replication.mongodb.common.SchedulerQueue.Priority;
import com.xgen.mongot.replication.mongodb.common.SchedulerQueue.SchedulerBatch;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.bson.types.ObjectId;
import org.junit.Assert;
import org.junit.Test;

public class ConcurrentBatchSchedulerQueueTest {
  private static final long TIMEOUT_SECONDS = 10;
  private static final Priority SCAN = Priority.INITIAL_SYNC_COLLECTION_SCAN;

  private final MeterRegistry registry = new SimpleMeterRegistry();
  private final ConcurrentBatchSchedulerQueue<IndexingSchedulerBatch> queue =
      new ConcurrentBatchSchedulerQueue<>(new MetricsFactory("workScheduler", this.registry));

  @Test
  public void testConcurrentBatchesOfOneIndexRunTogether() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch first = addConcurrent(genId);
    IndexingSchedulerBatch second = addConcurrent(genId);
    IndexingSchedulerBatch third = addConcurrent(genId);

    // None is finalized, yet all are handed out.
    Assert.assertSame(first, removeNow());
    Assert.assertSame(second, removeNow());
    Assert.assertSame(third, removeNow());
    Assert.assertFalse(this.queue.isEmpty());

    this.queue.finalizeBatch(second);
    this.queue.finalizeBatch(first);
    Assert.assertTrue(this.queue.contains(genId));
    this.queue.finalizeBatch(third);
    Assert.assertFalse(this.queue.contains(genId));
    Assert.assertTrue(this.queue.isEmpty());
  }

  @Test
  public void testOrderedBatchesOfOneIndexStillRunOneAtATime() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch first = ordered(genId);
    IndexingSchedulerBatch second = ordered(genId);
    this.queue.add(first);
    this.queue.add(second);

    Assert.assertSame(first, removeNow());
    CompletableFuture<SchedulerBatch> next = removeAsync();
    Assert.assertThrows(TimeoutException.class, () -> next.get(200, TimeUnit.MILLISECONDS));

    this.queue.finalizeBatch(first);

    Assert.assertSame(second, next.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
  }

  @Test
  public void testBatchesAddedOutOfSequenceOrderAreAccepted() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch earlier = concurrent(genId);
    IndexingSchedulerBatch later = concurrent(genId);

    // Producers build batches before adding them, so adds can arrive out of order.
    this.queue.add(later);
    this.queue.add(earlier);

    Assert.assertSame(later, removeNow());
    Assert.assertSame(earlier, removeNow());
  }

  @Test
  public void testIndexCannotMixConcurrentAndNonConcurrentBatches() throws Exception {
    GenerationId orderedGenId = newGenerationId();
    GenerationId concurrentGenId = newGenerationId();
    this.queue.add(ordered(orderedGenId));
    this.queue.add(concurrent(concurrentGenId));

    // Rejected while the other kind is queued, and while it is running.
    assertMixedKindsRejected(orderedGenId, concurrentGenId);
    removeNow();
    removeNow();
    assertMixedKindsRejected(orderedGenId, concurrentGenId);
  }

  private void assertMixedKindsRejected(GenerationId orderedGenId, GenerationId concurrentGenId) {
    Assert.assertThrows(
        IllegalStateException.class, () -> this.queue.add(concurrent(orderedGenId)));
    Assert.assertThrows(
        IllegalStateException.class, () -> this.queue.add(ordered(concurrentGenId)));
  }

  @Test
  public void testOrdinaryBatchIsAcceptedAsSoonAsTheConcurrentBatchHasFailed() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch running = addConcurrent(genId);
    removeNow();

    // Dependents run latest-first, so this runs before the queue's own cleanup of the failed batch,
    // which is how a producer waiting on the batch can see it fail before it is released.
    AtomicReference<RuntimeException> rejection = new AtomicReference<>();
    running.future.exceptionally(
        throwable -> {
          try {
            this.queue.add(ordered(genId));
          } catch (RuntimeException e) {
            rejection.set(e);
          }
          return null;
        });
    running.future.completeExceptionally(new RuntimeException("failed"));

    Assert.assertNull(rejection.get());
  }

  @Test
  public void testCancelFailsWaitingBatchesAndWaitsForInFlightBatches() throws Exception {
    GenerationId genId = newGenerationId();
    GenerationId otherGenId = newGenerationId();
    IndexingSchedulerBatch runningOne = addConcurrent(genId);
    IndexingSchedulerBatch runningTwo = addConcurrent(genId);
    removeNow();
    removeNow();
    IndexingSchedulerBatch waiting = addConcurrent(genId);
    IndexingSchedulerBatch other = addConcurrent(otherGenId);

    ObjectId attemptId = new ObjectId();
    CompletableFuture<Void> first =
        this.queue.cancel(genId, Optional.of(attemptId), new RuntimeException("1"));
    CompletableFuture<Void> second =
        this.queue.cancel(genId, Optional.of(attemptId), new RuntimeException("2"));

    Assert.assertTrue(waiting.future.isCompletedExceptionally());
    Assert.assertFalse(other.future.isDone());
    Assert.assertTrue(this.queue.contains(otherGenId));
    // Two in-flight batches and one of another index; the cancelled one no longer counts.
    Assert.assertEquals(3.0, queuedBatchesGauge(), 0.0);

    // A later batch of the cancelled attempt is rejected.
    IndexingSchedulerBatch late = batch(genId, Optional.of(attemptId), true);
    this.queue.add(late);
    Assert.assertTrue(late.future.isCompletedExceptionally());

    // In-flight batches are not cancelled, and the future waits for all of them.
    runningOne.future.complete(null);
    Assert.assertFalse(first.isDone());
    Assert.assertFalse(second.isDone());
    runningTwo.future.complete(null);
    Assert.assertTrue(first.isDone());
    Assert.assertTrue(second.isDone());
    Assert.assertFalse(first.isCompletedExceptionally());
  }

  @Test
  public void testCancelledBatchStillRunningDoesNotCountButIsStillAwaited() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch running = addConcurrent(genId);
    removeNow();
    Assert.assertFalse(this.queue.isEmpty());
    Assert.assertTrue(this.queue.contains(genId));

    CompletableFuture<Void> first =
        this.queue.cancel(genId, Optional.empty(), new RuntimeException("1"));

    // As in SchedulerQueue, a cancelled generation no longer counts, so a scheduler can shut down.
    Assert.assertTrue(this.queue.isEmpty());
    Assert.assertFalse(this.queue.contains(genId));
    // The batch is still running, so a repeated cancel waits for it too.
    CompletableFuture<Void> second =
        this.queue.cancel(genId, Optional.empty(), new RuntimeException("2"));
    Assert.assertFalse(first.isDone());
    Assert.assertFalse(second.isDone());

    running.future.complete(null);
    Assert.assertTrue(first.isDone());
    Assert.assertTrue(second.isDone());
    Assert.assertEquals(0.0, queuedBatchesGauge(), 0.0);
  }

  @Test
  public void testQueueIsEmptyWhenACancellationCompletesAfterAFailedBatch() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch running = addConcurrent(genId);
    removeNow();
    CompletableFuture<Void> cancellation =
        this.queue.cancel(genId, Optional.empty(), new RuntimeException("cancelled"));
    AtomicBoolean emptyWhenCancelled = new AtomicBoolean();
    cancellation.whenComplete((result, throwable) -> emptyWhenCancelled.set(this.queue.isEmpty()));

    running.future.completeExceptionally(new RuntimeException("failed"));

    Assert.assertTrue(cancellation.isCompletedExceptionally());
    Assert.assertTrue(emptyWhenCancelled.get());
  }

  /**
   * A batch can have left the wrapped queue without being tracked here yet. A cancel in that window
   * must wait for it, even though an earlier cancellation is still pending.
   */
  @Test
  public void testCancelWaitsForABatchThatIsBeingHandedOver() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch older = addConcurrent(genId);
    removeNow();
    CompletableFuture<Void> first =
        this.queue.cancel(genId, Optional.empty(), new RuntimeException("1"));
    IndexingSchedulerBatch newer = addConcurrent(genId);

    CompletableFuture<Void> second;
    Thread dispatcher =
        new Thread(
            () -> {
              try {
                this.queue.remove();
              } catch (InterruptedException e) {
                throw new IllegalStateException(e);
              }
            });
    // The dispatcher takes the new batch from the wrapped queue, then blocks on this queue's lock
    // before tracking it. Holding the lock here pins it in that window.
    synchronized (this.queue) {
      dispatcher.start();
      awaitCondition(() -> dispatcher.getState() == Thread.State.BLOCKED);
      second = this.queue.cancel(genId, Optional.empty(), new RuntimeException("2"));
    }
    dispatcher.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));

    older.future.complete(null);
    Assert.assertTrue(first.isDone());
    Assert.assertFalse(second.isDone());
    newer.future.complete(null);
    Assert.assertTrue(second.isDone());
  }

  @Test
  public void testQueuedBatchesGaugeCountsEveryBatchUntilFinalizedOrFailed() throws Exception {
    GenerationId genId = newGenerationId();
    IndexingSchedulerBatch finalized = addConcurrent(genId);
    IndexingSchedulerBatch failed = addConcurrent(genId);
    IndexingSchedulerBatch ordered = ordered(newGenerationId());
    this.queue.add(ordered);
    Assert.assertEquals(3.0, queuedBatchesGauge(), 0.0);

    removeNow();
    removeNow();
    removeNow();
    this.queue.finalizeBatch(finalized);
    Assert.assertEquals(2.0, queuedBatchesGauge(), 0.0);

    // A batch that fails is never finalized, and still leaves the queue.
    failed.future.completeExceptionally(new RuntimeException("failed"));
    Assert.assertEquals(1.0, queuedBatchesGauge(), 0.0);
    Assert.assertFalse(this.queue.contains(genId));

    this.queue.finalizeBatch(ordered);
    Assert.assertEquals(0.0, queuedBatchesGauge(), 0.0);
  }

  private double queuedBatchesGauge() {
    return this.registry.find("workScheduler.queuedBatchesTotal").gauge().value();
  }

  private static void awaitCondition(BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
    while (!condition.getAsBoolean()) {
      Assert.assertTrue("timed out", System.nanoTime() < deadline);
      Thread.onSpinWait();
    }
  }

  private SchedulerBatch removeNow() throws Exception {
    return removeAsync().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  private CompletableFuture<SchedulerBatch> removeAsync() {
    return CompletableFuture.supplyAsync(
        () -> {
          try {
            return this.queue.remove();
          } catch (InterruptedException e) {
            throw new IllegalStateException(e);
          }
        });
  }

  private static GenerationId newGenerationId() {
    return new GenerationId(new ObjectId(), Generation.CURRENT);
  }

  private IndexingSchedulerBatch addConcurrent(GenerationId genId) {
    IndexingSchedulerBatch batch = concurrent(genId);
    this.queue.add(batch);
    return batch;
  }

  private static IndexingSchedulerBatch ordered(GenerationId genId) {
    return batch(genId, Optional.of(new ObjectId()), false);
  }

  private static IndexingSchedulerBatch concurrent(GenerationId genId) {
    return batch(genId, Optional.of(new ObjectId()), true);
  }

  private static IndexingSchedulerBatch batch(
      GenerationId genId, Optional<ObjectId> attemptId, boolean runsConcurrently) {
    return new IndexingSchedulerBatch(
        List.of(),
        SCAN,
        DocumentIndexer.mockDocumentIndexer(),
        new CompletableFuture<>(),
        genId,
        attemptId,
        Optional.empty(),
        SearchIndex.mockIndexingMetricsUpdater(IndexDefinition.Type.SEARCH),
        runsConcurrently);
  }
}
