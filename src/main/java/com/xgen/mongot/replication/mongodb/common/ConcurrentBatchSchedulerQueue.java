package com.xgen.mongot.replication.mongodb.common;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.metrics.MetricsFactory;
import io.micrometer.core.instrument.Tags;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.TestOnly;

/**
 * A {@link SchedulerWorkQueue} that lets the batches of one index with {@link
 * IndexingSchedulerBatch#runsConcurrently runsConcurrently} set run at the same time. Every batch
 * is queued, dispatched and cancelled by a wrapped {@link SchedulerQueue}, which hands out one
 * batch per index at a time. A concurrent batch is released from that limit as soon as it is
 * dispatched, so the next batch of its index can be dispatched while it runs.
 *
 * <p>The producer of concurrent batches owns their ordering, resume bookkeeping and the number it
 * keeps outstanding per index, which this queue does not limit (the parallel collection scan keeps
 * one outstanding batch per partition, caps them across partitions, and tracks each partition's
 * resume position itself). An index must not have both concurrent and non-concurrent batches at
 * once, and {@link #add} rejects one that does.
 *
 * <p>{@link #cancel} is generation-wide, as in {@link SchedulerQueue}. The returned future
 * completes once every in-flight batch of the generation has finished. A failed concurrent batch
 * leaves the queue on its own, but the producer must still call {@link #cancel} to stop the rest of
 * its generation. A batch that a cancel reaches while it is being dispatched is recognised only by
 * its attempt id, so a cancel that can land then must carry it.
 */
public class ConcurrentBatchSchedulerQueue<T extends IndexingSchedulerBatch>
    implements SchedulerWorkQueue<T> {

  // Every method holds this queue's lock for the whole of its call, including calls into the
  // wrapped queue. The two locks are therefore always taken in the same order, and a callback the
  // wrapped queue runs (such as a failed batch's future calling cancel()) re-enters a lock its
  // thread already holds. The one exception is the wait in remove(), which must not hold the lock
  // or add() could never supply a batch. The wrapped queue never calls back into this class from
  // there.
  private final SchedulerQueue<T> queue;

  /**
   * Per generation, the concurrent batches that were dispatched and have not been released. The
   * wrapped queue stops tracking a concurrent batch once it is dispatched. A batch whose future is
   * done no longer counts as running, whether or not its release has run yet.
   */
  @GuardedBy("this")
  private final Map<GenerationId, Set<T>> inFlightConcurrentBatchesMap;

  /**
   * In-flight batches that a {@link #cancel} has already covered. As in {@link SchedulerQueue}, a
   * cancelled batch that is still running no longer counts towards {@link #isEmpty} or {@link
   * #contains}, so a scheduler can shut down once its generations are cancelled.
   */
  @GuardedBy("this")
  private final Set<T> cancelledInFlightBatches = new HashSet<>();

  /** Concurrent batches that were dispatched and have not finished, across all indexes. */
  private final AtomicLong concurrentBatchesInFlight;

  ConcurrentBatchSchedulerQueue(CommonReplicationConfig.Type type, MetricsFactory metricsFactory) {
    this.queue = new SchedulerQueue<>(type, metricsFactory, false);
    this.inFlightConcurrentBatchesMap = new HashMap<>();
    Tags typeTag = Tags.of("replicationType", type.name());
    this.concurrentBatchesInFlight = metricsFactory.numGauge("concurrentBatchesInFlight", typeTag);
  }

  ConcurrentBatchSchedulerQueue(MetricsFactory metricsFactory) {
    this(CommonReplicationConfig.Type.DEFAULT, metricsFactory);
  }

  /**
   * Adds a batch.
   *
   * @throws IllegalStateException if the index has batches of the other kind, which would otherwise
   *     silently serialize the concurrent batches behind a non-concurrent one
   */
  @Override
  public synchronized void add(T batch) {
    checkState(
        !mixesKinds(batch),
        "an index cannot have both concurrent and non-concurrent batches: %s",
        batch.generationId);
    this.queue.add(batch);
  }

  // An index only ever holds one kind of batch, so its first queued batch tells which kind.
  private boolean mixesKinds(T batch) {
    boolean queuedOfOtherKind =
        this.queue
            .peekHead(batch.generationId)
            .filter(queued -> queued.runsConcurrently != batch.runsConcurrently)
            .isPresent();
    return queuedOfOtherKind
        || (!batch.runsConcurrently && hasRunningConcurrent(batch.generationId));
  }

  @Override
  public T remove() throws InterruptedException {
    // Waits for a batch, so it must not hold this queue's lock.
    T batch = this.queue.remove();
    if (batch.runsConcurrently) {
      trackInFlight(batch);
    }
    return batch;
  }

  /**
   * Hands the batch over from the wrapped queue to this one. The wrapped queue holds it until this
   * has moved it, so a {@link #cancel} or {@link #isEmpty} always finds it in one of the two.
   */
  private synchronized void trackInFlight(T batch) {
    this.inFlightConcurrentBatchesMap
        .computeIfAbsent(batch.generationId, unused -> new LinkedHashSet<>())
        .add(batch);
    this.concurrentBatchesInFlight.incrementAndGet();
    // remove() takes the batch from the wrapped queue without this lock, so other threads can run
    // before this method does. For example:
    //   1. remove() takes batch A.
    //   2. cancel() cancels A's attempt, and a new attempt adds batch B.
    //   3. This method runs for A.
    // The wrapped queue now holds B, not A, so it must not be asked to requeue A. A is still
    // tracked, so it is released when it finishes, and the cancel in step 2 waits for it.
    if (this.queue.hasCancelledAttempt(batch)) {
      // The cancel dropped the index's list, but the wrapped queue still names A as in flight, and
      // would take the next attempt's first batch for A when cancelled.
      this.queue.clearInFlightBatch(batch.generationId, batch);
      this.cancelledInFlightBatches.add(batch);
    } else {
      // Lets the index's next batch be dispatched while this one runs. The batch stays counted in
      // the queued gauges until it finishes, see release().
      this.queue.removeBatchAndRequeueIndex(batch);
    }
    // Releases a batch that fails without being finalized.
    batch.future.whenComplete((result, throwable) -> release(batch));
  }

  @Override
  public synchronized void finalizeBatch(T batch) {
    if (batch.runsConcurrently) {
      release(batch);
    } else {
      this.queue.finalizeBatch(batch);
    }
  }

  @Override
  public synchronized CompletableFuture<Void> cancel(
      GenerationId generationId, Optional<ObjectId> attemptId, Throwable reason) {
    CompletableFuture<Void> queueFuture = this.queue.cancel(generationId, attemptId, reason);
    Set<T> inFlight = this.inFlightConcurrentBatchesMap.get(generationId);
    if (inFlight == null) {
      return queueFuture;
    }
    // The wrapped queue's future covers a batch it has dispatched that is not tracked here yet.
    List<CompletableFuture<Void>> futures = new ArrayList<>();
    futures.add(queueFuture);
    inFlight.forEach(batch -> futures.add(batch.future));
    this.cancelledInFlightBatches.addAll(inFlight);
    return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
  }

  /** Ends a concurrent batch's run. A batch is released once, however it finishes. */
  private synchronized void release(T batch) {
    Set<T> inFlight = this.inFlightConcurrentBatchesMap.get(batch.generationId);
    if (inFlight == null || !inFlight.remove(batch)) {
      return;
    }
    this.cancelledInFlightBatches.remove(batch);
    this.concurrentBatchesInFlight.decrementAndGet();
    if (inFlight.isEmpty()) {
      this.inFlightConcurrentBatchesMap.remove(batch.generationId);
    }
    this.queue.recordDequeued(batch);
  }

  @Override
  public synchronized boolean isEmpty() {
    return this.queue.isEmpty()
        && this.inFlightConcurrentBatchesMap.keySet().stream()
            .noneMatch(this::hasUncancelledRunningConcurrent);
  }

  @TestOnly
  @VisibleForTesting
  @Override
  public synchronized boolean contains(GenerationId generationId) {
    return this.queue.contains(generationId) || hasUncancelledRunningConcurrent(generationId);
  }

  // A failed batch's future can complete before the callback that releases it has run, so a batch
  // whose future is done no longer counts as running, whether or not it has been released yet.
  private synchronized boolean hasRunningConcurrent(GenerationId generationId) {
    Set<T> inFlight = this.inFlightConcurrentBatchesMap.get(generationId);
    return inFlight != null && inFlight.stream().anyMatch(batch -> !batch.future.isDone());
  }

  private synchronized boolean hasUncancelledRunningConcurrent(GenerationId generationId) {
    Set<T> inFlight = this.inFlightConcurrentBatchesMap.get(generationId);
    Set<T> cancelled = this.cancelledInFlightBatches;
    return inFlight != null
        && inFlight.stream()
            .anyMatch(batch -> !batch.future.isDone() && !cancelled.contains(batch));
  }
}
