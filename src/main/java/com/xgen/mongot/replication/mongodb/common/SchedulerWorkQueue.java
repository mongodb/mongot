package com.xgen.mongot.replication.mongodb.common;

import com.google.common.annotations.VisibleForTesting;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.replication.mongodb.common.SchedulerQueue.SchedulerBatch;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.TestOnly;

/**
 * The queue of {@link SchedulerBatch}es an indexing or decoding scheduler draws work from. {@link
 * SchedulerQueue} runs one batch of an index at a time. {@link ConcurrentBatchSchedulerQueue}
 * additionally lets batches marked concurrent run alongside other batches of their index.
 */
interface SchedulerWorkQueue<T extends SchedulerBatch> {

  /** Adds a batch behind any other batches previously enqueued for its index. */
  void add(T batch);

  /**
   * Removes and returns the next batch to be processed, blocking until one is available. After that
   * batch has been processed, either cancel or finalizeBatch should be called, but not both.
   */
  T remove() throws InterruptedException;

  /** Marks a batch returned by {@link #remove} as processed, so its index's next batch can run. */
  void finalizeBatch(T batch);

  /**
   * Cancels further processing for the index and completes the futures of its unscheduled batches
   * with the reason. Returns a future that completes once already scheduled work finishes.
   */
  CompletableFuture<Void> cancel(
      GenerationId generationId, Optional<ObjectId> attemptId, Throwable reason);

  /** Returns true if the queue has no work in it. */
  boolean isEmpty();

  /** Returns true if the queue contains a batch for the given generationId. */
  @TestOnly
  @VisibleForTesting
  boolean contains(GenerationId generationId);
}
