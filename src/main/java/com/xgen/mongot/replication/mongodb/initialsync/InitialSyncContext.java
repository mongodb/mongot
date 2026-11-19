package com.xgen.mongot.replication.mongodb.initialsync;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.DocumentEvent;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.IndexMetricsUpdater.ReplicationMetricsUpdater.InitialSyncMetrics;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.IndexDefinitionGeneration;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.monitor.Gate;
import com.xgen.mongot.replication.mongodb.common.AutoEmbeddingMaterializedViewConfig;
import com.xgen.mongot.replication.mongodb.common.DocumentIndexer;
import com.xgen.mongot.replication.mongodb.common.IndexCommitUserData;
import com.xgen.mongot.replication.mongodb.common.IndexingWorkScheduler;
import com.xgen.mongot.replication.mongodb.common.InitialSyncException;
import com.xgen.mongot.replication.mongodb.common.PauseInitialSyncException;
import com.xgen.mongot.replication.mongodb.common.SchedulerQueue;
import com.xgen.mongot.replication.mongodb.initialsync.config.InitialSyncConfig;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.bson.BsonTimestamp;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.TestOnly;

/** InitialSyncContext consolidates data and interfaces used throughout initial sync. */
public class InitialSyncContext {

  public final IndexDefinitionGeneration indexDefinitionGeneration;
  public final IndexingWorkScheduler indexingWorkScheduler;
  public final DocumentIndexer indexer;
  public final IndexMetricsUpdater indexMetricsUpdater;

  // Refers to the change stream buffer start time for buffered initial syncs, or the change stream
  // high water mark for bufferless initial syncs.
  private final Optional<BsonTimestamp> changeStreamResumeOperationTime;
  private final Optional<BsonTimestamp> changeStreamBufferEndOperationTime;
  private final Optional<Integer> embeddingGetMoreBatchSize;
  private final boolean useNaturalOrderScan;
  private final boolean enableParallelNaturalOrderScan;
  private final int parallelPartitionCount;
  private final int parallelScanMaxConcurrentBatches;
  private final boolean removeMatchCollectionUuid;
  private final Gate initialSyncGate;
  private final InitialSyncPauseState initialSyncPauseState;
  private final Optional<AutoEmbeddingMaterializedViewConfig> autoEmbeddingMaterializedViewConfig;
  private final FeatureFlags featureFlags;

  /**
   * Identifies this sync attempt to the scheduler. Cancelling with it makes the scheduler reject
   * the attempt's later batches, and tells it which dispatched batches the cancel covers.
   */
  private final ObjectId attemptId;

  private InitialSyncContext(
      IndexDefinitionGeneration indexDefinitionGeneration,
      IndexingWorkScheduler indexingWorkScheduler,
      DocumentIndexer indexer,
      Optional<BsonTimestamp> changeStreamResumeOperationTime,
      Optional<BsonTimestamp> changeStreamBufferEndOperationTime,
      IndexMetricsUpdater indexMetricsUpdater,
      Optional<Integer> embeddingGetMoreBatchSize,
      boolean removeMatchCollectionUuid,
      boolean useNaturalOrderScan,
      boolean enableParallelNaturalOrderScan,
      int parallelPartitionCount,
      int parallelScanMaxConcurrentBatches,
      Gate initialSyncGate,
      Optional<AutoEmbeddingMaterializedViewConfig> autoEmbeddingMaterializedViewConfig,
      FeatureFlags featureFlags,
      InitialSyncPauseState initialSyncPauseState,
      ObjectId attemptId) {

    this.indexDefinitionGeneration = indexDefinitionGeneration;
    this.indexingWorkScheduler = indexingWorkScheduler;
    this.indexer = indexer;
    this.changeStreamResumeOperationTime = changeStreamResumeOperationTime;
    this.changeStreamBufferEndOperationTime = changeStreamBufferEndOperationTime;
    this.indexMetricsUpdater = indexMetricsUpdater;
    this.embeddingGetMoreBatchSize =
        this.getIndexDefinition().isAutoEmbeddingIndex()
            ? embeddingGetMoreBatchSize
            : Optional.empty();
    this.useNaturalOrderScan = useNaturalOrderScan;
    this.enableParallelNaturalOrderScan = enableParallelNaturalOrderScan;
    this.parallelPartitionCount = parallelPartitionCount;
    this.parallelScanMaxConcurrentBatches = parallelScanMaxConcurrentBatches;
    this.removeMatchCollectionUuid = removeMatchCollectionUuid;
    this.initialSyncGate = initialSyncGate;
    this.initialSyncPauseState = initialSyncPauseState;
    this.autoEmbeddingMaterializedViewConfig = autoEmbeddingMaterializedViewConfig;
    this.featureFlags = featureFlags;
    this.attemptId = attemptId;
  }

  @TestOnly
  static InitialSyncContext create(
      IndexDefinitionGeneration indexDefinitionGeneration,
      IndexingWorkScheduler indexingWorkScheduler,
      DocumentIndexer indexer,
      IndexMetricsUpdater indexMetricsUpdater,
      Optional<Integer> embeddingGetMoreBatchSize,
      boolean removeMatchCollectionUuid,
      boolean useNaturalOrderScan,
      boolean enableParallelNaturalOrderScan,
      int parallelPartitionCount,
      Gate initialSyncGate) {
    return create(
        indexDefinitionGeneration,
        indexingWorkScheduler,
        indexer,
        indexMetricsUpdater,
        embeddingGetMoreBatchSize,
        removeMatchCollectionUuid,
        useNaturalOrderScan,
        enableParallelNaturalOrderScan,
        parallelPartitionCount,
        InitialSyncConfig.DEFAULT_PARALLEL_SCAN_MAX_CONCURRENT_BATCHES,
        initialSyncGate,
        Optional.empty(),
        FeatureFlags.getDefault(),
        new InitialSyncPauseState());
  }

  static InitialSyncContext create(
      IndexDefinitionGeneration indexDefinitionGeneration,
      IndexingWorkScheduler indexingWorkScheduler,
      DocumentIndexer indexer,
      IndexMetricsUpdater indexMetricsUpdater,
      Optional<Integer> embeddingGetMoreBatchSize,
      boolean removeMatchCollectionUuid,
      boolean useNaturalOrderScan,
      boolean enableParallelNaturalOrderScan,
      int parallelPartitionCount,
      int parallelScanMaxConcurrentBatches,
      Gate initialSyncGate,
      Optional<AutoEmbeddingMaterializedViewConfig> autoEmbeddingMaterializedViewConfig,
      FeatureFlags featureFlags,
      InitialSyncPauseState initialSyncPauseState) {

    return new InitialSyncContext(
        indexDefinitionGeneration,
        indexingWorkScheduler,
        indexer,
        Optional.empty(),
        Optional.empty(),
        indexMetricsUpdater,
        embeddingGetMoreBatchSize,
        removeMatchCollectionUuid,
        useNaturalOrderScan,
        enableParallelNaturalOrderScan,
        parallelPartitionCount,
        parallelScanMaxConcurrentBatches,
        initialSyncGate,
        autoEmbeddingMaterializedViewConfig,
        featureFlags,
        initialSyncPauseState,
        new ObjectId());
  }

  public FeatureFlags getFeatureFlags() {
    return this.featureFlags;
  }

  public GenerationId getGenerationId() {
    return this.indexDefinitionGeneration.getGenerationId();
  }

  public IndexDefinition getIndexDefinition() {
    return this.indexDefinitionGeneration.getIndexDefinition();
  }

  public ObjectId getIndexId() {
    return this.indexDefinitionGeneration.getIndexId();
  }

  public IndexFormatVersion getIndexFormatVersion() {
    return this.indexDefinitionGeneration.generation().capabilitiesFormatVersion();
  }

  public InitialSyncMetrics getInitialSyncMetricsUpdater() {
    return this.indexMetricsUpdater.getReplicationMetricsUpdater().getInitialSyncMetrics();
  }

  public IndexMetricsUpdater getIndexMetricsUpdater() {
    return this.indexMetricsUpdater;
  }

  public Optional<AutoEmbeddingMaterializedViewConfig> getAutoEmbeddingMaterializedViewConfig() {
    return this.autoEmbeddingMaterializedViewConfig;
  }

  /**
   * Gets the operation time at which collection change stream buffering began or the change stream
   * high water mark.
   *
   * <p>Throws if called on an {@code InitialSyncContext} without this information.
   */
  public BsonTimestamp getChangeStreamResumeOperationTime() {
    return this.changeStreamResumeOperationTime.orElseThrow();
  }

  /**
   * Gets the operation time at which collection change stream buffering ended.
   *
   * <p>Throws if called on an {@code InitialSyncContext} without this information.
   */
  public BsonTimestamp getChangeStreamBufferEndOperationTime() {
    return this.changeStreamBufferEndOperationTime.orElseThrow();
  }

  /**
   * Gets the batch size used for collection scan and change stream operations.
   *
   * <p>Batch size is only used for auto-embedding indexes to reduce memory pressure during
   * embedding retrieval and control the granularity of indexing progress updates. It will always be
   * empty if the index does not have vector auto-embedding fields.
   */
  public Optional<Integer> getEmbeddingGetMoreBatchSize() {
    return this.embeddingGetMoreBatchSize;
  }

  /**
   * Returns true if the matchCollectionUuidForUpdateLookup change stream parameter should be
   * removed because is unsupported.
   */
  public boolean isRemoveMatchCollectionUuid() {
    return this.removeMatchCollectionUuid;
  }

  public boolean useNaturalOrderScan() {
    return this.useNaturalOrderScan;
  }

  /**
   * Returns true if the natural-order collection scan may be split into disjoint {@code $recordId}
   * partitions scanned in parallel. Only meaningful alongside {@link #useNaturalOrderScan()}.
   */
  public boolean isParallelNaturalOrderScanEnabled() {
    return this.enableParallelNaturalOrderScan;
  }

  /** Returns the number of partitions to use when parallel natural-order scan is enabled. */
  public int getParallelPartitionCount() {
    return this.parallelPartitionCount;
  }

  /**
   * Returns the configured maximum number of one index's collection-scan batches indexed at the
   * same time during a parallel natural-order scan. 1 means batches are strictly serialized.
   */
  public int getParallelScanMaxConcurrentBatches() {
    return this.parallelScanMaxConcurrentBatches;
  }

  /**
   * Schedules a batch of document events to be indexed. Shortcut for {@link
   * IndexingWorkScheduler#schedule}.
   *
   * @param batch Documents to be indexed.
   * @param priority Index priority for documents.
   * @param commitUserData User index data to commit.
   * @return Future to index document events.
   * @throws InitialSyncException if initial syncs are paused.
   */
  public CompletableFuture<Void> schedule(
      List<DocumentEvent> batch,
      SchedulerQueue.Priority priority,
      IndexCommitUserData commitUserData) {
    return schedule(batch, priority, Optional.of(commitUserData));
  }

  private CompletableFuture<Void> schedule(
      List<DocumentEvent> batch,
      SchedulerQueue.Priority priority,
      Optional<IndexCommitUserData> commitUserData) {
    return schedule(batch, priority, commitUserData, false);
  }

  private CompletableFuture<Void> schedule(
      List<DocumentEvent> batch,
      SchedulerQueue.Priority priority,
      Optional<IndexCommitUserData> commitUserData,
      boolean runsConcurrently) {

    if (this.initialSyncGate.isClosed()) {
      return CompletableFuture.failedFuture(
          InitialSyncException.createResumableTransient(
              new PauseInitialSyncException("Initial syncs are paused")));
    }
    if (this.initialSyncPauseState.isPaused(getIndexId())) {
      return CompletableFuture.failedFuture(
          InitialSyncException.createResumableTransient(
              new PauseInitialSyncException(
                  "Initial sync for index " + getIndexId() + " is paused")));
    }
    if (runsConcurrently) {
      return this.indexingWorkScheduler.schedule(
          batch,
          priority,
          this.indexer,
          getGenerationId(),
          Optional.of(this.attemptId),
          commitUserData,
          this.indexMetricsUpdater.getIndexingMetricsUpdater(),
          true);
    }
    return this.indexingWorkScheduler.schedule(
        batch,
        priority,
        this.indexer,
        getGenerationId(),
        Optional.of(this.attemptId),
        commitUserData,
        this.indexMetricsUpdater.getIndexingMetricsUpdater());
  }

  /**
   * Schedules a batch to be indexed without staging commit data with it, for a sync that uses the
   * parallel collection scan, whether the batch comes from the scan or from the change stream that
   * follows it: one supplier assembles every partition's position, whereas a per-batch blob would
   * let whichever partition committed last overwrite the others.
   */
  public CompletableFuture<Void> scheduleWithoutCommitUserData(
      List<DocumentEvent> batch, SchedulerQueue.Priority priority) {
    return schedule(batch, priority, Optional.empty());
  }

  /**
   * Schedules a parallel-scan batch without commit data, like {@link
   * #scheduleWithoutCommitUserData}, but the batch may be indexed alongside this sync's other scan
   * batches. The caller must keep no more than {@link #getParallelScanMaxConcurrentBatches()} of
   * them outstanding. It is scheduled as an ordinary batch instead when that limit is 1, and always
   * for auto-embedding indexes.
   *
   * <p>Every partition's scan must have settled its batches before the sync schedules an ordinary
   * batch, which the scan window already guarantees.
   */
  public CompletableFuture<Void> scheduleParallelScanBatch(
      List<DocumentEvent> batch, SchedulerQueue.Priority priority) {
    return schedule(batch, priority, Optional.empty(), runsParallelScanBatchesConcurrently());
  }

  /**
   * Whether {@link #scheduleParallelScanBatch} lets this sync's scan batches be indexed alongside
   * each other. Auto-embedding indexes never do, and neither does a limit of 1.
   */
  boolean runsParallelScanBatchesConcurrently() {
    return this.parallelScanMaxConcurrentBatches > 1
        && !getIndexDefinition().isAutoEmbeddingIndex();
  }

  /**
   * Cancels all batches for this context's GenerationId. Later batches of this sync attempt are
   * rejected.
   *
   * <p>Shortcut for {@link IndexingWorkScheduler#cancel}
   */
  public CompletableFuture<Void> cancel(Throwable reason) {
    return this.indexingWorkScheduler.cancel(
        getGenerationId(), Optional.of(this.attemptId), reason);
  }

  /** A string used to uniquely identify InitialSyncContext. */
  public String uniqueString() {
    return this.indexDefinitionGeneration.getGenerationId().uniqueString();
  }

  /**
   * Creates a new {@code InitialSyncContext} with additional context from an in-progress change
   * stream buffer operation or an in-progress change stream event application.
   */
  InitialSyncContext withProgress(BsonTimestamp changeStreamResumeOperationTime) {
    return withProgress(Optional.of(changeStreamResumeOperationTime), Optional.empty());
  }

  /**
   * Creates a new {@code InitialSyncContext} with additional context from a completed change stream
   * buffer operation.
   */
  InitialSyncContext withProgress(
      BsonTimestamp changeStreamResumeOperationTime,
      BsonTimestamp changeStreamBufferEndOperationTime) {
    return withProgress(
        Optional.of(changeStreamResumeOperationTime),
        Optional.of(changeStreamBufferEndOperationTime));
  }

  private InitialSyncContext withProgress(
      Optional<BsonTimestamp> changeStreamResumeOperationTime,
      Optional<BsonTimestamp> changeStreamBufferEndOperationTime) {
    return new InitialSyncContext(
        this.indexDefinitionGeneration,
        this.indexingWorkScheduler,
        this.indexer,
        changeStreamResumeOperationTime,
        changeStreamBufferEndOperationTime,
        this.indexMetricsUpdater,
        this.embeddingGetMoreBatchSize,
        this.removeMatchCollectionUuid,
        this.useNaturalOrderScan,
        this.enableParallelNaturalOrderScan,
        this.parallelPartitionCount,
        this.parallelScanMaxConcurrentBatches,
        this.initialSyncGate,
        this.autoEmbeddingMaterializedViewConfig,
        this.featureFlags,
        this.initialSyncPauseState,
        this.attemptId);
  }
}
