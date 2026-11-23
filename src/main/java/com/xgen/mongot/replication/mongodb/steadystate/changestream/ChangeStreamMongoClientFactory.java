package com.xgen.mongot.replication.mongodb.steadystate.changestream;

import com.google.common.annotations.VisibleForTesting;
import com.mongodb.MongoNamespace;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.metrics.MeterAndFtdcRegistry;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamAggregateOperationBuilder.AggregateOperationTemplate;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamAggregateOperationFactory;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamModeSelector;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamMongoClient;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamMongoCursorClient;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamPartition;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamResumeInfo;
import com.xgen.mongot.replication.mongodb.common.ChangeStreamThrottlingRetry;
import com.xgen.mongot.replication.mongodb.common.OverloadRejectionMetrics;
import com.xgen.mongot.replication.mongodb.common.PartitionedChangeStreamClient;
import com.xgen.mongot.replication.mongodb.common.ResumeTokenUtils;
import com.xgen.mongot.replication.mongodb.common.SessionRefresher;
import com.xgen.mongot.replication.mongodb.common.SplitEventChangeStreamClient;
import com.xgen.mongot.replication.mongodb.common.SteadyStateException;
import com.xgen.mongot.replication.mongodb.common.TimeableChangeStreamMongoClient;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.DurationUtils;
import com.xgen.mongot.util.mongodb.BatchMongoClient;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class ChangeStreamMongoClientFactory {
  private static final Logger LOG = LoggerFactory.getLogger(ChangeStreamMongoClientFactory.class);

  private final BatchMongoClient mongoClient;
  private final SessionRefresher sessionRefresher;
  private final ChangeStreamModeSelector modeSelector;
  private final int changeStreamQueryMaxTimeMs;
  private final Duration changeStreamCursorMaxTime;
  private final Optional<Integer> embeddingGetMoreBatchSize;
  private final List<String> excludedChangestreamFields;
  private final boolean matchCollectionUuidForUpdateLookup;
  private final MeterRegistry ftdcRegistry;
  private final MetricsFactory meterMetricsFactory;
  private final boolean enableSplitLargeChangeStreamEvents;
  private final int numParallelChangeStreamReaders;
  private final Optional<Executor> partitionReaderExecutor;
  private final Optional<PartitionedChangeStreamClient.Metrics> partitionReaderMetrics;
  /* Counts every overload rejection, independent of the retry flag */
  private final OverloadRejectionMetrics overloadRejections;
  /* Present only when RETRY_THROTTLED_GETMORE_ON_SAME_CURSOR is on */
  private final Optional<ChangeStreamThrottlingRetry> changeStreamThrottlingRetry;
  private final Supplier<Optional<BsonTimestamp>> majorityOptime;

  private ChangeStreamMongoClientFactory(
      BatchMongoClient mongoClient,
      SessionRefresher sessionRefresher,
      ChangeStreamModeSelector modeSelector,
      MeterAndFtdcRegistry meterAndFtdcRegistry,
      SteadyStateReplicationConfig replicationConfig,
      Optional<Executor> partitionReaderExecutor,
      Supplier<Optional<BsonTimestamp>> majorityOptime) {
    this.mongoClient = mongoClient;
    this.sessionRefresher = sessionRefresher;
    this.modeSelector = modeSelector;
    this.changeStreamQueryMaxTimeMs = replicationConfig.getChangeStreamQueryMaxTimeMs();
    this.changeStreamCursorMaxTime =
        Duration.of(replicationConfig.getChangeStreamCursorMaxTimeSec(), ChronoUnit.SECONDS);
    this.embeddingGetMoreBatchSize = replicationConfig.getEmbeddingGetMoreBatchSize();
    this.excludedChangestreamFields = replicationConfig.getExcludedChangestreamFields();
    this.matchCollectionUuidForUpdateLookup =
        replicationConfig.getMatchCollectionUuidForUpdateLookup();
    this.ftdcRegistry = meterAndFtdcRegistry.ftdcRegistry();
    this.meterMetricsFactory =
        new MetricsFactory("changestream", meterAndFtdcRegistry.meterRegistry());
    this.enableSplitLargeChangeStreamEvents =
        replicationConfig.getEnableSplitLargeChangeStreamEvents();
    this.numParallelChangeStreamReaders = replicationConfig.getNumParallelChangeStreamReaders();
    this.partitionReaderExecutor = partitionReaderExecutor;
    this.partitionReaderMetrics =
        partitionReaderExecutor.map(
            unused -> new PartitionedChangeStreamClient.Metrics(this.meterMetricsFactory));
    this.overloadRejections =
        OverloadRejectionMetrics.create(
            meterAndFtdcRegistry.meterRegistry(), OverloadRejectionMetrics.Phase.STEADY_STATE);
    this.changeStreamThrottlingRetry =
        replicationConfig.getRetryThrottledGetMoreOnSameCursor()
            ? Optional.of(
                ChangeStreamThrottlingRetry.create(
                    meterAndFtdcRegistry.meterRegistry(), replicationConfig.getReplicationType()))
            : Optional.empty();
    this.majorityOptime = majorityOptime;
  }

  @VisibleForTesting
  static ChangeStreamMongoClientFactory create(
      SessionRefresher sessionRefresher,
      BatchMongoClient mongoClient,
      ChangeStreamModeSelector modeSelector,
      MeterAndFtdcRegistry meterAndFtdcRegistry,
      SteadyStateReplicationConfig replicationConfig,
      Optional<Executor> partitionReaderExecutor) {
    return create(
        sessionRefresher,
        mongoClient,
        modeSelector,
        meterAndFtdcRegistry,
        replicationConfig,
        partitionReaderExecutor,
        Optional::empty);
  }

  static ChangeStreamMongoClientFactory create(
      SessionRefresher sessionRefresher,
      BatchMongoClient mongoClient,
      ChangeStreamModeSelector modeSelector,
      MeterAndFtdcRegistry meterAndFtdcRegistry,
      SteadyStateReplicationConfig replicationConfig,
      Optional<Executor> partitionReaderExecutor,
      Supplier<Optional<BsonTimestamp>> majorityOptime) {
    Check.argIsPositive(
        replicationConfig.getChangeStreamQueryMaxTimeMs(), "changeStreamQueryMaxTimeMs");
    Check.argIsPositive(
        replicationConfig.getChangeStreamCursorMaxTimeSec(), "changeStreamCursorMaxTimeSec");
    return new ChangeStreamMongoClientFactory(
        mongoClient,
        sessionRefresher,
        modeSelector,
        meterAndFtdcRegistry,
        replicationConfig,
        partitionReaderExecutor,
        majorityOptime);
  }

  /**
   * Starts a change stream on the supplied collection using the supplied {@link
   * AggregateOperationTemplate}. Uses the default batch size.
   */
  ChangeStreamMongoClient<SteadyStateException> resumeDefaultChangeStream(
      GenerationId generationId,
      AggregateOperationTemplate aggregateTemplate,
      BooleanSupplier stopRetrying) {

    ChangeStreamMongoClient<SteadyStateException> client =
        new ChangeStreamMongoCursorClient<>(
            generationId,
            this.mongoClient,
            this.sessionRefresher,
            aggregateTemplate,
            this.ftdcRegistry,
            SteadyStateException::wrapIfThrows,
            Optional.empty(),
            Optional.of(this.changeStreamQueryMaxTimeMs),
            Optional.of(this.overloadRejections),
            this.changeStreamThrottlingRetry.map(retry -> retry.withStopCondition(stopRetrying)));

    if (this.enableSplitLargeChangeStreamEvents) {
      return new SplitEventChangeStreamClient<>(
          client, SteadyStateException::wrapIfThrows, this.meterMetricsFactory, generationId);
    } else {
      return client;
    }
  }

  /**
   * Starts a change stream on the supplied collection using the supplied {@link
   * AggregateOperationTemplate}. Sets the batch size to the value specified in replication configs.
   */
  ChangeStreamMongoClient<SteadyStateException> resumeBatchSizeConfiguredChangeStream(
      GenerationId generationId,
      AggregateOperationTemplate aggregateTemplate,
      BooleanSupplier stopRetrying) {
    ChangeStreamMongoClient<SteadyStateException> client =
        new ChangeStreamMongoCursorClient<>(
            generationId,
            this.mongoClient,
            this.sessionRefresher,
            aggregateTemplate,
            this.ftdcRegistry,
            SteadyStateException::wrapIfThrows,
            this.embeddingGetMoreBatchSize,
            Optional.of(this.changeStreamQueryMaxTimeMs),
            Optional.of(this.overloadRejections),
            this.changeStreamThrottlingRetry.map(retry -> retry.withStopCondition(stopRetrying)));

    if (this.enableSplitLargeChangeStreamEvents) {
      return new SplitEventChangeStreamClient<>(
          client, SteadyStateException::wrapIfThrows, this.meterMetricsFactory, generationId);
    } else {
      return client;
    }
  }

  /**
   * Starts a change stream which might be restarted when {@link ChangeStreamMode} needs to be
   * switched.
   */
  private ModeAwareChangeStreamClient resumeModeAwareChangeStream(
      GenerationId generationId,
      ChangeStreamResumeInfo resumeInfo,
      IndexDefinition indexDefinition,
      boolean removeMatchCollectionUuid,
      BooleanSupplier stopRetrying) {

    var operationFactory = operationFactoryFor(indexDefinition, removeMatchCollectionUuid);

    return new ModeAwareChangeStreamClient(
        this.modeSelector,
        operationFactory,
        cursorFactoryFor(indexDefinition, stopRetrying),
        resumeInfo,
        generationId);
  }

  private ChangeStreamAggregateOperationFactory operationFactoryFor(
      IndexDefinition indexDefinition, boolean removeMatchCollectionUuid) {
    // removeMatchCollectionUuid will be true if change stream commands are failing because
    // matchCollectionUuidForUpdateLookup is unrecognized.
    return new ChangeStreamAggregateOperationFactory(
        indexDefinition,
        this.excludedChangestreamFields,
        !removeMatchCollectionUuid && this.matchCollectionUuidForUpdateLookup,
        this.enableSplitLargeChangeStreamEvents);
  }

  private ChangeStreamClientFactory cursorFactoryFor(
      IndexDefinition indexDefinition, BooleanSupplier stopRetrying) {
    return indexDefinition.isAutoEmbeddingIndex()
        ? (id, template) -> resumeBatchSizeConfiguredChangeStream(id, template, stopRetrying)
        : (id, template) -> resumeDefaultChangeStream(id, template, stopRetrying);
  }

  /**
   * Starts a change stream that restarts when its mode changes or its TTL expires. The caller
   * selects parallel readers using the same per-generation decision as partition checkpoint
   * tracking.
   *
   * <p>Throttled getMores are retried on the same cursor until {@code stopRetrying} is true, so the
   * caller can stop retries when it shuts down.
   */
  ChangeStreamMongoClient<SteadyStateException> resumeTimedModeAwareChangeStream(
      GenerationId generationId,
      ChangeStreamResumeInfo resumeInfo,
      IndexDefinition indexDefinition,
      boolean removeMatchCollectionUuid,
      boolean useParallelChangeStreamReaders,
      BooleanSupplier stopRetrying)
      throws SteadyStateException {
    if (useParallelChangeStreamReaders) {
      return resumePartitionedChangeStream(
          generationId, resumeInfo, indexDefinition, removeMatchCollectionUuid, stopRetrying);
    }

    MongoNamespace namespace = resumeInfo.getNamespace();
    TimedChangeStreamClientFactory clientFactory =
        (id, resumeToken) ->
            this.resumeModeAwareChangeStream(
                id,
                ChangeStreamResumeInfo.create(namespace, resumeToken),
                indexDefinition,
                removeMatchCollectionUuid,
                stopRetrying);

    // randomly distribute given ttl by 10% to avoid restarting all cursors in a short period
    Duration timeToLive =
        DurationUtils.getRandomlyDistributionDuration(this.changeStreamCursorMaxTime, 0.1);

    return new TimedChangeStreamClient(
        clientFactory.resumeChangeStream(generationId, resumeInfo.getResumeToken()),
        clientFactory,
        generationId,
        timeToLive);
  }

  /** Starts one change stream reader per partition. */
  private ChangeStreamMongoClient<SteadyStateException> resumePartitionedChangeStream(
      GenerationId generationId,
      ChangeStreamResumeInfo resumeInfo,
      IndexDefinition indexDefinition,
      boolean removeMatchCollectionUuid,
      BooleanSupplier stopRetrying)
      throws SteadyStateException {

    var operationFactory = operationFactoryFor(indexDefinition, removeMatchCollectionUuid);
    ChangeStreamClientFactory cursorFactory = cursorFactoryFor(indexDefinition, stopRetrying);
    var prefix = ResumeTokenUtils.tryParseResumeTokenPrefix(resumeInfo.getResumeToken());
    if (prefix.isEmpty()) {
      LOG.warn("Cannot determine partitioned resume policy from token prefix; resyncing index");
      throw SteadyStateException.createRequiresResync(
          "Cannot determine partitioned resume policy from resume token");
    }
    boolean resumeAfterInvalidate = prefix.orElseThrow().fromInvalidate();

    // Partition readers normally start inclusively at the shared token's timestamp. An invalidate
    // token must instead use startAfter; replaying it would repeat the lifecycle transition and
    // resume from the same invalidate token indefinitely.
    PartitionedChangeStreamClient.ReaderFactory<SteadyStateException> readerFactory =
        (unusedMongoClient, partition, start) ->
            resumeAfterInvalidate
                ? newPartitionReaderAfterInvalidate(
                    generationId, resumeInfo, operationFactory, cursorFactory, partition)
                : newPartitionReader(
                    generationId,
                    resumeInfo.getNamespace(),
                    operationFactory,
                    cursorFactory,
                    partition,
                    start);

    return PartitionedChangeStreamClient.resume(
        this.numParallelChangeStreamReaders,
        resumeInfo.getResumeToken(),
        this.mongoClient,
        readerFactory,
        this.partitionReaderExecutor.orElseThrow(),
        SteadyStateException::wrapIfThrows,
        this.partitionReaderMetrics.orElseThrow(),
        this.majorityOptime);
  }

  /**
   * Opens a partition with startAtOperationTime at the shared checkpoint's timestamp. Using
   * startAfter with the shared token can fail if this partition filters out that token's event. TTL
   * restarts use startAfter with this partition's own latest post-batch resume token.
   */
  @VisibleForTesting
  TimeableChangeStreamMongoClient<SteadyStateException> newPartitionReader(
      GenerationId generationId,
      MongoNamespace namespace,
      ChangeStreamAggregateOperationFactory operationFactory,
      ChangeStreamClientFactory cursorFactory,
      ChangeStreamPartition partition,
      BsonTimestamp start) {

    // Jitter the TTL so N partitions of one index don't all restart at once.
    Duration timeToLive =
        DurationUtils.getRandomlyDistributionDuration(this.changeStreamCursorMaxTime, 0.1);
    var initialClient =
        new ModeAwareChangeStreamClient(
            this.modeSelector,
            operationFactory,
            cursorFactory,
            namespace,
            start,
            partition,
            generationId);

    return new TimedChangeStreamClient(
        initialClient,
        partitionClientFactory(operationFactory, cursorFactory, namespace, partition),
        generationId,
        timeToLive);
  }

  /** Opens after an invalidate token so the lifecycle event is not replayed. */
  @VisibleForTesting
  TimeableChangeStreamMongoClient<SteadyStateException> newPartitionReaderAfterInvalidate(
      GenerationId generationId,
      ChangeStreamResumeInfo resumeInfo,
      ChangeStreamAggregateOperationFactory operationFactory,
      ChangeStreamClientFactory cursorFactory,
      ChangeStreamPartition partition) {
    // Jitter the TTL so N partitions of one index don't all restart at once.
    Duration timeToLive =
        DurationUtils.getRandomlyDistributionDuration(this.changeStreamCursorMaxTime, 0.1);
    var initialClient =
        new ModeAwareChangeStreamClient(
            this.modeSelector,
            operationFactory,
            cursorFactory,
            resumeInfo,
            partition,
            generationId);

    return new TimedChangeStreamClient(
        initialClient,
        partitionClientFactory(
            operationFactory, cursorFactory, resumeInfo.getNamespace(), partition),
        generationId,
        timeToLive);
  }

  /** Creates TTL replacements using startAfter with this partition's post-batch resume token. */
  @VisibleForTesting
  TimedChangeStreamClientFactory partitionClientFactory(
      ChangeStreamAggregateOperationFactory operationFactory,
      ChangeStreamClientFactory cursorFactory,
      MongoNamespace namespace,
      ChangeStreamPartition partition) {
    return (id, resumeToken) ->
        new ModeAwareChangeStreamClient(
            this.modeSelector,
            operationFactory,
            cursorFactory,
            ChangeStreamResumeInfo.create(namespace, resumeToken),
            partition,
            id);
  }

  @FunctionalInterface
  interface ChangeStreamClientFactory {

    ChangeStreamMongoClient<SteadyStateException> resumeChangeStream(
        GenerationId generationId, AggregateOperationTemplate aggregateTemplate);
  }

  /** Creates a client in its captured namespace using the supplied resume token. */
  @FunctionalInterface
  interface TimedChangeStreamClientFactory {

    TimeableChangeStreamMongoClient<SteadyStateException> resumeChangeStream(
        GenerationId generationId, BsonDocument resumeToken);
  }
}
