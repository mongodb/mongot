package com.xgen.mongot.index;

import static com.xgen.mongot.index.IndexTypeData.INDEX_TYPE_TAG_NAME;
import static com.xgen.mongot.index.IndexTypeData.getIndexTypeTag;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CaseFormat;
import com.google.common.flogger.FluentLogger;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexCapabilities;
import com.xgen.mongot.index.definition.VectorIndexCapabilities;
import com.xgen.mongot.index.query.CollectorQuery;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.Query;
import com.xgen.mongot.index.query.collectors.Collector;
import com.xgen.mongot.index.query.collectors.DrillSidewaysInfoBuilder.DrillSidewaysInfo.QueryOptimizationStatus;
import com.xgen.mongot.index.query.collectors.FacetCollector;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.TextOperator;
import com.xgen.mongot.index.query.operators.VectorSearchCriteria;
import com.xgen.mongot.index.query.operators.mql.MqlFilterOperator;
import com.xgen.mongot.index.query.scores.Score;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.metrics.PerIndexMetricsFactory;
import com.xgen.mongot.metrics.ServerStatusDataExtractor;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.Enums;
import com.xgen.mongot.util.bson.Vector;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.lucene.search.TotalHits;
import org.jetbrains.annotations.TestOnly;

/**
 * An IndexMetricsUpdater registers index-related metrics with a {@link PerIndexMetricsFactory} and
 * provides objects, mainly Micrometer instruments, that can be used by consuming code to update
 * their values.
 */
public class IndexMetricsUpdater implements Closeable {
  public static final String NAMESPACE = "index.stats";
  private static final double[] NUM_CANDIDATES_BUCKETS = {100, 500, 1000, 2000, 5000, 10_000};
  private static final double[] LIMIT_BUCKETS = {10, 50, 100, 200, 500, 1000};
  private static final double[] VISITED_NODES_BUCKETS = {
    100, 500, 1000, 2000, 5000, 10_000, 50_000
  };

  /**
   * Upper bounds for {@code totalFacetBucketsPerQuery} (facet bucket demand per query).
   *
   * <p>Kept coarse (vs finer histograms) to limit Prometheus series: tail-focused bands around the
   * 10k bucket-limit context; use {@code sum}/{@code count} on export for mean demand.
   */
  private static final double[] TOTAL_FACET_BUCKETS_BUCKETS = {1000, 10_000, 50_000};

  /**
   * Histogram bounds for query-optimizer fixed-point iteration counts. Most queries finish in 1
   * iteration. Counts never exceed the engines' 8-iteration cap; a run aborted at the cap records
   * exactly 8, indistinguishable here from convergence in 8, so cap aborts surface only in the
   * engines' warning logs.
   */
  private static final double[] OPTIMIZER_ITERATIONS_BUCKETS = {1, 2, 4, 8};

  /**
   * Histogram bounds (seconds) for the wall-clock cost of one optimize call. Spans 50us through
   * 10ms; samples above 10ms fall in the implicit +Inf bucket and signal a regression to
   * investigate.
   */
  private static final double[] OPTIMIZER_LATENCY_SECONDS_BUCKETS = {
    0.00005, 0.0001, 0.0005, 0.001, 0.005, 0.01
  };

  /**
   * Metric prefix for per-rule optimizer firing counters. The full metric name is {@code
   * <prefix><RuleName>}, so each new rule adds one counter. Rule names are matched against the
   * strings in {@code RewriteRule.name()} when the engine increments on a successful firing.
   */
  private static final String OPTIMIZER_RULE_FIRED_PREFIX = "optimizer.rule.fired.";

  /** Rule name constants for the range-bounds merge optimizer rules. */
  public static final String OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_SIMPLE_CLAUSE =
      "RangeBoundsMergeMqlSimpleClauseRule";

  public static final String OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_AND_CLAUSE =
      "RangeBoundsMergeMqlAndClauseRule";

  public static final String OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_OPERATOR =
      "RangeBoundsMergeOperatorRule";

  private final IndexDefinition indexDefinition;
  private final PerIndexMetricsFactory metricsFactory;
  private final IndexingMetricsUpdater indexingMetricsUpdater;
  private final QueryingMetricsUpdater queryingMetricsUpdater;
  private final ReplicationMetricsUpdater replicationMetricsUpdater;
  private final IndexMetricValuesSupplier indexMetricValuesSupplier;

  private static final String INDEX_FEATURE_VERSION_NAME = "indexFeatureVersion";

  /** Reports the actual method KNN search selected at query time. */
  public enum KnnSearchMode {
    APPROXIMATE,
    EXACT,
    FALLBACK_TO_EXACT,
    FULL_SCAN,
  }

  /**
   * IndexMetricsUpdater takes ownership over queryingMetricsUpdater, indexMetricValuesSupplier,
   * replicationMetricsUpdater and metricsFactory.
   */
  private IndexMetricsUpdater(
      IndexDefinition indexDefinition,
      IndexingMetricsUpdater indexingMetricsUpdater,
      QueryingMetricsUpdater queryingMetricsUpdater,
      ReplicationMetricsUpdater replicationMetricsUpdater,
      IndexMetricValuesSupplier indexMetricValuesSupplier,
      PerIndexMetricsFactory metricsFactory) {
    this.indexDefinition = indexDefinition;
    this.metricsFactory = metricsFactory;

    this.indexingMetricsUpdater = indexingMetricsUpdater;
    this.queryingMetricsUpdater = queryingMetricsUpdater;
    this.replicationMetricsUpdater = replicationMetricsUpdater;
    this.indexMetricValuesSupplier = indexMetricValuesSupplier;

    this.metricsFactory
        .perIndexNumGauge(INDEX_FEATURE_VERSION_NAME)
        .set(this.indexDefinition.getParsedIndexFeatureVersion());
  }

  @VisibleForTesting
  public IndexMetricsUpdater(
      IndexDefinition indexDefinition,
      IndexMetricValuesSupplier indexMetricValuesSupplier,
      PerIndexMetricsFactory metricsFactory) {
    this(
        indexDefinition,
        new IndexingMetricsUpdater(
            metricsFactory.childMetricsFactory(IndexingMetricsUpdater.NAMESPACE),
            indexDefinition.getType(),
            getIndexTypeTag(indexDefinition),
            indexDefinition.getParsedIndexFeatureVersion(),
            true),
        new QueryingMetricsUpdater(
            metricsFactory.childMetricsFactory(QueryingMetricsUpdater.NAMESPACE),
            getIndexTypeTag(indexDefinition),
            indexDefinition.getParsedIndexFeatureVersion(),
            true,
            /* isSearchAggregationEnabled= */ true),
        new ReplicationMetricsUpdater(
            metricsFactory.childMetricsFactory(ReplicationMetricsUpdater.NAMESPACE),
            indexDefinition),
        indexMetricValuesSupplier,
        metricsFactory);
  }

  public IndexDefinition getIndexDefinition() {
    return this.indexDefinition;
  }

  public PerIndexMetricsFactory getMetricsFactory() {
    return this.metricsFactory;
  }

  public IndexingMetricsUpdater getIndexingMetricsUpdater() {
    return this.indexingMetricsUpdater;
  }

  public QueryingMetricsUpdater getQueryingMetricsUpdater() {
    return this.queryingMetricsUpdater;
  }

  public ReplicationMetricsUpdater getReplicationMetricsUpdater() {
    return this.replicationMetricsUpdater;
  }

  @TestOnly
  public IndexMetricValuesSupplier getIndexMetricValuesSupplier() {
    return this.indexMetricValuesSupplier;
  }

  /**
   * Returns the cached index size in bytes.
   *
   * <p>This method delegates to {@link IndexMetricValuesSupplier#getCachedIndexSize()}, which
   * returns a pre-computed value updated during async metrics collection. This is safe to call on
   * hot paths like query execution, as it never triggers expensive operations like directory walks.
   *
   * @return the cached index size in bytes, or 0 if not yet computed
   */
  public long getIndexSize() {
    return this.indexMetricValuesSupplier.getCachedIndexSize();
  }

  /** Recomputes the index size in bytes, refreshing the value {@link #getIndexSize()} reports. */
  public long refreshAndGetIndexSize() throws IOException {
    return this.indexMetricValuesSupplier.refreshAndGetIndexSize();
  }

  /** Returns the index's current document counts, without snapshotting the other metrics. */
  public DocCounts getDocCounts() {
    return this.indexMetricValuesSupplier.getDocCounts();
  }

  /**
   * Gets a snapshot of the current value of all the index metrics tracked by this {@code
   * IndexMetricsUpdater}.
   *
   * <p>Some metrics may be expensive to snapshot, and care should be taken to not call this method
   * more than is necessary (for example, multiple times in a loop for the same index).
   *
   * @return a record of metrics and values for this index
   */
  public IndexMetrics getMetrics() {
    IndexDefinition indexDefinition = getIndexDefinition();
    // Refresh once so the getters below read a single snapshot rather than re-reading per value.
    this.indexMetricValuesSupplier.refreshMetrics();
    // Mockito mocks of the supplier return null from this record-typed default method.
    VectorliteIndexMetrics engineMetrics =
        Objects.requireNonNullElse(
            this.indexMetricValuesSupplier.getVectorliteIndexMetrics(),
            VectorliteIndexMetrics.ZERO);
    VectorliteIndexMetrics.TieredStorageMetrics tiered = engineMetrics.tieredStorage();
    return IndexMetrics.create(
        indexDefinition,
        this.indexMetricValuesSupplier.getIndexStatus(),
        getIndexingMetricsUpdater()
            .getMetrics(
                this.indexMetricValuesSupplier,
                computeNumNestedVectorFields(indexDefinition),
                tiered),
        getQueryingMetricsUpdater().getMetrics(tiered));
  }

  private int computeNumNestedVectorFields(IndexDefinition indexDefinition) {
    if (indexDefinition.getType() != IndexDefinition.Type.VECTOR_SEARCH) {
      return 0;
    }
    var vectorDef = indexDefinition.asVectorDefinition();
    if (vectorDef.getNestedRoot().isEmpty()) {
      return 0;
    }
    var nestedRoot = vectorDef.getNestedRoot().get();
    return (int)
        vectorDef.getFields().stream()
            .filter(field -> field.isVectorField() && field.getPath().isChildOf(nestedRoot))
            .count();
  }

  /** De-registers all metrics for the index. */
  @Override
  public void close() {
    this.metricsFactory.close();
    this.indexingMetricsUpdater.close();
    this.queryingMetricsUpdater.close();
    this.replicationMetricsUpdater.close();
    this.indexMetricValuesSupplier.close();
  }

  public static class IndexingMetricsUpdater implements Closeable {
    public static final String NAMESPACE = "indexing";

    static final String TOTAL_BYTES_PROCESSED_COUNTER_NAME = "totalBytesProcessed";
    static final String OPTIME_GAUGE_NAME = "replicationOpTime";
    static final String MAX_POSSIBLE_OPTIME_NAME = "maxPossibleReplicationOpTime";
    static final String REPLICATION_LAG_MILLISECONDS_NAME = "replicationLagMs";
    static final String LUCENE_VISIBLE_OPTIME_NAME = "luceneVisibleOpTime";
    static final String COMMIT_TIMER_NAME = "commitDurations";
    static final String INITIAL_SYNC_EXCEPTION_COUNTER_NAME = "initialSyncExceptions";
    static final String CONSECUTIVE_INITIAL_SYNC_RESYNC_EXCEPTIONS_NAME =
        "consecutiveInitialSyncResyncExceptions";
    static final String STEADY_STATE_EXCEPTION_COUNTER_NAME = "steadyStateExceptions";
    static final String SOURCE_COLLECTION_DOC_COUNT_NAME = "sourceCollectionDocCount";
    static final String SOURCE_COLLECTION_CHECK_INDEXED_DOC_COUNT_NAME =
        "sourceCollectionCheckIndexedDocCount";
    static final String SORTABLE_STRING_TRUNCATED = "sortableStringTruncated";
    static final String INVALID_GEOMETRY_FIELD = "invalidGeometryField";
    static final String VECTOR_FIELDS_INDEXED = "vectorFieldsIndexed";
    static final String INDEX_TYPE_TAG_NAME = "indexType";
    static final String LARGE_CHANGE_STREAM_EVENTS = "largeChangeStreamEvents";
    static final String CHANGE_STREAM_UPDATE_TO_DELETE = "changeStreamUpdateToDelete";
    static final String BLOOM_FILTER_ID_POSTING_CREATED = "bloomFilterIdPostingCreated";
    static final String LUCENE_99_ID_POSTING_CREATED = "lucene99IdPostingCreated";

    @VisibleForTesting
    public static final List<Bytes> CHANGE_STREAM_EVENT_SIZE_THRESHOLDS =
        List.of(Bytes.ofMebi(10), Bytes.ofMebi(12), Bytes.ofMebi(14), Bytes.ofMebi(15));

    private final PerIndexMetricsFactory metricsFactory;
    private final Map<DocumentEvent.EventType, Counter> documentEventTypeCounterMap;
    private final Counter totalBytesProcessedCounter;
    private final Timer commitTimer;
    private final Counter initialSyncExceptionCounter;
    private final AtomicLong consecutiveInitialSyncResyncExceptions;
    private final AtomicReference<Optional<SourceCollectionDocCounts>> sourceCollectionDocCounts;
    private final Counter steadyStateExceptionCounter;
    private final Counter sortableStringTruncated;
    private final Counter invalidGeometryField;
    private final Counter vectorFieldsIndexed;
    private final ReplicationOpTimeInfo replicationOpTimeInfo;
    private final Timer batchIndexingTimer;
    private final Map<Bytes, Counter> changeStreamEventSizeCounters;
    private final Counter updatesDeletedMissingFullDocument;
    private final Counter updatesDeletedMissingDocumentId;
    private final UpdateToDeleteConversionTracker updateToDeleteConversionTracker =
        new UpdateToDeleteConversionTracker();
    private final Counter bloomFilterIdPostingCreatedCounter;
    private final Counter lucene99IdPostingCreatedCounter;

    @VisibleForTesting
    public IndexingMetricsUpdater(
        PerIndexMetricsFactory metricsFactory, IndexDefinition.Type indexType) {
      this(
          metricsFactory,
          indexType,
          indexType == IndexDefinition.Type.SEARCH
              ? IndexTypeData.IndexTypeTag.TAG_SEARCH
              : IndexTypeData.IndexTypeTag.TAG_VECTOR_SEARCH,
          indexType == IndexDefinition.Type.SEARCH
              ? SearchIndexCapabilities.CURRENT_FEATURE_VERSION
              : VectorIndexCapabilities.CURRENT_FEATURE_VERSION,
          true);
    }

    /** Constructs IndexingMetricsUpdater from metrics factory and indexType. */
    public IndexingMetricsUpdater(
        PerIndexMetricsFactory metricsFactory,
        IndexDefinition.Type indexType,
        IndexTypeData.IndexTypeTag indexTypeTag,
        int indexFeatureVersion,
        boolean isIndexFeatureVersionFourEnabled) {
      Tags indexFeatureVersionTag =
          isIndexFeatureVersionFourEnabled
              ? Tags.of(INDEX_FEATURE_VERSION_NAME, String.valueOf(indexFeatureVersion))
              : Tags.empty();
      Tags indexTypeTags = Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue);
      this.metricsFactory = metricsFactory;
      // Process-level factory for metrics that don't need a per-index breakdown in FTDC or MMS
      // (see PerIndexMetricsFactory#getProcessMetricsFactory). Per-index metrics support the
      // IndexStats snapshot or investigations that need to identify an affected index.
      MetricsFactory processMetricsFactory = metricsFactory.getProcessMetricsFactory();
      this.totalBytesProcessedCounter =
          metricsFactory.perIndexCounter(TOTAL_BYTES_PROCESSED_COUNTER_NAME);
      this.commitTimer = processMetricsFactory.timer(COMMIT_TIMER_NAME, TimeUnit.MILLISECONDS);
      this.documentEventTypeCounterMap =
          metricsFactory.getPerIndexEnumCounterMap(DocumentEvent.EventType.class, indexTypeTags);
      this.updatesDeletedMissingFullDocument =
          metricsFactory.perIndexCounter(
              CHANGE_STREAM_UPDATE_TO_DELETE, indexTypeTags.and("reason", "missing_full_document"));
      this.updatesDeletedMissingDocumentId =
          metricsFactory.perIndexCounter(
              CHANGE_STREAM_UPDATE_TO_DELETE, indexTypeTags.and("reason", "missing_document_id"));
      this.initialSyncExceptionCounter =
          metricsFactory.perIndexCounter(
              INITIAL_SYNC_EXCEPTION_COUNTER_NAME, indexFeatureVersionTag);
      this.consecutiveInitialSyncResyncExceptions =
          metricsFactory.perIndexNumGauge(CONSECUTIVE_INITIAL_SYNC_RESYNC_EXCEPTIONS_NAME);
      this.steadyStateExceptionCounter =
          metricsFactory.perIndexCounter(
              STEADY_STATE_EXCEPTION_COUNTER_NAME, indexFeatureVersionTag);
      // The source collection's fast count and the index's source-document count, sampled
      // together so that they can be compared. NaN until the first sample, or when the counts are
      // not comparable for this index.
      this.sourceCollectionDocCounts = new AtomicReference<>(Optional.empty());
      metricsFactory.perIndexObjectValueGauge(
          SOURCE_COLLECTION_DOC_COUNT_NAME,
          this.sourceCollectionDocCounts,
          counts -> counts.get().map(c -> (double) c.collectionDocs()).orElse(Double.NaN));
      metricsFactory.perIndexObjectValueGauge(
          SOURCE_COLLECTION_CHECK_INDEXED_DOC_COUNT_NAME,
          this.sourceCollectionDocCounts,
          counts -> counts.get().map(c -> (double) c.indexedDocs()).orElse(Double.NaN));
      this.sortableStringTruncated = processMetricsFactory.counter(SORTABLE_STRING_TRUNCATED);
      this.invalidGeometryField = processMetricsFactory.counter(INVALID_GEOMETRY_FIELD);
      this.vectorFieldsIndexed = processMetricsFactory.counter(VECTOR_FIELDS_INDEXED);
      this.bloomFilterIdPostingCreatedCounter =
          processMetricsFactory.counter(BLOOM_FILTER_ID_POSTING_CREATED);
      this.lucene99IdPostingCreatedCounter =
          processMetricsFactory.counter(LUCENE_99_ID_POSTING_CREATED);

      this.replicationOpTimeInfo = new ReplicationOpTimeInfo();
      this.metricsFactory.perIndexObjectValueGauge(
          OPTIME_GAUGE_NAME,
          this.replicationOpTimeInfo,
          opTimeInfo ->
              opTimeInfo
                  .snapshot()
                  .map(ReplicationOpTimeInfo.Snapshot::replicationOpTime)
                  .map(Long::doubleValue)
                  .orElse(Double.NaN));

      this.metricsFactory.perIndexObjectValueGauge(
          MAX_POSSIBLE_OPTIME_NAME,
          this.replicationOpTimeInfo,
          opTimeInfo ->
              opTimeInfo
                  .snapshot()
                  .map(ReplicationOpTimeInfo.Snapshot::maxPossibleReplicationOpTime)
                  .map(Long::doubleValue)
                  .orElse(Double.NaN));

      // this gauge reports ms but since BsonTimestamp uses seconds, it is limited to second
      // granularity
      this.metricsFactory.perIndexObjectValueGauge(
          REPLICATION_LAG_MILLISECONDS_NAME,
          this.replicationOpTimeInfo,
          opTimeInfo ->
              opTimeInfo
                  .snapshot()
                  .map(ReplicationOpTimeInfo.Snapshot::replicationLagMs)
                  .map(Long::doubleValue)
                  .orElse(Double.NaN),
          Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue));

      this.metricsFactory.perIndexObjectValueGauge(
          LUCENE_VISIBLE_OPTIME_NAME,
          this.replicationOpTimeInfo,
          opTimeInfo ->
              opTimeInfo.visibleOpTime().isPresent()
                  ? (double) opTimeInfo.visibleOpTime().getAsLong()
                  : Double.NaN,
          Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue));

      this.batchIndexingTimer =
          this.metricsFactory.timer(
              ServerStatusDataExtractor.ReplicationMeterData.IndexingMeterData
                  .INDEXING_BATCH_DURATIONS,
              indexTypeTags);

      this.changeStreamEventSizeCounters = new HashMap<>();
      for (Bytes threshold : CHANGE_STREAM_EVENT_SIZE_THRESHOLDS) {
        this.changeStreamEventSizeCounters.put(
            threshold,
            processMetricsFactory.counter(
                LARGE_CHANGE_STREAM_EVENTS, Tags.of("threshold", threshold.toMebi() + "MiB")));
      }
    }

    public PerIndexMetricsFactory getMetricsFactory() {
      return this.metricsFactory;
    }

    public Counter getDocumentEventTypeCounter(DocumentEvent.EventType type) {
      return this.documentEventTypeCounterMap.get(type);
    }

    public Counter getInitialSyncExceptionCounter() {
      return this.initialSyncExceptionCounter;
    }

    public AtomicLong getConsecutiveInitialSyncResyncExceptions() {
      return this.consecutiveInitialSyncResyncExceptions;
    }

    public Counter getSteadyStateExceptionCounter() {
      return this.steadyStateExceptionCounter;
    }

    /** Sets the latest pair of counts, or clears both with an empty value. */
    public void setSourceCollectionDocCounts(Optional<SourceCollectionDocCounts> counts) {
      this.sourceCollectionDocCounts.set(counts);
    }

    public Optional<SourceCollectionDocCounts> getSourceCollectionDocCounts() {
      return this.sourceCollectionDocCounts.get();
    }

    /**
     * A source collection's document count, and the index's source-document count read right after
     * it.
     */
    public record SourceCollectionDocCounts(long collectionDocs, long indexedDocs) {}

    public Counter getSortableStringTruncatedCounter() {
      return this.sortableStringTruncated;
    }

    public Counter getInvalidGeometryFieldCounter() {
      return this.invalidGeometryField;
    }

    public Counter getVectorFieldsIndexed() {
      return this.vectorFieldsIndexed;
    }

    public Counter getBloomFilterIdPostingCreatedCounter() {
      return this.bloomFilterIdPostingCreatedCounter;
    }

    public Counter getLucene99IdPostingCreatedCounter() {
      return this.lucene99IdPostingCreatedCounter;
    }

    public Timer getCommitTimer() {
      return this.commitTimer;
    }

    public Counter getTotalBytesProcessedCounter() {
      return this.totalBytesProcessedCounter;
    }

    public Timer getBatchIndexingTimer() {
      return this.batchIndexingTimer;
    }

    public ReplicationOpTimeInfo getReplicationOpTimeInfo() {
      return this.replicationOpTimeInfo;
    }

    public void recordDocumentSizeBytes(int size) {
      CHANGE_STREAM_EVENT_SIZE_THRESHOLDS.stream()
          .filter(threshold -> size >= threshold.toBytes())
          .map(this.changeStreamEventSizeCounters::get)
          .forEach(Counter::increment);
    }

    /**
     * Records conversion decisions after batch deduplication; replay can count a decision again.
     */
    public void recordChangeStreamUpdateToDeleteConversions(
        int missingFullDocument, int missingDocumentId) {
      this.updatesDeletedMissingFullDocument.increment(missingFullDocument);
      this.updatesDeletedMissingDocumentId.increment(missingDocumentId);
      if (missingFullDocument > 0 || missingDocumentId > 0) {
        this.updateToDeleteConversionTracker.recordConversion();
      }
    }

    /**
     * Returns true if a change stream UPDATE was converted to a DELETE within the given window
     * ending now. In memory only: reset when mongot restarts.
     */
    public boolean hasRecentUpdateToDeleteConversion(Duration window) {
      return this.updateToDeleteConversionTracker.hasConversionWithin(window);
    }

    @VisibleForTesting
    IndexMetrics.IndexingMetrics getMetrics(
        IndexMetricValuesSupplier indexMetricValuesSupplier,
        int numNestedVectorFields,
        VectorliteIndexMetrics.TieredStorageMetrics tiered) {
      DocCounts docCounts = indexMetricValuesSupplier.getDocCounts();
      return IndexMetrics.IndexingMetrics.create(
          this.documentEventTypeCounterMap,
          getInitialSyncExceptionCounter(),
          getSteadyStateExceptionCounter(),
          getReplicationOpTimeInfo().snapshot(),
          getTotalBytesProcessedCounter(),
          indexMetricValuesSupplier.getCachedIndexSize(),
          // deprecated vectorFieldSize is set to 0
          0L,
          indexMetricValuesSupplier.getNumFields(),
          indexMetricValuesSupplier.getNumFieldsPerDatatype(),
          docCounts.numDocs,
          docCounts.numLuceneMaxDocs,
          docCounts.maxLuceneMaxDocs,
          docCounts.numMongoDbDocs,
          getBatchIndexingTimer(),
          indexMetricValuesSupplier.getRequiredMemoryForVectorData(),
          numNestedVectorFields,
          tiered);
    }

    @Override
    public void close() {
      this.metricsFactory.close();
    }
  }

  public static class QueryingMetricsUpdater implements Closeable {
    public static final String NAMESPACE = "query";

    @VisibleForTesting
    static final String SCOPED_SORT_CHILD_EVALUATION_LATENCY_TIMER_NAME =
        "embeddedScopedSortChildEvaluationLatency";

    @VisibleForTesting
    static final String SCOPED_SORT_MATCHING_CHILDREN_SUMMARY_NAME =
        "embeddedScopedSortMatchingChildrenPerSegment";

    private static final FluentLogger flogger = FluentLogger.forEnclosingClass();
    private final PerIndexMetricsFactory metricsFactory;
    private final Counter totalQueryCounter;

    /**
     * Number of executed search aggregation queries whose estimated static bucket count exceeds the
     * high-cardinality threshold. Per-index, so it appears in the IndexStats snapshot.
     */
    private final Counter highCardinalityAggQueriesCounter;

    // Sum of invalidQueryCounter and internallyFailedQueryCounter.
    private final Counter failedQueryCounter;

    // A malformed user queries that cannot be parsed or does not conform to the query syntax.
    private final Counter invalidQueryCounter;

    // A query that is valid, but mongot internally hit an error when processing/executing this
    // query.
    private final Counter internallyFailedQueryCounter;
    // A query returns an NPE. This counter belongs to the counter above, but provides more direct
    // signal that mongot has a bug.
    private final Counter npeQueryCounter;

    private final Counter failedExplainQueryAggregate;

    private final Counter lenientFailureCounter;

    /** The overall number of times mongot was called for search. */
    private final Counter searchGetMoreCommandCounter;

    /**
     * The number of $search queries whose root operator is vectorSearch, counted by {@code
     * SearchCommand} once the index is resolved and before auto-embedding, so it includes queries
     * that later fail. Per-process, broken down by the explicit index type tag, which attributes
     * auto-embedding indexes correctly even though their derived definition has no autoEmbed
     * fields.
     */
    private final Counter searchVectorSearchQueryCounter;

    /**
     * The subset of {@link #searchVectorSearchQueryCounter} that failed, including auto-embedding
     * and query execution failures.
     */
    private final Counter searchVectorSearchFailedQueryCounter;

    /** The overall number of times mongot was called for $vectorSearch over vector indexes. */
    private final Counter vectorCommandCounter;

    /** The overall number of times mongot was called for $vectorSearch over search indexes. */
    private final Counter vectorSearchQueriesOverSearchIndexes;

    /** The number of times mongot receives an extractable limit query from mongod. */
    private final Counter extractableLimitQueryCounter;

    /** Counters for full scan experiment stats. These should be removed by 6/1/2026. */
    private final Counter fallBackHeuristicSuccessCounter;

    private final Counter fallBackHeuristicFailureCounter;

    /**
     * The number of times mongot oversubscription to an extracted limit hint was not enough, and a
     * second batch is required.
     */
    private final Counter extractableLimitQuerySecondBatchCounter;

    /**
     * Number of document hits in all queries. For queries that early terminate, this number can be
     * a lower bound. Total hits normally corresponds to the number of times Lucene's
     * {Collector.collect} was called, and can be much higher than the amount of documents returned.
     */
    private final Counter totalHitsLowerBoundCount;

    /**
     * The ratio of (orphaned or deleted docs/docs returned) when mongot oversubscription is not
     * enough to compensate for them.
     */
    private final DistributionSummary orphanedDeletedDocsRatio;

    /** The number of times mongot was called in scope of a single cursor. */
    private final DistributionSummary searchGetMoreCommandPerQuery;

    /* Measures overall time spent on search and post-processing (stored fields / doc values
    retrieval, highlighting). */
    private final Timer searchResultBatchLatencyTimer;
    private final Timer vectorResultLatencyTimer;

    /** Measures time spent on lucene search/searchAfter to collect topDocs. */
    private final Timer luceneTopDocsSearchLatencyTimer;

    /** Process-level search aggregation phase timings. */
    private final SearchAggregationMetricsReporter searchAggregationMetricsReporter;

    /** Measures time spent on lucene vectorSearch to collect initialSearch topDocs. */
    private final Timer vectorSearchInitialTopDocsLatencyTimer;

    /** Measures time spent on lucene vectorSearch to collect getMore topDocs. */
    private final Timer vectorSearchGetMoreTopDocsLatencyTimer;

    /** Number of failures caused by binary quantized vector rescoring. */
    private final Counter vectorRescoringFailureCounter;

    private final QueryFeaturesMetricsUpdater queryFeaturesMetricsUpdater;
    private final DistributionSummary batchDocumentCount;
    private final DistributionSummary batchDataSize;

    /** Number of times a batch with ties is encountered in paginated queries. */
    private final Counter batchWithTiesCounter;

    private final Counter noProgressBatchCounter;
    private final Timer tokenFacetsStateRefreshLatencyTimer;
    private final Timer stringFacetsStateRefreshLatencyTimer;

    /**
     * Wall time of the first successful child-bitset materialization per segment and scoped sort
     * key. Excludes operator compilation and cache hits; measures the lazy child-query work that
     * shared child evaluation (CLOUDP-441986) could avoid.
     */
    private final Timer scopedSortChildEvaluationLatencyTimer;

    /**
     * Cardinality of a scoped key's child bitset per materialized segment, independent of the main
     * query's parent matches. This is a candidate count, not reducer visits: selective parent
     * queries may visit fewer children, and mixed-type comparators can visit a child more than
     * once.
     */
    private final DistributionSummary scopedSortMatchingChildrenPerSegment;

    private final DistributionSummary numCandidatesUnquantized;
    private final DistributionSummary numCandidatesScalarQuantized;
    private final DistributionSummary numCandidatesBinaryQuantized;
    private final DistributionSummary limitPerQuery;

    /** Number of queries where numCandidates was auto-computed (omitted by user). */
    private final Counter autoNumCandidatesCounter;

    /** Distribution of auto-computed numCandidates values. */
    private final DistributionSummary autoNumCandidatesValues;

    /** Distribution of total requested string facet buckets per facet query. */
    private final DistributionSummary totalFacetBucketsPerQuery;

    /** Number of times a phantom LuceneIndexSearcherReference is not closed. */
    private final Counter phantomSearcherCleanupCounter;

    /** Number of queries where the query sort can benefit from index sort optimization. */
    private final Counter benefitFromIndexSortCounter;

    /** Number of range queries where the index-sort range query optimization was applied. */
    private final Counter indexSortRangeQueryOptimizationAppliedCounter;

    /**
     * Tracks dynamic HNSW search method selected per segment. Exported as
     * mongot_index_stats_query_knnSearchMode_total
     */
    private final Map<KnnSearchMode, Counter> knnSearchModeCounter;

    /** Counters for visited nodes in KNN queries, indexed by filter and mode. */
    private final Counter vectorSearchVisitedNodesUnfilteredApproximateCounter;

    private final Counter vectorSearchVisitedNodesUnfilteredExactCounter;
    private final Counter vectorSearchVisitedNodesFilteredApproximateCounter;
    private final Counter vectorSearchVisitedNodesFilteredExactCounter;

    /** Histograms for visited nodes per segment in KNN queries, indexed by filter and mode. */
    private final DistributionSummary vectorSearchVisitedNodesPerSegmentUnfilteredApproximate;

    private final DistributionSummary vectorSearchVisitedNodesPerSegmentFilteredApproximate;
    private final DistributionSummary vectorSearchVisitedNodesPerSegmentUnfilteredExact;
    private final DistributionSummary vectorSearchVisitedNodesPerSegmentFilteredExact;

    /**
     * Query-optimizer invocation counter. Incremented once per QueryOptimizer.optimize call made
     * while the optimizer is enabled; flag-off calls record nothing.
     */
    private final Counter optimizerInvocations;

    /** Distribution of fixed-point iterations performed by the query optimizer. */
    private final DistributionSummary optimizerIterations;

    /**
     * Distribution of wall-clock latency (seconds) per QueryOptimizer.optimize call with active
     * rules. Calls short-circuited for lack of rules record no sample.
     */
    private final DistributionSummary optimizerLatencySeconds;

    /** Optimize calls that threw and fell back to the unoptimized tree. */
    private final Counter optimizerFailures;

    /**
     * Counters for individual optimizer rule firings, keyed by rule name. Populated up-front so the
     * rewrite engines can increment without going through the metrics-factory lookup on every fire.
     * New rules add an entry here.
     */
    private final Map<String, Counter> optimizerRuleFiredCounters;

    @VisibleForTesting
    public QueryingMetricsUpdater(PerIndexMetricsFactory metricsFactory) {
      this(
          metricsFactory,
          IndexTypeData.IndexTypeTag.TAG_SEARCH,
          SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
          true,
          /* isSearchAggregationEnabled= */ true);
    }

    /** An updater for query time metrics. */
    public QueryingMetricsUpdater(
        PerIndexMetricsFactory metricsFactory,
        IndexTypeData.IndexTypeTag indexTypeTag,
        int indexFeatureVersion,
        boolean isIndexFeatureVersionFourEnabled,
        boolean isSearchAggregationEnabled) {
      // Search indices don't need per-index vector metrics, and likewise when roles are reversed.
      boolean isSearchIndex =
          indexTypeTag == IndexTypeData.IndexTypeTag.TAG_SEARCH
              || indexTypeTag == IndexTypeData.IndexTypeTag.TAG_SEARCH_AUTO_EMBEDDING;
      Tags indexFeatureVersionTag =
          isIndexFeatureVersionFourEnabled
              ? Tags.of(INDEX_FEATURE_VERSION_NAME, String.valueOf(indexFeatureVersion))
              : Tags.empty();
      Tags indexTypeTags = Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue);
      this.metricsFactory = metricsFactory;
      // Process-level factory for metrics that don't need a per-index breakdown in FTDC or MMS
      // (see PerIndexMetricsFactory#getProcessMetricsFactory). Metrics serialized into the
      // IndexStats snapshot (see #getMetrics) and the per-index QueryFeatures counters stay on the
      // per-index factory so their per-index values remain readable.
      MetricsFactory processMetricsFactory = metricsFactory.getProcessMetricsFactory();
      this.totalQueryCounter =
          metricsFactory.perIndexCounter("totalQueries", indexFeatureVersionTag.and(indexTypeTags));
      this.highCardinalityAggQueriesCounter =
          metricsFactory.perIndexCounter(
              "highCardinalityAggQueries", indexFeatureVersionTag.and(indexTypeTags));
      this.failedQueryCounter =
          metricsFactory.perIndexCounter(
              "failedQueries", indexFeatureVersionTag.and(indexTypeTags));
      this.invalidQueryCounter = processMetricsFactory.counter("invalidQueries");
      this.internallyFailedQueryCounter =
          processMetricsFactory.counter("internallyFailedQueries", indexFeatureVersionTag);
      this.failedExplainQueryAggregate =
          processMetricsFactory.counter("failedExplainQueryAggregate");
      this.npeQueryCounter = processMetricsFactory.counter("npeQueries");
      this.lenientFailureCounter = metricsFactory.counter("lenientFailures");
      this.searchGetMoreCommandCounter =
          isSearchIndex
              ? metricsFactory.perIndexCounter("getMoreCommandCalls", indexTypeTags)
              : MetricsFactory.NOOP_COUNTER;
      this.searchVectorSearchQueryCounter =
          isSearchIndex
              ? processMetricsFactory.counter("searchVectorSearchQueries", indexTypeTags)
              : MetricsFactory.NOOP_COUNTER;
      this.searchVectorSearchFailedQueryCounter =
          isSearchIndex
              ? processMetricsFactory.counter("searchVectorSearchFailedQueries", indexTypeTags)
              : MetricsFactory.NOOP_COUNTER;
      this.vectorCommandCounter =
          processMetricsFactory.counter(
              "vectorCommandCalls", Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue));
      this.extractableLimitQueryCounter = processMetricsFactory.counter("extractableLimitQueries");
      this.extractableLimitQuerySecondBatchCounter =
          processMetricsFactory.counter("extractableLimitSecondBatchQueries");
      this.totalHitsLowerBoundCount = processMetricsFactory.counter("totalHitsCount");
      this.searchGetMoreCommandPerQuery =
          processMetricsFactory.summary("getMoreCommandCallsPerQuery");
      this.searchResultBatchLatencyTimer =
          isSearchIndex
              ? metricsFactory.perIndexTimer("searchResultBatchLatencies", indexFeatureVersionTag)
              : MetricsFactory.NOOP_TIMER;
      this.vectorResultLatencyTimer =
          processMetricsFactory.timer(
              "vectorResultLatencies",
              Tags.of(INDEX_TYPE_TAG_NAME, indexTypeTag.tagValue),
              TimeUnit.MILLISECONDS);
      this.vectorSearchQueriesOverSearchIndexes =
          processMetricsFactory.counter("vectorSearchQueriesOverSearchIndexes");
      this.luceneTopDocsSearchLatencyTimer =
          processMetricsFactory.timer("luceneTopDocsSearchLatencies", TimeUnit.MILLISECONDS);
      this.searchAggregationMetricsReporter =
          MicrometerSearchAggregationMetricsReporter.create(
              processMetricsFactory, isSearchAggregationEnabled);

      this.vectorSearchInitialTopDocsLatencyTimer =
          processMetricsFactory.timer(
              "vectorSearchInitialTopDocsLatencyTimer", TimeUnit.MILLISECONDS);
      this.vectorSearchGetMoreTopDocsLatencyTimer =
          processMetricsFactory.timer(
              "vectorSearchGetMoreTopDocsLatencyTimer", TimeUnit.MILLISECONDS);
      this.queryFeaturesMetricsUpdater =
          new QueryFeaturesMetricsUpdater(metricsFactory, isSearchAggregationEnabled);

      this.orphanedDeletedDocsRatio = processMetricsFactory.summary("orphanedDeletedDocsRatio");

      this.batchDocumentCount = processMetricsFactory.summary("batchDocumentCount");
      this.batchDataSize = processMetricsFactory.summary("batchDataSize");
      this.vectorRescoringFailureCounter =
          processMetricsFactory.counter("vectorRescoringFailureCount");
      this.batchWithTiesCounter = processMetricsFactory.counter("batchWithTies");
      this.noProgressBatchCounter = processMetricsFactory.counter("noProgressBatches");
      this.tokenFacetsStateRefreshLatencyTimer =
          isSearchIndex
              ? metricsFactory.perIndexTimer("tokenFacetsStateRefreshLatency")
              : MetricsFactory.NOOP_TIMER;
      this.stringFacetsStateRefreshLatencyTimer =
          isSearchIndex
              ? metricsFactory.perIndexTimer("stringFacetsStateRefreshLatency")
              : MetricsFactory.NOOP_TIMER;
      // Process-level: scoped sort is a search-index feature, and neither metric is part of the
      // IndexStats snapshot, so they don't need a per-index breakdown.
      this.scopedSortChildEvaluationLatencyTimer =
          processMetricsFactory.timer(
              SCOPED_SORT_CHILD_EVALUATION_LATENCY_TIMER_NAME, TimeUnit.MILLISECONDS);
      this.scopedSortMatchingChildrenPerSegment =
          processMetricsFactory.summary(SCOPED_SORT_MATCHING_CHILDREN_SUMMARY_NAME);
      this.numCandidatesUnquantized =
          processMetricsFactory.histogram(
              "numCandidatesPerQuery",
              Tags.of("quantization", "unquantized"),
              NUM_CANDIDATES_BUCKETS);
      this.numCandidatesScalarQuantized =
          processMetricsFactory.histogram(
              "numCandidatesPerQuery",
              Tags.of("quantization", "scalarQuantized"),
              NUM_CANDIDATES_BUCKETS);
      this.numCandidatesBinaryQuantized =
          processMetricsFactory.histogram(
              "numCandidatesPerQuery",
              Tags.of("quantization", "binaryQuantized"),
              NUM_CANDIDATES_BUCKETS);
      this.knnSearchModeCounter =
          metricsFactory.getEnumCounterMap(
              KnnSearchMode.class,
              (String s) -> processMetricsFactory.counter("knnSearchMode", Tags.of("mode", s)));
      this.limitPerQuery = processMetricsFactory.histogram("limitPerQuery", LIMIT_BUCKETS);
      this.autoNumCandidatesCounter = processMetricsFactory.counter("autoNumCandidatesQueries");
      this.autoNumCandidatesValues =
          processMetricsFactory.histogram("autoNumCandidatesValues", NUM_CANDIDATES_BUCKETS);
      this.totalFacetBucketsPerQuery =
          processMetricsFactory.histogram(
              "totalFacetBucketsPerQuery", Tags.empty(), TOTAL_FACET_BUCKETS_BUCKETS);
      this.phantomSearcherCleanupCounter =
          processMetricsFactory.counter("phantomSearcherCleanupCount");
      this.benefitFromIndexSortCounter = processMetricsFactory.counter("benefitFromIndexSortCount");
      this.indexSortRangeQueryOptimizationAppliedCounter =
          processMetricsFactory.counter("indexSortRangeQueryOptimizationAppliedCount");
      this.vectorSearchVisitedNodesUnfilteredApproximateCounter =
          processMetricsFactory.counter(
              "vectorSearchVisitedNodes", Tags.of("filter", "false", "mode", "approximate"));
      this.vectorSearchVisitedNodesUnfilteredExactCounter =
          processMetricsFactory.counter(
              "vectorSearchVisitedNodes", Tags.of("filter", "false", "mode", "exact"));
      this.vectorSearchVisitedNodesFilteredApproximateCounter =
          processMetricsFactory.counter(
              "vectorSearchVisitedNodes", Tags.of("filter", "true", "mode", "approximate"));
      this.vectorSearchVisitedNodesFilteredExactCounter =
          processMetricsFactory.counter(
              "vectorSearchVisitedNodes", Tags.of("filter", "true", "mode", "exact"));
      this.vectorSearchVisitedNodesPerSegmentUnfilteredApproximate =
          processMetricsFactory.histogram(
              "vectorSearchVisitedNodesPerSegment",
              Tags.of("filter", "false", "mode", "approximate"),
              VISITED_NODES_BUCKETS);
      this.vectorSearchVisitedNodesPerSegmentFilteredApproximate =
          processMetricsFactory.histogram(
              "vectorSearchVisitedNodesPerSegment",
              Tags.of("filter", "true", "mode", "approximate"),
              VISITED_NODES_BUCKETS);
      this.vectorSearchVisitedNodesPerSegmentUnfilteredExact =
          processMetricsFactory.histogram(
              "vectorSearchVisitedNodesPerSegment",
              Tags.of("filter", "false", "mode", "exact"),
              VISITED_NODES_BUCKETS);
      this.vectorSearchVisitedNodesPerSegmentFilteredExact =
          processMetricsFactory.histogram(
              "vectorSearchVisitedNodesPerSegment",
              Tags.of("filter", "true", "mode", "exact"),
              VISITED_NODES_BUCKETS);
      this.fallBackHeuristicSuccessCounter =
          processMetricsFactory.counter("fallBackHeuristicSuccessCounter");
      this.fallBackHeuristicFailureCounter =
          processMetricsFactory.counter("fallBackHeuristicFailureCounter");
      this.optimizerInvocations = processMetricsFactory.counter("optimizerInvocations");
      this.optimizerIterations =
          processMetricsFactory.histogram("optimizerIterations", OPTIMIZER_ITERATIONS_BUCKETS);
      this.optimizerLatencySeconds =
          processMetricsFactory.histogram(
              "optimizerLatencySeconds", OPTIMIZER_LATENCY_SECONDS_BUCKETS);
      this.optimizerFailures = processMetricsFactory.counter("optimizerFailures");
      this.optimizerRuleFiredCounters =
          Map.of(
              OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_SIMPLE_CLAUSE,
              metricsFactory.counter(
                  OPTIMIZER_RULE_FIRED_PREFIX
                      + OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_SIMPLE_CLAUSE),
              OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_OPERATOR,
              metricsFactory.counter(
                  OPTIMIZER_RULE_FIRED_PREFIX + OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_OPERATOR),
              OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_AND_CLAUSE,
              metricsFactory.counter(
                  OPTIMIZER_RULE_FIRED_PREFIX + OPTIMIZER_RULE_RANGE_BOUNDS_MERGE_MQL_AND_CLAUSE));
    }

    public Counter getTotalQueryCounter() {
      return this.totalQueryCounter;
    }

    /** Records a search aggregation whose estimated static bucket count is above the threshold. */
    public void recordHighCardinalityAggQuery() {
      this.highCardinalityAggQueriesCounter.increment();
    }

    public Counter getFailedQueryCounter() {
      return this.failedQueryCounter;
    }

    public Counter getFailedExplainQueryAggregate() {
      return this.failedExplainQueryAggregate;
    }

    public Counter getInvalidQueryCounter() {
      return this.invalidQueryCounter;
    }

    public Counter getInternallyFailedQueryCounter() {
      return this.internallyFailedQueryCounter;
    }

    /**
     * Increments the search mode that we dynamically selected during query execution on a
     * per-segment basis.
     */
    public void incrementKnnSearchMode(KnnSearchMode type) {
      this.knnSearchModeCounter.get(type).increment();
    }

    /** Records the number of visited nodes for a vector search query. */
    public void recordVectorSearchVisitedNodes(
        long visitedNodes, boolean hasFilter, KnnSearchMode mode) {
      Counter counter =
          switch (mode) {
            case APPROXIMATE ->
                hasFilter
                    ? this.vectorSearchVisitedNodesFilteredApproximateCounter
                    : this.vectorSearchVisitedNodesUnfilteredApproximateCounter;
            case EXACT, FALLBACK_TO_EXACT, FULL_SCAN ->
                hasFilter
                    ? this.vectorSearchVisitedNodesFilteredExactCounter
                    : this.vectorSearchVisitedNodesUnfilteredExactCounter;
          };
      counter.increment(visitedNodes);
    }

    /**
     * Records the number of visited nodes per segment for vector search queries.
     *
     * @param visitedNodes the number of nodes visited during the search
     * @param hasFilter whether the query has a filter
     * @param mode the search mode (APPROXIMATE or FALLBACK_TO_EXACT)
     */
    public void recordVectorSearchVisitedNodesPerSegment(
        long visitedNodes, boolean hasFilter, KnnSearchMode mode) {
      DistributionSummary histogram;
      if (mode == KnnSearchMode.APPROXIMATE) {
        histogram =
            hasFilter
                ? this.vectorSearchVisitedNodesPerSegmentFilteredApproximate
                : this.vectorSearchVisitedNodesPerSegmentUnfilteredApproximate;
      } else {
        histogram =
            hasFilter
                ? this.vectorSearchVisitedNodesPerSegmentFilteredExact
                : this.vectorSearchVisitedNodesPerSegmentUnfilteredExact;
      }
      histogram.record(visitedNodes);
    }

    /**
     * Records total requested facet buckets for facet queries when {@code enabled} returns true and
     * the query has positive bucket demand (string {@code numBuckets} plus number/date
     * boundary-derived buckets). Called from the search execution path after a successful query
     * (e.g. {@link MeteredSearchIndexReader}), consistent with other query-time distribution
     * metrics.
     *
     * <p>{@code enabled} is consulted only for {@link CollectorQuery} with a {@link FacetCollector}
     * so dynamic flag evaluation stays off the hot path for non-facet queries.
     */
    public void recordTotalFacetBucketsIfApplicable(Query query, BooleanSupplier enabled) {
      if (!(query instanceof CollectorQuery collectorQuery)
          || !(collectorQuery.collector() instanceof FacetCollector facetCollector)) {
        return;
      }
      if (!enabled.getAsBoolean()) {
        return;
      }
      int totalFacetBuckets = facetCollector.getTotalRequestedFacetBuckets();
      if (totalFacetBuckets > 0) {
        this.totalFacetBucketsPerQuery.record(totalFacetBuckets);
      }
    }

    @VisibleForTesting
    public Counter getNpeQueryCounter() {
      return this.npeQueryCounter;
    }

    /**
     * Increments the total failedQueryCounter. And depending on the exception is from malformed
     * user query, or the internal query processing error, increases corresponding counters.
     *
     * <p>{@code queryContext} is written to the service log, so it must carry no customer content:
     * a caller-supplied constant identifying the call site, optionally with a {@link QueryShape}
     * describing the query's operator structure. Never pass the query body or any value read off it
     * — search terms, filter values and embedding vectors are customer content, and this log is
     * operator-readable and shipped to log aggregation. The exception's own message and stack
     * trace, attached via {@code withCause}, are what identify the failure itself.
     *
     * <p>A query that exceeded its deadline is neither malformed nor an internal failure, so it is
     * not counted here. The commands count timeouts separately.
     */
    public void handleQueryException(Exception e, String queryContext) {
      if (e instanceof DeadlineExceededException) {
        return;
      }
      this.failedQueryCounter.increment();
      if (e instanceof InvalidQueryException) {
        flogger.atWarning().atMostEvery(1, TimeUnit.HOURS).withCause(e).log(
            "Hit an invalid query: %s", queryContext);
        this.invalidQueryCounter.increment();
      } else {
        // Mongot internal processing error should be rare, log with a low limit. We still need a
        // limit because the warning log level may cause a flush().
        flogger.atWarning().atMostEvery(1, TimeUnit.MINUTES).withCause(e).log(
            "Internal processing error for query: %s", queryContext);

        if (e instanceof NullPointerException) {
          this.npeQueryCounter.increment();
        }
        this.internallyFailedQueryCounter.increment();
      }
    }

    public Counter getLenientFailureCounter() {
      return this.lenientFailureCounter;
    }

    public Counter getSearchAndGetMoreCommandCounter() {
      return this.searchGetMoreCommandCounter;
    }

    public Counter getSearchVectorSearchQueryCounter() {
      return this.searchVectorSearchQueryCounter;
    }

    public Counter getSearchVectorSearchFailedQueryCounter() {
      return this.searchVectorSearchFailedQueryCounter;
    }

    public Counter getVectorCommandCounter() {
      return this.vectorCommandCounter;
    }

    public Counter getExtractableLimitQueryCounter() {
      return this.extractableLimitQueryCounter;
    }

    public Counter getExtractableLimitQuerySecondBatchCounter() {
      return this.extractableLimitQuerySecondBatchCounter;
    }

    public Counter getTotalHitsLowerBoundCount() {
      return this.totalHitsLowerBoundCount;
    }

    public DistributionSummary getSearchAndGetMoreCommandPerQuery() {
      return this.searchGetMoreCommandPerQuery;
    }

    public DistributionSummary getOrphanedDeletedDocsRatio() {
      return this.orphanedDeletedDocsRatio;
    }

    public Timer getSearchResultBatchLatencyTimer() {
      return this.searchResultBatchLatencyTimer;
    }

    public Timer getVectorResultLatencyTimer() {
      return this.vectorResultLatencyTimer;
    }

    public Counter getVectorSearchQueriesOverSearchIndexes() {
      return this.vectorSearchQueriesOverSearchIndexes;
    }

    public Timer getLuceneTopDocsSearchLatencyTimer() {
      return this.luceneTopDocsSearchLatencyTimer;
    }

    /**
     * The search-aggregation reporter owned by this updater. Callers time phases and record
     * plan-time shape metrics (group type, metric type, nesting, requested buckets) through this
     * rather than requesting individual instruments.
     */
    public SearchAggregationMetricsReporter getSearchAggregationMetricsReporter() {
      return this.searchAggregationMetricsReporter;
    }

    public Timer getVectorSearchInitialTopDocsLatencyTimer() {
      return this.vectorSearchInitialTopDocsLatencyTimer;
    }

    public Timer getVectorSearchGetMoreTopDocsLatencyTimer() {
      return this.vectorSearchGetMoreTopDocsLatencyTimer;
    }

    public DistributionSummary getBatchDocumentCount() {
      return this.batchDocumentCount;
    }

    public DistributionSummary getBatchDataSize() {
      return this.batchDataSize;
    }

    public Counter getVectorRescoringFailureCounter() {
      return this.vectorRescoringFailureCounter;
    }

    public Counter getBatchWithTiesCounter() {
      return this.batchWithTiesCounter;
    }

    public Counter getNoProgressBatchCounter() {
      return this.noProgressBatchCounter;
    }

    public Timer getScopedSortChildEvaluationLatencyTimer() {
      return this.scopedSortChildEvaluationLatencyTimer;
    }

    public DistributionSummary getScopedSortMatchingChildrenPerSegment() {
      return this.scopedSortMatchingChildrenPerSegment;
    }

    public Timer getTokenFacetsStateRefreshLatencyTimer() {
      return this.tokenFacetsStateRefreshLatencyTimer;
    }

    public Timer getStringFacetsStateRefreshLatencyTimer() {
      return this.stringFacetsStateRefreshLatencyTimer;
    }

    public DistributionSummary getNumCandidatesUnquantized() {
      return this.numCandidatesUnquantized;
    }

    public DistributionSummary getNumCandidatesScalarQuantized() {
      return this.numCandidatesScalarQuantized;
    }

    public DistributionSummary getNumCandidatesBinaryQuantized() {
      return this.numCandidatesBinaryQuantized;
    }

    public Counter getAutoNumCandidatesCounter() {
      return this.autoNumCandidatesCounter;
    }

    public DistributionSummary getAutoNumCandidatesValues() {
      return this.autoNumCandidatesValues;
    }

    public DistributionSummary getLimitPerQuery() {
      return this.limitPerQuery;
    }

    public Counter getPhantomSearcherCleanupCounter() {
      return this.phantomSearcherCleanupCounter;
    }

    public Counter getBenefitFromIndexSortCounter() {
      return this.benefitFromIndexSortCounter;
    }

    public Counter getIndexSortRangeQueryOptimizationAppliedCounter() {
      return this.indexSortRangeQueryOptimizationAppliedCounter;
    }

    public Counter getOptimizerInvocations() {
      return this.optimizerInvocations;
    }

    public DistributionSummary getOptimizerIterations() {
      return this.optimizerIterations;
    }

    public DistributionSummary getOptimizerLatencySeconds() {
      return this.optimizerLatencySeconds;
    }

    public Counter getOptimizerFailures() {
      return this.optimizerFailures;
    }

    /**
     * Returns the {@code optimizer.rule.fired.<ruleName>} counter for the named rule, or {@code
     * null} if the rule is not registered for metrics. The engine guards on null so a rule without
     * a pre-instantiated counter is silently skipped instead of throwing.
     */
    public Counter getOptimizerRuleFiredCounter(String ruleName) {
      return this.optimizerRuleFiredCounters.get(ruleName);
    }

    public void recordDynamicFeatureFlagLatencyTimer(long durationNs) {
      for (Tags tags : DynamicFeatureFlagsMetricsRecorder.getTagsPerFlag()) {
        this.metricsFactory
            .getProcessMetricsFactory()
            .timer("dynamicFeatureFlagLatencies", tags)
            .record(durationNs, TimeUnit.NANOSECONDS);
      }
    }

    @VisibleForTesting
    IndexMetrics.QueryingMetrics getMetrics(VectorliteIndexMetrics.TieredStorageMetrics tiered) {
      return IndexMetrics.QueryingMetrics.create(
          this.totalQueryCounter,
          this.failedQueryCounter,
          this.lenientFailureCounter,
          this.searchGetMoreCommandCounter,
          this.highCardinalityAggQueriesCounter,
          this.searchResultBatchLatencyTimer,
          this.tokenFacetsStateRefreshLatencyTimer,
          this.stringFacetsStateRefreshLatencyTimer,
          this.queryFeaturesMetricsUpdater.getMetrics(),
          tiered);
    }

    public QueryFeaturesMetricsUpdater getQueryFeaturesMetricsUpdater() {
      return this.queryFeaturesMetricsUpdater;
    }

    @Override
    public void close() {
      this.metricsFactory.close();
      this.queryFeaturesMetricsUpdater.close();
    }

    /**
     * Given that we predicted that we should use full scan but instead chose HNSW search, record
     * whether full scan would have been better in hindsight.
     */
    public void recordFallbackHeuristicResult(TotalHits.Relation relation) {
      switch (relation) {
        case EQUAL_TO -> this.fallBackHeuristicFailureCounter.increment();
        case GREATER_THAN_OR_EQUAL_TO -> this.fallBackHeuristicSuccessCounter.increment();
      }
    }

    /**
     * Per-index metrics for query shapes. All counters created in this class can be queried via
     * mongot_index_stats_query_feature_total with a filter on the 'name' tag.
     */
    public static class QueryFeaturesMetricsUpdater implements Closeable {
      static final String METRIC_NAME = "feature";
      static final String NAME_TAG = "name";

      static final String SORT_NO_DATA_NAME_TAG_PREFIX = "sort_noData_";
      static final String KNN_BETA_FILTER_TAG_PREFIX = "knn_beta_filter_";

      /** Tag prefix for lexical pre-filter operators. */
      static final String SEARCH_VECTOR_SEARCH_FILTER_TAG_PREFIX = "vectorSearch_filter_";

      /** Tag prefix for MQL pre-filter operators. */
      private static final String VECTOR_SEARCH_FILTER_TAG_PREFIX = "vectorSearch_operator_";

      /** Tag prefix for the BSON encoding of the {@code queryVector} in vector search queries. */
      static final String QUERY_VECTOR_ENCODING_TAG_PREFIX = "vectorSearch_queryVector_";

      // redundant legacy synonyms counter, keeping to avoid breaking changes to counters
      private static final String SYNONYMS_COUNTER_NAME = "synonyms";
      private static final String TEXT_SYNONYMS_COUNTER_NAME = "textSynonyms";
      private static final String PHRASE_SYNONYMS_COUNTER_NAME = "phraseSynonyms";
      private static final String TEXT_DEPRECATED_SYNONYMS_COUNTER_NAME =
          "textSynonymsWithoutMatchCriteria";
      private static final String FUZZY_COUNTER_NAME = "fuzzy";
      private static final String WILDCARD_PATHS_COUNTER_NAME = "wildcardPaths";
      private static final String HIGHLIGHTING_COUNTER_NAME = "highlighting";
      private static final String HIGHLIGHT_WITH_AUTOCOMPLETE_COUNTER_NAME =
          "highlightWithAutocomplete";
      private static final String CONCURRENT_COUNTER_NAME = "concurrent";
      private static final String SORT_COUNTER_NAME = "sort";
      private static final String TRACKING_COUNTER_NAME = "tracking";
      private static final String SEQUENCE_TOKEN_COUNTER_NAME = "sequenceToken";
      private static final String SCORE_DETAILS_COUNTER_NAME = "scoreDetails";
      private static final String REQUIRE_SEQUENCE_TOKENS_COUNTER_NAME = "requireSequenceTokens";
      private static final String RETURN_STORED_SOURCE_COUNTER_NAME = "returnStoredSource";
      private static final String RETURN_SCOPE_COUNTER_NAME = "returnScope";
      private static final String SCOPED_FACET_COUNTER_NAME = "embeddedScopedFacet";
      private static final String SCOPED_SORT_COUNTER_NAME = "embeddedScopedSort";
      private static final String VECTOR_SEARCH_FILTER_COUNTER_NAME = "vectorSearch_filter";
      private static final String EXPLAIN_COUNTER_NAME = "explain";
      private static final String FACET_DRILL_SIDEWAYS_COUNTER_NAME =
          "query_collector_facet_drill_sideways";

      private final PerIndexMetricsFactory metricsFactory;
      private final Map<Collector.Type, Counter> collectorTypeCounterMap;
      private final Map<Operator.Type, Counter> operatorTypeCounterMap;
      private final Map<Score.Type, Counter> scoreTypeCounterMap;
      private final Map<TextOperator.MatchCriteria, Counter> textMatchCriteriaCounterMap;
      private final Map<NullEmptySortPosition, Counter> noDataSortPositionCounterMap;
      private final Map<VectorSearchCriteria.Type, Counter> vectorSearchQueryTypeCounterMap;
      private final Map<Operator.Type, Counter> knnBetaFilterOperatorTypeCounterMap;

      /** Counter for each lexical operator used as a pre-filter in $search.vectorSearch queries */
      private final Map<Operator.Type, Counter> searchVectorSearchFilterOperatorTypeCounterMap;

      /** Counter for each MQL operator used as a pre-filter in $vectorSearch queries */
      private final Map<MqlFilterOperator.Category, Counter> vectorSearchFilterOperatorCounterMap;

      private final Counter synonymsCounter;
      private final Counter textSynonymsCounter;
      private final Counter phraseSynonymsCounter;
      private final Counter textDeprecatedSynonymsCounter;
      private final Counter fuzzyCounter;
      private final Counter wildcardPathsCounter;
      private final Counter highlightingCounter;
      private final Counter highlightWithAutocompleteCounter;
      private final Counter concurrentCounter;
      private final Counter scoreDetailsCounter;
      // incremented when pagination token is present in the request
      private final Counter sequenceTokenCounter;
      // incremented when projecting of searchSequenceToken is requested
      private final Counter requireSequenceTokensCounter;
      private final Counter sortCounter;
      private final Counter trackingCounter;
      private final Counter returnStoredSourceCounter;
      private final Counter returnScopeCounter;
      private final Counter scopedFacetCounter;
      private final Counter scopedSortCounter;
      private final Counter explainCounter;
      private final Map<QueryOptimizationStatus, Counter> facetDrillSidewaysCounterMap;

      /**
       * Whether search aggregation is enabled; when it is off the {@code aggregation} collector
       * counter is not registered, so we don't export a permanently-zero timeseries for a feature
       * that cannot be used.
       */
      private final boolean aggregationEnabled;

      /** Counts the number vector search queries with a pre-filter. */
      private final Counter vectorSearchFilterCounter;

      /** Counter per BSON encoding (array vs binData dtypes) of the supplied query vector. */
      private final Map<Vector.BsonEncoding, Counter> vectorSearchQueryVectorEncodingCounterMap;

      @SuppressWarnings("checkstyle:MissingJavadocMethod")
      public QueryFeaturesMetricsUpdater(
          PerIndexMetricsFactory metricsFactory, boolean aggregationEnabled) {
        this.metricsFactory = metricsFactory;
        this.aggregationEnabled = aggregationEnabled;
        this.synonymsCounter = createCounter(metricsFactory, SYNONYMS_COUNTER_NAME);
        this.textSynonymsCounter = createCounter(metricsFactory, TEXT_SYNONYMS_COUNTER_NAME);
        this.phraseSynonymsCounter = createCounter(metricsFactory, PHRASE_SYNONYMS_COUNTER_NAME);
        this.textDeprecatedSynonymsCounter =
            createCounter(metricsFactory, TEXT_DEPRECATED_SYNONYMS_COUNTER_NAME);
        this.fuzzyCounter = createCounter(metricsFactory, FUZZY_COUNTER_NAME);
        this.wildcardPathsCounter = createCounter(metricsFactory, WILDCARD_PATHS_COUNTER_NAME);
        this.highlightingCounter = createCounter(metricsFactory, HIGHLIGHTING_COUNTER_NAME);
        this.highlightWithAutocompleteCounter =
            createPerProcessCounter(metricsFactory, HIGHLIGHT_WITH_AUTOCOMPLETE_COUNTER_NAME);
        this.concurrentCounter = createCounter(metricsFactory, CONCURRENT_COUNTER_NAME);
        this.sortCounter = createCounter(metricsFactory, SORT_COUNTER_NAME);
        this.trackingCounter = createCounter(metricsFactory, TRACKING_COUNTER_NAME);
        this.sequenceTokenCounter = createCounter(metricsFactory, SEQUENCE_TOKEN_COUNTER_NAME);
        this.scoreDetailsCounter = createCounter(metricsFactory, SCORE_DETAILS_COUNTER_NAME);
        this.requireSequenceTokensCounter =
            createCounter(metricsFactory, REQUIRE_SEQUENCE_TOKENS_COUNTER_NAME);
        this.returnStoredSourceCounter =
            createCounter(metricsFactory, RETURN_STORED_SOURCE_COUNTER_NAME);
        this.returnScopeCounter = createCounter(metricsFactory, RETURN_SCOPE_COUNTER_NAME);
        this.scopedFacetCounter = createCounter(metricsFactory, SCOPED_FACET_COUNTER_NAME);
        this.scopedSortCounter = createCounter(metricsFactory, SCOPED_SORT_COUNTER_NAME);
        this.explainCounter = createCounter(metricsFactory, EXPLAIN_COUNTER_NAME);
        // Encode the optimization status in the "name" tag value rather than a separate "type" tag,
        // so every registration of the "feature" metric shares the single [name] tag-key set that
        // Prometheus requires.
        this.facetDrillSidewaysCounterMap =
            Map.of(
                QueryOptimizationStatus.OPTIMIZABLE,
                createCounter(
                    metricsFactory,
                    facetDrillSidewaysCounterName(QueryOptimizationStatus.OPTIMIZABLE)),
                QueryOptimizationStatus.GENERIC,
                createCounter(
                    metricsFactory,
                    facetDrillSidewaysCounterName(QueryOptimizationStatus.GENERIC)));
        this.collectorTypeCounterMap =
            createCollectorTypeCounterMap(metricsFactory, aggregationEnabled);
        this.operatorTypeCounterMap = createEnumCounterMap(metricsFactory, Operator.Type.class);
        this.scoreTypeCounterMap = createEnumCounterMap(metricsFactory, Score.Type.class);
        this.textMatchCriteriaCounterMap =
            createEnumCounterMap(metricsFactory, TextOperator.MatchCriteria.class);
        this.noDataSortPositionCounterMap =
            createEnumCounterMap(
                metricsFactory, NullEmptySortPosition.class, SORT_NO_DATA_NAME_TAG_PREFIX);
        this.vectorSearchQueryTypeCounterMap =
            createEnumCounterMap(metricsFactory, VectorSearchCriteria.Type.class);
        this.knnBetaFilterOperatorTypeCounterMap =
            createEnumCounterMap(metricsFactory, Operator.Type.class, KNN_BETA_FILTER_TAG_PREFIX);
        this.searchVectorSearchFilterOperatorTypeCounterMap =
            createEnumCounterMap(
                metricsFactory, Operator.Type.class, SEARCH_VECTOR_SEARCH_FILTER_TAG_PREFIX);
        this.vectorSearchFilterOperatorCounterMap =
            createEnumCounterMap(
                metricsFactory, MqlFilterOperator.Category.class, VECTOR_SEARCH_FILTER_TAG_PREFIX);
        this.vectorSearchFilterCounter =
            createCounter(metricsFactory, VECTOR_SEARCH_FILTER_COUNTER_NAME);
        this.vectorSearchQueryVectorEncodingCounterMap =
            createEnumCounterMap(
                metricsFactory, Vector.BsonEncoding.class, QUERY_VECTOR_ENCODING_TAG_PREFIX);
      }

      private static String facetDrillSidewaysCounterName(QueryOptimizationStatus status) {
        return String.format(
            "%s_%s", FACET_DRILL_SIDEWAYS_COUNTER_NAME, status.name().toLowerCase(Locale.ROOT));
      }

      private static Counter createCounter(PerIndexMetricsFactory metricsFactory, String tagValue) {
        return metricsFactory.counter(METRIC_NAME, Tags.of(NAME_TAG, tagValue));
      }

      /**
       * Like {@link #createCounter}, but registers only the process-wide timeseries: this counter
       * has no per-index consumer, so the per-index FTDC series would be pure cost.
       */
      private static Counter createPerProcessCounter(
          PerIndexMetricsFactory metricsFactory, String tagValue) {
        return metricsFactory
            .getProcessMetricsFactory()
            .counter(METRIC_NAME, Tags.of(NAME_TAG, tagValue));
      }

      private static <T extends Enum<T>> Map<T, Counter> createEnumCounterMap(
          PerIndexMetricsFactory metricsFactory, Class<T> enumClass) {
        return createEnumCounterMap(metricsFactory, enumClass, "");
      }

      private static <T extends Enum<T>> Map<T, Counter> createEnumCounterMap(
          PerIndexMetricsFactory metricsFactory, Class<T> enumClass, String featureNameTagPrefix) {
        return metricsFactory.getEnumCounterMap(
            enumClass,
            (featureName) ->
                metricsFactory.counter(
                    METRIC_NAME,
                    Tags.of(NAME_TAG, String.format("%s%s", featureNameTagPrefix, featureName))));
      }

      /**
       * Skips the {@code aggregation} counter while search aggregation is disabled, so {@code
       * collectorTypeCount} doesn't report a feature that cannot be used.
       */
      private static Map<Collector.Type, Counter> createCollectorTypeCounterMap(
          PerIndexMetricsFactory metricsFactory, boolean aggregationEnabled) {
        Map<Collector.Type, Counter> counters = new EnumMap<>(Collector.Type.class);
        EnumSet<Collector.Type> types =
            aggregationEnabled
                ? EnumSet.allOf(Collector.Type.class)
                : EnumSet.complementOf(EnumSet.of(Collector.Type.AGGREGATION));
        for (Collector.Type type : types) {
          counters.put(
              type,
              createCounter(metricsFactory, Enums.convertNameTo(CaseFormat.LOWER_CAMEL, type)));
        }
        return counters;
      }

      public Counter getSynonymsCounter() {
        return this.synonymsCounter;
      }

      public Counter getTextSynonymsCounter() {
        return this.textSynonymsCounter;
      }

      public Counter getPhraseSynonymsCounter() {
        return this.phraseSynonymsCounter;
      }

      public Counter getTextDeprecatedSynonymsCounter() {
        return this.textDeprecatedSynonymsCounter;
      }

      public Counter getFuzzyCounter() {
        return this.fuzzyCounter;
      }

      public Counter getWildcardPathsCounter() {
        return this.wildcardPathsCounter;
      }

      public Counter getHighlightingCounter() {
        return this.highlightingCounter;
      }

      /**
       * Queries that both highlight and use the autocomplete operator, tracking exposure to the
       * exact-term highlight regression IFV 5 introduces when autocomplete fields stop writing
       * offsets.
       *
       * <p>Overcounts: it does not check that the highlighted field is the autocompleted one, so a
       * query autocompleting {@code title} while highlighting {@code body} is counted but pays
       * nothing.
       */
      public Counter getHighlightWithAutocompleteCounter() {
        return this.highlightWithAutocompleteCounter;
      }

      public Counter getReturnScopeCounter() {
        return this.returnScopeCounter;
      }

      public Counter getScopedFacetCounter() {
        return this.scopedFacetCounter;
      }

      public Counter getScopedSortCounter() {
        return this.scopedSortCounter;
      }

      public Counter getConcurrentCounter() {
        return this.concurrentCounter;
      }

      public Counter getSortCounter() {
        return this.sortCounter;
      }

      public Counter getTrackingCounter() {
        return this.trackingCounter;
      }

      public Counter getCollectorTypeCounter(Collector.Type collectorType) {
        return this.collectorTypeCounterMap.get(collectorType);
      }

      public boolean isAggregationEnabled() {
        return this.aggregationEnabled;
      }

      public Counter getFacetDrillSidewaysCounter(QueryOptimizationStatus status) {
        return this.facetDrillSidewaysCounterMap.get(status);
      }

      public Counter getOperatorTypeCounter(Operator.Type operatorType) {
        return this.operatorTypeCounterMap.get(operatorType);
      }

      public Counter getScoreTypeCounter(Score.Type scoreType) {
        return this.scoreTypeCounterMap.get(scoreType);
      }

      public Counter getTextMatchCriteriaCounter(TextOperator.MatchCriteria matchCriteria) {
        return this.textMatchCriteriaCounterMap.get(matchCriteria);
      }

      public Counter getNoDataSortPositionCounter(NullEmptySortPosition nullEmptySortPosition) {
        return this.noDataSortPositionCounterMap.get(nullEmptySortPosition);
      }

      public Counter getSequenceTokenCounter() {
        return this.sequenceTokenCounter;
      }

      public Counter getScoreDetailsCounter() {
        return this.scoreDetailsCounter;
      }

      public Counter getExplainCounter() {
        return this.explainCounter;
      }

      public Counter getRequireSequenceTokensCounter() {
        return this.requireSequenceTokensCounter;
      }

      public Counter getReturnStoredSourceCounter() {
        return this.returnStoredSourceCounter;
      }

      /** Counter for $vectorSearch and $search.vectorSearch queries with at least one filter */
      public Counter getFilteredVectorSearchCounter() {
        return this.vectorSearchFilterCounter;
      }

      public Counter getVectorSearchQueryTypeCounter(
          VectorSearchCriteria.Type vectorSearchQueryType) {
        return this.vectorSearchQueryTypeCounterMap.get(vectorSearchQueryType);
      }

      /** Counter for the BSON encoding of a vector search query's {@code queryVector}. */
      public Counter getVectorSearchQueryVectorEncodingCounter(Vector.BsonEncoding encoding) {
        return this.vectorSearchQueryVectorEncodingCounterMap.get(encoding);
      }

      public Counter getKnnBetaFilterOperatorTypeCounterMap(Operator.Type operatorType) {
        return this.knnBetaFilterOperatorTypeCounterMap.get(operatorType);
      }

      /**
       * Return a per-operator counter for $search.vectorSearch pre-filters.
       *
       * <p>This is similar to {@link #getOperatorTypeCounter(Operator.Type)}), but we count lexical
       * pre-filters separately from other $search operators.
       */
      public Counter getSearchVectorSearchFilterOperatorTypeCounterMap(Operator.Type operatorType) {
        return this.searchVectorSearchFilterOperatorTypeCounterMap.get(operatorType);
      }

      public Counter getVectorSearchFilterOperatorTypeCounterMap(
          MqlFilterOperator.Category operatorCategory) {
        return this.vectorSearchFilterOperatorCounterMap.get(operatorCategory);
      }

      @VisibleForTesting
      IndexMetrics.QueryingMetrics.QueryFeaturesMetrics getMetrics() {
        return IndexMetrics.QueryingMetrics.QueryFeaturesMetrics.create(
            this.collectorTypeCounterMap,
            this.operatorTypeCounterMap,
            this.scoreTypeCounterMap,
            this.textMatchCriteriaCounterMap,
            this.noDataSortPositionCounterMap,
            this.vectorSearchQueryTypeCounterMap,
            this.knnBetaFilterOperatorTypeCounterMap,
            this.searchVectorSearchFilterOperatorTypeCounterMap,
            this.vectorSearchFilterOperatorCounterMap,
            this.vectorSearchQueryVectorEncodingCounterMap,
            this.vectorSearchFilterCounter,
            this.synonymsCounter,
            this.textSynonymsCounter,
            this.textDeprecatedSynonymsCounter,
            this.phraseSynonymsCounter,
            this.fuzzyCounter,
            this.wildcardPathsCounter,
            this.highlightingCounter,
            this.concurrentCounter,
            this.returnStoredSourceCounter,
            this.sequenceTokenCounter,
            this.scoreDetailsCounter,
            this.explainCounter,
            this.sortCounter,
            this.trackingCounter,
            this.requireSequenceTokensCounter,
            this.returnScopeCounter,
            this.scopedFacetCounter,
            this.scopedSortCounter,
            this.facetDrillSidewaysCounterMap.get(QueryOptimizationStatus.OPTIMIZABLE).count(),
            this.facetDrillSidewaysCounterMap.get(QueryOptimizationStatus.GENERIC).count());
      }

      @Override
      public void close() {
        this.metricsFactory.close();
      }
    }
  }

  /** An Updater for replication metrics. */
  public static class ReplicationMetricsUpdater implements Closeable {
    public static final String NAMESPACE = "replication";

    private final InitialSyncMetrics initialSyncMetrics;
    private final SteadyStateMetrics steadyStateMetrics;

    public ReplicationMetricsUpdater(
        PerIndexMetricsFactory metricsFactory, IndexDefinition indexDefinition) {
      var tags = extractTagsFromIndexDefinition(indexDefinition);
      this.initialSyncMetrics =
          new InitialSyncMetrics(
              metricsFactory.childMetricsFactory(InitialSyncMetrics.NAMESPACE), tags);
      this.steadyStateMetrics =
          new SteadyStateMetrics(
              metricsFactory.childMetricsFactory(SteadyStateMetrics.NAMESPACE), tags);
    }

    public InitialSyncMetrics getInitialSyncMetrics() {
      return this.initialSyncMetrics;
    }

    public SteadyStateMetrics getSteadyStateMetrics() {
      return this.steadyStateMetrics;
    }

    @Override
    public void close() {
      this.initialSyncMetrics.close();
      this.steadyStateMetrics.close();
    }

    // --- Inner Classes --- ///

    public static class InitialSyncMetrics implements Closeable {
      public static final String NAMESPACE = "initialSync";
      static final String COLL_SCAN_BATCH_TOTAL_APPLICABLE_DOCUMENTS =
          "collScan_batchTotalApplicableDocuments";
      static final String COLL_SCAN_BATCH_TOTAL_APPLICABLE_BYTES =
          "collScan_batchTotalApplicableBytes";
      static final String COLL_SCAN_BATCH_GET_MORE_TIMER = "collScan_getMoreDurations";
      static final String CHANGE_STREAM_BATCH_TOTAL_APPLICABLE_DOCUMENTS =
          "changeStream_batchTotalApplicableDocuments";
      static final String CHANGE_STREAM_BATCH_TOTAL_APPLICABLE_BYTES =
          "changeStream_batchTotalApplicableBytes";
      static final String CHANGE_STREAM_BATCH_GET_MORE_TIMER = "changeStream_getMoreDurations";
      static final String TOTAL_APPLICABLE_BYTES = "totalApplicableBytes";

      private final PerIndexMetricsFactory metricsFactory;
      private final IdFieldTypeGauge idFieldTypeGauge;
      private final DistributionSummary collScanBatchTotalApplicableDocuments;
      private final DistributionSummary collScanBatchTotalApplicableBytes;
      private final DistributionSummary changeStreamBatchTotalApplicableDocuments;
      private final DistributionSummary changeStreamBatchTotalApplicableBytes;
      private final Timer collScanBatchGetMoreTimer;
      private final Timer changeStreamBatchGetMoreTimer;
      private final Counter totalApplicableBytes;

      InitialSyncMetrics(PerIndexMetricsFactory metricsFactory, Tags tags) {
        this.metricsFactory = metricsFactory;
        this.idFieldTypeGauge = new IdFieldTypeGauge(metricsFactory, tags);
        // These replication summaries/timers/counters are diagnostic-only: they are not part of
        // any per-index IndexStats snapshot, and serverStatus initialSync/changeStream stats come
        // from a separate Scope.REPLICATION meter set. Register them per-process so they do not add
        // per-index FTDC fanout (see PerIndexMetricsFactory#getProcessMetricsFactory). The
        // indexType
        // breakdown is preserved via the passed-in tags.
        MetricsFactory processMetricsFactory = metricsFactory.getProcessMetricsFactory();
        this.collScanBatchTotalApplicableDocuments =
            processMetricsFactory.summary(
                COLL_SCAN_BATCH_TOTAL_APPLICABLE_DOCUMENTS,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.collScanBatchTotalApplicableBytes =
            processMetricsFactory.summary(
                COLL_SCAN_BATCH_TOTAL_APPLICABLE_BYTES,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.changeStreamBatchTotalApplicableDocuments =
            processMetricsFactory.summary(
                CHANGE_STREAM_BATCH_TOTAL_APPLICABLE_DOCUMENTS,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.changeStreamBatchTotalApplicableBytes =
            processMetricsFactory.summary(
                CHANGE_STREAM_BATCH_TOTAL_APPLICABLE_BYTES,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.collScanBatchGetMoreTimer =
            processMetricsFactory.timer(COLL_SCAN_BATCH_GET_MORE_TIMER, tags);

        this.changeStreamBatchGetMoreTimer =
            processMetricsFactory.timer(CHANGE_STREAM_BATCH_GET_MORE_TIMER, tags);

        this.totalApplicableBytes = processMetricsFactory.counter(TOTAL_APPLICABLE_BYTES, tags);
      }

      public DistributionSummary getCollectionScanBatchTotalApplicableDocuments() {
        return this.collScanBatchTotalApplicableDocuments;
      }

      public DistributionSummary getCollectionScanBatchTotalApplicableBytes() {
        return this.collScanBatchTotalApplicableBytes;
      }

      public Timer getCollectionScanBatchGetMoreTimer() {
        return this.collScanBatchGetMoreTimer;
      }

      public DistributionSummary getChangeStreamBatchTotalApplicableDocuments() {
        return this.changeStreamBatchTotalApplicableDocuments;
      }

      public DistributionSummary getChangeStreamBatchTotalApplicableBytes() {
        return this.changeStreamBatchTotalApplicableBytes;
      }

      public Timer getChangeStreamBatchGetMoreTimer() {
        return this.changeStreamBatchGetMoreTimer;
      }

      public Counter getTotalApplicableBytes() {
        return this.totalApplicableBytes;
      }

      public void reportIdKeyFieldType(String idFieldTypeName) {
        this.idFieldTypeGauge.report(idFieldTypeName);
      }

      /** Resets the {@code _id} field type gauge to 0 when the index leaves initial sync. */
      public void resetIdKeyFieldType() {
        this.idFieldTypeGauge.reset();
      }

      @Override
      public void close() {
        this.metricsFactory.close();
      }
    }

    public static class SteadyStateMetrics implements Closeable {
      public static final String NAMESPACE = "steadyState";
      static final String BATCH_TOTAL_APPLICABLE_DOCUMENTS = "batchTotalApplicableDocuments";
      static final String BATCH_TOTAL_APPLICABLE_BYTES = "batchTotalApplicableBytes";
      static final String BATCH_GET_MORE_TIMER = "getMoreDurations";
      static final String BATCH_DECODING_TIMER = "decodingBatchDurations";
      static final String BATCH_SCHEDULING_TIMER = "schedulingDurations";
      static final String PER_INDEX_GET_MORE_TIMER = "perIndexGetMoreDurations";

      private static final double[] NO_PERCENTILES = {};

      private final PerIndexMetricsFactory metricsFactory;
      private final IdFieldTypeGauge idFieldTypeGauge;
      private final DistributionSummary batchTotalApplicableDocuments;
      private final DistributionSummary batchTotalApplicableBytes;
      private final Timer batchGetMoreTimer;
      private final Timer batchDecodingTimer;
      private final Timer batchSchedulingTimer;
      private final Timer perIndexGetMoreTimer;

      SteadyStateMetrics(PerIndexMetricsFactory metricsFactory, Tags tags) {
        this.metricsFactory = metricsFactory;
        this.idFieldTypeGauge = new IdFieldTypeGauge(metricsFactory, tags);
        // Diagnostic-only replication metrics: register per-process to avoid per-index FTDC fanout
        // (see PerIndexMetricsFactory#getProcessMetricsFactory). The indexType breakdown is
        // preserved via the passed-in tags.
        MetricsFactory processMetricsFactory = metricsFactory.getProcessMetricsFactory();
        this.batchTotalApplicableDocuments =
            processMetricsFactory.summary(
                BATCH_TOTAL_APPLICABLE_DOCUMENTS,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.batchTotalApplicableBytes =
            processMetricsFactory.summary(
                BATCH_TOTAL_APPLICABLE_BYTES,
                tags,
                PerIndexMetricsFactory.defaultSummaryPercentiles);

        this.batchGetMoreTimer = processMetricsFactory.timer(BATCH_GET_MORE_TIMER, tags);
        this.batchDecodingTimer = processMetricsFactory.timer(BATCH_DECODING_TIMER, tags);
        this.batchSchedulingTimer =
            this.metricsFactory.perIndexTimer(BATCH_SCHEDULING_TIMER, tags, NO_PERCENTILES);
        this.perIndexGetMoreTimer =
            this.metricsFactory.perIndexTimer(PER_INDEX_GET_MORE_TIMER, tags, NO_PERCENTILES);
      }

      public DistributionSummary getBatchTotalApplicableDocuments() {
        return this.batchTotalApplicableDocuments;
      }

      public DistributionSummary getBatchTotalApplicableBytes() {
        return this.batchTotalApplicableBytes;
      }

      public Timer getBatchGetMoreTimer() {
        return this.batchGetMoreTimer;
      }

      public Timer getBatchDecodingTimer() {
        return this.batchDecodingTimer;
      }

      public Timer getBatchSchedulingTimer() {
        return this.batchSchedulingTimer;
      }

      public Timer getPerIndexGetMoreTimer() {
        return this.perIndexGetMoreTimer;
      }

      public void reportIdKeyFieldType(String idFieldTypeName) {
        this.idFieldTypeGauge.report(idFieldTypeName);
      }

      /** Resets the {@code _id} field type gauge to 0 when the index leaves steady state. */
      public void resetIdKeyFieldType() {
        this.idFieldTypeGauge.reset();
      }

      @Override
      public void close() {
        this.metricsFactory.close();
      }
    }

    /**
     * Tracks the BSON type of the collection's {@code _id} field for a single replication phase as
     * an info gauge. The gauge is registered lazily on the first observed document (with the type
     * encoded in the {@code bsonType} tag) and reads {@code 1.0} while the index is actively
     * indexing in this phase. {@link #reset()} flips it to {@code 0.0} when the index leaves the
     * phase (initial sync completed, resync, or teardown) so completed / discarded generations do
     * not count.
     *
     * <p>Thread-safe: {@link #report(String)} runs on indexing threads while {@link #reset()} runs
     * on the lifecycle thread.
     */
    private static final class IdFieldTypeGauge {
      static final String GAUGE_NAME = "idFieldType";
      static final String BSON_TYPE_TAG_NAME = "bsonType";

      private final PerIndexMetricsFactory metricsFactory;
      private final Tags tags;
      private final AtomicBoolean registered = new AtomicBoolean(false);
      private final AtomicLong active = new AtomicLong(0L);

      IdFieldTypeGauge(PerIndexMetricsFactory metricsFactory, Tags tags) {
        this.metricsFactory = metricsFactory;
        this.tags = tags;
      }

      void report(String idFieldTypeName) {
        // Register once with the observed type; the gauge then just reads the mutable holder.
        if (this.registered.compareAndSet(false, true)) {
          this.metricsFactory.perIndexObjectValueGauge(
              GAUGE_NAME,
              this.active,
              AtomicLong::doubleValue,
              this.tags.and(BSON_TYPE_TAG_NAME, idFieldTypeName));
        }
        this.active.set(1L);
      }

      void reset() {
        this.active.set(0L);
      }
    }

    private static Tags extractTagsFromIndexDefinition(IndexDefinition indexDefinition) {
      return Tags.of(INDEX_TYPE_TAG_NAME, getIndexTypeTag(indexDefinition).tagValue);
    }
  }

  public static class Builder {
    private final IndexDefinition indexDefinition;
    private final PerIndexMetricsFactory metricsFactory;
    private final IndexingMetricsUpdater indexingMetricsUpdater;
    private final QueryingMetricsUpdater queryingMetricsUpdater;
    private final ReplicationMetricsUpdater replicationMetricsUpdater;

    public Builder(
        IndexDefinition indexDefinition,
        PerIndexMetricsFactory metricsFactory,
        boolean isIndexFeatureVersionFourEnabled,
        boolean isSearchAggregationEnabled) {
      this(
          indexDefinition,
          metricsFactory,
          getIndexTypeTag(indexDefinition),
          isIndexFeatureVersionFourEnabled,
          isSearchAggregationEnabled);
    }

    public Builder(
        IndexDefinition indexDefinition,
        PerIndexMetricsFactory metricsFactory,
        IndexTypeData.IndexTypeTag indexTypeTag,
        boolean isIndexFeatureVersionFourEnabled,
        boolean isSearchAggregationEnabled) {
      this.indexDefinition = indexDefinition;
      this.metricsFactory = metricsFactory;
      this.indexingMetricsUpdater =
          new IndexingMetricsUpdater(
              metricsFactory.childMetricsFactory(IndexingMetricsUpdater.NAMESPACE),
              indexDefinition.getType(),
              indexTypeTag,
              indexDefinition.getParsedIndexFeatureVersion(),
              isIndexFeatureVersionFourEnabled);
      this.queryingMetricsUpdater =
          new QueryingMetricsUpdater(
              metricsFactory.childMetricsFactory(QueryingMetricsUpdater.NAMESPACE),
              indexTypeTag,
              indexDefinition.getParsedIndexFeatureVersion(),
              isIndexFeatureVersionFourEnabled,
              isSearchAggregationEnabled);
      this.replicationMetricsUpdater =
          new ReplicationMetricsUpdater(
              metricsFactory.childMetricsFactory(ReplicationMetricsUpdater.NAMESPACE),
              indexDefinition);
    }

    public IndexingMetricsUpdater getIndexingMetricsUpdater() {
      return this.indexingMetricsUpdater;
    }

    public QueryingMetricsUpdater getQueryingMetricsUpdater() {
      return this.queryingMetricsUpdater;
    }

    public ReplicationMetricsUpdater getReplicationMetricsUpdater() {
      return this.replicationMetricsUpdater;
    }

    public IndexMetricsUpdater build(IndexMetricValuesSupplier indexMetricValuesSupplier) {
      return new IndexMetricsUpdater(
          this.indexDefinition,
          this.indexingMetricsUpdater,
          this.queryingMetricsUpdater,
          this.replicationMetricsUpdater,
          indexMetricValuesSupplier,
          this.metricsFactory);
    }
  }
}
