package com.xgen.mongot.index;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.index.IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater.KNN_BETA_FILTER_TAG_PREFIX;
import static com.xgen.mongot.index.IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater.QUERY_VECTOR_ENCODING_TAG_PREFIX;
import static com.xgen.mongot.index.IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater.SEARCH_VECTOR_SEARCH_FILTER_TAG_PREFIX;
import static com.xgen.mongot.index.IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater.SORT_NO_DATA_NAME_TAG_PREFIX;
import static com.xgen.mongot.index.IndexTypeData.INDEX_TYPE_TAG_NAME;
import static com.xgen.mongot.index.IndexTypeData.IndexTypeTag.TAG_VECTOR_SEARCH_AUTO_EMBEDDING;
import static com.xgen.testing.TestUtils.assertThrows;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_NAME;
import static com.xgen.testing.mongot.mock.index.SearchIndex.mockAutoEmbeddingVectorSearchDefinition;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import com.google.common.base.CaseFormat;
import com.xgen.mongot.index.IndexMetricsUpdater.IndexingMetricsUpdater;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexCapabilities;
import com.xgen.mongot.index.definition.VectorIndexCapabilities;
import com.xgen.mongot.index.query.SearchQuery;
import com.xgen.mongot.index.query.collectors.Collector;
import com.xgen.mongot.index.query.operators.Operator;
import com.xgen.mongot.index.query.operators.TextOperator;
import com.xgen.mongot.index.query.operators.VectorSearchCriteria;
import com.xgen.mongot.index.query.operators.mql.MqlFilterOperator;
import com.xgen.mongot.index.query.scores.Score;
import com.xgen.mongot.index.query.sort.NullEmptySortPosition;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.metrics.MeterAndFtdcRegistry;
import com.xgen.mongot.metrics.PerIndexMetricsFactory;
import com.xgen.mongot.metrics.ServerStatusDataExtractor;
import com.xgen.mongot.util.Enums;
import com.xgen.mongot.util.bson.Vector;
import com.xgen.testing.mongot.index.IndexMetricsBuilder;
import com.xgen.testing.mongot.index.IndexMetricsUpdaterBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.query.CollectorQueryBuilder;
import com.xgen.testing.mongot.index.query.OperatorQueryBuilder;
import com.xgen.testing.mongot.index.query.collectors.CollectorBuilder;
import com.xgen.testing.mongot.index.query.collectors.FacetDefinitionBuilder;
import com.xgen.testing.mongot.index.query.operators.OperatorBuilder;
import com.xgen.testing.mongot.index.query.scores.ScoreBuilder;
import com.xgen.testing.mongot.index.version.GenerationIdBuilder;
import com.xgen.testing.mongot.metrics.FilteredCompositeRegistry;
import com.xgen.testing.mongot.metrics.micrometer.PercentilesBuilder;
import com.xgen.testing.mongot.metrics.micrometer.SerializableTimerBuilder;
import com.xgen.testing.mongot.mock.index.IndexMetricsSupplier;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.search.MeterNotFoundException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import org.bson.BsonInt32;
import org.bson.BsonTimestamp;
import org.bson.types.ObjectId;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Suite;
import org.mockito.Mockito;

@RunWith(Suite.class)
@Suite.SuiteClasses(
    value = {
      IndexMetricsUpdaterTest.TestClass.class,
      IndexMetricsUpdaterTest.TestClass.TestIndexingMetricsUpdater.class,
      IndexMetricsUpdaterTest.TestClass.TestReplicationMetricsUpdater.class,
      IndexMetricsUpdaterTest.TestClass.TestQueryingMetricsUpdater.class,
      IndexMetricsUpdaterTest.TestClass.TestQueryingMetricsUpdater.TestQueryFeaturesMetricsUpdater
          .class,
    })
public class IndexMetricsUpdaterTest {
  private static PerIndexMetricsFactory mockMetricsFactory(String namespace) {
    return new PerIndexMetricsFactory(
        namespace, MeterAndFtdcRegistry.createWithSimpleRegistries(), GenerationIdBuilder.create());
  }

  public static class TestClass {
    @Test
    public void testIndexMetrics() {
      var indexDefinition =
          SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
      var mockedIndexMetricsSupplier = IndexMetricsSupplier.mockEmptyIndexMetricsSupplier();
      var indexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(mockMetricsFactory(IndexMetricsUpdater.NAMESPACE))
              .indexDefinition(indexDefinition)
              .indexMetricsSupplier(mockedIndexMetricsSupplier)
              .build();

      var mockedIndexMetricsUpdater = spy(indexMetricsUpdater);
      var mockedIndexingMetricsUpdater = spy(indexMetricsUpdater.getIndexingMetricsUpdater());
      Mockito.doReturn(new ReplicationOpTimeInfo(10L, 20L, 10L))
          .when(mockedIndexingMetricsUpdater)
          .getReplicationOpTimeInfo();
      Mockito.doReturn(mockedIndexingMetricsUpdater)
          .when(mockedIndexMetricsUpdater)
          .getIndexingMetricsUpdater();

      mockedIndexMetricsUpdater.getQueryingMetricsUpdater().getFailedQueryCounter().increment();

      var queryMetrics =
          IndexMetricsBuilder.QueryingMetricsBuilder.builder()
              .failedQueryCount(1)
              .searchResultBatchLatency(
                  SerializableTimerBuilder.builder()
                      .timeUnit(TimeUnit.MILLISECONDS)
                      .percentiles(PercentilesBuilder.builder().zeroPercentiles().build())
                      .build())
              .tokenFacetsStateRefresh(
                  SerializableTimerBuilder.builder()
                      .timeUnit(TimeUnit.MILLISECONDS)
                      .percentiles(PercentilesBuilder.builder().zeroPercentiles().build())
                      .build())
              .build();

      var expected =
          IndexMetricsBuilder.builder()
              .indexDefinition(indexDefinition)
              .indexingMetrics(
                  IndexMetricsBuilder.IndexingMetricsBuilder.builder()
                      .replicationLagMs(10)
                      .replicationOpTime(new BsonTimestamp(10L))
                      .build())
              .queryingMetrics(queryMetrics)
              .build();
      var result = mockedIndexMetricsUpdater.getMetrics();
      Assert.assertEquals(expected, result);
    }

    @Test
    public void getMetrics_compositeWithDeniedChildren_reportsRecordedCounts() {
      var indexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(
                  new PerIndexMetricsFactory(
                      IndexMetricsUpdater.NAMESPACE,
                      FilteredCompositeRegistry.create(),
                      GenerationIdBuilder.create()))
              .indexDefinition(
                  SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build())
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();
      indexMetricsUpdater
          .getIndexingMetricsUpdater()
          .getDocumentEventTypeCounter(DocumentEvent.EventType.INSERT)
          .increment(3);
      indexMetricsUpdater.getQueryingMetricsUpdater().getTotalQueryCounter().increment(5);
      var metrics = indexMetricsUpdater.getMetrics();

      assertThat(metrics.indexingMetrics().appliedDocumentEventTypeCountMap())
          .containsEntry(DocumentEvent.EventType.INSERT, 3.0);
      assertThat(metrics.queryingMetrics().totalQueryCount()).isEqualTo(5.0);
    }

    @Test
    public void testNumNestedVectorFieldsIsZeroForSearchIndex() {
      var indexDefinition =
          SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build();
      var indexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(mockMetricsFactory(IndexMetricsUpdater.NAMESPACE))
              .indexDefinition(indexDefinition)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      Assert.assertEquals(
          0, indexMetricsUpdater.getMetrics().indexingMetrics().numNestedVectorFields());
    }

    @Test
    public void testNumNestedVectorFieldsIsZeroForVectorIndexWithoutNestedRoot() {
      var indexDefinition =
          VectorIndexDefinitionBuilder.builder().withCosineVectorField("embedding", 128).build();
      var indexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(mockMetricsFactory(IndexMetricsUpdater.NAMESPACE))
              .indexDefinition(indexDefinition)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      Assert.assertEquals(
          0, indexMetricsUpdater.getMetrics().indexingMetrics().numNestedVectorFields());
    }

    @Test
    public void testNumNestedVectorFieldsCountsOnlyVectorFieldsUnderNestedRoot() {
      // 2 vector fields under the nested root, 1 vector field outside, 1 filter field under the
      // nested root — only the 2 nested vector fields should be counted
      var indexDefinition =
          VectorIndexDefinitionBuilder.builder()
              .nestedRoot("items")
              .withCosineVectorField("items.embedding", 128)
              .withCosineVectorField("items.embedding2", 64)
              .withCosineVectorField("topLevelEmbedding", 32)
              .withFilterPath("items.category")
              .build();
      var indexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(mockMetricsFactory(IndexMetricsUpdater.NAMESPACE))
              .indexDefinition(indexDefinition)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();

      Assert.assertEquals(
          2, indexMetricsUpdater.getMetrics().indexingMetrics().numNestedVectorFields());
    }

    @Test
    public void getMetrics_copiesVectorliteIndexMetricsFromSupplier() {
      var supplier = IndexMetricsSupplier.mockEmptyIndexMetricsSupplier();
      Mockito.doReturn(
              new VectorliteIndexMetrics(
                  new VectorliteIndexMetrics.TieredStorageMetrics(1, 13, 6, 7, 3, 4), 5))
          .when(supplier)
          .getVectorliteIndexMetrics();
      IndexMetrics result = buildUpdater(supplier).getMetrics();

      Assert.assertEquals(1, result.indexingMetrics().coldStorageSizeBytes());
      // The warm total is derived from the split (6 + 7).
      Assert.assertEquals(13, result.indexingMetrics().warmCacheSizeBytes());
      Assert.assertEquals(6, result.indexingMetrics().pinnedWarmCacheSizeBytes());
      Assert.assertEquals(7, result.indexingMetrics().dynamicWarmCacheSizeBytes());
      Assert.assertEquals(3, result.queryingMetrics().warmQueriesCount());
      Assert.assertEquals(4, result.queryingMetrics().coldQueriesCount());
    }

    @Test
    public void getMetrics_nullVectorliteIndexMetrics_defaultsToZero() {
      var supplier = IndexMetricsSupplier.mockEmptyIndexMetricsSupplier();
      Assert.assertNull(supplier.getVectorliteIndexMetrics());
      IndexMetrics result = buildUpdater(supplier).getMetrics();

      Assert.assertEquals(0, result.indexingMetrics().coldStorageSizeBytes());
      Assert.assertEquals(0, result.indexingMetrics().warmCacheSizeBytes());
      Assert.assertEquals(0, result.indexingMetrics().pinnedWarmCacheSizeBytes());
      Assert.assertEquals(0, result.indexingMetrics().dynamicWarmCacheSizeBytes());
      Assert.assertEquals(0, result.queryingMetrics().warmQueriesCount());
      Assert.assertEquals(0, result.queryingMetrics().coldQueriesCount());
    }

    private static IndexMetricsUpdater buildUpdater(IndexMetricValuesSupplier supplier) {
      return IndexMetricsUpdaterBuilder.builder()
          .metricsFactory(mockMetricsFactory(IndexMetricsUpdater.NAMESPACE))
          .indexDefinition(
              SearchIndexDefinitionBuilder.builder().defaultMetadata().dynamicMapping().build())
          .indexMetricsSupplier(supplier)
          .build();
    }

    public static class TestIndexingMetricsUpdater {
      @Test
      public void hasRecentUpdateToDeleteConversion_noConversions_returnsFalse() {
        var updater = buildIndexingUpdater();

        assertThat(updater.hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30))).isFalse();
      }

      @Test
      public void hasRecentUpdateToDeleteConversion_zeroCounts_returnsFalse() {
        var updater = buildIndexingUpdater();

        updater.recordChangeStreamUpdateToDeleteConversions(0, 0);

        assertThat(updater.hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30))).isFalse();
      }

      @Test
      public void hasRecentUpdateToDeleteConversion_missingFullDocument_returnsTrue() {
        var updater = buildIndexingUpdater();

        updater.recordChangeStreamUpdateToDeleteConversions(1, 0);

        assertThat(updater.hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30))).isTrue();
      }

      @Test
      public void hasRecentUpdateToDeleteConversion_missingDocumentId_returnsTrue() {
        var updater = buildIndexingUpdater();

        updater.recordChangeStreamUpdateToDeleteConversions(0, 1);

        assertThat(updater.hasRecentUpdateToDeleteConversion(Duration.ofMinutes(30))).isTrue();
      }

      private static IndexingMetricsUpdater buildIndexingUpdater() {
        return IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
            .metricsFactory(mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE))
            .build();
      }

      @Test
      public void recordChangeStreamUpdateToDeleteConversions_exportsPerIndexReasonsToFtdc() {
        var registries = MeterAndFtdcRegistry.createWithCompositeMeterRegistry();
        registries.getCompositeMeterRegistry().add(registries.ftdcRegistry());
        var firstFactory =
            new PerIndexMetricsFactory(
                IndexingMetricsUpdater.NAMESPACE, registries, "generation1", "index1");
        var firstUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(firstFactory)
                .build();
        var secondUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(
                    new PerIndexMetricsFactory(
                        IndexingMetricsUpdater.NAMESPACE, registries, "generation2", "index2"))
                .build();

        firstUpdater.recordChangeStreamUpdateToDeleteConversions(2, 5);
        firstUpdater.recordChangeStreamUpdateToDeleteConversions(1, 0);
        secondUpdater.recordChangeStreamUpdateToDeleteConversions(0, 4);

        var metricName = IndexingMetricsUpdater.NAMESPACE + ".changeStreamUpdateToDelete";
        assertThat(
                registries
                    .ftdcRegistry()
                    .get(metricName)
                    .tags(
                        "generationId logString", "generation1", "reason", "missing_full_document")
                    .counter()
                    .count())
            .isEqualTo(3);
        assertThat(
                registries
                    .ftdcRegistry()
                    .get(metricName)
                    .tags("indexId logString", "index1", "reason", "missing_document_id")
                    .counter()
                    .count())
            .isEqualTo(5);
        assertThat(
                registries
                    .meterRegistry()
                    .get(metricName)
                    .tags("indexId logString", "index2", "reason", "missing_full_document")
                    .counter()
                    .count())
            .isEqualTo(0);
        assertThat(
                registries
                    .meterRegistry()
                    .get(metricName)
                    .tags("generationId logString", "generation2", "reason", "missing_document_id")
                    .counter()
                    .count())
            .isEqualTo(4);
      }

      @Test
      public void testIndexingMetricsSuppliers() {
        var mockedIndexMetricsSupplier = mock(IndexMetricValuesSupplier.class);
        Mockito.doReturn(new DocCounts(25, 24, 17, 25L))
            .when(mockedIndexMetricsSupplier)
            .getDocCounts();
        Mockito.doReturn(2).when(mockedIndexMetricsSupplier).getNumFields();
        Mockito.doAnswer((ignored) -> IndexStatus.steady())
            .when(mockedIndexMetricsSupplier)
            .getIndexStatus();
        Mockito.doReturn(500L).when(mockedIndexMetricsSupplier).getRequiredMemoryForVectorData();
        Mockito.doReturn(1000L).when(mockedIndexMetricsSupplier).getCachedIndexSize();

        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE))
                .build();
        var mockedIndexingMetricsUpdater = spy(indexingMetricsUpdater);
        Mockito.doReturn(1000L).when(mockedIndexMetricsSupplier).getCachedIndexSize();
        Mockito.doReturn(new ReplicationOpTimeInfo(10L, 20L, 10L))
            .when(mockedIndexingMetricsUpdater)
            .getReplicationOpTimeInfo();

        var result =
            mockedIndexingMetricsUpdater.getMetrics(
                mockedIndexMetricsSupplier, 0, VectorliteIndexMetrics.TieredStorageMetrics.ZERO);
        var expected =
            IndexMetricsBuilder.IndexingMetricsBuilder.builder()
                .replicationOpTime(new BsonTimestamp(10L))
                .replicationLagMs(10L)
                .numDocs(25)
                .numLuceneMaxDocs(24)
                .maxLuceneMaxDocs(17)
                .numMongoDbDocs(25)
                .indexSize(1000)
                .requiredMemory(500)
                .numFields(2)
                .build();

        Assert.assertEquals(expected, result);
      }

      @Test
      public void testReplicationLagPresentScenario() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();

        indexingMetricsUpdater
            .getReplicationOpTimeInfo()
            .update(new BsonTimestamp(1, 0).getValue(), new BsonTimestamp(2, 0).getValue());

        Assert.assertTrue(
            indexingMetricsUpdater
                .getMetrics(
                    IndexMetricsSupplier.mockEmptyIndexMetricsSupplier(),
                    0,
                    VectorliteIndexMetrics.TieredStorageMetrics.ZERO)
                .replicationLagMs()
                .isPresent());
        // it should also be reported to the meter registry
        Gauge gauge =
            factory
                .get(IndexingMetricsUpdater.REPLICATION_LAG_MILLISECONDS_NAME)
                .tag(INDEX_TYPE_TAG_NAME, "search")
                .gauge();
        Assert.assertEquals(1000, gauge.value(), 0.1d);
      }

      @Test
      public void testSourceCollectionDocCountGaugesReportThePairTogether() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();
        Gauge collectionDocs =
            factory.get(IndexingMetricsUpdater.SOURCE_COLLECTION_DOC_COUNT_NAME).gauge();
        Gauge indexedDocs =
            factory
                .get(IndexingMetricsUpdater.SOURCE_COLLECTION_CHECK_INDEXED_DOC_COUNT_NAME)
                .gauge();
        Assert.assertTrue(Double.isNaN(collectionDocs.value()));
        Assert.assertTrue(Double.isNaN(indexedDocs.value()));

        indexingMetricsUpdater.setSourceCollectionDocCounts(
            Optional.of(new IndexingMetricsUpdater.SourceCollectionDocCounts(1_000, 870)));

        Assert.assertEquals(1_000, collectionDocs.value(), 0.1d);
        Assert.assertEquals(870, indexedDocs.value(), 0.1d);

        indexingMetricsUpdater.setSourceCollectionDocCounts(Optional.empty());

        Assert.assertTrue(Double.isNaN(collectionDocs.value()));
        Assert.assertTrue(Double.isNaN(indexedDocs.value()));
      }

      @Test
      public void testReplicationLagMetricsSetAndUnset() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();

        indexingMetricsUpdater
            .getReplicationOpTimeInfo()
            .update(new BsonTimestamp(1, 0).getValue(), new BsonTimestamp(2, 0).getValue());
        indexingMetricsUpdater.getReplicationOpTimeInfo().unset(() -> true);
        Assert.assertTrue(indexingMetricsUpdater.getReplicationOpTimeInfo().snapshot().isEmpty());

        // should report as NaN to meter registry if its not present
        Gauge gauge =
            factory
                .get(IndexingMetricsUpdater.REPLICATION_LAG_MILLISECONDS_NAME)
                .tag(INDEX_TYPE_TAG_NAME, "search")
                .gauge();
        Assert.assertEquals(Double.NaN, gauge.value(), 0.1d);

        indexingMetricsUpdater.getReplicationOpTimeInfo().update(20L, 40L);
        Assert.assertTrue(indexingMetricsUpdater.getReplicationOpTimeInfo().snapshot().isPresent());
      }

      @Test
      public void testIndexFeatureVersionFourEnabledTags() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(metricsFactory)
                .build();
        indexingMetricsUpdater.getInitialSyncExceptionCounter().increment();
        var initialSyncExceptions =
            metricsFactory.get("initialSyncExceptions").tag("indexFeatureVersion", "4").counter();
        assertThat(initialSyncExceptions.count()).isEqualTo(1);

        indexingMetricsUpdater.getSteadyStateExceptionCounter().increment();
        var steadyStateExceptions =
            metricsFactory.get("steadyStateExceptions").tag("indexFeatureVersion", "4").counter();
        assertThat(steadyStateExceptions.count()).isEqualTo(1);
      }

      @Test
      public void replicationLagMetricWithIndexTypeTag() {
        record IndexTypeCase(IndexDefinition.Type type, IndexTypeData.IndexTypeTag tag) {}

        var cases =
            List.of(
                new IndexTypeCase(
                    IndexDefinition.Type.SEARCH, IndexTypeData.IndexTypeTag.TAG_SEARCH),
                new IndexTypeCase(
                    IndexDefinition.Type.VECTOR_SEARCH,
                    IndexTypeData.IndexTypeTag.TAG_VECTOR_SEARCH),
                new IndexTypeCase(
                    IndexDefinition.Type.VECTOR_SEARCH, TAG_VECTOR_SEARCH_AUTO_EMBEDDING));

        for (var indexTypeCase : cases) {
          var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
          var featureVersion =
              indexTypeCase.type() == IndexDefinition.Type.SEARCH
                  ? SearchIndexCapabilities.CURRENT_FEATURE_VERSION
                  : VectorIndexCapabilities.CURRENT_FEATURE_VERSION;
          var indexingMetricsUpdater =
              new IndexingMetricsUpdater(
                  factory, indexTypeCase.type(), indexTypeCase.tag(), featureVersion, true);

          indexingMetricsUpdater
              .getReplicationOpTimeInfo()
              .update(new BsonTimestamp(1, 0).getValue(), new BsonTimestamp(2, 0).getValue());

          Gauge gauge =
              factory
                  .get(IndexingMetricsUpdater.REPLICATION_LAG_MILLISECONDS_NAME)
                  .tag(INDEX_TYPE_TAG_NAME, indexTypeCase.tag().tagValue)
                  .gauge();
          assertThat(gauge.value()).isEqualTo(1000);
        }
      }

      @Test
      public void testReplicationOpTimeInfoGauges() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();

        ReplicationOpTimeInfo.Snapshot opTimeInfo =
            new ReplicationOpTimeInfo(
                    new BsonTimestamp(1, 0).getValue(), new BsonTimestamp(2, 0).getValue())
                .snapshotOrThrow();

        indexingMetricsUpdater
            .getReplicationOpTimeInfo()
            .update(opTimeInfo.replicationOpTime(), opTimeInfo.maxPossibleReplicationOpTime());
        Assert.assertEquals(
            opTimeInfo.replicationOpTime(), factory.get("replicationOpTime").gauge().value(), 0.0);
        Assert.assertEquals(
            opTimeInfo.maxPossibleReplicationOpTime(),
            factory.get("maxPossibleReplicationOpTime").gauge().value(),
            0.0);
        Assert.assertEquals(
            opTimeInfo.replicationLagMs(),
            factory.get("replicationLagMs").tag(INDEX_TYPE_TAG_NAME, "search").gauge().value(),
            0.0);
      }

      @Test
      @SuppressWarnings("unused")
      public void testLuceneVisibleOpTimeGaugeNaNBeforeUpdate() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();

        Assert.assertTrue(
            Double.isNaN(
                factory
                    .get(IndexingMetricsUpdater.LUCENE_VISIBLE_OPTIME_NAME)
                    .tag(INDEX_TYPE_TAG_NAME, "search")
                    .gauge()
                    .value()));
      }

      @Test
      public void testLuceneVisibleOpTimeGaugeAfterUpdate() {
        var factory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        var indexingMetricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(factory)
                .build();

        long opTime = new BsonTimestamp(42, 0).getValue();
        indexingMetricsUpdater.getReplicationOpTimeInfo().updateVisible(opTime);

        Assert.assertEquals(
            (double) opTime,
            factory
                .get(IndexingMetricsUpdater.LUCENE_VISIBLE_OPTIME_NAME)
                .tag(INDEX_TYPE_TAG_NAME, "search")
                .gauge()
                .value(),
            0.0);
      }

      @Test
      public void testRecordDocumentSizeBytes() {
        int mb = 1024 * 1024;
        var metricsFactory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        IndexingMetricsUpdater metricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(metricsFactory)
                .build();

        metricsUpdater.recordDocumentSizeBytes(11 * mb);
        IndexingMetricsUpdater.CHANGE_STREAM_EVENT_SIZE_THRESHOLDS.forEach(
            threshold -> {
              if (threshold.toMebi() < 11) {
                Assert.assertEquals(
                    1,
                    metricsFactory
                        .get(IndexingMetricsUpdater.LARGE_CHANGE_STREAM_EVENTS)
                        .tag("threshold", threshold.toMebi() + "MiB")
                        .counter()
                        .count(),
                    0);
              } else {
                Assert.assertEquals(
                    0,
                    metricsFactory
                        .get(IndexingMetricsUpdater.LARGE_CHANGE_STREAM_EVENTS)
                        .tag("threshold", threshold.toMebi() + "MiB")
                        .counter()
                        .count(),
                    0);
              }
            });
      }

      @Test
      public void testIncDocumentEventTypeCount() {
        var metricsFactory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        IndexingMetricsUpdater metricsUpdater =
            IndexMetricsUpdaterBuilder.IndexingMetricsUpdaterBuilder.builder()
                .metricsFactory(metricsFactory)
                .build();

        metricsUpdater.getDocumentEventTypeCounter(DocumentEvent.EventType.INSERT).increment();
        Assert.assertEquals(
            1,
            metricsFactory
                .get(Enums.convertNameTo(CaseFormat.LOWER_CAMEL, DocumentEvent.EventType.INSERT))
                .counter()
                .count(),
            0);
      }

      @Test
      public void searchAutoEmbeddingIndexTagsBasicIndexingMetrics() {
        var metricsFactory = mockMetricsFactory(IndexingMetricsUpdater.NAMESPACE);
        IndexingMetricsUpdater metricsUpdater =
            new IndexingMetricsUpdater(
                metricsFactory,
                IndexDefinition.Type.SEARCH,
                IndexTypeData.IndexTypeTag.TAG_SEARCH_AUTO_EMBEDDING,
                SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
                true);

        metricsUpdater.getDocumentEventTypeCounter(DocumentEvent.EventType.INSERT).increment();
        metricsUpdater.getBatchIndexingTimer().record(Duration.ofMillis(10));

        String indexType = IndexTypeData.IndexTypeTag.TAG_SEARCH_AUTO_EMBEDDING.tagValue;
        assertThat(
                metricsFactory
                    .get(
                        Enums.convertNameTo(CaseFormat.LOWER_CAMEL, DocumentEvent.EventType.INSERT))
                    .tag(INDEX_TYPE_TAG_NAME, indexType)
                    .counter()
                    .count())
            .isEqualTo(1);
        assertThat(
                metricsFactory
                    .get(
                        ServerStatusDataExtractor.ReplicationMeterData.IndexingMeterData
                            .INDEXING_BATCH_DURATIONS)
                    .tag(INDEX_TYPE_TAG_NAME, indexType)
                    .timer()
                    .count())
            .isEqualTo(1);
      }
    }

    public static class TestReplicationMetricsUpdater {
      private static final String ID_FIELD_TYPE_GAUGE = "idFieldType";
      private static final String BSON_TYPE_TAG = "bsonType";

      @Test
      public void initialSyncIdFieldTypeReportsOneThenResetsToZero() {
        var factory =
            mockMetricsFactory(
                IndexMetricsUpdater.ReplicationMetricsUpdater.InitialSyncMetrics.NAMESPACE);
        var initialSyncMetrics =
            new IndexMetricsUpdater.ReplicationMetricsUpdater.InitialSyncMetrics(
                factory, Tags.empty());

        initialSyncMetrics.reportIdKeyFieldType("OBJECT_ID");
        assertThat(gaugeValue(factory, "OBJECT_ID")).isEqualTo(1.0);

        initialSyncMetrics.resetIdKeyFieldType();
        assertThat(gaugeValue(factory, "OBJECT_ID")).isEqualTo(0.0);
      }

      @Test
      public void steadyStateIdFieldTypeReportsOneThenResetsToZero() {
        var factory =
            mockMetricsFactory(
                IndexMetricsUpdater.ReplicationMetricsUpdater.SteadyStateMetrics.NAMESPACE);
        var steadyStateMetrics =
            new IndexMetricsUpdater.ReplicationMetricsUpdater.SteadyStateMetrics(
                factory, Tags.empty());

        steadyStateMetrics.reportIdKeyFieldType("STRING");
        assertThat(gaugeValue(factory, "STRING")).isEqualTo(1.0);

        steadyStateMetrics.resetIdKeyFieldType();
        assertThat(gaugeValue(factory, "STRING")).isEqualTo(0.0);
      }

      @Test
      public void resetBeforeReportIsNoOpAndLaterReportStillRegistersGauge() {
        var factory =
            mockMetricsFactory(
                IndexMetricsUpdater.ReplicationMetricsUpdater.InitialSyncMetrics.NAMESPACE);
        var initialSyncMetrics =
            new IndexMetricsUpdater.ReplicationMetricsUpdater.InitialSyncMetrics(
                factory, Tags.empty());

        // Reset before any document is observed must not register a gauge or throw.
        initialSyncMetrics.resetIdKeyFieldType();
        Assert.assertThrows(
            MeterNotFoundException.class, () -> factory.get(ID_FIELD_TYPE_GAUGE).gauge());

        // A subsequent report still lazily registers the gauge at 1.
        initialSyncMetrics.reportIdKeyFieldType("OBJECT_ID");
        assertThat(gaugeValue(factory, "OBJECT_ID")).isEqualTo(1.0);
      }

      @Test
      public void reportAfterResetFlipsSameGaugeBackToOne() {
        var factory =
            mockMetricsFactory(
                IndexMetricsUpdater.ReplicationMetricsUpdater.SteadyStateMetrics.NAMESPACE);
        var steadyStateMetrics =
            new IndexMetricsUpdater.ReplicationMetricsUpdater.SteadyStateMetrics(
                factory, Tags.empty());

        steadyStateMetrics.reportIdKeyFieldType("OBJECT_ID");
        steadyStateMetrics.resetIdKeyFieldType();
        assertThat(gaugeValue(factory, "OBJECT_ID")).isEqualTo(0.0);

        // Re-entering the phase reports again and flips the same series back to 1.
        steadyStateMetrics.reportIdKeyFieldType("OBJECT_ID");
        assertThat(gaugeValue(factory, "OBJECT_ID")).isEqualTo(1.0);
      }

      private static double gaugeValue(PerIndexMetricsFactory factory, String bsonType) {
        return factory.get(ID_FIELD_TYPE_GAUGE).tag(BSON_TYPE_TAG, bsonType).gauge().value();
      }
    }

    public static class TestQueryingMetricsUpdater {
      @Test
      public void testQueryingMetrics() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        queryingMetricsUpdater.getFailedQueryCounter().increment();

        var result =
            queryingMetricsUpdater.getMetrics(VectorliteIndexMetrics.TieredStorageMetrics.ZERO);
        var expected =
            IndexMetricsBuilder.QueryingMetricsBuilder.builder().failedQueryCount(1).build();

        Assert.assertEquals(expected, result);
      }

      @Test
      public void recordHighCardinalityAggQuery_showsUpInMetrics() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        queryingMetricsUpdater.recordHighCardinalityAggQuery();

        var result =
            queryingMetricsUpdater.getMetrics(VectorliteIndexMetrics.TieredStorageMetrics.ZERO);
        var expected =
            IndexMetricsBuilder.QueryingMetricsBuilder.builder()
                .numHighCardinalityAggQueries(1)
                .build();

        Assert.assertEquals(expected, result);
      }

      @Test
      public void recordHighCardinalityAggQuery_countsOnlyItsOwnIndex() {
        // One shared meter registry: a process-wide counter (same name, empty tags, same registry)
        // would be the identical Micrometer Counter in both updaters, so recording on A would show
        // up in B. The per-index counter must stay distinct even under registry sharing.
        var sharedRegistry = MeterAndFtdcRegistry.createWithSimpleRegistries();
        var updaterForIndexA =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                new PerIndexMetricsFactory(
                        IndexMetricsUpdater.NAMESPACE, sharedRegistry, "gen-a", "index-a")
                    .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE));
        var updaterForIndexB =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                new PerIndexMetricsFactory(
                        IndexMetricsUpdater.NAMESPACE, sharedRegistry, "gen-b", "index-b")
                    .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE));

        updaterForIndexA.recordHighCardinalityAggQuery();

        assertThat(
                updaterForIndexA
                    .getMetrics(VectorliteIndexMetrics.TieredStorageMetrics.ZERO)
                    .numHighCardinalityAggQueries())
            .isEqualTo(1);
        assertThat(
                updaterForIndexB
                    .getMetrics(VectorliteIndexMetrics.TieredStorageMetrics.ZERO)
                    .numHighCardinalityAggQueries())
            .isEqualTo(0);
      }

      @Test
      public void recordTotalFacetBucketsIfApplicable_skippedWhenDisabled() {
        var metricsFactory =
            SearchIndex.mockMetricsFactory()
                .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE);
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        SearchQuery query =
            CollectorQueryBuilder.builder()
                .collector(
                    CollectorBuilder.facet()
                        .facetDefinitions(
                            Map.of(
                                "stringFacet",
                                FacetDefinitionBuilder.string()
                                    .numBuckets(10)
                                    .path("path")
                                    .build()))
                        .operator(OperatorBuilder.text().path("path").query("q").build())
                        .build())
                .returnStoredSource(false)
                .build();
        long countBefore = metricsFactory.get("totalFacetBucketsPerQuery").summary().count();
        queryingMetricsUpdater.recordTotalFacetBucketsIfApplicable(query, () -> false);
        assertThat(metricsFactory.get("totalFacetBucketsPerQuery").summary().count())
            .isEqualTo(countBefore);
      }

      @Test
      public void recordTotalFacetBucketsIfApplicable_skipsEnabledWhenOperatorQuery() {
        var metricsFactory =
            SearchIndex.mockMetricsFactory()
                .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE);
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        SearchQuery operatorQuery =
            OperatorQueryBuilder.builder()
                .operator(
                    OperatorBuilder.exists()
                        .path("foo")
                        .score(ScoreBuilder.constant().value(1).build())
                        .build())
                .index(MOCK_INDEX_NAME)
                .returnStoredSource(false)
                .build();
        AtomicBoolean enabledInvoked = new AtomicBoolean(false);
        queryingMetricsUpdater.recordTotalFacetBucketsIfApplicable(
            operatorQuery,
            () -> {
              enabledInvoked.set(true);
              return true;
            });
        assertThat(enabledInvoked.get()).isFalse();
      }

      /**
       * Uses a total in the (1000, 10_000] band to match coarse {@code totalFacetBucketsPerQuery}
       * histogram bounds — not the number of Prometheus bucket series.
       */
      @Test
      public void recordTotalFacetBucketsIfApplicable_recordsWhenEnabled() {
        int requestedFacetBuckets = 5000;
        var metricsFactory =
            SearchIndex.mockMetricsFactory()
                .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE);
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        SearchQuery query =
            CollectorQueryBuilder.builder()
                .collector(
                    CollectorBuilder.facet()
                        .facetDefinitions(
                            Map.of(
                                "stringFacet",
                                FacetDefinitionBuilder.string()
                                    .numBuckets(requestedFacetBuckets)
                                    .path("path")
                                    .build()))
                        .operator(OperatorBuilder.text().path("path").query("q").build())
                        .build())
                .returnStoredSource(false)
                .build();
        long countBefore = metricsFactory.get("totalFacetBucketsPerQuery").summary().count();
        queryingMetricsUpdater.recordTotalFacetBucketsIfApplicable(query, () -> true);
        assertThat(metricsFactory.get("totalFacetBucketsPerQuery").summary().count())
            .isEqualTo(countBefore + 1L);
        assertThat(metricsFactory.get("totalFacetBucketsPerQuery").summary().totalAmount())
            .isEqualTo((double) requestedFacetBuckets);
      }

      @Test
      public void recordTotalFacetBucketsIfApplicable_recordsWhenNumericOnlyFacets() {
        var metricsFactory =
            SearchIndex.mockMetricsFactory()
                .childMetricsFactory(IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE);
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        SearchQuery query =
            CollectorQueryBuilder.builder()
                .collector(
                    CollectorBuilder.facet()
                        .facetDefinitions(
                            Map.of(
                                "numericFacet",
                                FacetDefinitionBuilder.numeric()
                                    .boundaries(List.of(new BsonInt32(1), new BsonInt32(2)))
                                    .path("path")
                                    .build()))
                        .operator(OperatorBuilder.text().path("path").query("q").build())
                        .build())
                .returnStoredSource(false)
                .build();
        long countBefore = metricsFactory.get("totalFacetBucketsPerQuery").summary().count();
        queryingMetricsUpdater.recordTotalFacetBucketsIfApplicable(query, () -> true);
        assertThat(metricsFactory.get("totalFacetBucketsPerQuery").summary().count())
            .isEqualTo(countBefore + 1L);
        assertThat(metricsFactory.get("totalFacetBucketsPerQuery").summary().totalAmount())
            .isEqualTo(1.0);
      }

      @Test
      public void testIndexFeatureVersionFourEnabledTags() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);
        queryingMetricsUpdater.getFailedQueryCounter().increment();
        var failedQueriesCounter =
            metricsFactory.get("failedQueries").tag("indexFeatureVersion", "4").counter();
        assertThat(failedQueriesCounter.count()).isEqualTo(1);

        queryingMetricsUpdater.getTotalQueryCounter().increment();
        var totalQueryCounter =
            metricsFactory.get("totalQueries").tag("indexFeatureVersion", "4").counter();
        assertThat(totalQueryCounter.count()).isEqualTo(1);

        queryingMetricsUpdater.getInternallyFailedQueryCounter().increment();
        var internallyFailedQueryCounter =
            metricsFactory.get("internallyFailedQueries").tag("indexFeatureVersion", "4").counter();
        assertThat(internallyFailedQueryCounter.count()).isEqualTo(1);

        queryingMetricsUpdater.getSearchResultBatchLatencyTimer().record(Duration.ofMillis(100));
        var searchBatchLatencies =
            metricsFactory
                .get("searchResultBatchLatencies")
                .tag("indexFeatureVersion", "4")
                .timer();
        assertThat(searchBatchLatencies.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(100);

        var vectorIndexQueryingMetricsUpdater =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                metricsFactory,
                IndexTypeData.IndexTypeTag.TAG_VECTOR_SEARCH,
                VectorIndexCapabilities.CURRENT_FEATURE_VERSION,
                true,
                /* isSearchAggregationEnabled= */ true);
        vectorIndexQueryingMetricsUpdater
            .getVectorResultLatencyTimer()
            .record(Duration.ofMillis(100));
        var vectorBatchLatencies =
            metricsFactory.get("vectorResultLatencies").tag("indexType", "vector_search").timer();
        assertThat(vectorBatchLatencies.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(100);
      }

      @Test
      public void searchAutoEmbeddingIndexTagsBasicQueryMetrics() {
        ObjectId indexId = new ObjectId();
        var metricsFactory =
            new PerIndexMetricsFactory(
                IndexMetricsUpdater.QueryingMetricsUpdater.NAMESPACE,
                MeterAndFtdcRegistry.createWithSimpleRegistries(),
                GenerationIdBuilder.create(indexId));
        var queryingMetricsUpdater =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                metricsFactory,
                IndexTypeData.IndexTypeTag.TAG_SEARCH_AUTO_EMBEDDING,
                SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
                true,
                /* isSearchAggregationEnabled= */ true);

        queryingMetricsUpdater.getTotalQueryCounter().increment();
        queryingMetricsUpdater.getFailedQueryCounter().increment();
        queryingMetricsUpdater.getSearchAndGetMoreCommandCounter().increment();
        queryingMetricsUpdater.getSearchVectorSearchQueryCounter().increment();
        queryingMetricsUpdater.getSearchResultBatchLatencyTimer().record(Duration.ofMillis(100));

        Tags perIndexTags = Tags.of("indexId logString", indexId.toHexString());
        assertThat(
                metricsFactory
                    .get("totalQueries")
                    .tags(perIndexTags)
                    .tag(INDEX_TYPE_TAG_NAME, "search_auto_embedding")
                    .counter()
                    .count())
            .isEqualTo(1);
        assertThat(
                metricsFactory
                    .get("failedQueries")
                    .tags(perIndexTags)
                    .tag(INDEX_TYPE_TAG_NAME, "search_auto_embedding")
                    .counter()
                    .count())
            .isEqualTo(1);
        assertThat(
                metricsFactory
                    .get("getMoreCommandCalls")
                    .tags(perIndexTags)
                    .tag(INDEX_TYPE_TAG_NAME, "search_auto_embedding")
                    .counter()
                    .count())
            .isEqualTo(1);
        assertThat(
                metricsFactory
                    .get("searchVectorSearchQueries")
                    .tag(INDEX_TYPE_TAG_NAME, "search_auto_embedding")
                    .counter()
                    .count())
            .isEqualTo(1);
        assertThat(
                metricsFactory.get("searchResultBatchLatencies").tags(perIndexTags).timer().count())
            .isEqualTo(1);
      }

      @Test
      public void testIndexFeatureVersionFourDisabledTags() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                metricsFactory,
                IndexTypeData.IndexTypeTag.TAG_SEARCH,
                SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
                false,
                /* isSearchAggregationEnabled= */ true);
        queryingMetricsUpdater.getFailedQueryCounter().increment();
        assertThrows(
            "No meters have the required tag 'indexFeatureVersion'.",
            MeterNotFoundException.class,
            () -> metricsFactory.get("failedQueries").tag("indexFeatureVersion", "4").counter());

        queryingMetricsUpdater.getTotalQueryCounter().increment();
        assertThrows(
            "No meters have the required tag 'indexFeatureVersion'.",
            MeterNotFoundException.class,
            () -> metricsFactory.get("totalQueries").tag("indexFeatureVersion", "4").counter());

        queryingMetricsUpdater.getInternallyFailedQueryCounter().increment();
        assertThrows(
            "No meters have the required tag 'indexFeatureVersion'.",
            MeterNotFoundException.class,
            () ->
                metricsFactory
                    .get("internallyFailedQueries")
                    .tag("indexFeatureVersion", "4")
                    .counter());

        queryingMetricsUpdater.getSearchResultBatchLatencyTimer().record(Duration.ofMillis(100));
        assertThrows(
            "No meters have the required tag 'indexFeatureVersion'.",
            MeterNotFoundException.class,
            () ->
                metricsFactory
                    .get("searchResultBatchLatencies")
                    .tag("indexFeatureVersion", "4")
                    .timer());

        var vectorIndexQueryingMetricsUpdater =
            new IndexMetricsUpdater.QueryingMetricsUpdater(
                metricsFactory,
                IndexTypeData.IndexTypeTag.TAG_VECTOR_SEARCH,
                VectorIndexCapabilities.CURRENT_FEATURE_VERSION,
                false,
                /* isSearchAggregationEnabled= */ true);
        vectorIndexQueryingMetricsUpdater
            .getVectorResultLatencyTimer()
            .record(Duration.ofMillis(100));
        assertThrows(
            "No meters have the required tag 'indexFeatureVersion'.",
            MeterNotFoundException.class,
            () ->
                metricsFactory
                    .get("vectorResultLatencies")
                    .tag("indexFeatureVersion", "4")
                    .timer());
      }

      @Test
      public void testRecordDynamicFeatureFlagLatencyTimer() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);

        // Use a scope to record feature flag evaluations
        try (var scope = DynamicFeatureFlagsMetricsRecorder.setup()) {
          // Record some feature flag evaluations
          DynamicFeatureFlagsMetricsRecorder.recordEvaluation("test-flag-1", true);
          DynamicFeatureFlagsMetricsRecorder.recordEvaluation("test-flag-2", false);

          // Record the latency with feature flag tags
          long durationNs = TimeUnit.MILLISECONDS.toNanos(50);
          queryingMetricsUpdater.recordDynamicFeatureFlagLatencyTimer(durationNs);

          // Verify the timers were recorded with the correct tags (one per flag)
          var timer1 =
              metricsFactory
                  .get("dynamicFeatureFlagLatencies")
                  .tag(DynamicFeatureFlagsMetricsRecorder.FEATURE_FLAG_NAME_TAG, "test-flag-1")
                  .tag(DynamicFeatureFlagsMetricsRecorder.EVALUATION_RESULT_TAG, "true")
                  .timer();
          assertThat(timer1.count()).isEqualTo(1);
          assertThat(timer1.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(50);

          var timer2 =
              metricsFactory
                  .get("dynamicFeatureFlagLatencies")
                  .tag(DynamicFeatureFlagsMetricsRecorder.FEATURE_FLAG_NAME_TAG, "test-flag-2")
                  .tag(DynamicFeatureFlagsMetricsRecorder.EVALUATION_RESULT_TAG, "false")
                  .timer();
          assertThat(timer2.count()).isEqualTo(1);
          assertThat(timer2.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(50);
        }

        // Outside the scope, getTagsPerFlag returns empty (context cleaned up automatically)
        var tagsAfterScope = DynamicFeatureFlagsMetricsRecorder.getTagsPerFlag();
        assertThat(tagsAfterScope.size()).isEqualTo(0);
      }

      @Test
      public void testRecordDynamicFeatureFlagLatencyTimer_noScope() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);

        // Record the latency without a scope (no feature flags captured)
        long durationNs = TimeUnit.MILLISECONDS.toNanos(25);
        queryingMetricsUpdater.recordDynamicFeatureFlagLatencyTimer(durationNs);

        // Verify no timer was recorded when there are no feature flags evaluated
        assertThrows(
            "No meter with name 'index.stats.dynamicFeatureFlagLatencies' was found.",
            MeterNotFoundException.class,
            () -> metricsFactory.get("dynamicFeatureFlagLatencies").timer());
      }

      @Test
      public void testRecordDynamicFeatureFlagLatencyTimer_multipleRecordings() {
        var metricsFactory = SearchIndex.mockMetricsFactory();
        var queryingMetricsUpdater = new IndexMetricsUpdater.QueryingMetricsUpdater(metricsFactory);

        // First recording with flag-a=true in its own scope
        try (var scope1 = DynamicFeatureFlagsMetricsRecorder.setup()) {
          DynamicFeatureFlagsMetricsRecorder.recordEvaluation("flag-a", true);
          queryingMetricsUpdater.recordDynamicFeatureFlagLatencyTimer(
              TimeUnit.MILLISECONDS.toNanos(10));
        }

        // Second recording with flag-a=false in its own scope
        try (var scope2 = DynamicFeatureFlagsMetricsRecorder.setup()) {
          DynamicFeatureFlagsMetricsRecorder.recordEvaluation("flag-a", false);
          queryingMetricsUpdater.recordDynamicFeatureFlagLatencyTimer(
              TimeUnit.MILLISECONDS.toNanos(20));
        }

        // Verify first timer (flag-a with evaluationResult=true)
        var timerTrue =
            metricsFactory
                .get("dynamicFeatureFlagLatencies")
                .tag(DynamicFeatureFlagsMetricsRecorder.FEATURE_FLAG_NAME_TAG, "flag-a")
                .tag(DynamicFeatureFlagsMetricsRecorder.EVALUATION_RESULT_TAG, "true")
                .timer();
        assertThat(timerTrue.count()).isEqualTo(1);
        assertThat(timerTrue.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(10);

        // Verify second timer (flag-a with evaluationResult=false)
        var timerFalse =
            metricsFactory
                .get("dynamicFeatureFlagLatencies")
                .tag(DynamicFeatureFlagsMetricsRecorder.FEATURE_FLAG_NAME_TAG, "flag-a")
                .tag(DynamicFeatureFlagsMetricsRecorder.EVALUATION_RESULT_TAG, "false")
                .timer();
        assertThat(timerFalse.count()).isEqualTo(1);
        assertThat(timerFalse.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(20);
      }

      public static class TestQueryFeaturesMetricsUpdater {
        @Test
        public void testQueryFeaturesMetrics() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          var metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater.getCollectorTypeCounter(Collector.Type.FACET).increment();

          var result = metricsUpdater.getMetrics();
          var expected =
              IndexMetricsBuilder.QueryingMetricsBuilder.QueryFeaturesMetricsBuilder.builder()
                  .collectorTypeCount(Collector.Type.FACET, 1)
                  .build();

          Assert.assertEquals(expected, result);
        }

        @Test
        public void testIncCollectorTypeCount() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater.getCollectorTypeCounter(Collector.Type.FACET).increment();

          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      Enums.convertNameTo(CaseFormat.LOWER_CAMEL, Collector.Type.FACET))
                  .counter();
          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void testIncOperatorTypeCount() {
          var metricsFactory = mockMetricsFactory("index.stats.query.features");
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              IndexMetricsUpdaterBuilder.QueryingMetricsUpdaterBuilder
                  .QueryFeaturesMetricsUpdaterBuilder.builder()
                  .metricsFactory(metricsFactory)
                  .build();
          metricsUpdater.getOperatorTypeCounter(Operator.Type.AUTOCOMPLETE).increment();
          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      Enums.convertNameTo(CaseFormat.LOWER_CAMEL, Operator.Type.AUTOCOMPLETE))
                  .counter();
          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void testIncScoreTypeCount() {
          var metricsFactory = mockMetricsFactory("index.stats.query.features");
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              IndexMetricsUpdaterBuilder.QueryingMetricsUpdaterBuilder
                  .QueryFeaturesMetricsUpdaterBuilder.builder()
                  .metricsFactory(metricsFactory)
                  .build();
          metricsUpdater.getScoreTypeCounter(Score.Type.CONSTANT).increment();
          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      Enums.convertNameTo(CaseFormat.LOWER_CAMEL, Score.Type.CONSTANT))
                  .counter();
          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void testIncTextMatchCriteriaCount() {
          var metricsFactory = mockMetricsFactory("index.stats.query.features");
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              IndexMetricsUpdaterBuilder.QueryingMetricsUpdaterBuilder
                  .QueryFeaturesMetricsUpdaterBuilder.builder()
                  .metricsFactory(metricsFactory)
                  .build();
          metricsUpdater.getTextMatchCriteriaCounter(TextOperator.MatchCriteria.ANY).increment();
          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      Enums.convertNameTo(CaseFormat.LOWER_CAMEL, TextOperator.MatchCriteria.ANY))
                  .counter();
          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void testIncNoDataSortPositionCount() {
          var metricsFactory = mockMetricsFactory("index.stats.query.features");
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              IndexMetricsUpdaterBuilder.QueryingMetricsUpdaterBuilder
                  .QueryFeaturesMetricsUpdaterBuilder.builder()
                  .metricsFactory(metricsFactory)
                  .build();

          metricsUpdater.getNoDataSortPositionCounter(NullEmptySortPosition.HIGHEST).increment();
          metricsUpdater.getNoDataSortPositionCounter(NullEmptySortPosition.HIGHEST).increment();
          metricsUpdater.getNoDataSortPositionCounter(NullEmptySortPosition.LOWEST).increment();

          var noDataHighestCounter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      SORT_NO_DATA_NAME_TAG_PREFIX
                          + Enums.convertNameTo(
                              CaseFormat.LOWER_CAMEL, NullEmptySortPosition.HIGHEST))
                  .counter();

          var noDataLowestCounter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      SORT_NO_DATA_NAME_TAG_PREFIX
                          + Enums.convertNameTo(
                              CaseFormat.LOWER_CAMEL, NullEmptySortPosition.LOWEST))
                  .counter();

          Assert.assertEquals(2, noDataHighestCounter.count(), 2);
          Assert.assertEquals(2, noDataLowestCounter.count(), 1);
        }

        @Test
        public void testVectorQueryTypeFeaturesMetrics() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          var metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater
              .getVectorSearchQueryTypeCounter(VectorSearchCriteria.Type.APPROXIMATE)
              .increment();
          metricsUpdater
              .getVectorSearchQueryTypeCounter(VectorSearchCriteria.Type.EXACT)
              .increment(2.0);

          var result = metricsUpdater.getMetrics();
          var expected =
              IndexMetricsBuilder.QueryingMetricsBuilder.QueryFeaturesMetricsBuilder.builder()
                  .vectorSearchQueryTypeCount(VectorSearchCriteria.Type.APPROXIMATE, 1)
                  .vectorSearchQueryTypeCount(VectorSearchCriteria.Type.EXACT, 2)
                  .build();

          Assert.assertEquals(expected, result);
        }

        @Test
        public void testVectorSearchFilterOperatorTypeCounterMap() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater
              .getSearchVectorSearchFilterOperatorTypeCounterMap(Operator.Type.GEO_WITHIN)
              .increment();

          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      SEARCH_VECTOR_SEARCH_FILTER_TAG_PREFIX
                          + Enums.convertNameTo(CaseFormat.LOWER_CAMEL, Operator.Type.GEO_WITHIN))
                  .counter();

          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void testKnnBetaFilterOperatorTypeCounterMap() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater
              .getKnnBetaFilterOperatorTypeCounterMap(Operator.Type.GEO_WITHIN)
              .increment();

          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      KNN_BETA_FILTER_TAG_PREFIX
                          + Enums.convertNameTo(CaseFormat.LOWER_CAMEL, Operator.Type.GEO_WITHIN))
                  .counter();

          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void
            getVectorSearchQueryVectorEncodingCounter_increment_registersPrefixedFeatureCounter() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater
              .getVectorSearchQueryVectorEncodingCounter(Vector.BsonEncoding.BIN_DATA_FLOAT32)
              .increment();

          var counter =
              metricsFactory
                  .get(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .METRIC_NAME)
                  .tag(
                      IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater
                          .NAME_TAG,
                      QUERY_VECTOR_ENCODING_TAG_PREFIX
                          + Enums.convertNameTo(
                              CaseFormat.LOWER_CAMEL, Vector.BsonEncoding.BIN_DATA_FLOAT32))
                  .counter();

          Assert.assertEquals(1, counter.count(), 0);
        }

        @Test
        public void getMetrics_vectorSearchTelemetryCounters_arePopulated() {
          var metricsFactory = SearchIndex.mockMetricsFactory();
          var metricsUpdater =
              new IndexMetricsUpdater.QueryingMetricsUpdater.QueryFeaturesMetricsUpdater(
                  metricsFactory, /* aggregationEnabled= */ true);
          metricsUpdater.getFilteredVectorSearchCounter().increment(2.0);
          metricsUpdater
              .getVectorSearchFilterOperatorTypeCounterMap(MqlFilterOperator.Category.EQ)
              .increment();
          metricsUpdater
              .getVectorSearchQueryVectorEncodingCounter(Vector.BsonEncoding.BIN_DATA_FLOAT32)
              .increment(3.0);

          var result = metricsUpdater.getMetrics();

          var expected =
              IndexMetricsBuilder.QueryingMetricsBuilder.QueryFeaturesMetricsBuilder.builder()
                  .vectorSearchFilterCount(2)
                  .vectorSearchFilterOperatorCategoryCount(MqlFilterOperator.Category.EQ, 1)
                  .vectorSearchQueryVectorEncodingCount(Vector.BsonEncoding.BIN_DATA_FLOAT32, 3)
                  .build();
          Assert.assertEquals(expected, result);
        }
      }
    }

    @Test
    public void testClose() {
      var meterAndFtdcRegistry = MeterAndFtdcRegistry.createWithSimpleRegistries();
      var meterRegistry = meterAndFtdcRegistry.meterRegistry();
      var metricsFactory =
          new PerIndexMetricsFactory(
              IndexMetricsUpdater.NAMESPACE, meterAndFtdcRegistry, GenerationIdBuilder.create());
      IndexMetricsUpdater metricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .build();
      Assert.assertTrue(meterRegistry.getMeters().size() > 0);
      metricsUpdater.close();
      // All per-index metrics should be removed; per process metrics may remain.
      Assert.assertEquals(
          0,
          meterRegistry.getMeters().stream()
              .filter(
                  m ->
                      m.getId().getTags().stream()
                              .filter(t -> t.getKey().equals("generationId logString"))
                              .count()
                          > 0)
              .count());
    }

    @Test
    public void testReplicationMetricsIndexTypeTag() {
      var meterAndFtdcRegistry = MeterAndFtdcRegistry.createWithSimpleRegistries();
      var meterRegistry = meterAndFtdcRegistry.meterRegistry();
      var metricsFactory =
          new PerIndexMetricsFactory(
              IndexMetricsUpdater.NAMESPACE, meterAndFtdcRegistry, GenerationIdBuilder.create());
      IndexMetricsUpdater vectorSearchIndexMetricsUpdater =
          IndexMetricsUpdaterBuilder.builder()
              .metricsFactory(metricsFactory)
              .indexMetricsSupplier(IndexMetricsSupplier.mockEmptyIndexMetricsSupplier())
              .indexDefinition(mockAutoEmbeddingVectorSearchDefinition(new ObjectId()))
              .build();
      vectorSearchIndexMetricsUpdater.close();
      var replicationMetricNamespace =
          IndexMetricsUpdater.NAMESPACE
              + "."
              + IndexMetricsUpdater.ReplicationMetricsUpdater.NAMESPACE;
      var replicationMetersList =
          meterRegistry.getMeters().stream()
              .filter(m -> m.getId().getName().startsWith(replicationMetricNamespace))
              .collect(Collectors.toList());
      // Asserts that the replication metrics all have the right auto embeddings index tag when used
      // for a auto embeddings vector index
      Assert.assertTrue(
          replicationMetersList.stream()
              .allMatch(
                  m ->
                      m.getId()
                          .getTag(INDEX_TYPE_TAG_NAME)
                          .equals(TAG_VECTOR_SEARCH_AUTO_EMBEDDING.tagValue)));
      Assert.assertTrue(replicationMetersList.size() > 0);
    }
  }
}
