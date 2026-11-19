package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.index.SearchIndex.MOCK_INDEX_DEFINITION;
import static com.xgen.testing.mongot.mock.index.VectorIndex.MOCK_AUTO_EMBEDDING_INDEX_DEFINITION;
import static com.xgen.testing.mongot.mock.index.VectorIndex.MOCK_VECTOR_DEFINITION;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.common.base.Supplier;
import com.xgen.mongot.embedding.config.MaterializedViewCollectionMetadataCatalog;
import com.xgen.mongot.index.DocumentEvent;
import com.xgen.mongot.index.DocumentMetadata;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.VectorDataFieldDefinition;
import com.xgen.mongot.index.definition.VectorFieldSpecification;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import com.xgen.mongot.index.definition.VectorIndexFieldDefinition;
import com.xgen.mongot.index.definition.VectorIndexingAlgorithm;
import com.xgen.mongot.index.definition.VectorSearchEngine;
import com.xgen.mongot.index.definition.VectorSimilarity;
import com.xgen.mongot.index.definition.quantization.VectorQuantization;
import com.xgen.mongot.index.version.Generation;
import com.xgen.mongot.index.version.GenerationId;
import com.xgen.mongot.metrics.ThreadPoolResourceMetrics;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.FieldPath;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.RawBsonDocument;
import org.bson.types.ObjectId;
import org.junit.Test;

public class IndexingWorkSchedulerFactoryTest {

  @Test
  public void testContainsSchedulerForEveryIndexingStrategy() {
    IndexingWorkSchedulerFactory indexingWorkSchedulerFactory =
        IndexingWorkSchedulerFactory.create(
            2, mock(Supplier.class), new SimpleMeterRegistry(), true);

    // create() only provides DEFAULT and EMBEDDING; EMBEDDING_MATERIALIZED_VIEW is handled
    // exclusively by MaterializedViewManager via createEmbeddingIndexingSchedulerOnly().
    assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers())
        .containsKey(IndexingWorkSchedulerFactory.IndexingStrategy.DEFAULT);
    assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers())
        .containsKey(IndexingWorkSchedulerFactory.IndexingStrategy.EMBEDDING);
    assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers())
        .doesNotContainKey(
            IndexingWorkSchedulerFactory.IndexingStrategy.EMBEDDING_MATERIALIZED_VIEW);
  }

  @Test
  public void testCreateWithoutEmbeddingStrategy() {
    IndexingWorkSchedulerFactory indexingWorkSchedulerFactory =
        IndexingWorkSchedulerFactory.createWithoutEmbeddingStrategy(
            2, new SimpleMeterRegistry(), true);

    for (IndexingWorkSchedulerFactory.IndexingStrategy strategy :
        IndexingWorkSchedulerFactory.IndexingStrategy.values()) {
      if (strategy == IndexingWorkSchedulerFactory.IndexingStrategy.EMBEDDING
          || strategy
              == IndexingWorkSchedulerFactory.IndexingStrategy.EMBEDDING_MATERIALIZED_VIEW) {
        assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers())
            .doesNotContainKey(strategy);
      } else {
        assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers()).containsKey(strategy);
        assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers().get(strategy))
            .isInstanceOf(IndexingWorkScheduler.class);
      }
    }
  }

  @Test
  public void testCreateMaterializedViewEmbeddingStrategyOnly() {
    IndexingWorkSchedulerFactory indexingWorkSchedulerFactory =
        IndexingWorkSchedulerFactory.createEmbeddingIndexingSchedulerOnly(
            2,
            mock(Supplier.class),
            new MaterializedViewCollectionMetadataCatalog(),
            new SimpleMeterRegistry(),
            100,
            100);
    for (IndexingWorkSchedulerFactory.IndexingStrategy strategy :
        IndexingWorkSchedulerFactory.IndexingStrategy.values()) {
      assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers()).containsKey(strategy);
      assertThat(indexingWorkSchedulerFactory.getIndexingWorkSchedulers().get(strategy))
          .isInstanceOf(EmbeddingIndexingWorkScheduler.class);
    }
  }

  @Test
  public void testReturnsProperScheduler() {
    IndexingWorkSchedulerFactory indexingWorkSchedulerFactory =
        IndexingWorkSchedulerFactory.create(
            2, mock(Supplier.class), new SimpleMeterRegistry(), true);

    IndexingWorkScheduler embeddingIndexingWorkScheduler =
        indexingWorkSchedulerFactory.getIndexingWorkScheduler(MOCK_AUTO_EMBEDDING_INDEX_DEFINITION);
    IndexingWorkScheduler defaultIndexingWorkScheduler =
        indexingWorkSchedulerFactory.getIndexingWorkScheduler(MOCK_INDEX_DEFINITION);
    IndexingWorkScheduler luceneVectorIndexingWorkScheduler =
        indexingWorkSchedulerFactory.getIndexingWorkScheduler(MOCK_VECTOR_DEFINITION);
    IndexingWorkScheduler customVectorEngineIndexingWorkScheduler =
        indexingWorkSchedulerFactory.getIndexingWorkScheduler(mockCustomVectorEngineDefinition());

    assertThat(embeddingIndexingWorkScheduler).isInstanceOf(EmbeddingIndexingWorkScheduler.class);
    assertThat(defaultIndexingWorkScheduler).isInstanceOf(DefaultIndexingWorkScheduler.class);
    assertThat(luceneVectorIndexingWorkScheduler).isInstanceOf(DefaultIndexingWorkScheduler.class);
    assertThat(customVectorEngineIndexingWorkScheduler)
        .isInstanceOf(CustomVectorEngineIndexingWorkScheduler.class);
  }

  @Test
  public void testThrowsIfIndexingStrategyNotPresent() {
    IndexingWorkSchedulerFactory indexingWorkSchedulerFactory =
        IndexingWorkSchedulerFactory.createWithoutEmbeddingStrategy(
            2, new SimpleMeterRegistry(), true);

    assertThrows(
        "EMBEDDING indexing strategy is not supported. "
            + "Auto-embedding indexes require the EMBEDDING indexing strategy.",
        IllegalStateException.class,
        () ->
            indexingWorkSchedulerFactory.getIndexingWorkScheduler(
                MOCK_AUTO_EMBEDDING_INDEX_DEFINITION));
  }

  @Test
  public void create_lifecycleAttributionDisabled_doesNotRegisterResourceMetrics() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    IndexingWorkSchedulerFactory.create(2, mock(Supplier.class), registry, Optional.empty());

    assertThat(
            registry
                .find("executor.thread.allocatedBytes")
                .tag("subsystem", "replication")
                .functionCounter())
        .isNull();
  }

  @Test
  public void create_lifecycleAttributionEnabled_registersIndexingPoolCounters() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    IndexingWorkSchedulerFactory.create(
        2, mock(Supplier.class), registry, Optional.of(new ThreadPoolResourceMetrics.Bindings()));

    assertThat(
            registry
                .find("executor.thread.allocatedBytes")
                .tag("subsystem", "replication")
                .tag("name", "indexing-work")
                .functionCounter())
        .isNotNull();
    assertThat(
            registry
                .find("executor.thread.cpuTime")
                .tag("subsystem", "replication")
                .tag("name", "indexing-work")
                .functionCounter())
        .isNotNull();
  }

  @Test
  public void testConcurrentScanBatchesAreBoundedBySlots() throws Exception {
    // {max concurrent scan batches per index, concurrent initial syncs, indexes, batches running
    // at once}. Each index has one more batch than its producer may keep outstanding, and the
    // scheduler itself does not cap an index. The slots are syncs * batches + 1, and they are the
    // only bound.
    int[][] cases = {
      {2, 1, 1, 3}, // one index may fill all 3 slots
      {2, 2, 2, 5}, // slots (2 * 2 + 1) are the bound
    };
    for (int[] c : cases) {
      int expectedConcurrentScanBatchesPerIndex = c[0];
      int concurrentInitialSyncs = c[1];
      int indexes = c[2];
      int expectedRunning = c[3];
      int batchesPerIndex = expectedConcurrentScanBatchesPerIndex + 1;
      IndexingWorkScheduler scheduler =
          IndexingWorkSchedulerFactory.create(
                  indexes * batchesPerIndex,
                  mock(Supplier.class),
                  new SimpleMeterRegistry(),
                  Optional.empty(),
                  expectedConcurrentScanBatchesPerIndex,
                  concurrentInitialSyncs)
              .getIndexingWorkScheduler(MOCK_INDEX_DEFINITION);
      CountDownLatch finishIndexing = new CountDownLatch(1);
      DocumentIndexer indexer =
          com.xgen.testing.mongot.mock.replication.mongodb.common.DocumentIndexer
              .mockDocumentIndexer();
      doAnswer(
              invocation -> {
                finishIndexing.await();
                return null;
              })
          .when(indexer)
          .indexDocumentEvent(any());

      List<CompletableFuture<Void>> batches = new ArrayList<>();
      for (int i = 0; i < indexes; i++) {
        GenerationId genId = new GenerationId(new ObjectId(), Generation.CURRENT);
        for (int j = 0; j < batchesPerIndex; j++) {
          batches.add(scheduleConcurrentBatch(scheduler, indexer, genId));
        }
      }

      verify(indexer, timeout(5000).times(expectedRunning)).indexDocumentEvent(any());
      verify(indexer, after(300).times(expectedRunning)).indexDocumentEvent(any());
      finishIndexing.countDown();
      for (CompletableFuture<Void> batch : batches) {
        batch.get(10, TimeUnit.SECONDS);
      }
      verify(indexer, times(batches.size())).indexDocumentEvent(any());
    }
  }

  private static CompletableFuture<Void> scheduleConcurrentBatch(
      IndexingWorkScheduler scheduler, DocumentIndexer indexer, GenerationId genId) {
    ObjectId indexId = new ObjectId();
    RawBsonDocument document =
        BsonUtils.documentToRaw(
            new BsonDocument(indexId.toString(), new BsonDocument("_id", new BsonInt32(1))));
    DocumentEvent event =
        DocumentEvent.createInsert(
            DocumentMetadata.fromMetadataNamespace(Optional.of(document), indexId), document);
    IndexMetricsUpdater.IndexingMetricsUpdater metrics =
        SearchIndex.mockIndexingMetricsUpdater(IndexDefinition.Type.SEARCH);
    return scheduler.schedule(
        List.of(event),
        SchedulerQueue.Priority.INITIAL_SYNC_COLLECTION_SCAN,
        indexer,
        genId,
        Optional.of(new ObjectId()),
        Optional.empty(),
        metrics,
        true);
  }

  private static VectorIndexDefinition mockCustomVectorEngineDefinition() {
    return VectorIndexDefinitionBuilder.builder()
        .indexId(new ObjectId())
        .name("custom_vector_engine_index")
        .database("mock_database")
        .lastObservedCollectionName("mock_collection")
        .collectionUuid(UUID.randomUUID())
        .setFields(
            List.<VectorIndexFieldDefinition>of(
                new VectorDataFieldDefinition(
                    FieldPath.parse("vector.path"),
                    new VectorFieldSpecification(
                        3,
                        VectorSimilarity.COSINE,
                        VectorQuantization.NONE,
                        new VectorIndexingAlgorithm.HnswIndexingAlgorithm(),
                        VectorSearchEngine.CUSTOM))))
        .build();
  }
}
