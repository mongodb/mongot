package com.xgen.mongot.index.lucene.searcher;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.facet.DrillDownQuery;
import org.apache.lucene.facet.DrillSideways;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesFacetField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopScoreDocCollectorManager;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.junit.Assert;
import org.junit.Test;

public class LuceneIndexSearcherTest {

  @Test
  public void testSimpleFieldToType() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        Document doc = new Document();
        doc.add(
            new NumericDocValuesField(
                FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                    FieldPath.newRoot("foo"), Optional.empty()),
                1));
        doc.add(
            new NumericDocValuesField(
                FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                    FieldPath.newRoot("bar"), Optional.empty()),
                1));
        writer.addDocument(doc);
        writer.commit();
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes().size())
          .isEqualTo(2);
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes())
          .containsEntry(FieldPath.newRoot("foo"), FieldName.TypeField.NUMBER_INT64_V2);
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes())
          .containsEntry(FieldPath.newRoot("bar"), FieldName.TypeField.NUMBER_INT64_V2);
    }
  }

  @Test
  public void testFieldToTypeMultipleSegments() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer =
          new IndexWriter(
              directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
        for (int i = 0; i < 3; i++) {
          Document doc = new Document();
          doc.add(
              new NumericDocValuesField(
                  FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                      FieldPath.newRoot("foo"), Optional.empty()),
                  1));
          writer.addDocument(doc);
          writer.flush();
        }
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes().size())
          .isEqualTo(1);
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes())
          .containsEntry(FieldPath.newRoot("foo"), FieldName.TypeField.NUMBER_INT64_V2);
    }
  }

  @Test
  public void testFieldToTypeMultipleSegmentsDiffTypes() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer =
          new IndexWriter(
              directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
        Document doc = new Document();
        doc.add(
            new NumericDocValuesField(
                FieldName.TypeField.TOKEN.getLuceneFieldName(
                    FieldPath.newRoot("foo"), Optional.empty()),
                1));
        writer.addDocument(doc);
        writer.flush();

        Document doc2 = new Document();
        doc2.add(
            new NumericDocValuesField(
                FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                    FieldPath.newRoot("foo"), Optional.empty()),
                1));
        writer.addDocument(doc2);
        writer.flush();
      }

      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      assertThat(
              searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes().asMap().size())
          .isEqualTo(1);
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes())
          .containsEntry(FieldPath.newRoot("foo"), FieldName.TypeField.NUMBER_INT64_V2);
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes())
          .containsEntry(FieldPath.newRoot("foo"), FieldName.TypeField.TOKEN);
    }
  }

  @Test
  public void testWithFacetsDisabled() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        writer.commit();
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              false,
              false,
              Optional.empty());
      Assert.assertTrue(searcher.getFacetsState().isEmpty());
    }
  }

  @Test
  public void testWithFacetsEnabledAndDocumentsWithFacetFieldNotIndexed() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        writer.commit();
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      Assert.assertTrue(searcher.getFacetsState().isEmpty());
    }
  }

  @Test
  public void testWithFacetsEnabledAndDocumentsWithFacetFieldIndexed() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new SortedSetDocValuesFacetField("dim", "value"));
        writer.addDocument(new FacetsConfig().build(doc));
        writer.commit();
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      Assert.assertFalse(searcher.getFacetsState().isEmpty());
    }
  }

  @Test
  public void testWithFacetsEnabledAndPreviousSearcherHadFacetsState() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        Document doc = new Document();
        doc.add(new SortedSetDocValuesFacetField("dim", "val"));
        writer.addDocument(new FacetsConfig().build(doc));
        writer.commit();
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.of(
                  LuceneIndexSearcher.create(
                      DirectoryReader.open(directory),
                      new QueryCacheProvider.DefaultQueryCacheProvider(),
                      Optional.empty(),
                      Optional.empty(),
                      true,
                      false,
                      Optional.empty())),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      Assert.assertFalse(searcher.getFacetsState().isEmpty());
    }
  }

  @Test
  public void testWithFacetsEnabledAndExistingPreviousSearcherFacetsStateAndAllDocumentsDeleted()
      throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        writer.commit(); // emulates a scenario when all documents were deleted
      }
      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.of(
                  LuceneIndexSearcher.create(
                      DirectoryReader.open(directory),
                      new QueryCacheProvider.DefaultQueryCacheProvider(),
                      Optional.empty(),
                      Optional.empty(),
                      true,
                      false,
                      Optional.empty())),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      // check that state is empty (and no exceptions were thrown)
      Assert.assertTrue(searcher.getFacetsState().isEmpty());
    }
  }

  @Test
  public void testStringFacetsStateRefreshTimerRecordedWhenBuildingFacetState() throws Exception {
    try (Directory directory = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new SortedSetDocValuesFacetField("dim", "value"));
      writer.addDocument(new FacetsConfig().build(doc));
      writer.commit();

      IndexReader reader = DirectoryReader.open(directory);
      IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater =
          SearchIndex.mockQueryMetricsUpdater(IndexDefinition.Type.SEARCH);

      LuceneIndexSearcher.create(
          reader,
          new QueryCacheProvider.DefaultQueryCacheProvider(),
          Optional.empty(),
          Optional.empty(),
          true, // stringFacetFieldIndexed
          false, // enableFacetingOverTokenFields - avoid token path so we only test string facet
          Optional.empty(),
          queryingMetricsUpdater,
          false);

      assertThat(queryingMetricsUpdater.getStringFacetsStateRefreshLatencyTimer().count())
          .isGreaterThan(0);
    }
  }

  @Test
  public void testFacetsRefreshTimer() throws Exception {
    try (Directory directory = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
      Document doc = new Document();
      doc.add(new SortedSetDocValuesFacetField("dim", "val"));
      writer.addDocument(new FacetsConfig().build(doc));
      writer.commit();

      IndexReader reader = DirectoryReader.open(directory);
      IndexMetricsUpdater.QueryingMetricsUpdater queryingMetricsUpdater =
          SearchIndex.mockQueryMetricsUpdater(IndexDefinition.Type.SEARCH);
      var searcher =
          LuceneIndexSearcher.create(
              DirectoryReader.open(directory),
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              true,
              Optional.empty(),
              queryingMetricsUpdater,
              false);
      // First create now records token facet state build time (CLOUDP-364960).
      var timer = queryingMetricsUpdater.getTokenFacetsStateRefreshLatencyTimer();
      assertThat(timer.count()).isGreaterThan(0);
      var cache = searcher.getTokenFacetsStateCache();
      assertThat(cache).isPresent();

      cache.get().get("dim");
      var countAfterFirstCreate = timer.count();
      LuceneIndexSearcher.create(
          reader,
          new QueryCacheProvider.DefaultQueryCacheProvider(),
          Optional.of(
              LuceneIndexSearcher.create(
                  DirectoryReader.open(directory),
                  new QueryCacheProvider.DefaultQueryCacheProvider(),
                  Optional.empty(),
                  Optional.empty(),
                  true,
                  true,
                  Optional.empty(),
                  queryingMetricsUpdater,
                  false)),
          Optional.empty(),
          true,
          true,
          Optional.empty(),
          queryingMetricsUpdater,
          false);
      // Clone path also records; count should increase.
      assertThat(queryingMetricsUpdater.getTokenFacetsStateRefreshLatencyTimer().count())
          .isGreaterThan(countAfterFirstCreate);
    }
  }

  @Test
  public void testEmbeddedSortableTypes() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
        Document doc = new Document();
        doc.add(
            new NumericDocValuesField(
                FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                    FieldPath.newRoot("two"), Optional.of(FieldPath.newRoot("one"))),
                1));
        doc.add(
            new NumericDocValuesField(
                FieldName.TypeField.NUMBER_INT64_V2.getLuceneFieldName(
                    FieldPath.newRoot("three"), Optional.of(FieldPath.newRoot("one"))),
                1));
        doc.add(
            new SortedSetDocValuesField(
                FieldName.TypeField.TOKEN.getLuceneFieldName(
                    FieldPath.parse("one.two"), Optional.empty()),
                new BytesRef("one")));
        doc.add(
            new SortedSetDocValuesField(
                FieldName.TypeField.TOKEN.getLuceneFieldName(
                    FieldPath.parse("one.three"), Optional.empty()),
                new BytesRef("one")));
        writer.addDocument(doc);
        writer.commit();
      }

      IndexReader reader = DirectoryReader.open(directory);
      LuceneIndexSearcher searcher =
          LuceneIndexSearcher.create(
              reader,
              new QueryCacheProvider.DefaultQueryCacheProvider(),
              Optional.empty(),
              Optional.empty(),
              true,
              false,
              Optional.empty());
      assertThat(searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes().size())
          .isEqualTo(2);
      assertThat(searcher.getFieldToSortableTypesMapping().embeddedFieldsToSortableTypes().size())
          .isEqualTo(1);

      var rootMapping = searcher.getFieldToSortableTypesMapping().rootFieldsToSortableTypes();
      assertThat(rootMapping).containsEntry(FieldPath.parse("one.two"), FieldName.TypeField.TOKEN);
      assertThat(rootMapping)
          .containsEntry(FieldPath.parse("one.three"), FieldName.TypeField.TOKEN);

      var mapping =
          searcher
              .getFieldToSortableTypesMapping()
              .embeddedFieldsToSortableTypes()
              .get(FieldPath.newRoot("one"));
      assertThat(mapping).isNotNull();
      assertThat(mapping)
          .containsEntry(FieldPath.newRoot("two"), FieldName.TypeField.NUMBER_INT64_V2);
      assertThat(mapping)
          .containsEntry(FieldPath.newRoot("three"), FieldName.TypeField.NUMBER_INT64_V2);
    }
  }

  private static LuceneIndexSearcher searcherOverDocs(Directory directory, int numDocs)
      throws IOException {
    try (IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
      for (int i = 0; i < numDocs; i++) {
        Document doc = new Document();
        doc.add(new StringField("field", "value", Field.Store.NO));
        writer.addDocument(doc);
      }
      writer.commit();
    }
    return LuceneIndexSearcher.create(
        DirectoryReader.open(directory),
        new QueryCacheProvider.DefaultQueryCacheProvider(),
        Optional.empty(),
        Optional.empty(),
        false,
        false,
        Optional.empty());
  }

  private static TopScoreDocCollectorManager topDocsManager() {
    return new TopScoreDocCollectorManager(10, null, Integer.MAX_VALUE);
  }

  @Test
  public void search_noTimeout_returnsAllHits() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 5);

      TopDocs result = searcher.search(new TermQuery(new Term("field", "value")), topDocsManager());

      assertThat(result.scoreDocs).hasLength(5);
    }
  }

  @Test
  public void search_futureDeadline_returnsAllHits() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 5);
      searcher.setTimeout(() -> false);

      TopDocs result = searcher.search(new TermQuery(new Term("field", "value")), topDocsManager());

      assertThat(result.scoreDocs).hasLength(5);
    }
  }

  @Test
  public void search_elapsedDeadline_throwsInsteadOfReturningPartialHits() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 5);
      searcher.setTimeout(() -> true);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> searcher.search(new TermQuery(new Term("field", "value")), topDocsManager()));
    }
  }

  @Test
  public void search_deadlineElapsesWhileCollecting_throws() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 1_000);
      AtomicInteger checks = new AtomicInteger();
      // Let the check before the search and the first scoring chunk pass, then expire.
      searcher.setTimeout(() -> checks.incrementAndGet() > 2);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> searcher.search(new TermQuery(new Term("field", "value")), topDocsManager()));
    }
  }

  @Test
  public void search_clockMovesBackAfterLuceneStoppedCollecting_throws() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 1_000);
      AtomicInteger checks = new AtomicInteger();
      // The deadline passes for one check made while Lucene scores, then no longer does, as if the
      // clock had moved back before the check after the search.
      searcher.setTimeout(() -> checks.incrementAndGet() == 3);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> searcher.search(new TermQuery(new Term("field", "value")), topDocsManager()));
    }
  }

  @Test
  public void searchAfter_elapsedDeadline_throws() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 5);
      searcher.setTimeout(() -> true);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> searcher.searchAfter(null, new TermQuery(new Term("field", "value")), 10));
    }
  }

  @Test
  public void search_afterClearingTimeout_returnsAllHits() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = searcherOverDocs(directory, 5);
      searcher.setTimeout(() -> true);
      searcher.setTimeout(null);

      TopDocs result = searcher.search(new TermQuery(new Term("field", "value")), topDocsManager());

      assertThat(result.scoreDocs).hasLength(5);
    }
  }

  @Test
  public void search_timeoutSetOnPerRequestCopy_doesNotAffectOriginal() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher shared = searcherOverDocs(directory, 5);
      LuceneIndexSearcher perRequest = LuceneIndexSearcher.create(shared);
      perRequest.setTimeout(() -> true);

      TopDocs result = shared.search(new TermQuery(new Term("field", "value")), topDocsManager());

      assertThat(result.scoreDocs).hasLength(5);
    }
  }

  private static final FacetsConfig FACETS_CONFIG = new FacetsConfig();

  /**
   * Indexes 21 documents, one segment each so that Lucene splits them over several slices, 7 of
   * them with the "dim" value "value0".
   */
  private static LuceneIndexSearcher facetedSearcher(Directory directory) throws IOException {
    try (IndexWriter writer =
        new IndexWriter(
            directory, new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE))) {
      for (int i = 0; i < 21; i++) {
        Document doc = new Document();
        doc.add(new SortedSetDocValuesFacetField("dim", "value" + i % 3));
        writer.addDocument(FACETS_CONFIG.build(doc));
        writer.commit();
      }
    }
    return LuceneIndexSearcher.create(
        DirectoryReader.open(directory),
        new QueryCacheProvider.DefaultQueryCacheProvider(),
        Optional.empty(),
        Optional.empty(),
        true,
        false,
        Optional.empty());
  }

  private static long drillSidewaysHits(
      LuceneIndexSearcher drillSidewaysSearcher, LuceneIndexSearcher source) throws IOException {
    DrillSideways drillSideways =
        new DrillSideways(
            drillSidewaysSearcher, FACETS_CONFIG, source.getFacetsState().orElseThrow());
    DrillDownQuery query = new DrillDownQuery(FACETS_CONFIG, new MatchAllDocsQuery());
    query.add("dim", "value0");
    return drillSideways
        .search(query, new TopScoreDocCollectorManager(10, null, Integer.MAX_VALUE))
        .collectorResult
        .totalHits
        .value();
  }

  @Test
  public void forDrillSideways_searcherWithTimeout_searchReturnsHits() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = facetedSearcher(directory);
      searcher.setTimeout(() -> false);

      assertThat(drillSidewaysHits(searcher.forDrillSideways(), searcher)).isEqualTo(7);
    }
  }

  @Test
  public void forDrillSideways_deadlineElapsed_searchThrowsDeadlineExceeded() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = facetedSearcher(directory);
      searcher.setTimeout(() -> true);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> drillSidewaysHits(searcher.forDrillSideways(), searcher));
    }
  }

  @Test
  public void forDrillSideways_deadlineSetAfterCreation_searchThrowsDeadlineExceeded()
      throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = facetedSearcher(directory);
      LuceneIndexSearcher drillSidewaysSearcher = searcher.forDrillSideways();
      searcher.setTimeout(() -> true);

      Assert.assertThrows(
          DeadlineExceededException.class,
          () -> drillSidewaysHits(drillSidewaysSearcher, searcher));
    }
  }

  @Test
  public void forDrillSideways_searcherWithTimeout_hasNoLuceneTimeout() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = facetedSearcher(directory);
      searcher.setTimeout(() -> false);

      LuceneIndexSearcher drillSidewaysSearcher = searcher.forDrillSideways();

      assertThat(drillSidewaysSearcher.getTimeout()).isNull();
    }
  }

  @Test
  public void forDrillSideways_anySearcher_sharesReaderAndFacetsState() throws IOException {
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher = facetedSearcher(directory);

      LuceneIndexSearcher drillSidewaysSearcher = searcher.forDrillSideways();

      assertThat(drillSidewaysSearcher.getIndexReader())
          .isSameInstanceAs(searcher.getIndexReader());
      assertThat(drillSidewaysSearcher.getFacetsState()).isEqualTo(searcher.getFacetsState());
    }
  }

  @Test
  public void forDrillSideways_concurrentSearcher_searchUsesTheExecutor() throws IOException {
    NamedExecutorService executor =
        spy(Executors.fixedSizeThreadScheduledExecutor("test", 2, new SimpleMeterRegistry()));
    try (Directory directory = new ByteBuffersDirectory()) {
      LuceneIndexSearcher searcher =
          new ConcurrentIndexSearcher(facetedSearcher(directory), executor);
      searcher.setTimeout(() -> false);

      assertThat(drillSidewaysHits(searcher.forDrillSideways(), searcher)).isEqualTo(7);

      verify(executor, atLeastOnce()).execute(any());
    } finally {
      executor.shutdown();
    }
  }
}
