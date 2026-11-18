package com.xgen.mongot.index.lucene;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Uninterruptibles;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.analyzer.wrapper.LuceneAnalyzer;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.lucene.codec.LuceneCodec;
import com.xgen.mongot.index.lucene.searcher.LuceneSearcherFactory;
import com.xgen.mongot.index.lucene.searcher.LuceneSearcherManager;
import com.xgen.mongot.index.lucene.searcher.QueryCacheProvider;
import com.xgen.mongot.index.query.DeadlineExceededException;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.NamedExecutorService;
import com.xgen.testing.mongot.index.analyzer.AnalyzerRegistryBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.facet.DrillDownQuery;
import org.apache.lucene.facet.DrillSideways.ConcurrentDrillSidewaysResult;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.theories.DataPoints;
import org.junit.experimental.theories.Theories;
import org.junit.experimental.theories.Theory;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

@RunWith(Theories.class)
public class LuceneFacetGenericDrillSidewaysSearchManagerTest {

  private static final String FACET_1 = "categoryFacet";
  private static final String FACET_2 = "priceFacet";
  private static final String FACET_3 = "brandFacet";

  @Mock private MongotDrillSideways mockGenericDrillSideways;
  @Mock private ConcurrentDrillSidewaysResult mockResult;

  private LuceneIndexSearcherReference searcherReference;
  private IndexWriter indexWriter;
  private Directory directory;
  private Query testQuery;

  private Map<String, LuceneDrillSideways> facetQueries;
  private LuceneDrillSideways mockLuceneDrillSideways;

  @Before
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this);
    this.directory = new ByteBuffersDirectory();
    IndexWriterConfig config =
        new IndexWriterConfig(
            LuceneAnalyzer.indexAnalyzer(
                SearchIndex.MOCK_INDEX_DEFINITION, AnalyzerRegistryBuilder.empty()));
    config.setCodec(new LuceneCodec());
    this.indexWriter = new IndexWriter(this.directory, config);

    addTestDocuments(true);

    LuceneSearcherManager searcherManager =
        LuceneSearcherManager.create(
            this.indexWriter,
            new LuceneSearcherFactory(
                SearchIndex.MOCK_INDEX_DEFINITION,
                false,
                new QueryCacheProvider.DefaultQueryCacheProvider(),
                Optional.empty(),
                SearchIndex.mockQueryMetricsUpdater(IndexDefinition.Type.SEARCH)),
            SearchIndex.mockMetricsFactory(),
            () -> false);

    this.searcherReference =
        LuceneIndexSearcherReference.create(
            searcherManager,
            SearchIndex.mockQueryMetricsUpdater(IndexDefinition.Type.SEARCH),
            FeatureFlags.getDefault());

    this.testQuery = new MatchAllDocsQuery();
    this.facetQueries = new HashMap<>();
    DrillDownQuery mockDrillDownQuery = new DrillDownQuery(null, this.testQuery);
    this.mockLuceneDrillSideways =
        new LuceneDrillSideways(this.mockGenericDrillSideways, mockDrillDownQuery);

    when(this.mockGenericDrillSideways.searchSafe(
            any(DrillDownQuery.class), any(CollectorManager.class)))
        .thenReturn(this.mockResult);
  }

  @After
  public void tearDown() throws IOException {
    this.indexWriter.close();
    this.directory.close();
    this.searcherReference.close();
  }

  @DataPoints
  public static final Optional<NamedExecutorService>[] concurrentFacetExecutor =
      new Optional[] {
        Optional.empty(),
        Optional.of(Executors.singleThreadScheduledExecutor("test", new SimpleMeterRegistry()))
      };

  @Theory
  public void initialSearch_singleFacet_returnsExpectedResult(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 10);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertNotNull(result.facetResults);
    assertEquals(1, result.facetResults.size());
    assertThat(result.facetResults).containsKey(FACET_1);
    assertThat(result.luceneExhausted).isTrue(); // Should be exhausted with small dataset
  }

  @Theory
  public void initialSearch_facetSearchHitsDeadline_propagatesDeadlineExceeded(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // The concurrent variant sees the failure wrapped in an ExecutionException by Future.get().
    when(this.mockGenericDrillSideways.searchSafe(
            any(DrillDownQuery.class), any(CollectorManager.class)))
        .thenThrow(new DeadlineExceededException());
    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);
    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    assertThrows(
        DeadlineExceededException.class,
        () -> searchManager.initialSearch(this.searcherReference, 10));
  }

  @Test
  public void initialSearch_facetFailsWhileAnotherIsRunning_waitsForRunningFacetBeforeThrowing()
      throws Exception {
    var executor = spy(Executors.fixedSizeThreadPool("test", 2, new SimpleMeterRegistry()));
    var submittedFacets = new CopyOnWriteArrayList<Future<?>>();
    var slowFacetStarted = new CountDownLatch(1);
    var releaseSlowFacet = new CountDownLatch(1);
    try {
      doAnswer(
              invocation -> {
                Future<?> facet = (Future<?>) invocation.callRealMethod();
                submittedFacets.add(facet);
                return facet;
              })
          .when(executor)
          .submit(any(Callable.class));
      var failingFacet = mock(MongotDrillSideways.class);
      when(failingFacet.searchSafe(any(DrillDownQuery.class), any(CollectorManager.class)))
          .thenAnswer(
              invocation -> {
                // Only fail once the other facet is running on the shared searcher.
                Uninterruptibles.awaitUninterruptibly(slowFacetStarted);
                throw new IOException("facet failure");
              });
      var slowFacet = facetRunningUntil(slowFacetStarted, releaseSlowFacet, new ArrayList<>());
      // A LinkedHashMap keeps the failing facet first, so it is the first one submitted.
      this.facetQueries = new LinkedHashMap<>();
      this.facetQueries.put(FACET_1, drillSidewaysOver(failingFacet));
      this.facetQueries.put(FACET_2, drillSidewaysOver(slowFacet));
      var searchManager = concurrentSearchManager(executor);

      var search = new SearchCall(() -> searchManager.initialSearch(this.searcherReference, 10));
      assertThat(slowFacetStarted.await(10, TimeUnit.SECONDS)).isTrue();
      // Wait until the failing facet has completed, so the check below runs after its failure.
      var failedFacet = submittedFacets.get(0);
      assertThrows(ExecutionException.class, () -> failedFacet.get(10, TimeUnit.SECONDS));

      // The slow facet is still using the searcher, so the failure must not be reported yet.
      assertThat(search.finishesWithin(500)).isFalse();

      releaseSlowFacet.countDown();
      assertThat(search.finishesWithin(10_000)).isTrue();
      assertThat(search.thrown()).isInstanceOf(IOException.class);
    } finally {
      releaseSlowFacet.countDown();
      Executors.shutdownOrFail(executor);
    }
  }

  @Test
  public void
      initialSearch_facetHitsDeadlineWhileAnotherIsRunning_waitsForRunningFacetBeforeThrowing()
          throws Exception {
    var executor = spy(Executors.fixedSizeThreadPool("test", 2, new SimpleMeterRegistry()));
    var submittedFacets = new CopyOnWriteArrayList<Future<?>>();
    var slowFacetStarted = new CountDownLatch(1);
    var releaseSlowFacet = new CountDownLatch(1);
    try {
      doAnswer(
              invocation -> {
                Future<?> facet = (Future<?>) invocation.callRealMethod();
                submittedFacets.add(facet);
                return facet;
              })
          .when(executor)
          .submit(any(Callable.class));
      var deadlineFacet = mock(MongotDrillSideways.class);
      when(deadlineFacet.searchSafe(any(DrillDownQuery.class), any(CollectorManager.class)))
          .thenAnswer(
              invocation -> {
                // Only fail once the other facet is running on the shared searcher.
                Uninterruptibles.awaitUninterruptibly(slowFacetStarted);
                throw new DeadlineExceededException();
              });
      var slowFacet = facetRunningUntil(slowFacetStarted, releaseSlowFacet, new ArrayList<>());
      // A LinkedHashMap keeps the facet that hits the deadline first, so it is the first one
      // submitted.
      this.facetQueries = new LinkedHashMap<>();
      this.facetQueries.put(FACET_1, drillSidewaysOver(deadlineFacet));
      this.facetQueries.put(FACET_2, drillSidewaysOver(slowFacet));
      var searchManager = concurrentSearchManager(executor);

      var search = new SearchCall(() -> searchManager.initialSearch(this.searcherReference, 10));
      assertThat(slowFacetStarted.await(10, TimeUnit.SECONDS)).isTrue();
      // Wait until that facet has completed, so the check below runs after its deadline failure.
      var deadlineFacetFuture = submittedFacets.get(0);
      assertThrows(ExecutionException.class, () -> deadlineFacetFuture.get(10, TimeUnit.SECONDS));

      // The slow facet is still using the searcher, so the deadline must not be reported yet.
      assertThat(search.finishesWithin(500)).isFalse();

      releaseSlowFacet.countDown();
      assertThat(search.finishesWithin(10_000)).isTrue();
      assertThat(search.thrown()).isInstanceOf(DeadlineExceededException.class);
    } finally {
      releaseSlowFacet.countDown();
      Executors.shutdownOrFail(executor);
    }
  }

  @Test
  public void initialSearch_callerInterruptedWhileFacetsRun_waitsForFacetsBeforeReturning()
      throws Exception {
    var executor = Executors.fixedSizeThreadPool("test", 2, new SimpleMeterRegistry());
    var facetsStarted = new CountDownLatch(2);
    var releaseFacets = new CountDownLatch(1);
    var interruptStatusWhenFacetsExit = new CopyOnWriteArrayList<Boolean>();
    try {
      this.facetQueries = new LinkedHashMap<>();
      this.facetQueries.put(
          FACET_1,
          drillSidewaysOver(
              facetRunningUntil(facetsStarted, releaseFacets, interruptStatusWhenFacetsExit)));
      this.facetQueries.put(
          FACET_2,
          drillSidewaysOver(
              facetRunningUntil(facetsStarted, releaseFacets, interruptStatusWhenFacetsExit)));
      var searchManager = concurrentSearchManager(executor);
      var search = new SearchCall(() -> searchManager.initialSearch(this.searcherReference, 10));
      assertThat(facetsStarted.await(10, TimeUnit.SECONDS)).isTrue();

      search.interrupt();

      // The facets are still using the searcher, so the search must not return yet.
      assertThat(search.finishesWithin(500)).isFalse();

      releaseFacets.countDown();
      assertThat(search.finishesWithin(10_000)).isTrue();
      assertThat(search.thrown()).isInstanceOf(CompletionException.class);
      assertThat(search.thrown()).hasCauseThat().isInstanceOf(InterruptedException.class);
      assertThat(search.interruptStatusWhenDone()).isTrue();
      // Both facets exited before the search returned, and neither was interrupted.
      assertThat(interruptStatusWhenFacetsExit).containsExactly(false, false);
    } finally {
      releaseFacets.countDown();
      Executors.shutdownOrFail(executor);
    }
  }

  @Test
  public void initialSearch_submittingAFacetFails_waitsForTheFacetsAlreadySubmitted()
      throws Exception {
    var executor = spy(Executors.fixedSizeThreadPool("test", 2, new SimpleMeterRegistry()));
    var firstFacetStarted = new CountDownLatch(1);
    var releaseFirstFacet = new CountDownLatch(1);
    var interruptStatusWhenFacetsExit = new CopyOnWriteArrayList<Boolean>();
    try {
      this.facetQueries = new LinkedHashMap<>();
      this.facetQueries.put(
          FACET_1,
          drillSidewaysOver(
              facetRunningUntil(
                  firstFacetStarted, releaseFirstFacet, interruptStatusWhenFacetsExit)));
      this.facetQueries.put(FACET_2, drillSidewaysOver(mock(MongotDrillSideways.class)));
      // The first facet is submitted normally and the executor rejects the second one.
      doCallRealMethod()
          .doThrow(new RejectedExecutionException("rejected"))
          .when(executor)
          .submit(any(Callable.class));
      var searchManager = concurrentSearchManager(executor);
      var search = new SearchCall(() -> searchManager.initialSearch(this.searcherReference, 10));
      assertThat(firstFacetStarted.await(10, TimeUnit.SECONDS)).isTrue();

      // The first facet is still using the searcher, so the failure must not be reported yet.
      assertThat(search.finishesWithin(500)).isFalse();

      releaseFirstFacet.countDown();
      assertThat(search.finishesWithin(10_000)).isTrue();
      assertThat(search.thrown()).isInstanceOf(RejectedExecutionException.class);
      assertThat(interruptStatusWhenFacetsExit).containsExactly(false);
    } finally {
      releaseFirstFacet.countDown();
      Executors.shutdownOrFail(executor);
    }
  }

  private LuceneFacetGenericDrillSidewaysSearchManager concurrentSearchManager(
      NamedExecutorService executor) {
    return new LuceneFacetGenericDrillSidewaysSearchManager(
        this.testQuery,
        this.facetQueries,
        Optional.empty(),
        Optional.empty(),
        Optional.of(executor));
  }

  private LuceneDrillSideways drillSidewaysOver(MongotDrillSideways drillSideways) {
    return new LuceneDrillSideways(drillSideways, new DrillDownQuery(null, this.testQuery));
  }

  /**
   * A facet that signals it started and then keeps using the searcher until it is released. It
   * records whether its thread was interrupted by the time it exits. The wait is bounded, so a
   * failing assertion cannot leave the executor stuck at shutdown.
   */
  private MongotDrillSideways facetRunningUntil(
      CountDownLatch started, CountDownLatch release, List<Boolean> interruptStatusWhenExiting)
      throws Exception {
    var drillSideways = mock(MongotDrillSideways.class);
    when(drillSideways.searchSafe(any(DrillDownQuery.class), any(CollectorManager.class)))
        .thenAnswer(
            invocation -> {
              started.countDown();
              Uninterruptibles.awaitUninterruptibly(release, 20, TimeUnit.SECONDS);
              interruptStatusWhenExiting.add(Thread.currentThread().isInterrupted());
              return this.mockResult;
            });
    return drillSideways;
  }

  /** Runs a search on its own thread, so that a test can interrupt the caller. */
  private static final class SearchCall {
    private final CountDownLatch finished = new CountDownLatch(1);
    private final AtomicReference<Throwable> thrown = new AtomicReference<>();
    private final AtomicBoolean interruptStatusWhenDone = new AtomicBoolean();
    private final Thread thread;

    SearchCall(Callable<?> search) {
      this.thread =
          new Thread(
              () -> {
                try {
                  search.call();
                } catch (Throwable t) {
                  this.thrown.set(t);
                } finally {
                  this.interruptStatusWhenDone.set(Thread.currentThread().isInterrupted());
                  this.finished.countDown();
                }
              });
      this.thread.start();
    }

    boolean finishesWithin(long millis) throws InterruptedException {
      return this.finished.await(millis, TimeUnit.MILLISECONDS);
    }

    void interrupt() {
      this.thread.interrupt();
    }

    Throwable thrown() {
      return this.thrown.get();
    }

    boolean interruptStatusWhenDone() {
      return this.interruptStatusWhenDone.get();
    }
  }

  @Theory
  public void initialSearch_multipleFacets_returnsExpectedResults(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // Arrange
    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);
    this.facetQueries.put(FACET_2, this.mockLuceneDrillSideways);
    this.facetQueries.put(FACET_3, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 10);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertNotNull(result.facetResults);
    assertEquals(3, result.facetResults.size());
    assertThat(result.facetResults).containsKey(FACET_1);
    assertThat(result.facetResults).containsKey(FACET_2);
    assertThat(result.facetResults).containsKey(FACET_3);
  }

  @Theory
  public void initialSearch_emptyFacets_returnsExpectedResult(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // Arrange
    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 10);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertNotNull(result.facetResults);
    assertEquals(0, result.facetResults.size());
    assertThat(result.luceneExhausted).isTrue();
  }

  @Theory
  public void initialSearch_largeBatchSize_returnsExpectedResult(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // Arrange
    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 1000);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertThat(result.luceneExhausted).isTrue(); // Should be exhausted with only 3 documents
    assertEquals(1, result.facetResults.size());
  }

  @Theory
  public void initialSearch_smallBatchSize_returnsExpectedResult(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // Arrange

    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 2);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertThat(result.luceneExhausted)
        .isFalse(); // Should not be exhausted with batch size < total docs
    assertEquals(1, result.facetResults.size());
  }

  @Theory
  public void initialSearch_withSort_returnsExpectedResult(
      Optional<NamedExecutorService> concurrentFacetExecutor)
      throws IOException, InvalidQueryException {
    // Arrange
    Sort sort = new Sort(new SortField("category", SortField.Type.STRING));

    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.of(sort),
            Optional.empty(),
            concurrentFacetExecutor);

    // Act
    LuceneFacetGenericDrillSidewaysSearchManager.GenericDrillSidewaysResultFacetCollectorQueryInfo
        result = searchManager.initialSearch(this.searcherReference, 10);

    // Assert
    assertNotNull(result);
    assertNotNull(result.topDocs);
    assertEquals(1, result.facetResults.size());
  }

  @Test
  public void getMoreTopDocs_happyPath_hasNonNullDocs() throws IOException {
    // Arrange
    this.facetQueries.put(FACET_1, this.mockLuceneDrillSideways);
    this.facetQueries.put(FACET_2, this.mockLuceneDrillSideways);

    LuceneFacetGenericDrillSidewaysSearchManager searchManager =
        new LuceneFacetGenericDrillSidewaysSearchManager(
            this.testQuery,
            this.facetQueries,
            Optional.empty(),
            Optional.empty(),
            Optional.empty());

    ScoreDoc lastScoreDoc = new ScoreDoc(0, 1.0f);

    // Act
    TopDocs result = searchManager.getMoreTopDocs(this.searcherReference, lastScoreDoc, 5);

    // Assert
    assertNotNull(result);
    assertNotNull(result.scoreDocs);
  }

  private void addTestDocuments(boolean createSorted) throws IOException {
    Document doc1 = new Document();
    doc1.add(new StringField("id", "1", Field.Store.YES));
    doc1.add(newCategoryField("electronics", createSorted));
    this.indexWriter.addDocument(doc1);

    Document doc2 = new Document();
    doc2.add(new StringField("id", "2", Field.Store.YES));
    doc2.add(newCategoryField("books", createSorted));
    this.indexWriter.addDocument(doc2);

    Document doc3 = new Document();
    doc3.add(new StringField("id", "3", Field.Store.YES));
    doc3.add(newCategoryField("electronics", createSorted));
    this.indexWriter.addDocument(doc3);

    this.indexWriter.commit();
  }

  private Field newCategoryField(String categoryValue, boolean createSorted) {
    return createSorted
        ? new SortedDocValuesField("category", new BytesRef(categoryValue))
        : new StringField("category", categoryValue, Field.Store.NO);
  }
}
