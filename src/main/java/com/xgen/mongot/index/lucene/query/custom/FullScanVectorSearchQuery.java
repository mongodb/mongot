package com.xgen.mongot.index.lucene.query.custom;

import static com.xgen.mongot.util.Check.checkArg;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.util.bson.BitVector;
import com.xgen.mongot.util.bson.ByteVector;
import com.xgen.mongot.util.bson.Float16Vector;
import com.xgen.mongot.util.bson.FloatVector;
import com.xgen.mongot.util.bson.Vector;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocAndFloatFeatureBuffer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.HitQueue;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.TaskExecutor;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopDocsCollector;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.VectorScorer;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.Bits;
import org.jetbrains.annotations.Nullable;

/**
 * Class for executing exact vector search over a vector index. Takes a "Match All" or filter query
 * and overrides the scoring with a vector similarity function to perform a brute force exact vector
 * search.
 */
public class FullScanVectorSearchQuery extends Query {

  private static final TopDocs NO_RESULTS = TopDocsCollector.EMPTY_TOPDOCS;

  protected final int k;

  private final @Nullable Query filter;

  private final Vector targetVector;

  private final String field;

  /**
   * Constructs a query for brute-force exact vector search.
   *
   * @param luceneFieldName the name of the internal lucene field to query containing vector data
   * @param targetVector the query vector
   * @param filterQuery the user-supplied query to filter candidate docs to before vector scoring.
   *     If null, we will score all live documents.
   * @param k the max number of results to return
   */
  public FullScanVectorSearchQuery(
      String luceneFieldName, Vector targetVector, @Nullable Query filterQuery, int k) {
    checkArg(k > 0, "k must be strictly positive for KNN search");
    this.field = luceneFieldName;
    this.targetVector = targetVector;
    this.filter = filterQuery;
    this.k = k;
  }

  // TODO(CLOUDP-475977): this rewrites straight to a plain DocAndScoreQuery, so explain on exact
  // search now reports a generic node with no field/similarity/filter info, same as the ANN path.
  // Consider an "instrumentable" wrapper (see InstrumentableKnnByteVectorQuery /
  // InstrumentableKnnFloatVectorQuery) to preserve that detail for explain/support debugging.
  @Override
  public Query rewrite(IndexSearcher indexSearcher) throws IOException {
    IndexReader reader = indexSearcher.getIndexReader();

    Weight filterWeight;
    if (this.filter != null) {
      // rewrite inner filter query first to determine if its a match all
      // or match no docs query, so we can skip the knn search
      Query rewrittenFilter = this.filter.rewrite(indexSearcher);
      if (rewrittenFilter.getClass() == MatchNoDocsQuery.class) {
        // If the filter is a match no docs query, we can also skip it
        return rewrittenFilter;
      }
      if (rewrittenFilter.getClass() != MatchAllDocsQuery.class) {
        BooleanQuery booleanQuery =
            new BooleanQuery.Builder()
                .add(this.filter, BooleanClause.Occur.FILTER)
                .add(new FieldExistsQuery(this.field), BooleanClause.Occur.FILTER)
                .build();
        Query rewritten = indexSearcher.rewrite(booleanQuery);
        if (rewritten.getClass() == MatchNoDocsQuery.class) {
          return rewritten;
        }
        filterWeight = rewritten.createWeight(indexSearcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
      } else {
        // If the filter is a match all docs query, we can skip it
        filterWeight = null;
      }
    } else {
      filterWeight = null;
    }

    @Nullable QueryTimeout queryTimeout = indexSearcher.getTimeout();
    TaskExecutor taskExecutor = indexSearcher.getTaskExecutor();
    List<LeafReaderContext> leafReaderContexts = reader.leaves();
    List<Callable<TopDocs>> tasks = new ArrayList<>(leafReaderContexts.size());
    for (LeafReaderContext context : leafReaderContexts) {
      tasks.add(() -> searchLeaf(context, filterWeight, queryTimeout));
    }

    TopDocs topK = runSearchTasks(tasks, taskExecutor);

    if (topK.scoreDocs.length == 0) {
      return MatchNoDocsQuery.INSTANCE;
    }
    return DocAndScoreQuery.createDocAndScoreQuery(reader, topK);
  }

  /**
   * Runs one search task per leaf and merges the per-leaf results into the global top {@link #k}.
   *
   * <p>Unlike Lucene's {@code AbstractKnnVectorQuery}, we do not collect the results into a map
   * keyed by leaf ord. That map exists upstream only to support a second, optimistic re-entry pass
   * that reads results back by ord and drops tapped-out leaves; this query has no such pass, so the
   * task results already correspond one-to-one, and in order, with {@code reader.leaves()}.
   *
   * <p>Keeping that order matters: {@link TopDocs#merge(int, TopDocs[])} assigns {@code shardIndex}
   * by array position and uses it to break score ties, so iterating an unordered map here would
   * make tie-breaking at the top-k boundary vary between otherwise identical queries.
   */
  private TopDocs runSearchTasks(List<Callable<TopDocs>> tasks, TaskExecutor taskExecutor)
      throws IOException {
    List<TopDocs> taskResults = taskExecutor.invokeAll(tasks);
    // Merge sort the results
    return TopDocs.merge(this.k, taskResults.toArray(TopDocs[]::new));
  }

  protected TopDocs searchLeaf(
      LeafReaderContext ctx, @Nullable Weight filterWeight, @Nullable QueryTimeout queryTimeout)
      throws IOException {
    TopDocs results = getLeafResults(ctx, filterWeight, queryTimeout);
    if (ctx.docBase > 0) {
      for (ScoreDoc scoreDoc : results.scoreDocs) {
        scoreDoc.doc += ctx.docBase;
      }
    }
    return results;
  }

  private TopDocs getLeafResults(
      LeafReaderContext ctx, @Nullable Weight filterWeight, @Nullable QueryTimeout queryTimeout)
      throws IOException {
    LeafReader reader = ctx.reader();
    @Nullable Bits liveDocs = reader.getLiveDocs();

    if (filterWeight == null) {
      return exactSearch(ctx, null, liveDocs, queryTimeout);
    }
    @Nullable Scorer scorer = filterWeight.scorer(ctx);
    if (scorer == null) {
      return NO_RESULTS;
    }

    return exactSearch(ctx, scorer.iterator(), liveDocs, queryTimeout);
  }

  protected @Nullable VectorScorer createVectorScorer(LeafReaderContext context, FieldInfo fi)
      throws IOException {
    // Use rescorer() to fetch highest-fidelity scorer where available.
    // getByteVectorValues/getFloatVectorValues can return null (third-party Lucene API), so guard
    // before calling rescorer() on the result rather than risking an NPE.
    switch (this.targetVector) {
      case BitVector bitVector -> {
        @Nullable ByteVectorValues values = context.reader().getByteVectorValues(this.field);
        return values == null ? null : values.rescorer(bitVector.getBitVector());
      }
      case ByteVector byteVector -> {
        @Nullable ByteVectorValues values = context.reader().getByteVectorValues(this.field);
        return values == null ? null : values.rescorer(byteVector.getByteVector());
      }
      case Float16Vector float16Vector -> {
        // float16 input is only supported by the vectorlite engine, never the Lucene path.
        throw new IllegalStateException("float16 vectors are not supported by the Lucene engine");
      }
      case FloatVector floatVector -> {
        @Nullable FloatVectorValues values = context.reader().getFloatVectorValues(this.field);
        return values == null ? null : values.rescorer(floatVector.getFloatVector());
      }
    }
  }

  // We allow this to be overridden so that tests can check what search strategy is used
  protected TopDocs exactSearch(
      LeafReaderContext context,
      @Nullable DocIdSetIterator acceptIterator,
      @Nullable Bits liveDocs,
      @Nullable QueryTimeout queryTimeout)
      throws IOException {
    LeafReader reader = context.reader();
    FieldInfo fi = reader.getFieldInfos().fieldInfo(this.field);
    if (fi == null || fi.getVectorDimension() == 0) {
      // The field does not exist or does not index vectors
      return NO_RESULTS;
    }

    VectorScorer vectorScorer = createVectorScorer(context, fi);
    if (vectorScorer == null) {
      return NO_RESULTS;
    }
    // Note: cannot use acceptIterator.cost() because it may underestimate number of matches
    int segmentSize = reader.numDocs();

    int queueSize = Math.min(this.k, segmentSize);
    HitQueue queue = new HitQueue(queueSize, true);
    @Var TotalHits.Relation relation = TotalHits.Relation.EQUAL_TO;
    @Var ScoreDoc topDoc = queue.top();
    DocAndFloatFeatureBuffer buffer = new DocAndFloatFeatureBuffer();
    VectorScorer.Bulk bulkScorer = vectorScorer.bulk(acceptIterator);
    @Var int actualCost = 0;
    for (float maxScore =
            bulkScorer.nextDocsAndScores(DocIdSetIterator.NO_MORE_DOCS, liveDocs, buffer);
        buffer.size > 0;
        maxScore = bulkScorer.nextDocsAndScores(DocIdSetIterator.NO_MORE_DOCS, liveDocs, buffer)) {

      // Mark results as partial if timeout is met
      if (queryTimeout != null && queryTimeout.shouldExit()) {
        relation = TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO;
        break;
      }

      actualCost += buffer.size;
      if (maxScore < topDoc.score) {
        // all the scores in this batch are too low, skip
        continue;
      }
      for (int i = 0; i < buffer.size; i++) {
        float score = buffer.features[i];
        int doc = buffer.docs[i];
        if (score > topDoc.score) {
          topDoc.score = score;
          topDoc.doc = doc;
          topDoc = queue.updateTop();
        }
      }
    }

    // Remove any remaining sentinel values
    while (queue.size() > 0 && queue.top().score < 0) {
      queue.pop();
    }

    ScoreDoc[] topScoreDocs = new ScoreDoc[queue.size()];
    for (int i = topScoreDocs.length - 1; i >= 0; i--) {
      topScoreDocs[i] = queue.pop();
    }

    TotalHits totalHits = new TotalHits(actualCost, relation);
    return new TopDocs(totalHits, topScoreDocs);
  }

  @Override
  public void visit(QueryVisitor visitor) {
    if (visitor.acceptField(this.field)) {
      visitor.visitLeaf(this);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    FullScanVectorSearchQuery that = (FullScanVectorSearchQuery) o;
    return this.k == that.k
        && Objects.equals(this.field, that.field)
        && Objects.equals(this.targetVector, that.targetVector)
        && Objects.equals(this.filter, that.filter);
  }

  @Override
  public int hashCode() {
    return Objects.hash(this.field, this.k, this.filter, this.targetVector);
  }

  /**
   * Returns the knn vector field where the knn vector search happens.
   *
   * @return the knn vector field where the knn vector search happens.
   */
  public String getField() {
    return this.field;
  }

  /**
   * Returns the max number of results the KnnVector search returns.
   *
   * @return the max number of results the KnnVector search returns.
   */
  public int getK() {
    return this.k;
  }

  @Override
  public String toString(String field) {
    String base =
        getClass().getSimpleName() + ":" + this.field + this.targetVector + "[" + this.k + "]";
    if (this.filter != null) {
      return base + "[" + this.filter + "]";
    }
    return base;
  }
}
