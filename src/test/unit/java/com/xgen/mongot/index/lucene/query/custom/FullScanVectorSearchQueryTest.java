package com.xgen.mongot.index.lucene.query.custom;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.util.bson.FloatVector.OriginalType.NATIVE;

import com.xgen.mongot.util.bson.Vector;
import java.io.IOException;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.QueryTimeout;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class FullScanVectorSearchQueryTest {

  private static final String vectorFieldName = "vector";
  private static final String bitOrByteVectorFieldName = "bit_byte_vector";
  private static final String filterFieldName = "filter";
  private static final String matchFilterValue = "match";
  private static final Query filterQuery =
      new BooleanQuery.Builder()
          .add(
              new ConstantScoreQuery(new TermQuery(new Term(filterFieldName, matchFilterValue))),
              BooleanClause.Occur.MUST)
          .build();

  private Directory directory;
  private IndexWriter writer;
  private IndexReader reader;
  private IndexSearcher searcher;

  @Before
  public void setUp() throws IOException {
    this.directory = new ByteBuffersDirectory();
    this.writer = new IndexWriter(this.directory, new IndexWriterConfig());

    Document document0 = new Document();
    document0.add(new KnnFloatVectorField(vectorFieldName, new float[] {1, 2, 3, 4}));
    document0.add(
        new KnnByteVectorField(
            bitOrByteVectorFieldName,
            new byte[] {(byte) 0x11, (byte) 0xC3, (byte) 0xF0, (byte) 0xFF}));
    document0.add(new StringField(filterFieldName, matchFilterValue, Field.Store.NO));
    this.writer.addDocument(document0);

    Document document1 = new Document();
    document1.add(new KnnFloatVectorField(vectorFieldName, new float[] {5, 6, 7, 8}));
    document1.add(
        new KnnByteVectorField(
            bitOrByteVectorFieldName,
            new byte[] {(byte) 0x2C, (byte) 0x0F, (byte) 0x23, (byte) 0x00}));
    document1.add(new StringField(filterFieldName, "no match", Field.Store.NO));
    this.writer.addDocument(document1);

    Document noVectorDocument = new Document();
    noVectorDocument.add(new StringField(filterFieldName, "no match", Field.Store.NO));
    this.writer.addDocument(noVectorDocument);

    this.writer.commit();

    this.reader = DirectoryReader.open(this.directory);
    this.searcher = new IndexSearcher(this.reader);
  }

  @After
  public void tearDown() throws IOException {
    this.reader.close();
    this.writer.close();
  }

  @Test
  public void rewrite_matchAllFilter_scansAllLiveDocsIgnoringFilter() throws IOException {
    float[] target = new float[] {1, 1, 1, 1};
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(vectorFieldName, Vector.fromFloats(target, NATIVE), null, 2);

    ScoreDoc[] scoreDocs = this.searcher.search(query, 2).scoreDocs;

    // Both documents (including the one that fails the "filter") are scanned since the filter
    // was absent (equivalent to a MatchAllDocsQuery), so the query only skips filter application,
    // not the scan itself.
    assertThat(scoreDocs).hasLength(2);
    VectorSimilarityFunction similarity = VectorSimilarityFunction.EUCLIDEAN;
    assertThat(scoreDocs[0].score).isEqualTo(similarity.compare(new float[] {1, 2, 3, 4}, target));
    assertThat(scoreDocs[1].score).isEqualTo(similarity.compare(new float[] {5, 6, 7, 8}, target));
  }

  @Test
  public void rewrite_matchNoDocsFilter_shortCircuitsToNoResults() throws IOException {
    float[] target = new float[] {1, 1, 1, 1};
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(target, NATIVE), new MatchNoDocsQuery(), 2);

    TopDocs topDocs = this.searcher.search(query, 2);

    assertThat(topDocs.scoreDocs).isEmpty();
  }

  @Test
  public void rewrite_filteredQuery_returnsOnlyMatchingDocs() throws IOException {
    float[] target = new float[] {1, 1, 1, 1};
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(target, NATIVE), filterQuery, 2);

    ScoreDoc[] scoreDocs = this.searcher.search(query, 2).scoreDocs;

    assertThat(scoreDocs).hasLength(1);
    VectorSimilarityFunction similarity = VectorSimilarityFunction.EUCLIDEAN;
    assertThat(scoreDocs[0].score).isEqualTo(similarity.compare(new float[] {1, 2, 3, 4}, target));
  }

  @Test
  public void rewrite_filterMatchingVectorlessDoc_excludesDocWithoutVector() throws IOException {
    float[] target = new float[] {1, 1, 1, 1};
    Query fieldExistsFilter = new FieldExistsQuery(vectorFieldName);
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(target, NATIVE), fieldExistsFilter, 3);

    ScoreDoc[] scoreDocs = this.searcher.search(query, 3).scoreDocs;

    // Only the two documents that actually have the vector field are scored, even though the
    // filter would otherwise allow all three documents through.
    assertThat(scoreDocs).hasLength(2);
  }

  @Test
  public void exactSearch_timeoutExceededImmediately_returnsNoResultsWithPartialRelation()
      throws IOException {
    float[] target = new float[] {1, 1, 1, 1};
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(vectorFieldName, Vector.fromFloats(target, NATIVE), null, 2);
    QueryTimeout alwaysExpired = () -> true;

    // Call exactSearch() directly (package-private access) rather than going through
    // searcher.search(): rewrite() collapses a zero-scoreDoc TopDocs into MatchNoDocsQuery.INSTANCE
    // regardless of relation, which would otherwise hide the GREATER_THAN_OR_EQUAL_TO signal this
    // test is checking for.
    LeafReaderContext context = this.reader.leaves().get(0);
    TopDocs topDocs =
        query.exactSearch(context, null, context.reader().getLiveDocs(), alwaysExpired);

    assertThat(topDocs.totalHits.relation()).isEqualTo(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO);
    assertThat(topDocs.scoreDocs).isEmpty();
  }

  @Test
  public void rewrite_multipleSegments_mergesTopKAcrossSegments() throws IOException {
    // Force each document into its own segment so rewrite() must merge per-leaf TopDocs.
    this.writer.addDocument(vectorDocument(new float[] {9, 9, 9, 9}));
    this.writer.commit();
    this.reader.close();
    this.reader = DirectoryReader.open(this.directory);
    this.searcher = new IndexSearcher(this.reader);
    assertThat(this.reader.leaves().size()).isGreaterThan(1);

    float[] target = new float[] {1, 1, 1, 1};
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(vectorFieldName, Vector.fromFloats(target, NATIVE), null, 2);

    ScoreDoc[] scoreDocs = this.searcher.search(query, 2).scoreDocs;

    // Nearest 2 of the 3 vectors to {1,1,1,1} under Euclidean similarity are {1,2,3,4} and
    // {5,6,7,8}; {9,9,9,9} is furthest and should be excluded from the top-2 merge.
    assertThat(scoreDocs).hasLength(2);
    VectorSimilarityFunction similarity = VectorSimilarityFunction.EUCLIDEAN;
    float furthestScore = similarity.compare(new float[] {9, 9, 9, 9}, target);
    assertThat(scoreDocs[0].score).isGreaterThan(furthestScore);
    assertThat(scoreDocs[1].score).isGreaterThan(furthestScore);
  }

  // NOTE: BIT-vector scoring parity with the old ExactVectorSearchQuery path (bitSimilarity via
  // XOR popcount) depends on mongot's custom Lucene codec (FlatBitVectorsFormat /
  // Mongot01042HnswBitVectorsFormat) being registered for the field; a plain KnnByteVectorField
  // written with the default IndexWriterConfig codec (as used by this unit test's fixture) does
  // not exercise that path. Covered instead by the enabled-flag knnBit exact cases in
  // vector-search-bson-vectors.json.

  @Test
  public void equalsAndHashCode_includeTargetVector() {
    FullScanVectorSearchQuery query1 =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(new float[] {1, 2, 3, 4}, NATIVE), null, 2);
    FullScanVectorSearchQuery query2 =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(new float[] {5, 6, 7, 8}, NATIVE), null, 2);
    FullScanVectorSearchQuery query1Copy =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloats(new float[] {1, 2, 3, 4}, NATIVE), null, 2);

    assertThat(query1).isNotEqualTo(query2);
    assertThat(query1.hashCode()).isNotEqualTo(query2.hashCode());
    assertThat(query1).isEqualTo(query1Copy);
    assertThat(query1.hashCode()).isEqualTo(query1Copy.hashCode());
  }

  @Test
  public void createVectorScorer_float16Vector_throwsIllegalStateException() throws IOException {
    FullScanVectorSearchQuery query =
        new FullScanVectorSearchQuery(
            vectorFieldName, Vector.fromFloat16Bytes(new byte[] {0, 0, 0, 0}), null, 2);

    var context = this.reader.getContext().leaves().get(0);
    var fieldInfo = context.reader().getFieldInfos().fieldInfo(vectorFieldName);

    try {
      query.createVectorScorer(context, fieldInfo);
      throw new AssertionError("expected IllegalStateException");
    } catch (IllegalStateException expected) {
      assertThat(expected).hasMessageThat().contains("float16");
    }
  }

  private static Document vectorDocument(float[] vector) {
    Document document = new Document();
    document.add(new KnnFloatVectorField(vectorFieldName, vector));
    document.add(new StringField(filterFieldName, "no match", Field.Store.NO));
    return document;
  }
}
