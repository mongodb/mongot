package com.xgen.mongot.index.lucene.query.custom;

import static com.google.common.truth.Truth.assertThat;

import java.io.IOException;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.Weight;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class DocAndScoreQueryTest {

  private static final String vectorFieldName = "vector";

  private Directory directory;
  private IndexWriter writer;
  private IndexReader reader;

  @Before
  public void setUp() throws IOException {
    this.directory = new ByteBuffersDirectory();
    this.writer = new IndexWriter(this.directory, new IndexWriterConfig());

    // One document per segment, so the middle segment can be left with no matching docs below.
    addVectorDocument(new float[] {1, 2, 3, 4});
    this.writer.commit();
    addVectorDocument(new float[] {5, 6, 7, 8});
    this.writer.commit();
    addVectorDocument(new float[] {9, 10, 11, 12});
    this.writer.commit();

    this.reader = DirectoryReader.open(this.directory);
    assertThat(this.reader.leaves()).hasSize(3);
  }

  @After
  public void tearDown() throws IOException {
    this.reader.close();
    this.writer.close();
  }

  @Test
  public void scorer_iteratesInDocOrderWithScores() throws IOException {
    // Only the first and third segments have matches; the middle segment is empty.
    TopDocs topK = twoDocTopDocs();

    DocAndScoreQuery query =
        (DocAndScoreQuery) DocAndScoreQuery.createDocAndScoreQuery(this.reader, topK);
    Weight weight = new IndexSearcher(this.reader).createWeight(query, ScoreMode.COMPLETE, 1.0f);

    LeafReaderContext firstSegment = this.reader.leaves().get(0);
    LeafReaderContext middleSegment = this.reader.leaves().get(1);
    LeafReaderContext lastSegment = this.reader.leaves().get(2);

    assertThat(weight.scorerSupplier(middleSegment)).isNull();

    ScorerSupplier firstSupplier = weight.scorerSupplier(firstSegment);
    DocIdSetIterator firstIterator = firstSupplier.get(1L).iterator();
    assertThat(firstIterator.nextDoc()).isEqualTo(0);
    assertThat(firstIterator.nextDoc()).isEqualTo(DocIdSetIterator.NO_MORE_DOCS);

    ScorerSupplier lastSupplier = weight.scorerSupplier(lastSegment);
    var lastScorer = lastSupplier.get(1L);
    assertThat(lastScorer.iterator().nextDoc()).isEqualTo(0);
    assertThat(lastScorer.score()).isEqualTo(0.9f);
  }

  @Test
  public void explain_matchingAndNonMatchingDocs_reportsCorrectMatchState() throws IOException {
    TopDocs topK = twoDocTopDocs();
    DocAndScoreQuery query =
        (DocAndScoreQuery) DocAndScoreQuery.createDocAndScoreQuery(this.reader, topK);
    Weight weight = new IndexSearcher(this.reader).createWeight(query, ScoreMode.COMPLETE, 1.0f);

    Explanation matchExplanation = weight.explain(this.reader.leaves().get(0), 0);
    assertThat(matchExplanation.isMatch()).isTrue();
    assertThat(matchExplanation.getValue().floatValue()).isEqualTo(0.75f);

    Explanation noMatchExplanation = weight.explain(this.reader.leaves().get(1), 0);
    assertThat(noMatchExplanation.isMatch()).isFalse();
  }

  @Test
  public void findSegmentStarts_emptyMiddleSegment_assignsNextSegmentStart() {
    // docs[] contains one hit in leaf 0 (docBase 0) and one hit in leaf 2 (docBase 2); leaf 1
    // (docBase 1) has no matches and should be assigned the start index of leaf 2's hit.
    int[] docs = {0, 2};

    int[] segmentStarts = DocAndScoreQuery.findSegmentStarts(this.reader.leaves(), docs);

    assertThat(segmentStarts).asList().containsExactly(0, 1, 1, 2).inOrder();
  }

  @Test
  public void equalsAndHashCode_sameReaderAndDocs_areEqual() {
    TopDocs topK1 = twoDocTopDocs();
    TopDocs topK2 = twoDocTopDocs();

    DocAndScoreQuery query1 =
        (DocAndScoreQuery) DocAndScoreQuery.createDocAndScoreQuery(this.reader, topK1);
    DocAndScoreQuery query2 =
        (DocAndScoreQuery) DocAndScoreQuery.createDocAndScoreQuery(this.reader, topK2);

    assertThat(query1).isEqualTo(query2);
    assertThat(query1.hashCode()).isEqualTo(query2.hashCode());
  }

  private TopDocs twoDocTopDocs() {
    ScoreDoc[] scoreDocs = {new ScoreDoc(2, 0.9f), new ScoreDoc(0, 0.75f)};
    return new TopDocs(new TotalHits(2, TotalHits.Relation.EQUAL_TO), scoreDocs);
  }

  private void addVectorDocument(float[] vector) throws IOException {
    Document document = new Document();
    document.add(new KnnFloatVectorField(vectorFieldName, vector));
    this.writer.addDocument(document);
  }
}
