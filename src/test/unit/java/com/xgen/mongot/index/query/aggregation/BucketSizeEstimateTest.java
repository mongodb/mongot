package com.xgen.mongot.index.query.aggregation;

import static com.google.common.truth.Truth.assertThat;

import com.xgen.mongot.circuitbreaker.SizeEstimator;
import com.xgen.mongot.index.FacetBucket;
import com.xgen.mongot.util.FieldPath;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.bson.BsonString;
import org.junit.Test;

/**
 * Checks the circuit breaker's bucket size estimates against the measured size of real buckets, so
 * a change to the bucket classes that makes them larger fails here. Lives in this package because
 * the terms bucket constructor is package private.
 */
public class BucketSizeEstimateTest {

  private static final int BUCKETS = 1_000;

  @Test
  public void estimateFacetBucketsBytes_coversMeasuredBuckets() {
    List<FacetBucket> buckets = new ArrayList<>();
    for (int i = 0; i < BUCKETS; i++) {
      buckets.add(new FacetBucket(new BsonString(key(i)), i));
    }

    assertThat(SizeEstimator.estimateFacetBucketsBytes(BUCKETS))
        .isAtLeast(RamUsageTester.ramUsed(buckets));
  }

  @Test
  public void estimateAggregationBucketsBytes_coversMeasuredBuckets() {
    List<TermsAggregationResult.TermsBucket> buckets = new ArrayList<>();
    for (int i = 0; i < BUCKETS; i++) {
      buckets.add(
          new TermsAggregationResult.TermsBucket(
              new BytesRef(key(i)), i, AggregationResults.from(List.of())));
    }
    TermsAggregationResult result =
        new TermsAggregationResult("agg", FieldPath.parse("city"), BUCKETS, buckets);

    assertThat(SizeEstimator.estimateAggregationBucketsBytes(BUCKETS))
        .isAtLeast(RamUsageTester.ramUsed(result));
  }

  /** A 16 character key, the size the estimates assume. */
  private static String key(int i) {
    return String.format("value-%010d", i);
  }
}
