package com.xgen.mongot.circuitbreaker;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.Var;

/**
 * Sizes of the plain arrays operators allocate, for self reporting.
 *
 * <p>An operator that allocates a counting array knows its length at the point of allocation, which
 * is exactly what {@link org.apache.lucene.util.RamUsageEstimator} cannot see once the array is
 * buried inside a larger object graph. These helpers exist so that every reporting site computes
 * the same number the same way, rather than each one open coding a multiplication and disagreeing
 * at the margins.
 *
 * <p>Object and array headers are included because the reported figure is compared against a heap
 * budget, and for the small arrays some sites allocate the header is most of the cost. Object
 * alignment is not modelled: it would add at most a few bytes per array and would make these
 * numbers depend on the JVM's compressed pointer mode, which is not worth the precision.
 */
public final class SizeEstimator {

  /** Object header plus length field, as laid out on a 64 bit JVM with compressed oops. */
  private static final long ARRAY_HEADER_BYTES = 16L;

  /**
   * One {@code FacetBucket} with a 16 character string key, measured with Lucene's {@code
   * RamUsageTester}: the bucket, its {@code BsonString} key, the key's bytes and its list slot, 112
   * bytes in all, rounded up by 8 for headroom. Longer keys cost more.
   */
  private static final long FACET_BUCKET_BYTES = 120L;

  /** The empty list holding facet buckets, measured the same way. */
  private static final long FACET_BUCKETS_LIST_BYTES = 56L;

  /**
   * One terms aggregation bucket with a 16 byte key and no child results, measured with Lucene's
   * {@code RamUsageTester}: the bucket, its {@code BytesRef} key and bytes, its empty child results
   * and its list slot, 136 bytes in all, rounded up by 8 for headroom. Child results and longer
   * keys cost more.
   */
  private static final long AGGREGATION_BUCKET_BYTES = 144L;

  /** An aggregation result with no buckets: the result object, its name, path and bucket list. */
  private static final long AGGREGATION_RESULT_BYTES = 224L;

  private SizeEstimator() {}

  /** Bytes retained by an {@code int[]} of the given length. */
  public static long estimateIntArrayBytes(int length) {
    return ARRAY_HEADER_BYTES + (long) Integer.BYTES * Math.max(0, length);
  }

  /** Bytes retained by a {@code long[]} of the given length. */
  public static long estimateLongArrayBytes(int length) {
    return ARRAY_HEADER_BYTES + (long) Long.BYTES * Math.max(0, length);
  }

  /**
   * Bytes retained by Lucene's {@link org.apache.lucene.internal.hppc.IntIntHashMap} holding {@code
   * entries} live entries.
   *
   * <p>The table is a power-of-two {@code long[]} (key and value per slot) at 50% load or better,
   * so capacity is the smallest power of two at or above twice the entries.
   */
  public static long estimateIntIntHashMapBytes(int entries) {
    int live = Math.max(0, entries);
    @Var long capacity = 1L;
    while (capacity < 2L * live) {
      capacity <<= 1;
    }
    return Math.max(16L, capacity * Long.BYTES);
  }

  /**
   * Bytes retained by a list of built facet buckets, estimated from the bucket count: each bucket
   * holds a facet name reference, a BSON key and a count.
   */
  public static long estimateFacetBucketsBytes(int buckets) {
    return FACET_BUCKETS_LIST_BYTES + FACET_BUCKET_BYTES * Math.max(0, buckets);
  }

  /**
   * Bytes retained by a built aggregation result, estimated from its bucket count: each bucket
   * holds a key, a document count and its child results.
   */
  public static long estimateAggregationBucketsBytes(long buckets) {
    return AGGREGATION_RESULT_BYTES + AGGREGATION_BUCKET_BYTES * Math.max(0, buckets);
  }

  /**
   * Bytes retained by a fixed bitset addressing {@code bits} positions.
   *
   * <p>A bitset of n bits is a {@code long[]} of ceil(n / 64), so a bitset over a segment's doc ids
   * costs an eighth of a byte per document. That sounds negligible until it is one per segment
   * across a wide index.
   */
  @VisibleForTesting
  public static long estimateBitSetBytes(int bits) {
    // In long arithmetic, so a bit count near Integer.MAX_VALUE does not overflow.
    return estimateLongArrayBytes((int) ((Math.max(0L, bits) + Long.SIZE - 1) / Long.SIZE));
  }
}
