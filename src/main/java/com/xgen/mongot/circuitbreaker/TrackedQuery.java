package com.xgen.mongot.circuitbreaker;

import java.util.concurrent.atomic.AtomicLong;

/**
 * One in-flight query the registry counts: its id, the index it runs on, and the bytes it has
 * reserved and not yet given back.
 *
 * <p>Reservations are refused and released through the registry, so the per query count and the
 * node-wide total can never disagree. This class only holds the arithmetic.
 */
public final class TrackedQuery {

  /**
   * Assigned by the registry when the query starts; unique per process, unrelated to cursor IDs.
   */
  private final long queryId;

  /** The index the query runs on, for logs. Empty when the caller did not name one. */
  private final String indexName;

  /** Bytes this query has reserved and not yet released. */
  private final AtomicLong reservedBytes;

  TrackedQuery(long queryId, String indexName) {
    this.queryId = queryId;
    this.indexName = indexName;
    this.reservedBytes = new AtomicLong();
  }

  public long getQueryId() {
    return this.queryId;
  }

  public String getIndexName() {
    return this.indexName;
  }

  /** The bytes this query holds. Never negative, since a stale release could make it so. */
  public long getReservedBytes() {
    return Math.max(0L, this.reservedBytes.get());
  }

  /**
   * Whether this query stays under the minimum query size {@code minQueryBytes} after reserving
   * {@code bytes}. A query under that size is never refused or cancelled, whatever its type.
   */
  public boolean isSmallAfter(long bytes, long minQueryBytes) {
    return getReservedBytes() + bytes < minQueryBytes;
  }

  void reserve(long bytes) {
    this.reservedBytes.addAndGet(bytes);
  }

  void release(long bytes) {
    this.reservedBytes.addAndGet(-bytes);
  }
}
