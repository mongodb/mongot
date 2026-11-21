package com.xgen.mongot.circuitbreaker;

import com.xgen.mongot.metrics.MetricsFactory;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicLong;

/**
 * What the circuit breaker reports.
 *
 * <p>In shadow mode these counters are the entire product of the feature: they are what turns the
 * starting thresholds into calibrated values.
 */
public final class CircuitBreakerMetrics {

  /** Bytes in one mebibyte (MiB), 1,048,576. */
  private static final double BYTES_PER_MIB = 1024 * 1024;

  /** Histogram buckets for query sizes, from 1 MiB to 1 GiB. */
  private static final double[] SIZE_BUCKETS = {
    BYTES_PER_MIB,
    4 * BYTES_PER_MIB,
    16 * BYTES_PER_MIB,
    64 * BYTES_PER_MIB,
    256 * BYTES_PER_MIB,
    1024 * BYTES_PER_MIB
  };

  private final AtomicLong totalReservedBytes;
  private final Counter refused;
  private final Counter cancelled;

  /**
   * Bytes the query asked for when shadow mode would have refused it, and bytes it held when shadow
   * mode would have cancelled it. Shows how large the affected queries are across nodes; the count
   * of each summary is the number of would-have events.
   */
  private final DistributionSummary wouldHaveRefusedBytes;

  private final DistributionSummary wouldHaveCancelledBytes;
  private final Counter breakerErrors;
  private final Counter reservedBytesCorrected;
  private final AtomicLong inFlightQueries;
  private final AtomicLong trackedCursors;
  private final AtomicLong untrackedBytes;
  private final AtomicLong effectiveLimitBytes;
  private final AtomicLong untrackedHeapSampleCount;

  public CircuitBreakerMetrics(MeterRegistry meterRegistry) {
    MetricsFactory factory = new MetricsFactory("circuitBreaker", meterRegistry);
    this.totalReservedBytes = factory.numGauge("totalReservedBytes");
    this.inFlightQueries = factory.numGauge("inFlightQueries");
    this.trackedCursors = factory.numGauge("trackedCursors");
    this.untrackedBytes = factory.numGauge("untrackedBytes");
    this.effectiveLimitBytes = factory.numGauge("effectiveLimitBytes");
    this.untrackedHeapSampleCount = factory.numGauge("untrackedHeapSampleCount");
    this.refused = factory.counter("refused");
    this.cancelled = factory.counter("cancelled");
    this.wouldHaveRefusedBytes = factory.histogram("wouldHaveRefusedBytes", SIZE_BUCKETS);
    this.wouldHaveCancelledBytes = factory.histogram("wouldHaveCancelledBytes", SIZE_BUCKETS);
    this.breakerErrors = factory.counter("breakerErrors");
    this.reservedBytesCorrected = factory.counter("reservedBytesCorrected");
  }

  /** The node-wide total of reserved bytes, which the registry reads and writes in place. */
  AtomicLong getTotalReservedBytes() {
    return this.totalReservedBytes;
  }

  /** The count of registered running queries, which the registry keeps current. */
  AtomicLong getInFlightQueries() {
    return this.inFlightQueries;
  }

  /** The count of cursors mapped to a running query, which the registry keeps current. */
  AtomicLong getTrackedCursors() {
    return this.trackedCursors;
  }

  /** The last untracked heap sample, for logs. */
  long getUntrackedBytes() {
    return this.untrackedBytes.get();
  }

  void recordRefused() {
    this.refused.increment();
  }

  void recordWouldHaveRefused(long bytes) {
    this.wouldHaveRefusedBytes.record(bytes);
  }

  void recordCancelled() {
    this.cancelled.increment();
  }

  void recordWouldHaveCancelled(long bytes) {
    this.wouldHaveCancelledBytes.record(bytes);
  }

  void recordBreakerError() {
    this.breakerErrors.increment();
  }

  void recordReservedBytesCorrected() {
    this.reservedBytesCorrected.increment();
  }

  void recordUntrackedBytes(long bytes) {
    this.untrackedBytes.set(bytes);
  }

  void recordEffectiveLimitBytes(long bytes) {
    this.effectiveLimitBytes.set(bytes);
  }

  /** How many GC samples the untracked heap window holds. */
  void recordUntrackedHeapSampleCount(int count) {
    this.untrackedHeapSampleCount.set(count);
  }
}
