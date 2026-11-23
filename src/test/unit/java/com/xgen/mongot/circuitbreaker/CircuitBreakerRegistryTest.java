package com.xgen.mongot.circuitbreaker;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.util.HeapLimitExceededException;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class CircuitBreakerRegistryTest {

  private static final long MIB = 1024L * 1024L;

  private final CircuitBreakerMetrics metrics =
      new CircuitBreakerMetrics(new SimpleMeterRegistry());

  /** A 100 MiB heap with no margin, so the limit is 100 MiB until a test moves it. */
  private final HeapLimitTracker tracker =
      new HeapLimitTracker(100 * MIB, 0.0, this.metrics.getTotalReservedBytes(), this.metrics, 0);

  private final AtomicBoolean enforcing = new AtomicBoolean(true);
  private final CircuitBreakerRegistry registry =
      new CircuitBreakerRegistry(this.tracker, this.metrics, 0, this.enforcing::get);

  @Test
  public void reserve_belowUpperThreshold_accumulatesTheTotal() {
    TrackedQuery tracked = this.registry.register();

    this.registry.reserve(tracked, 50 * MIB, new AtomicLong());

    assertThat(tracked.getReservedBytes()).isEqualTo(50 * MIB);
  }

  @Test
  public void reserve_overLimit_alone_refusesAndRollsBack() {
    TrackedQuery tracked = this.registry.register();

    assertThrows(
        HeapLimitExceededException.class,
        () -> this.registry.reserve(tracked, 110 * MIB, new AtomicLong()));

    assertThat(tracked.getReservedBytes()).isEqualTo(0);
    assertThat(totalBytes()).isEqualTo(0);
  }

  @Test
  public void reserve_overLimit_together_refusesTheLastArrival() {
    TrackedQuery first = this.registry.register();
    TrackedQuery second = this.registry.register();

    this.registry.reserve(first, 60 * MIB, new AtomicLong());

    assertThrows(
        HeapLimitExceededException.class,
        () -> this.registry.reserve(second, 55 * MIB, new AtomicLong()));

    assertThat(first.getReservedBytes()).isEqualTo(60 * MIB);
    assertThat(second.getReservedBytes()).isEqualTo(0);
    assertThat(totalBytes()).isEqualTo(60 * MIB);
  }

  @Test
  public void reserve_overLimit_inShadow_countsWithoutThrowing() {
    this.enforcing.set(false);
    TrackedQuery tracked = this.registry.register();

    this.registry.reserve(tracked, 110 * MIB, new AtomicLong());

    assertThat(tracked.getReservedBytes()).isEqualTo(110 * MIB);
    assertThat(totalBytes()).isEqualTo(110 * MIB);
  }

  @Test
  public void cancelIfLargestOverLimit_belowLimit_cancelsNobody() {
    TrackedQuery tracked = this.registry.register();

    this.registry.reserve(tracked, 99 * MIB, new AtomicLong());

    this.registry.cancelIfLargestOverLimit(tracked);
  }

  /** Untracked growth lowers the limit below what queries already hold. */
  @Test
  public void gcSample_thatRaisesUntrackedLowersTheLimit() {
    this.registry.reserve(this.registry.register(), 85 * MIB, new AtomicLong());

    this.tracker.updateLimitFromGc(110 * MIB);

    assertThat(totalBytes() > limitBytes()).isTrue();
  }

  /**
   * A smaller query reaching a checkpoint first must not spend the per-GC slot, or the largest
   * query could not be cancelled until the next GC.
   */
  @Test
  public void cancelIfLargestOverLimit_smallerQueryFirst_leavesTheSlotForTheLargest() {
    TrackedQuery large = this.registry.register();
    TrackedQuery small = this.registry.register();
    this.registry.reserve(large, 60 * MIB, new AtomicLong());
    this.registry.reserve(small, 25 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    this.registry.cancelIfLargestOverLimit(small);

    assertThrows(
        HeapLimitExceededException.class, () -> this.registry.cancelIfLargestOverLimit(large));
  }

  /** Two large queries in one GC window: one is cancelled, the other is refused if it grows. */
  @Test
  public void twoLargeQueries_secondIsRefusedAtItsNextReservation() {
    TrackedQuery first = this.registry.register();
    TrackedQuery second = this.registry.register();
    this.registry.reserve(first, 45 * MIB, new AtomicLong());
    this.registry.reserve(second, 40 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    assertThrows(
        HeapLimitExceededException.class, () -> this.registry.cancelIfLargestOverLimit(first));
    this.registry.deregister(first.getQueryId());

    long room = limitBytes() - totalBytes();
    assertThrows(
        HeapLimitExceededException.class,
        () -> this.registry.reserve(second, Math.max(1, room + 1), new AtomicLong()));
    assertThat(second.getReservedBytes()).isEqualTo(40 * MIB);
  }

  /** At most one query is cancelled per GC, so a low limit cannot cancel every running query. */
  @Test
  public void cancelIfLargestOverLimit_cancelsAtMostOncePerGcSample() {
    TrackedQuery large = this.registry.register();
    TrackedQuery small = this.registry.register();
    this.registry.reserve(large, 60 * MIB, new AtomicLong());
    this.registry.reserve(small, 25 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    assertThrows(
        HeapLimitExceededException.class, () -> this.registry.cancelIfLargestOverLimit(large));
    this.registry.cancelIfLargestOverLimit(small);

    assertThat(small.getReservedBytes()).isEqualTo(25 * MIB);
  }

  @Test
  public void cancelIfLargestOverLimit_overLimit_cancelsOnlyTheLargest() {
    TrackedQuery large = this.registry.register();
    TrackedQuery small = this.registry.register();
    this.registry.reserve(large, 60 * MIB, new AtomicLong());
    this.registry.reserve(small, 25 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    assertThrows(
        HeapLimitExceededException.class, () -> this.registry.cancelIfLargestOverLimit(large));
  }

  @Test
  public void cancelIfLargestOverLimit_overLimit_sparesTheSmallQuery() {
    TrackedQuery large = this.registry.register();
    TrackedQuery small = this.registry.register();
    this.registry.reserve(large, 60 * MIB, new AtomicLong());
    this.registry.reserve(small, 25 * MIB, new AtomicLong());

    this.registry.cancelIfLargestOverLimit(small);
  }

  @Test
  public void cancelIfLargestOverLimit_overLimit_inShadow_countsWithoutThrowing() {
    this.enforcing.set(false);
    TrackedQuery tracked = this.registry.register();
    this.registry.reserve(tracked, 85 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    this.registry.cancelIfLargestOverLimit(tracked);
  }

  @Test
  public void deregister_givesTheReservationBackToTheTotal() {
    TrackedQuery tracked = this.registry.register();
    this.registry.reserve(tracked, 60 * MIB, new AtomicLong());

    this.registry.deregister(tracked.getQueryId());

    assertThat(totalBytes()).isEqualTo(0);
    assertThat(this.registry.countInFlight()).isEqualTo(0);
  }

  @Test
  public void linkCursor_linksTheCursorSoLaterBatchesFindTheSameQuery() {
    TrackedQuery tracked = this.registry.register();

    this.registry.linkCursor(tracked.getQueryId(), 7L);

    assertThat(this.registry.getQueryForCursor(7L)).hasValue(tracked);
  }

  @Test
  public void deregisterCursor_releasesTheLinkedQuery() {
    TrackedQuery tracked = this.registry.register();
    this.registry.reserve(tracked, 60 * MIB, new AtomicLong());
    this.registry.linkCursor(tracked.getQueryId(), 7L);

    this.registry.deregisterCursor(7L);

    assertThat(totalBytes()).isEqualTo(0);
    assertThat(this.registry.getQueryForCursor(7L)).isEmpty();
  }

  /** Ties cancel nobody: neither query holds strictly more than the other. */
  @Test
  public void cancelIfLargestOverLimit_tiedLargest_cancelsNobody() {
    TrackedQuery first = this.registry.register();
    TrackedQuery second = this.registry.register();
    this.registry.reserve(first, 40 * MIB, new AtomicLong());
    this.registry.reserve(second, 40 * MIB, new AtomicLong());
    this.tracker.updateLimitFromGc(110 * MIB);

    this.registry.cancelIfLargestOverLimit(first);
    this.registry.cancelIfLargestOverLimit(second);
  }

  /** Shadow mode counts only what enforcing mode would do: the largest, once per GC sample. */
  @Test
  public void cancelIfLargestOverLimit_inShadow_countsOnlyTheLargestOncePerGc() {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    CircuitBreakerMetrics metrics = new CircuitBreakerMetrics(meters);
    HeapLimitTracker tracker =
        new HeapLimitTracker(100 * MIB, 0.0, metrics.getTotalReservedBytes(), metrics, 0);
    CircuitBreakerRegistry shadow = new CircuitBreakerRegistry(tracker, metrics, 0, () -> false);
    TrackedQuery large = shadow.register();
    TrackedQuery small = shadow.register();
    shadow.reserve(large, 60 * MIB, new AtomicLong());
    shadow.reserve(small, 25 * MIB, new AtomicLong());
    tracker.updateLimitFromGc(110 * MIB);

    shadow.cancelIfLargestOverLimit(small);
    shadow.cancelIfLargestOverLimit(large);
    shadow.cancelIfLargestOverLimit(large);

    assertThat(wouldHaveCancelledCount(meters)).isEqualTo(1);
  }

  /** A query under the minimum query size is neither refused nor cancelled. */
  @Test
  public void reserve_underMinimumQuerySize_isNeverRefusedOrCancelled() {
    CircuitBreakerMetrics metrics = new CircuitBreakerMetrics(new SimpleMeterRegistry());
    HeapLimitTracker tracker =
        new HeapLimitTracker(100 * MIB, 0.0, metrics.getTotalReservedBytes(), metrics, 0);
    CircuitBreakerRegistry withMinimum =
        new CircuitBreakerRegistry(tracker, metrics, 32 * MIB, () -> true);
    TrackedQuery large = withMinimum.register();
    TrackedQuery small = withMinimum.register();
    withMinimum.reserve(large, 95 * MIB, new AtomicLong());

    withMinimum.reserve(small, 20 * MIB, new AtomicLong());
    tracker.updateLimitFromGc(110 * MIB);
    withMinimum.cancelIfLargestOverLimit(small);

    assertThat(small.getReservedBytes()).isEqualTo(20 * MIB);
  }

  /** An intermediate search has two cursors; closing one keeps what the other still holds. */
  @Test
  public void deregisterCursor_withAnotherCursorOpen_keepsTheQuery() {
    TrackedQuery tracked = this.registry.register();
    this.registry.reserve(tracked, 60 * MIB, new AtomicLong());
    this.registry.linkCursor(tracked.getQueryId(), 7L);
    this.registry.linkCursor(tracked.getQueryId(), 8L);

    this.registry.deregisterCursor(7L);

    assertThat(this.registry.getQueryForCursor(8L)).hasValue(tracked);
    assertThat(totalBytes()).isEqualTo(60 * MIB);

    this.registry.deregisterCursor(8L);

    assertThat(totalBytes()).isEqualTo(0);
  }

  /** A release after the query ended must not take bytes from the queries still running. */
  @Test
  public void cancelIfLargestOverLimit_lateCheckOnAnEndedQuery_leavesTheSlotForTheLargestLive() {
    TrackedQuery live = this.registry.register();
    TrackedQuery ended = this.registry.register();
    this.registry.reserve(live, 40 * MIB, new AtomicLong());
    this.registry.reserve(ended, 50 * MIB, new AtomicLong());
    this.registry.deregister(ended.getQueryId());
    this.tracker.updateLimitFromGc(110 * MIB);

    this.registry.cancelIfLargestOverLimit(ended);

    assertThrows(
        HeapLimitExceededException.class, () -> this.registry.cancelIfLargestOverLimit(live));
  }

  /** A check that runs while a request is being refused must not see the refused bytes. */
  @Test
  public void cancelIfLargestOverLimit_duringARefusal_cancelsNobody() {
    AtomicReference<Runnable> onFlagRead = new AtomicReference<>(() -> {});
    CircuitBreakerRegistry registry =
        new CircuitBreakerRegistry(
            this.tracker,
            this.metrics,
            0,
            () -> {
              onFlagRead.get().run();
              return true;
            });
    TrackedQuery holder = registry.register();
    TrackedQuery requester = registry.register();
    registry.reserve(holder, 60 * MIB, new AtomicLong());
    onFlagRead.set(() -> registry.cancelIfLargestOverLimit(holder));

    HeapLimitExceededException refused =
        assertThrows(
            HeapLimitExceededException.class,
            () -> registry.reserve(requester, 50 * MIB, new AtomicLong()));

    assertThat(refused).hasMessageThat().startsWith("query refused");
    assertThat(registry.getTotalReservedBytes()).isEqualTo(60 * MIB);
  }

  /** A failing flag read lets the query go on without leaving any count half updated. */
  @Test
  public void reserve_flagReadFails_keepsTheSessionAndTheTotalInStep() {
    CircuitBreakerRegistry registry =
        new CircuitBreakerRegistry(
            this.tracker,
            this.metrics,
            0,
            () -> {
              throw new IllegalStateException("flag read failed");
            });
    TrackedQuery tracked = registry.register();
    AtomicLong sessionBytes = new AtomicLong();

    registry.reserve(tracked, 110 * MIB, sessionBytes);

    assertThat(registry.getTotalReservedBytes()).isEqualTo(sessionBytes.get());
    assertThat(tracked.getReservedBytes()).isEqualTo(sessionBytes.get());
  }

  @Test
  public void reserve_afterTheQueryEnded_addsNothingToTheTotal() {
    TrackedQuery ended = this.registry.register();
    this.registry.deregister(ended.getQueryId());

    this.registry.reserve(ended, 10 * MIB, new AtomicLong());
    this.registry.recordUnreservedGrowth(ended, 5 * MIB, new AtomicLong());

    assertThat(totalBytes()).isEqualTo(0);
  }

  @Test
  public void release_racingDeregister_givesTheBytesBackOnce() throws Exception {
    TrackedQuery survivor = this.registry.register();
    this.registry.reserve(survivor, 20 * MIB, new AtomicLong());

    for (int i = 0; i < 1_000; i++) {
      TrackedQuery ending = this.registry.register();
      this.registry.reserve(ending, 10 * MIB, new AtomicLong());
      Thread releaser = new Thread(() -> this.registry.release(ending, 10 * MIB));
      releaser.start();
      this.registry.deregister(ending.getQueryId());
      releaser.join();

      assertThat(totalBytes()).isEqualTo(20 * MIB);
    }
  }

  @Test
  public void release_afterTheQueryEnded_takesNothingFromOthers() {
    TrackedQuery ended = this.registry.register();
    TrackedQuery running = this.registry.register();
    this.registry.reserve(ended, 10 * MIB, new AtomicLong());
    this.registry.reserve(running, 20 * MIB, new AtomicLong());
    this.registry.deregister(ended.getQueryId());

    this.registry.release(ended, 10 * MIB);

    assertThat(totalBytes()).isEqualTo(20 * MIB);
  }

  /** Turning enforcement on also covers a query that started in shadow mode. */
  @Test
  public void reserve_enforcementTurnedOnMidQuery_refusesTheNextReservation() {
    this.enforcing.set(false);
    TrackedQuery tracked = this.registry.register();
    this.registry.reserve(tracked, 60 * MIB, new AtomicLong());

    this.enforcing.set(true);

    assertThrows(
        HeapLimitExceededException.class,
        () -> this.registry.reserve(tracked, 50 * MIB, new AtomicLong()));
    assertThat(tracked.getReservedBytes()).isEqualTo(60 * MIB);
  }

  private static double wouldHaveCancelledCount(SimpleMeterRegistry meters) {
    return meters.getMeters().stream()
        .filter(meter -> meter.getId().getName().endsWith("wouldHaveCancelledBytes"))
        .map(DistributionSummary.class::cast)
        .findFirst()
        .orElseThrow()
        .count();
  }

  private long totalBytes() {
    return this.registry.getTotalReservedBytes();
  }

  private long limitBytes() {
    return this.tracker.getMaxReservationAllowedBytes();
  }

  @Test
  public void reserve_overLimit_inShadow_recordsTheRequestedSize() {
    SimpleMeterRegistry meters = new SimpleMeterRegistry();
    CircuitBreakerMetrics metrics = new CircuitBreakerMetrics(meters);
    CircuitBreakerRegistry shadowRegistry =
        new CircuitBreakerRegistry(
            new HeapLimitTracker(100 * MIB, 0.0, metrics.getTotalReservedBytes(), metrics, 0),
            metrics,
            0,
            () -> false);
    TrackedQuery tracked = shadowRegistry.register("facets");

    shadowRegistry.reserve(tracked, 110 * MIB, new AtomicLong());

    DistributionSummary sizes =
        meters.getMeters().stream()
            .filter(meter -> meter.getId().getName().endsWith("wouldHaveRefusedBytes"))
            .map(DistributionSummary.class::cast)
            .findFirst()
            .orElseThrow();
    assertThat(sizes.count()).isEqualTo(1);
    assertThat(sizes.totalAmount()).isEqualTo((double) (110 * MIB));
    assertThat(tracked.getIndexName()).isEqualTo("facets");
  }
}
