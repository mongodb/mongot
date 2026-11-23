package com.xgen.mongot.circuitbreaker;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.FluentLogger;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.HeapLimitExceededException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.lang.management.ManagementFactory;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * The in-flight queries that the circuit breaker can see, keyed by query id, plus the node-wide
 * total they have reserved against.
 *
 * <p>Ids are assigned here rather than taken from the cursor. A query has to be registered before
 * its cursor exists, because analysis and rewrite run inside cursor creation and that is where the
 * evidenced OOM mechanisms allocate. Keying on the cursor id would leave the registry empty for
 * exactly the phase the checkpoints cover.
 *
 * <p>Whether a query over the limit is refused or only counted is decided at each check from the
 * enforcement flag, so turning enforcement on also covers queries that are already running.
 *
 * <p>Reserve and release lock only the query they act on, so threads of different queries never
 * wait on each other. The lifecycle lock covers registration, deregistration, cursor links and the
 * reset at idle, so the hot path never waits on it.
 */
public final class CircuitBreakerRegistry {

  private static final FluentLogger FLOGGER = FluentLogger.forEnclosingClass();

  /** The minimum query size used when none is configured. */
  public static final long DEFAULT_MIN_QUERY_BYTES = 32L * 1024 * 1024;

  /** The fraction of max heap kept free when no margin is configured. */
  public static final double DEFAULT_CIRCUIT_BREAKER_MARGIN = 0.25;

  private final AtomicLong nextQueryId;

  /** Query id to the query it names, for every query registered and not yet ended. */
  private final Map<Long, TrackedQuery> queryIdToTrackedQuery;

  /** Cursor id to query id, populated once a cursor exists for a query. */
  private final Map<Long, Long> cursorIdToQueryId;

  /** The shared total every query's reservation counts toward. Backed by the gauge. */
  private final AtomicLong totalReservedBytes;

  /** Guards registration, deregistration and the reset at idle. */
  private final ReentrantLock lifecycleLock;

  private final HeapLimitTracker limitTracker;
  private final CircuitBreakerMetrics metrics;

  /** A query holding less than this after a reservation is never refused or cancelled. */
  private final long minQueryBytes;

  /** Off means shadow mode: what would have been refused or cancelled is only counted. */
  private final BooleanSupplier enforcementEnabled;

  CircuitBreakerRegistry(
      HeapLimitTracker limitTracker,
      CircuitBreakerMetrics metrics,
      long minQueryBytes,
      BooleanSupplier enforcementEnabled) {
    this.nextQueryId = new AtomicLong(1);
    this.queryIdToTrackedQuery = new ConcurrentHashMap<>();
    this.cursorIdToQueryId = new ConcurrentHashMap<>();
    this.lifecycleLock = new ReentrantLock();
    this.limitTracker = limitTracker;
    this.metrics = metrics;
    this.minQueryBytes = minQueryBytes;
    this.enforcementEnabled = enforcementEnabled;
    this.totalReservedBytes = metrics.getTotalReservedBytes();
  }

  /**
   * Builds the breaker for this process. The enforcement flag is read at each check, so a flip also
   * covers queries already running; with it off, the breaker runs in shadow mode. The margin and
   * the minimum query size fall back to the defaults when the config has none. A query holding less
   * than the minimum query size is never refused or cancelled.
   */
  public static CircuitBreakerRegistry create(
      BooleanSupplier enforcementEnabled,
      MeterRegistry meterRegistry,
      Optional<Double> marginFraction,
      Optional<Long> minQueryBytes) {
    double margin = marginFraction.orElse(DEFAULT_CIRCUIT_BREAKER_MARGIN);
    CircuitBreakerMetrics metrics = new CircuitBreakerMetrics(meterRegistry);
    HeapLimitTracker limitTracker =
        HeapLimitTracker.create(
            ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getMax(),
            margin,
            metrics.getTotalReservedBytes(),
            metrics);
    return new CircuitBreakerRegistry(
        limitTracker, metrics, minQueryBytes.orElse(DEFAULT_MIN_QUERY_BYTES), enforcementEnabled);
  }

  /**
   * A shadow-only registry with a one byte heap: nothing is refused or cancelled, everything is
   * counted. For builds and tests that did not build the breaker.
   */
  public static CircuitBreakerRegistry createDisabled() {
    CircuitBreakerMetrics metrics = new CircuitBreakerMetrics(new SimpleMeterRegistry());
    HeapLimitTracker tracker =
        new HeapLimitTracker(1L, 0.0, metrics.getTotalReservedBytes(), metrics, 0);
    return new CircuitBreakerRegistry(tracker, metrics, 0, () -> false);
  }

  TrackedQuery register() {
    return register("");
  }

  /** Registers a query at dispatch, naming the index it runs on so logs can identify it. */
  TrackedQuery register(String indexName) {
    this.lifecycleLock.lock();
    try {
      long queryId = this.nextQueryId.getAndIncrement();
      TrackedQuery tracked = new TrackedQuery(queryId, indexName);
      this.queryIdToTrackedQuery.put(queryId, tracked);
      this.metrics.getInFlightQueries().set(this.queryIdToTrackedQuery.size());
      return tracked;
    } finally {
      this.lifecycleLock.unlock();
    }
  }

  /**
   * Links a cursor to the query that created it, so later batches on it count against the same
   * query instead of starting from zero.
   */
  void linkCursor(long queryId, long cursorId) {
    // Under the lifecycle lock so the query cannot be deregistered between the check and the put,
    // which would map the cursor to a query that no longer exists.
    this.lifecycleLock.lock();
    try {
      if (this.queryIdToTrackedQuery.containsKey(queryId)) {
        this.cursorIdToQueryId.put(cursorId, queryId);
        this.metrics.getTrackedCursors().set(this.cursorIdToQueryId.size());
      }
    } finally {
      this.lifecycleLock.unlock();
    }
  }

  /** The query behind a cursor, for a later batch on that cursor. */
  Optional<TrackedQuery> getQueryForCursor(long cursorId) {
    return Optional.ofNullable(this.cursorIdToQueryId.get(cursorId))
        .map(this.queryIdToTrackedQuery::get);
  }

  /** Deregisters a completed query and gives its remaining reservation back to the node. */
  void deregister(long queryId) {
    this.lifecycleLock.lock();
    try {
      this.cursorIdToQueryId.values().removeIf(id -> id == queryId);
      Optional.ofNullable(this.queryIdToTrackedQuery.get(queryId)).ifPresent(this::endQuery);
      this.metrics.getInFlightQueries().set(this.queryIdToTrackedQuery.size());
      this.metrics.getTrackedCursors().set(this.cursorIdToQueryId.size());
      if (this.queryIdToTrackedQuery.isEmpty() && this.totalReservedBytes.get() != 0) {
        // A release was missed somewhere. Reset rather than leaking into every later query, and
        // count it: any correction here is a bug worth finding.
        this.totalReservedBytes.set(0);
        this.metrics.recordReservedBytesCorrected();
      }
    } finally {
      this.lifecycleLock.unlock();
    }
  }

  /**
   * Forgets a cursor on close or kill. The query is deregistered only when this was its last
   * cursor: an intermediate search has separate search and meta cursors, and closing one must not
   * release what the other still holds.
   */
  public void deregisterCursor(long cursorId) {
    // Under the lifecycle lock so a cursor linked concurrently cannot slip between the last cursor
    // check and the deregistration. The lock is reentrant, so deregister can take it again.
    this.lifecycleLock.lock();
    try {
      Optional.ofNullable(this.cursorIdToQueryId.remove(cursorId))
          .filter(queryId -> !this.cursorIdToQueryId.containsValue(queryId))
          .ifPresentOrElse(
              this::deregister,
              () -> this.metrics.getTrackedCursors().set(this.cursorIdToQueryId.size()));
    } finally {
      this.lifecycleLock.unlock();
    }
  }

  Collection<TrackedQuery> getAllInFlight() {
    return this.queryIdToTrackedQuery.values();
  }

  /** The node-wide reserved total. */
  @VisibleForTesting
  long getTotalReservedBytes() {
    return this.totalReservedBytes.get();
  }

  @VisibleForTesting
  int countInFlight() {
    return this.queryIdToTrackedQuery.size();
  }

  /**
   * Adds {@code bytes} to the shared total and to the query's own count, or refuses when the new
   * total would pass the limit.
   *
   * <p>The check and the add are one atomic update of the total, so two queries cannot both pass
   * the check and overcommit the node, and a refused request never shows up in the total.
   */
  void reserve(TrackedQuery tracked, long bytes, AtomicLong sessionBytes) {
    try {
      reserveInner(tracked, bytes, sessionBytes);
    } catch (HeapLimitExceededException e) {
      throw e;
    } catch (RuntimeException e) {
      // Shadow mode has no flag and runs on every cluster, so a bug in the breaker's own code must
      // never fail a query. Only a refusal in enforcing mode may throw.
      this.metrics.recordBreakerError();
    }
  }

  private void reserveInner(TrackedQuery tracked, long bytes, AtomicLong sessionBytes) {
    Check.checkArg(bytes >= 0, "reservation must not be negative");
    // Locking the query makes the small query check and the add one step, so two threads reserving
    // for the same query cannot both pass the check before either adds its bytes.
    synchronized (tracked) {
      reserveLocked(tracked, bytes, sessionBytes);
    }
  }

  private void reserveLocked(TrackedQuery tracked, long bytes, AtomicLong sessionBytes) {
    // A task still running after its query ended, such as a facet segment task after a cancel,
    // must not add bytes that nothing will give back.
    if (hasEnded(tracked)) {
      return;
    }
    boolean small = tracked.isSmallAfter(bytes, this.minQueryBytes);
    // Read the flag before touching any count, so a failing read leaves nothing half recorded.
    boolean admitOverLimit = small || !this.enforcementEnabled.getAsBoolean();
    // The limit already leaves room for untracked heap: it is max heap minus the untracked heap
    // measured at the last GC, minus the margin. So comparing reserved bytes to it is enough.
    long limit = this.limitTracker.getMaxReservationAllowedBytes();
    // Adding only when the bytes fit keeps a refused request out of the total, so a concurrent
    // cancellation check never sees bytes that are about to be refused.
    long before =
        this.totalReservedBytes.getAndUpdate(
            total -> admitOverLimit || total + bytes <= limit ? total + bytes : total);
    boolean overLimit = before + bytes > limit;
    if (overLimit && !admitOverLimit) {
      this.metrics.recordRefused();
      throw new HeapLimitExceededException(buildRefusalMessage(tracked, bytes));
    }
    tracked.reserve(bytes);
    sessionBytes.addAndGet(bytes);
    if (overLimit && !small) {
      this.metrics.recordWouldHaveRefused(bytes);
      this.logWouldHave("refused", tracked, bytes);
    }
  }

  /** Gives {@code bytes} back to the node total, when a block scoped reservation ends. */
  void release(TrackedQuery tracked, long bytes) {
    // Ending the query already gave its whole reservation back. A late release, such as a held
    // result closed after the cursor, would otherwise take bytes from other queries.
    // The check and the release hold the query's lock, which ending the query also takes, so the
    // query cannot end between them and give the same bytes back twice.
    synchronized (tracked) {
      if (hasEnded(tracked)) {
        return;
      }
      releaseTotal(bytes);
      tracked.release(bytes);
    }
  }

  /**
   * Gives {@code bytes} back and takes them off the session's count, so a scope does not release
   * them again when it closes. The count never drops below zero: bytes reserved before a scope
   * opened leave the total here but were never in the scope.
   */
  void release(TrackedQuery tracked, long bytes, AtomicLong sessionBytes) {
    release(tracked, bytes);
    sessionBytes.getAndUpdate(held -> held - Math.min(held, bytes));
  }

  /**
   * Whether the query was deregistered. Callers hold the query's lock, which ending the query also
   * takes, so the answer cannot change before they act on it.
   */
  private boolean hasEnded(TrackedQuery tracked) {
    return !this.queryIdToTrackedQuery.containsKey(tracked.getQueryId());
  }

  /**
   * Removes a query and gives back what it still holds, under the query's lock. Its own count drops
   * to zero too, so a late check on the ended query cannot look like the largest and take the
   * cancellation slot.
   */
  private void endQuery(TrackedQuery tracked) {
    synchronized (tracked) {
      this.queryIdToTrackedQuery.remove(tracked.getQueryId());
      long held = tracked.getReservedBytes();
      releaseTotal(held);
      tracked.release(held);
    }
  }

  /**
   * Records growth whose size was only known after the allocation happened: the geometric slack
   * between the reserved lower bound and the buffer's real capacity. Never refuses, since the
   * memory is already spent when this runs.
   */
  void recordUnreservedGrowth(TrackedQuery tracked, long bytes, AtomicLong sessionBytes) {
    synchronized (tracked) {
      if (hasEnded(tracked)) {
        return;
      }
      this.totalReservedBytes.addAndGet(bytes);
      tracked.reserve(bytes);
      sessionBytes.addAndGet(bytes);
    }
  }

  /**
   * Cancels {@code tracked} when the total reserved on this node is over the limit and this query
   * holds more than any other. Queries under the minimum query size are never cancelled.
   *
   * <p>Any number of threads may call this at once, for the same query or different ones. At most
   * one of them cancels per GC sample: the slot is claimed with an atomic compare and set, so two
   * threads cannot both decide to cancel. Ties cancel nobody, because a tied query does not hold
   * strictly more than the others. Shadow mode applies the same rules with a slot of its own, so
   * the would-have count predicts real cancellations.
   *
   * <p>The once per GC rule exists because a rise in untracked heap can lower the limit below what
   * queries already hold; without it, every check until the next GC would cancel the then-largest
   * query for memory no query controls.
   */
  void cancelIfLargestOverLimit(TrackedQuery tracked) {
    try {
      cancelIfLargestOverLimitInner(tracked);
    } catch (HeapLimitExceededException e) {
      throw e;
    } catch (RuntimeException e) {
      // Same contract as reserve: only a cancellation in enforcing mode may throw.
      this.metrics.recordBreakerError();
    }
  }

  private void cancelIfLargestOverLimitInner(TrackedQuery tracked) {
    // Holding the query's lock, which ending the query also takes, keeps it live from the size
    // check through the claim, so an ended query cannot take the slot with its old size.
    synchronized (tracked) {
      if (!hasEnded(tracked)) {
        cancelIfLargestOverLimitLocked(tracked);
      }
    }
  }

  private void cancelIfLargestOverLimitLocked(TrackedQuery tracked) {
    if (this.totalReservedBytes.get() <= this.limitTracker.getMaxReservationAllowedBytes()) {
      return;
    }
    long mine = tracked.getReservedBytes();
    // Only the largest query may spend the per-GC slot. Claiming first would let a smaller query
    // reach a check, take the slot without cancelling, and block the largest until the next GC.
    if (mine < this.minQueryBytes || !isLargest(tracked, mine)) {
      return;
    }
    boolean enforcing = this.enforcementEnabled.getAsBoolean();
    if (!this.limitTracker.tryClaimCancellationForCurrentGc(!enforcing)) {
      return;
    }
    if (enforcing) {
      this.metrics.recordCancelled();
      throw new HeapLimitExceededException(
          ("query cancelled: running queries hold %d bytes in total (limit %d bytes) and this"
                  + " query holds %d of them; retry, or reduce the query's memory use")
              .formatted(
                  this.totalReservedBytes.get(),
                  this.limitTracker.getMaxReservationAllowedBytes(),
                  mine));
    }
    this.metrics.recordWouldHaveCancelled(mine);
    this.logWouldHave("cancelled", tracked, mine);
  }

  /**
   * Logs one shadow mode event in detail, at most once every 5 seconds per node. The metrics give
   * the counts and sizes; this line identifies one affected query and the node state at that time.
   */
  private void logWouldHave(String action, TrackedQuery tracked, long bytes) {
    FLOGGER.atInfo().atMostEvery(5, TimeUnit.SECONDS).log(
        "Circuit breaker in shadow mode would have %s a query: indexName=%s cursorIds=%s bytes=%d"
            + " queryReservedBytes=%d totalBytes=%d limitBytes=%d untrackedBytes=%d",
        action,
        tracked.getIndexName(),
        cursorIdsOf(tracked.getQueryId()),
        bytes,
        tracked.getReservedBytes(),
        this.totalReservedBytes.get(),
        this.limitTracker.getMaxReservationAllowedBytes(),
        this.metrics.getUntrackedBytes());
  }

  /** The cursors a query owns, empty before its first cursor exists. */
  private List<Long> cursorIdsOf(long queryId) {
    return this.cursorIdToQueryId.entrySet().stream()
        .filter(entry -> entry.getValue() == queryId)
        .map(Map.Entry::getKey)
        .toList();
  }

  private boolean isLargest(TrackedQuery tracked, long mine) {
    for (TrackedQuery other : this.queryIdToTrackedQuery.values()) {
      if (other != tracked && other.getReservedBytes() >= mine) {
        return false;
      }
    }
    return true;
  }

  private String buildRefusalMessage(TrackedQuery tracked, long bytes) {
    long limit = this.limitTracker.getMaxReservationAllowedBytes();
    String cause =
        tracked.getReservedBytes() + bytes > limit
            ? "this query alone would hold %d bytes, above this node's limit of %d bytes;"
                .formatted(tracked.getReservedBytes() + bytes, limit)
            : "running queries hold %d bytes in total (limit %d bytes);"
                .formatted(this.totalReservedBytes.get(), limit);
    return "query refused: "
        + cause
        + " reduce the query's memory use or use a larger tier; a retry may succeed on a node"
        + " with more room";
  }

  private void releaseTotal(long bytes) {
    long after = this.totalReservedBytes.addAndGet(-bytes);
    if (after < 0) {
      // A bug in pairing would otherwise poison the total for every later query.
      this.totalReservedBytes.set(0);
      this.metrics.recordReservedBytesCorrected();
    }
  }
}
