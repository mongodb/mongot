package com.xgen.mongot.index;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * Remembers, in memory only, when a change stream UPDATE event was last converted to a DELETE
 * because its full document could not be looked up.
 *
 * <p>The server resolves {@code updateLookup} by collection name when the event is read, so after a
 * collection rename every update that mongot has not read yet arrives without a full document. The
 * replication manager uses this to tell whether such events were seen shortly before a rename.
 *
 * <p>The state is not persisted: it is lost when mongot restarts. Thread-safe.
 */
public class UpdateToDeleteConversionTracker {

  private final LongSupplier nanoClock;
  private final AtomicReference<OptionalLong> lastConversionNanos =
      new AtomicReference<>(OptionalLong.empty());

  public UpdateToDeleteConversionTracker() {
    this(System::nanoTime);
  }

  /** The clock must be monotonic and return nanoseconds, like {@link System#nanoTime()}. */
  UpdateToDeleteConversionTracker(LongSupplier nanoClock) {
    this.nanoClock = nanoClock;
  }

  /** Records that a conversion happened now. */
  public void recordConversion() {
    this.lastConversionNanos.set(OptionalLong.of(this.nanoClock.getAsLong()));
  }

  /** Returns true if a conversion was recorded within the given window ending now. */
  public boolean hasConversionWithin(Duration window) {
    OptionalLong last = this.lastConversionNanos.get();
    return last.isPresent() && this.nanoClock.getAsLong() - last.getAsLong() <= window.toNanos();
  }
}
