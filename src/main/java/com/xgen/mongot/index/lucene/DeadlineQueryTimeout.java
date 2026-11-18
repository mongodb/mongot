package com.xgen.mongot.index.lucene;

import com.xgen.mongot.index.query.DeadlineExceededException;
import java.util.Optional;
import java.util.function.LongSupplier;
import org.apache.lucene.index.QueryTimeout;

/**
 * A {@link QueryTimeout} that exits when the wall-clock time reaches an absolute deadline. The
 * deadline is expressed as epoch milliseconds, matching the {@code deadlineTimestampMs} field sent
 * by mongod in the vector search command.
 */
public class DeadlineQueryTimeout implements QueryTimeout {

  private final long deadlineMs;
  private final LongSupplier currentTimeMillis;

  public DeadlineQueryTimeout(long deadlineTimestampMs) {
    this(deadlineTimestampMs, System::currentTimeMillis);
  }

  /** Reads the current time from {@code currentTimeMillis}, so a test can control the clock. */
  DeadlineQueryTimeout(long deadlineTimestampMs, LongSupplier currentTimeMillis) {
    this.deadlineMs = deadlineTimestampMs;
    this.currentTimeMillis = currentTimeMillis;
  }

  @Override
  public boolean shouldExit() {
    return this.currentTimeMillis.getAsLong() >= this.deadlineMs;
  }

  public static Optional<QueryTimeout> fromDeadline(Optional<Long> deadlineTimestampMs) {
    return deadlineTimestampMs.map(DeadlineQueryTimeout::new);
  }

  static Optional<QueryTimeout> fromDeadline(
      Optional<Long> deadlineTimestampMs, LongSupplier currentTimeMillis) {
    return deadlineTimestampMs.map(
        deadline -> new DeadlineQueryTimeout(deadline, currentTimeMillis));
  }

  /**
   * Throws {@link DeadlineExceededException} if the given timeout is present and its deadline has
   * already been reached. An empty timeout (no deadline configured) is a no-op.
   */
  public static void throwIfExceeded(Optional<QueryTimeout> timeout) {
    if (timeout.isPresent() && timeout.get().shouldExit()) {
      throw new DeadlineExceededException();
    }
  }
}
