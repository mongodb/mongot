package com.xgen.mongot.replication.mongodb.common;

import com.xgen.mongot.metrics.MetricsFactory;
import io.micrometer.core.instrument.Tags;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Counts open partition readers by state across every partitioned index on this node. Each state is
 * exported as a {@code partitionReaderStates} gauge tagged with the state, computed when read.
 */
final class PartitionReaderStates {

  enum State {
    /** A fetch is queued or running. */
    ACTIVE,
    /** Not fetching; any fetched batch is waiting to be consumed. */
    IDLE,
    /** Not fetching because the reader is too far ahead of the slowest unfinished reader. */
    PAUSED,
    /** Reached its lifecycle event and will not fetch again. */
    FINISHED
  }

  /** One open reader's current state. Written by the reader and read when the gauges are read. */
  static final class Entry {
    private volatile State state = State.IDLE;

    void set(State state) {
      this.state = state;
    }
  }

  private final Set<Entry> entries = ConcurrentHashMap.newKeySet();

  PartitionReaderStates(MetricsFactory factory) {
    for (State state : State.values()) {
      factory.objectValueGauge(
          "partitionReaderStates",
          this,
          states -> states.count(state),
          Tags.of("state", state.name().toLowerCase(Locale.ROOT)));
    }
  }

  /** Starts counting a reader, initially idle. */
  Entry add() {
    var entry = new Entry();
    this.entries.add(entry);
    return entry;
  }

  /** Stops counting a reader. Repeated calls have no effect. */
  void remove(Entry entry) {
    this.entries.remove(entry);
  }

  private long count(State state) {
    return this.entries.stream().filter(entry -> entry.state == state).count();
  }
}
