package com.xgen.mongot.config.manager;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import java.util.List;
import java.util.stream.Stream;
import org.bson.types.ObjectId;

/**
 * A snapshot of the indexes whose config journal entry could not be parsed, kept split by the
 * journal state they were read from because an index can be quarantined in both at once.
 */
public record QuarantinedIndexInfos(
    List<QuarantinedIndex> liveIndexes, List<QuarantinedIndex> stagedIndexes) {

  public static final QuarantinedIndexInfos EMPTY =
      new QuarantinedIndexInfos(ImmutableList.of(), ImmutableList.of());

  public static QuarantinedIndexInfos from(IncompatibleIndexes incompatibleIndexes) {
    return new QuarantinedIndexInfos(
        ImmutableList.copyOf(incompatibleIndexes.getLiveIndexes()),
        ImmutableList.copyOf(incompatibleIndexes.getStagedIndexes()));
  }

  public boolean isEmpty() {
    return this.liveIndexes.isEmpty() && this.stagedIndexes.isEmpty();
  }

  /** The ids of every quarantined index, live and staged alike, deduplicated. */
  public ImmutableSet<ObjectId> indexIds() {
    return Stream.concat(this.liveIndexes.stream(), this.stagedIndexes.stream())
        .map(QuarantinedIndex::indexId)
        .collect(ImmutableSet.toImmutableSet());
  }
}
