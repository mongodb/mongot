package com.xgen.mongot.config.manager;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import java.util.List;
import java.util.function.Function;
import org.bson.types.ObjectId;

/**
 * A snapshot of the latest definitions the authoritative source holds that this binary could not
 * parse. Distinct from {@link QuarantinedIndexInfos}: an entry here describes the authoritative
 * source's newest copy of the index, not something on disk.
 */
public record IncompatibleLatestIndexInfos(List<IncompatibleLatestIndex> latestIndexes) {

  public static final IncompatibleLatestIndexInfos EMPTY =
      new IncompatibleLatestIndexInfos(ImmutableList.of());

  public static IncompatibleLatestIndexInfos from(IncompatibleIndexes incompatibleIndexes) {
    return new IncompatibleLatestIndexInfos(
        ImmutableList.copyOf(incompatibleIndexes.getLatestIndexes()));
  }

  public boolean isEmpty() {
    return this.latestIndexes.isEmpty();
  }

  public ImmutableSet<ObjectId> indexIds() {
    return this.latestIndexes.stream()
        .map(IncompatibleLatestIndex::indexId)
        .collect(ImmutableSet.toImmutableSet());
  }

  public ImmutableMap<ObjectId, IncompatibleLatestIndex> byIndexId() {
    return this.latestIndexes.stream()
        .collect(
            ImmutableMap.toImmutableMap(
                IncompatibleLatestIndex::indexId, Function.identity(), (a, b) -> a));
  }
}
