package com.xgen.mongot.catalogservice;

import com.xgen.mongot.catalogservice.schema.IndexStatsEntry;
import com.xgen.mongot.index.IndexDetailedStatus;
import com.xgen.mongot.index.IndexInformation;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.server.command.management.definition.common.UserIndexDefinitionMapper;
import java.util.Optional;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;

/** Utility class to map {@link IndexInformation} into {@link IndexStatsEntry} objects. */
public class IndexStatsEntryMapper {

  public static IndexStatsEntry fromIndexInformation(
      IndexInformation indexInfo, ObjectId serverId) {
    return new IndexStatsEntry(
        new IndexStatsEntry.IndexStatsKey(serverId, indexInfo.getDefinition().getIndexId()),
        indexInfo.getDefinition().getType(),
        indexInfo.getMainIndex().map(IndexStatsEntryMapper::fromIndexDetailedStatus),
        indexInfo.getStagedIndex().map(IndexStatsEntryMapper::fromIndexDetailedStatus));
  }

  /** A quarantined slot: FAILED with {@code message}, definition kept, synonym status dropped. */
  public static IndexStatsEntry.DetailedIndexStats quarantined(
      IndexStatsEntry.DetailedIndexStats existing, String message) {
    return new IndexStatsEntry.DetailedIndexStats(
        IndexStatusMapper.toPersisted(IndexStatus.failed(message)),
        existing.definition(),
        existing.userDefinition(),
        Optional.empty());
  }

  private static IndexStatsEntry.DetailedIndexStats fromIndexDetailedStatus(
      IndexDetailedStatus indexDetailedStatus) {
    BsonDocument userDefinition =
        UserIndexDefinitionMapper.toExternal(indexDetailedStatus.definition()).toBson();
    return switch (indexDetailedStatus) {
      case IndexDetailedStatus.Search search ->
          new IndexStatsEntry.DetailedIndexStats(
              IndexStatusMapper.toPersisted(search.indexStatus()),
              search.definition().toBson(),
              Optional.of(userDefinition),
              Optional.of(search.synonymStatusMap()));
      case IndexDetailedStatus.Vector vector ->
          new IndexStatsEntry.DetailedIndexStats(
              IndexStatusMapper.toPersisted(vector.indexStatus()),
              vector.definition().toBson(),
              Optional.of(userDefinition),
              Optional.empty());
    };
  }
}
