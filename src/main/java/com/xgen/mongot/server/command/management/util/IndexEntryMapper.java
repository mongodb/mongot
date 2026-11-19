package com.xgen.mongot.server.command.management.util;

import com.xgen.mongot.catalogservice.IndexStatusMapper;
import com.xgen.mongot.catalogservice.schema.IndexEntry;
import com.xgen.mongot.catalogservice.schema.IndexStatsEntry;
import com.xgen.mongot.catalogservice.schema.IndexStatusP;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.index.status.SynonymStatus;
import com.xgen.mongot.index.synonym.SynonymDetailedStatus;
import com.xgen.mongot.server.command.management.definition.ListSearchIndexesResponseDefinition;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.bson.BsonDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IndexEntryMapper {

  private static final Logger LOG = LoggerFactory.getLogger(IndexEntryMapper.class);
  private static final Long DEFAULT_INDEX_VERSION = 0L;
  private static final Comparator<IndexStatus.StatusCode> INDEX_STATUS_PRIORITY_COMPARATOR =
      Comparator.comparingInt(IndexMapper::toIndexPriority);
  private static final Comparator<SynonymStatus.External> SYNONYM_STATUS_PRIORITY_COMPARATOR =
      Comparator.comparingInt(SynonymStatus.External::getPriority);

  /**
   * Maps an AIC entry and the IndexStatsEntries for each host into an IndexEntry to return by
   * ListSearchIndexes.
   *
   * <p>The definition is never fully parsed, so an entry this binary can't read is listed the same
   * way as one it can. Only the type, definition version and its creation time are read from it,
   * one field at a time, each falling back to its default when missing or invalid; an invalid type
   * is first taken from the per-host stats. Everything else comes from the entry and the stats.
   *
   * @param entry the AIC entry
   * @param customerDef the definition BSON provided by the customer when creating the index
   * @param indexStatsPerServer the IndexStatsEntry for each server in the cluster
   * @param numDocs the number of docs stored in this index
   * @return an IndexEntry object to be returned by ListSearchIndexes
   */
  public static ListSearchIndexesResponseDefinition.IndexEntry toIndexEntry(
      IndexEntry entry,
      BsonDocument customerDef,
      Map<String, IndexStatsEntry> indexStatsPerServer,
      Optional<Long> numDocs) {
    BsonDocument definition = entry.definitionBson();
    Optional<Long> definitionVersion = IndexDefinition.getDefinitionVersionFromBson(definition);
    long latestVersion = definitionVersion.orElse(DEFAULT_INDEX_VERSION);

    Map<String, IndexStatsEntry> readableIndexStatsPerServer =
        omitUnreadableGenerations(indexStatsPerServer);
    return new ListSearchIndexesResponseDefinition.IndexEntry(
        entry.indexId(),
        entry.indexKey().indexName(),
        IndexMapper.toExternalType(
            // First thin-parse catalog raw definition (if missing, defaults to type: search)
            // If that's present but invalid, fallback to type from IndexStatsEntry
            // If there are no entries to take a type from, then fallback to default type: search
            IndexDefinition.getTypeFromBson(definition)
                .or(
                    () ->
                        indexStatsPerServer.values().stream()
                            .map(IndexStatsEntry::type)
                            .findFirst())
                .orElse(IndexDefinition.Type.SEARCH)),
        IndexMapper.toExternalStatus(
            computeConsolidatedIndexStatus(readableIndexStatsPerServer.values(), latestVersion)),
        areAllIndexesQueryable(readableIndexStatsPerServer.values()),
        toDefinitionVersion(
            definitionVersion, IndexDefinition.getDefinitionVersionCreatedAtFromBson(definition)),
        customerDef,
        toHostStatusDetails(readableIndexStatsPerServer, latestVersion),
        computeConsolidatedSynonymStatus(readableIndexStatsPerServer.values()),
        computeConsolidatedSynonymStatusDetails(readableIndexStatsPerServer.values()),
        numDocs);
  }

  /**
   * Keeps an index stats entry in the listSearchIndexes response while any of its generations is
   * readable, omitting unreadable generations individually. A generation is readable when its typed
   * definition parses or a user definition was stored; a host whose present generations are all
   * unreadable is omitted from the response.
   */
  private static Map<String, IndexStatsEntry> omitUnreadableGenerations(
      Map<String, IndexStatsEntry> indexStatsPerServer) {
    Map<String, IndexStatsEntry> readable = new LinkedHashMap<>();
    indexStatsPerServer.forEach(
        (host, entry) -> {
          boolean isMainReadable = isReadable(entry.mainIndex());
          boolean isStageReadable = isReadable(entry.stagedIndex());
          boolean isMainOmitted = entry.mainIndex().isPresent() && !isMainReadable;
          boolean isStageOmitted = entry.stagedIndex().isPresent() && !isStageReadable;

          if (!isMainOmitted && !isStageOmitted) {
            readable.put(host, entry);
            return;
          }
          if (!isMainReadable && !isStageReadable) {
            LOG.atWarn()
                .addKeyValue("host", host)
                .addKeyValue("entry", entry)
                .log(
                    "Omitting host from the listSearchIndexes response: no generation is readable."
                        + " UserDefinition was not present, and the definition could not be"
                        + " parsed.");
            return;
          }
          LOG.atWarn()
              .addKeyValue("host", host)
              .addKeyValue("entry", entry)
              .log(
                  "Omitting unreadable index generation from the listSearchIndexes response."
                      + " UserDefinition was not present, and definition could not be parsed.");
          readable.put(
              host,
              new IndexStatsEntry(
                  entry.key(),
                  entry.type(),
                  isMainReadable ? entry.mainIndex() : Optional.empty(),
                  isStageReadable ? entry.stagedIndex() : Optional.empty()));
        });
    return readable;
  }

  /** Whether the generation's typed definition parses or a user definition was stored. */
  private static boolean isReadable(Optional<IndexStatsEntry.DetailedIndexStats> generation) {
    return generation
        .map(stats -> stats.userDefinition().isPresent() || parses(stats.definition()))
        .orElse(false);
  }

  private static boolean parses(BsonDocument definition) {
    try {
      parseDefinition(definition);
      return true;
    } catch (UnparseableIndexDefinitionException e) {
      return false;
    }
  }

  /**
   * Converts the IndexStatsEntries to a per-host status details showing the state of main and
   * staged indexes on each host in the cluster.
   */
  private static List<ListSearchIndexesResponseDefinition.HostStatusDetail> toHostStatusDetails(
      Map<String, IndexStatsEntry> indexStatsPerServer, long latestVersion) {
    return indexStatsPerServer.entrySet().stream()
        .map(
            entry ->
                new ListSearchIndexesResponseDefinition.HostStatusDetail(
                    entry.getKey(),
                    IndexMapper.toExternalStatus(
                        computeStatusForIndexStatsEntry(entry.getValue(), latestVersion)),
                    isIndexQueryable(entry.getValue()),
                    entry.getValue().mainIndex().map(IndexEntryMapper::toHostIndexStatusDetail),
                    entry.getValue().stagedIndex().map(IndexEntryMapper::toHostIndexStatusDetail)))
        .toList();
  }

  /**
   * Converts the DetailedIndexStats object which is how we represent indexes in the IndexStatsEntry
   * into an HostIndexStatusDetail which is how it's represented by ListSearchIndexes.
   */
  private static ListSearchIndexesResponseDefinition.HostIndexStatusDetail toHostIndexStatusDetail(
      IndexStatsEntry.DetailedIndexStats detailedIndexStats) {
    // Reads statusCode/message directly off the persisted IndexStatusP rather than reconstructing
    // a full (validated) IndexStatus, which this response only ever needed statusCode/message from.
    IndexStatus.StatusCode statusCode =
        IndexStatusMapper.fromPersisted(detailedIndexStats.status().statusCode());
    // Prefer the persisted user definition, which stays readable when the typed one cannot be
    // parsed.
    BsonDocument definition =
        detailedIndexStats
            .userDefinition()
            .orElseGet(
                () ->
                    IndexMapper.toExternal(parseDefinition(detailedIndexStats.definition()))
                        .toBson());
    return new ListSearchIndexesResponseDefinition.HostIndexStatusDetail(
        IndexMapper.toExternalStatus(statusCode),
        IndexStatus.canServiceQueries(statusCode),
        computeSynonymStatus(detailedIndexStats).map(IndexMapper::toExternalSynonymStatus),
        toSynonymStatusDetails(detailedIndexStats),
        toDefinitionVersion(
            IndexDefinition.getDefinitionVersionFromBson(detailedIndexStats.definition()),
            IndexDefinition.getDefinitionVersionCreatedAtFromBson(detailedIndexStats.definition())),
        definition,
        detailedIndexStats.status().message());
  }

  /** Generates the DefinitionVersion object. */
  private static ListSearchIndexesResponseDefinition.DefinitionVersion toDefinitionVersion(
      Optional<Long> definitionVersion, Optional<Instant> definitionVersionCreatedAt) {
    return new ListSearchIndexesResponseDefinition.DefinitionVersion(
        Math.toIntExact(
            definitionVersion
                // Versions are ints on the wire; an out-of-range value is treated as unknown.
                .filter(version -> version >= Integer.MIN_VALUE && version <= Integer.MAX_VALUE)
                .orElse(DEFAULT_INDEX_VERSION)),
        definitionVersionCreatedAt.orElse(Instant.now()));
  }

  /**
   * Looks at the status code for each IndexStatsEntry and computes a consolidated status based on
   * the highest priority status across all IndexStatsEntries.
   */
  private static IndexStatus.StatusCode computeConsolidatedIndexStatus(
      Collection<IndexStatsEntry> indexStatsEntries, long latestVersion) {
    // TODO(CLOUDP-381175): handle actively deleting indexes

    // IndexStatsEntries don't yet exist for the given index
    if (indexStatsEntries.isEmpty()) {
      return IndexStatus.StatusCode.UNKNOWN;
    }

    return indexStatsEntries.stream()
        .map(i -> computeStatusForIndexStatsEntry(i, latestVersion))
        .max(INDEX_STATUS_PRIORITY_COMPARATOR)
        .orElseThrow(() -> new IllegalStateException("Expected at least one status"));
  }

  /**
   * Considers the main and staged indexes for an IndexStatusEntry to compute the index's status.
   */
  private static IndexStatus.StatusCode computeStatusForIndexStatsEntry(
      IndexStatsEntry entry, long latestVersion) {
    if (entry.mainIndex().isEmpty()) {
      return IndexStatus.StatusCode.UNKNOWN;
    }

    IndexStatus.StatusCode mainIndexStatus =
        IndexStatusMapper.fromPersisted(entry.mainIndex().get().status().statusCode());
    IndexStatus.StatusCode stagedIndexStatus =
        entry
            .stagedIndex()
            .map(IndexStatsEntry.DetailedIndexStats::status)
            .map(IndexStatusP::statusCode)
            .map(IndexStatusMapper::fromPersisted)
            .orElse(IndexStatus.StatusCode.DOES_NOT_EXIST);

    boolean isMainIndexLatestVersion = definitionVersion(entry.mainIndex()) == latestVersion;
    boolean isStagedIndexLatestVersion =
        entry.stagedIndex().isPresent() && definitionVersion(entry.stagedIndex()) == latestVersion;

    return IndexMapper.calculateStatus(
        mainIndexStatus, stagedIndexStatus, isMainIndexLatestVersion, isStagedIndexLatestVersion);
  }

  /**
   * The generation's definition version, or the default when the generation or version is absent.
   */
  private static long definitionVersion(Optional<IndexStatsEntry.DetailedIndexStats> generation) {
    return generation
        .flatMap(stats -> IndexDefinition.getDefinitionVersionFromBson(stats.definition()))
        .orElse(DEFAULT_INDEX_VERSION);
  }

  /**
   * Checks that all hosts have queryable main indexes (excluding hosts where the index does not
   * exist).
   */
  private static boolean areAllIndexesQueryable(Collection<IndexStatsEntry> indexStatsEntries) {

    List<IndexStatsEntry> existingIndexes =
        indexStatsEntries.stream()
            .filter(
                i ->
                    i.mainIndex().isPresent()
                        && IndexStatusMapper.fromPersisted(
                                i.mainIndex().get().status().statusCode())
                            != IndexStatus.StatusCode.DOES_NOT_EXIST)
            .toList();

    return !existingIndexes.isEmpty()
        && existingIndexes.stream().allMatch(IndexEntryMapper::isIndexQueryable);
  }

  /** Checks that a given index is queryable. */
  private static boolean isIndexQueryable(IndexStatsEntry indexStatsEntry) {
    return indexStatsEntry.mainIndex().isPresent()
        && IndexStatus.canServiceQueries(
            IndexStatusMapper.fromPersisted(
                indexStatsEntry.mainIndex().get().status().statusCode()));
  }

  /**
   * Looks at the synonym status for each synonym on each IndexStatsEntry and computes a
   * consolidated status based on the highest priority status across all indexes and synonyms.
   */
  private static Optional<String> computeConsolidatedSynonymStatus(
      Collection<IndexStatsEntry> indexStatsEntries) {
    List<SynonymStatus.External> statuses =
        indexStatsEntries.stream()
            .map(IndexStatsEntry::mainIndex)
            .flatMap(Optional::stream)
            .flatMap(mainIndex -> computeSynonymStatus(mainIndex).stream())
            .toList();

    return findHighestPrioritySynonymStatus(statuses).map(IndexMapper::toExternalSynonymStatus);
  }

  /**
   * Computes consolidated synonym status details across all hosts. For each synonym mapping,
   * selects the status from the host instance with the highest priority status.
   */
  private static Optional<List<ListSearchIndexesResponseDefinition.SynonymMappingStatusDetail>>
      computeConsolidatedSynonymStatusDetails(Collection<IndexStatsEntry> indexStatsEntries) {

    List<IndexStatsEntry.DetailedIndexStats> mainIndexes =
        indexStatsEntries.stream()
            .map(IndexStatsEntry::mainIndex)
            .flatMap(Optional::stream)
            .toList();

    List<Map<String /* synonymName */, SynonymDetailedStatus>> synonymMaps =
        mainIndexes.stream()
            .map(IndexStatsEntry.DetailedIndexStats::synonymDetailedStatusMap)
            .flatMap(Optional::stream)
            .toList();

    Map<String /* synonymName */, List<SynonymDetailedStatus>> detailsPerSynonym =
        synonymMaps.stream()
            .flatMap(synonymMap -> synonymMap.entrySet().stream())
            .collect(
                Collectors.groupingBy(
                    Map.Entry::getKey,
                    Collectors.mapping(Map.Entry::getValue, Collectors.toList())));

    if (detailsPerSynonym.isEmpty()) {
      return Optional.empty();
    }

    return Optional.of(
        detailsPerSynonym.entrySet().stream()
            .sorted(Map.Entry.comparingByKey())
            .map(entry -> computeSynonymStatusDetailAcrossHosts(entry.getValue()))
            .toList());
  }

  /**
   * Given multiple instances of the same synonym across different hosts, returns the detailed
   * status from the instance with the highest priority status
   */
  private static ListSearchIndexesResponseDefinition.SynonymMappingStatusDetail
      computeSynonymStatusDetailAcrossHosts(List<SynonymDetailedStatus> synonymStatuses) {
    Check.argNotEmpty(synonymStatuses, "synonymStatuses");

    List<SynonymStatus.External> externalStatuses =
        synonymStatuses.stream().map(s -> SynonymStatus.toExternal(s.statusCode())).toList();

    SynonymStatus.External highestPriorityStatus =
        findHighestPrioritySynonymStatus(externalStatuses)
            .orElseThrow(() -> new IllegalStateException("Expected at least one synonym status"));

    SynonymDetailedStatus detailedStatus =
        synonymStatuses.stream()
            .filter(s -> SynonymStatus.toExternal(s.statusCode()).equals(highestPriorityStatus))
            .findFirst()
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "Expected at least one synonym detailed status with "
                            + "highest priority status"));

    return new ListSearchIndexesResponseDefinition.SynonymMappingStatusDetail(
        IndexMapper.toExternalSynonymStatus(highestPriorityStatus),
        synonymStatuses.stream().allMatch(s -> s.statusCode().isReady()),
        detailedStatus.message());
  }

  /**
   * Computes the overall synonym status for a single index by finding the highest priority status
   * among all synonym mappings in that index.
   */
  private static Optional<SynonymStatus.External> computeSynonymStatus(
      IndexStatsEntry.DetailedIndexStats detailedIndexStats) {
    Optional<Map<String, SynonymDetailedStatus>> synonymMap =
        detailedIndexStats.synonymDetailedStatusMap();
    if (synonymMap.isEmpty() || synonymMap.get().isEmpty()) {
      return Optional.empty();
    }

    List<SynonymStatus.External> externalStatuses =
        synonymMap.get().values().stream()
            .map(s -> SynonymStatus.toExternal(s.statusCode()))
            .toList();
    return findHighestPrioritySynonymStatus(externalStatuses);
  }

  /** Parses the opaque persisted definition at the point of use. */
  private static IndexDefinition parseDefinition(BsonDocument definition) {
    try (var parser = BsonDocumentParser.fromRoot(definition).allowUnknownFields(true).build()) {
      return IndexDefinition.fromBson(parser);
    } catch (BsonParseException e) {
      throw new UnparseableIndexDefinitionException(e);
    }
  }

  /** Finds the synonym status with the highest priority from a collection of statuses. */
  private static Optional<SynonymStatus.External> findHighestPrioritySynonymStatus(
      Collection<SynonymStatus.External> statuses) {
    if (statuses.isEmpty()) {
      return Optional.empty();
    }
    return statuses.stream().max(SYNONYM_STATUS_PRIORITY_COMPARATOR);
  }

  /**
   * Converts each SynonymMapping for the IndexStatsEntry into a SynonymMappingStatusDetail for the
   * ListSearchIndexes response.
   */
  private static Optional<List<ListSearchIndexesResponseDefinition.SynonymMappingStatusDetail>>
      toSynonymStatusDetails(IndexStatsEntry.DetailedIndexStats indexStats) {
    return indexStats
        .synonymDetailedStatusMap()
        .map(
            i ->
                i.values().stream()
                    .map(
                        s ->
                            new ListSearchIndexesResponseDefinition.SynonymMappingStatusDetail(
                                IndexMapper.toExternalSynonymStatus(
                                    SynonymStatus.toExternal(s.statusCode())),
                                s.statusCode().isReady(),
                                s.message()))
                    .toList())
        // if the list is empty return an empty optional
        .filter(list -> !list.isEmpty());
  }
}
