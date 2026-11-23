package com.xgen.mongot.config.provider.community;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.Var;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.IndexStatsEntryMapper;
import com.xgen.mongot.catalogservice.IndexStatusMapper;
import com.xgen.mongot.catalogservice.MetadataService;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.catalogservice.TopologyMismatchException;
import com.xgen.mongot.catalogservice.schema.IndexStatsEntry;
import com.xgen.mongot.catalogservice.schema.IndexStatusP;
import com.xgen.mongot.catalogservice.schema.ServerStateEntry;
import com.xgen.mongot.config.manager.CachedIndexInfoProvider;
import com.xgen.mongot.config.manager.IncompatibleLatestIndex;
import com.xgen.mongot.config.manager.IncompatibleLatestIndexInfos;
import com.xgen.mongot.config.manager.QuarantinedIndex;
import com.xgen.mongot.config.manager.QuarantinedIndexInfos;
import com.xgen.mongot.index.IndexInformation;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.util.Crash;
import com.xgen.mongot.util.concurrent.Executors;
import com.xgen.mongot.util.concurrent.NamedScheduledExecutorService;
import com.xgen.mongot.util.mongodb.CheckedMongoException;
import com.xgen.mongot.util.mongodb.MongoDbMetadataClient;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Responsible for updating to the serverState metadata collection indicating current server is
 * alive plus writing to the indexStats collection the state of the current indexes on the server.
 */
public class CommunityMetadataUpdater {

  private static final Logger LOG = LoggerFactory.getLogger(CommunityMetadataUpdater.class);

  private static final Duration ATTEMPT_TO_REMOVE_STALE_SERVER_FREQUENCY = Duration.ofHours(1);

  /** Matches the prefix the Atlas conf call uses in {@code ConfCallRequestQuarantinedIndex}. */
  private static final String INIT_PARSE_FAILURE_MESSAGE_PREFIX = "INIT_PARSE_FAILURE: ";

  private static final String QUARANTINE_MESSAGE_GUIDANCE =
      "This index configuration cannot be understood by the current mongot version. To resolve"
          + " either revert back to the previous version or update the index in the current"
          + " version. Specific failure: ";

  private final CommunityServerInfo serverInfo;
  private final MetadataService metadataService;
  private final CachedIndexInfoProvider indexInfoProvider;
  private final CatalogAccessGuard catalogAccessGuard;
  private final DroppedCollectionIndexCleaner droppedCollectionCleaner;
  private final NamedScheduledExecutorService executorService;
  private final Duration runFrequency;

  // We cache the keys and hash-codes of all entries stored in metadata for the current server. This
  // way we can identify if an object changed (by its hash code changing) and only update their
  // metadata representation when that happens to avoid overloading mongod with no-op write traffic.
  private final Map<IndexStatsEntry.IndexStatsKey, Integer> indexStatsCache = new HashMap<>();

  @GuardedBy("this")
  private volatile boolean startupCompleted = false;

  @GuardedBy("this")
  private volatile boolean closed = false;

  @Var @VisibleForTesting protected Instant lastTimeRemovingStaleServers;

  public CommunityMetadataUpdater(
      CommunityServerInfo serverInfo,
      MetadataService metadataService,
      CachedIndexInfoProvider indexInfoProvider,
      CatalogAccessGuard catalogAccessGuard,
      MongoDbMetadataClient mongoDbMetadataClient,
      MeterRegistry meterRegistry,
      Duration runFrequency) {
    this.serverInfo = serverInfo;
    this.metadataService = metadataService;
    this.indexInfoProvider = indexInfoProvider;
    this.catalogAccessGuard = catalogAccessGuard;
    this.droppedCollectionCleaner =
        new DroppedCollectionIndexCleaner(
            metadataService, mongoDbMetadataClient, catalogAccessGuard);
    this.runFrequency = runFrequency;
    this.executorService =
        Executors.singleThreadScheduledExecutor(
            "metadata-updater", Thread.MAX_PRIORITY, meterRegistry);
    // Initialize to min time so we attempt to remove stale servers on the first run
    this.lastTimeRemovingStaleServers = Instant.MIN;
  }

  public void start() {
    LOG.info("Beginning periodic community metadata updater");

    this.executorService.scheduleWithFixedDelay(
        () ->
            Crash.because("community metadata updater failed").ifThrowsExceptionOrError(this::run),
        0,
        this.runFrequency.toMillis(),
        TimeUnit.MILLISECONDS);
  }

  public synchronized void stop() {
    LOG.info("Shutting down...");
    Executors.shutdownOrFail(this.executorService);
    this.closed = true;

    attemptToMarkServerAsShutdown();
  }

  protected synchronized void run() {
    checkState(!this.closed, "cannot call update() after close()");

    // Verify the configured syncSource.router still matches the actual cluster topology before
    // touching __mdb_internal_search. Skipping the tick on mismatch avoids writing to the wrong
    // catalog database.
    try {
      this.catalogAccessGuard.requireTopologyMatch();
    } catch (TopologyMismatchException e) {
      LOG.error("Skipping metadata updater tick due to cluster topology mismatch.", e);
      return;
    } catch (CheckedMongoException e) {
      LOG.warn("Skipping metadata updater tick; unable to determine cluster topology.", e);
      return;
    }

    if (!this.startupCompleted) {
      if (!initializeMetadataIndexes() || !initializeServerStateEntry() || !initializeCache()) {
        LOG.info("Waiting for database to startup to initialize indexes...");
        return;
      }
      LOG.info("Indexes built and cache initialized, starting update thread");
      this.startupCompleted = true;
    }

    updateServerState();
    updateIndexStats();
    removeDroppedCollectionIndexes();
    removeStaleServersAndIndexEntries();
  }

  /**
   * Before starting to update the metadata collections, we need to initialize the indexes if they
   * do not yet exist.
   *
   * <p>This must be called within the executor thread, off of the main startup thread as we need to
   * wait for mongod to be initialized before creating the indexes and starting to update the
   * metadata collections.
   *
   * <p>This operation is idempotent so can be called by each server on restart.
   *
   * @return - true if we successfully created the indexes. Else false, indicating mongod is not
   *     available yet so we need to wait and try again.
   */
  private boolean initializeMetadataIndexes() {
    try {
      this.metadataService.getIndexStats().createCollectionIndexes();
      return true;
    } catch (MetadataServiceException e) {
      // Error indicates mongod isn't available yet.
      LOG.info(
          "Failed creating index stats indexes."
              + " This typically indicates mongod has not started yet."
              + " We will backoff and retry on next run.",
          e);
      return false;
    }
  }

  /**
   * Creates a new server state entry if none exists for this server-id, otherwise updates the
   * existing entry, setting shutdown to false, updating the last heartbeat timestamp, and sets
   * readiness from {@link ServerStateEntry#shouldMaintainReadinessState()} (so expired readiness is
   * cleared after a long absence).
   *
   * @return true if there were no errors in the process
   */
  private boolean initializeServerStateEntry() {
    try {
      Optional<ServerStateEntry> serverStateEntry =
          this.metadataService.getServerState().get(this.serverInfo.id());

      this.metadataService
          .getServerState()
          .upsert(
              this.serverInfo.generateServerStateEntry(
                  serverStateEntry
                      .map(ServerStateEntry::shouldMaintainReadinessState)
                      .orElse(false)));
      return true;
    } catch (Exception e) {
      LOG.warn("Error initializing server state entry", e);
      return false;
    }
  }

  /**
   * On startup initialize the indexStatscache with the last known values of all the indexes on this
   * server so we can refresh their state going forward.
   *
   * @return true if we successfully loaded the cache, else false.
   */
  private boolean initializeCache() {
    try {
      List<IndexStatsEntry> indexStatsEntries =
          this.metadataService
              .getIndexStats()
              .list(IndexStatsEntry.serverIdFilter(this.serverInfo.id()));
      reloadIndexStatsCache(indexStatsEntries);
      return true;
    } catch (MetadataServiceException e) {
      LOG.warn(
          "Failed listing index stats entries to populate the cache."
              + " We will backoff and retry on next run.",
          e);
      return false;
    }
  }

  /**
   * Deletes serverState and indexStats entries from servers who have not updates their
   * lastHeartbeatTs since the server expiry threshold.
   *
   * <p>This only runs every hour to avoid overloading metadata with no-op reads given servers
   * enter/leave the cluster fairly infrequently. All consumers of the indexStats or serverState
   * collections must assume cleaning up their stale entries is best effort and not guaranteed to be
   * timely.
   */
  private void removeStaleServersAndIndexEntries() {
    if (this.lastTimeRemovingStaleServers.isAfter(
        Instant.now().minus(ATTEMPT_TO_REMOVE_STALE_SERVER_FREQUENCY))) {
      return;
    }

    // Update last-apply-time before performing metadata calls. Removing stale servers is
    // best-effort and if it fails another mongot will retry in some time and otherwise we'll try
    // again in an hour.
    // We naturally handles stale server  and index entries and assume clean-up is async so there is
    // no rush to remove stale ones.
    this.lastTimeRemovingStaleServers = Instant.now();

    try {
      List<ServerStateEntry> staleServers =
          this.metadataService.getServerState().list(ServerStateEntry.staleServerFilter());

      for (ServerStateEntry serverStateEntry : staleServers) {
        LOG.atInfo()
            .addKeyValue("server", serverStateEntry)
            .log("Removing stale index stats and server state entries from metadata.");
        // Delete IndexStatsEntries before ServerStateEntry in case we have a transient failure, we
        // will see the expired ServerStateEntry on the next try and clean them up again.
        this.metadataService
            .getIndexStats()
            .delete(IndexStatsEntry.serverIdFilter(serverStateEntry.serverId()));
        this.metadataService.getServerState().delete(serverStateEntry.serverId());
      }
    } catch (MetadataServiceException e) {
      LOG.warn(
          "Failed to remove stale server state and index stats entries from metadata."
              + " These entries will be removed on the next run.",
          e);
    }
  }

  /** Updates the current server's serverState entry with the latest heartbeatbeat ts. */
  private void updateServerState() {
    try {
      boolean success =
          this.metadataService
              .getServerState()
              .updateOne(this.serverInfo.id(), ServerStateEntry.updateHeartbeatTs());
      if (!success) {
        LOG.warn("Failed to update server state entry for server: {}", this.serverInfo);
      }
    } catch (MetadataServiceException e) {
      // Log but catch any errors writing to the server state collection. There's no need to
      // propagate the error and crash the process. The main impact from not being able to update
      // our server state would be listSearchIndexes filtering out this server's indexes which while
      // not great is better than crashing. When writes resume listSearchIndexes will naturally
      // recover.
      LOG.warn("error updating server status", e);
    }
  }

  /**
   * Keeps the indexStats metadata for this server in sync based on the current state of the server.
   *
   * <ol>
   *   <li>If a new index was added, adds the indexStats entry into metadata.
   *   <li>If an index was deleted, removes the indexStats entry from metadata.
   *   <li>If an index definition or state changes, updates the existing metadata object.
   *   <li>If an index was unchanged since the last run, does nothing.
   *   <li>If an index is quarantined, keeps its entry, rewritten as FAILED with the parse error.
   *   <li>If an index's latest authoritative definition is unparseable, synthesizes a FAILED
   *       detailed status for it from the definition carried in memory.
   * </ol>
   */
  private void updateIndexStats() {
    this.indexInfoProvider.refreshIndexInfos();
    List<IndexInformation> indexInfos = this.indexInfoProvider.getIndexInfos();

    Map<IndexStatsEntry.IndexStatsKey, IndexStatsEntry> indexStatsEntries =
        indexInfos.stream()
            .map(i -> IndexStatsEntryMapper.fromIndexInformation(i, this.serverInfo.id()))
            .collect(
                Collectors.toMap(
                    IndexStatsEntry::key,
                    i -> i,
                    (i1, i2) -> {
                      LOG.atWarn()
                          .addKeyValue("key", i1.key())
                          .addKeyValue("entry1", i1)
                          .addKeyValue("entry2", i2)
                          .log("Duplicate index stats entries for a given key");
                      // A conflict here implies there two indexes were returned from the
                      // indexInfoProvider.getIndexInfos() with the same index id.
                      // This is considered unexpected state and instead of trying to recover bubble
                      // up the exception which will crash the process.
                      throw new IllegalArgumentException(
                          "Duplicate index stats entries for a given key");
                    }));

    QuarantinedIndexInfos quarantinedIndexInfos = this.indexInfoProvider.getQuarantinedIndexInfos();
    if (!quarantinedIndexInfos.isEmpty()) {
      try {
        mergeQuarantinedIndexStats(indexStatsEntries, quarantinedIndexInfos);
      } catch (MetadataServiceException e) {
        // Skip the tick rather than let the delete-diff drop rows we cannot rebuild.
        LOG.warn(
            "error reading existing index stats for quarantined indexes; skipping index stats"
                + " update",
            e);
        return;
      }
    }

    // Runs after the quarantine merge, so the substitution operates on the merged row.
    IncompatibleLatestIndexInfos latestIndexInfos =
        this.indexInfoProvider.getIncompatibleLatestIndexInfos();
    if (!latestIndexInfos.isEmpty()) {
      mergeIncompatibleLatestIndexes(indexStatsEntries, latestIndexInfos);
    }

    // Find indexes that are in the cache but no longer returned by the indexInfoProvider to delete
    // from metadata. A quarantined index is in indexStatsEntries only when its stored definition
    // was
    // matched and rewritten; one whose definition could not be matched is deleted here.
    Set<IndexStatsEntry.IndexStatsKey> indexStatsToDelete =
        this.indexStatsCache.keySet().stream()
            .filter(i -> !indexStatsEntries.containsKey(i))
            .collect(Collectors.toSet());

    // If an index changed since the last time we wrote it to metadata the hash code will have
    // changed indicating we need to update their representation in metadata.
    // There is a possibility that an index changed but due to a hashCode collisions the derived
    // hash code does not change even if the index changed. We consider such a collision so rare and
    // the impact minimal (not updating the indexStats for the index) that we chose to leave this
    // risk in place.
    Set<IndexStatsEntry> indexStatsToUpdate =
        indexStatsEntries.values().stream()
            .filter(
                entry -> {
                  Integer cachedHash = this.indexStatsCache.get(entry.key());
                  return cachedHash == null || cachedHash != entry.hashCode();
                })
            .collect(Collectors.toSet());

    try {
      this.metadataService.getIndexStats().deleteAll(indexStatsToDelete);
      this.metadataService.getIndexStats().upsertAll(indexStatsToUpdate);

      // If we failed the write to metadata we won't update the cache and will try again on the next
      // retry. Both the deletes and upsert operations are idempotent and can be safely retried if
      // there was some sore of grey failure where the operation went through but we still got an
      // exception.
      reloadIndexStatsCache(indexStatsEntries.values());
    } catch (MetadataServiceException e) {
      // Log but catch any errors writing to the index stats collection. There's no need to
      // propagate the error and crash the process as we already expect data in the collection to be
      // eventually consistent.
      LOG.warn("error updating index stats", e);
    }
  }

  /**
   * Reads this server's existing rows and rewrites the entries of quarantined indexes. The updater
   * is the only writer of these rows, so the read-then-write has no concurrent writer to race.
   */
  private void mergeQuarantinedIndexStats(
      Map<IndexStatsEntry.IndexStatsKey, IndexStatsEntry> indexStatsEntries,
      QuarantinedIndexInfos quarantinedIndexInfos)
      throws MetadataServiceException {
    Map<ObjectId, IndexStatsEntry> existingByIndexId =
        this.metadataService
            .getIndexStats()
            .list(IndexStatsEntry.serverIdFilter(this.serverInfo.id()))
            .stream()
            .collect(
                Collectors.toMap(entry -> entry.key().indexId(), Function.identity(), (a, b) -> a));
    Map<ObjectId, QuarantinedIndex> liveByIndexId = byIndexId(quarantinedIndexInfos.liveIndexes());
    Map<ObjectId, QuarantinedIndex> stagedByIndexId =
        byIndexId(quarantinedIndexInfos.stagedIndexes());

    for (ObjectId indexId : quarantinedIndexInfos.indexIds()) {
      mergeQuarantinedIndex(
          indexStatsEntries,
          existingByIndexId.get(indexId),
          indexId,
          Optional.ofNullable(liveByIndexId.get(indexId)),
          Optional.ofNullable(stagedByIndexId.get(indexId)));
    }
  }

  private static Map<ObjectId, QuarantinedIndex> byIndexId(List<QuarantinedIndex> indexes) {
    return indexes.stream()
        .collect(Collectors.toMap(QuarantinedIndex::indexId, Function.identity(), (a, b) -> a));
  }

  /**
   * Rewrites the stored entry for an index whose live and/or staged generation is quarantined. A
   * slot keeps the stored definition whose version matches (the live generation may sit in staged
   * after a promotion); if no slot matches, the row is deleted rather than left stale.
   */
  private void mergeQuarantinedIndex(
      Map<IndexStatsEntry.IndexStatsKey, IndexStatsEntry> indexStatsEntries,
      IndexStatsEntry existing,
      ObjectId indexId,
      Optional<QuarantinedIndex> live,
      Optional<QuarantinedIndex> staged) {
    IndexStatsEntry.IndexStatsKey key =
        new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId);
    IndexStatsEntry current = indexStatsEntries.get(key);

    Optional<IndexStatsEntry.DetailedIndexStats> storedMain =
        existing == null ? Optional.empty() : existing.mainIndex();
    Optional<IndexStatsEntry.DetailedIndexStats> storedStaged =
        existing == null ? Optional.empty() : existing.stagedIndex();

    boolean liveInMain = live.map(q -> carries(storedMain, q.definitionVersion())).orElse(false);
    boolean liveInStaged =
        live.map(q -> carries(storedStaged, q.definitionVersion())).orElse(false);
    Optional<IndexStatsEntry.DetailedIndexStats> liveSlot =
        liveInMain ? storedMain : liveInStaged ? storedStaged : Optional.empty();
    // A stored staged definition that matched the live generation is the live generation's.
    boolean liveGenerationInStagedSlot = liveInStaged && !liveInMain;

    boolean stagedInStaged =
        staged.map(q -> carries(storedStaged, q.definitionVersion())).orElse(false);
    Optional<IndexStatsEntry.DetailedIndexStats> stagedSlot =
        stagedInStaged && !liveGenerationInStagedSlot ? storedStaged : Optional.empty();

    if (live.isPresent() && liveSlot.isEmpty()) {
      logUnreportedQuarantine(live.get(), "live");
    }
    if (staged.isPresent() && stagedSlot.isEmpty()) {
      logUnreportedQuarantine(staged.get(), "staged");
    }

    if (current == null && liveSlot.isEmpty() && stagedSlot.isEmpty()) {
      return;
    }

    IndexDefinition.Type type = current != null ? current.type() : existing.type();
    Optional<IndexStatsEntry.DetailedIndexStats> mainIndex =
        live.isPresent()
            ? quarantinedSlot(liveSlot, live.get())
            : Optional.ofNullable(current).flatMap(IndexStatsEntry::mainIndex);
    Optional<IndexStatsEntry.DetailedIndexStats> stagedIndex =
        staged.isPresent()
            ? quarantinedSlot(stagedSlot, staged.get())
            : Optional.ofNullable(current).flatMap(IndexStatsEntry::stagedIndex);

    indexStatsEntries.put(key, new IndexStatsEntry(key, type, mainIndex, stagedIndex));
  }

  private static boolean carries(
      Optional<IndexStatsEntry.DetailedIndexStats> slot, Optional<Long> version) {
    return slot.map(
            stored ->
                IndexDefinition.getDefinitionVersionFromBson(stored.definition()).equals(version))
        .orElse(false);
  }

  private static Optional<IndexStatsEntry.DetailedIndexStats> quarantinedSlot(
      Optional<IndexStatsEntry.DetailedIndexStats> slot, QuarantinedIndex quarantinedIndex) {
    return slot.map(
        stored -> IndexStatsEntryMapper.quarantined(stored, quarantineMessage(quarantinedIndex)));
  }

  /**
   * Rewrites the entries of indexes whose latest authoritative definition could not be parsed,
   * substituting a FAILED detailed status synthesized from the definition carried in memory: into
   * the staged slot when this server holds a live main index, otherwise into the main slot. A
   * server whose main is DOES_NOT_EXIST does not host the collection - it has no build to have
   * failed, so its row is left alone and the FAILED comes from the hosting server. Mirrors what
   * Atlas reports for invalid indexes.
   */
  private void mergeIncompatibleLatestIndexes(
      Map<IndexStatsEntry.IndexStatsKey, IndexStatsEntry> indexStatsEntries,
      IncompatibleLatestIndexInfos latestIndexInfos) {
    for (IncompatibleLatestIndex latestIndex : latestIndexInfos.latestIndexes()) {
      IndexStatsEntry.IndexStatsKey key =
          new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), latestIndex.indexId());
      Optional<IndexStatsEntry> current = Optional.ofNullable(indexStatsEntries.get(key));

      boolean mainDoesNotExist = current.isPresent() && mainDoesNotExist(current.get());
      // The tail only makes sense when the main index is actually serving queries; a quarantined
      // or failed main is not a "last valid index".
      boolean servingQueries = current.map(CommunityMetadataUpdater::mainServiceable).orElse(false);
      String message = invalidDefinitionMessage(latestIndex, servingQueries);
      IndexStatsEntry.DetailedIndexStats synthesized =
          synthesizedFailedStatus(latestIndex, message);

      IndexDefinition.Type type = current.map(IndexStatsEntry::type).orElse(latestIndex.type());

      if (current.isEmpty()) {
        indexStatsEntries.put(
            key, new IndexStatsEntry(key, type, Optional.of(synthesized), Optional.empty()));
      } else if (!mainDoesNotExist) {
        indexStatsEntries.put(
            key,
            new IndexStatsEntry(key, type, current.get().mainIndex(), Optional.of(synthesized)));
      }
      // mainDoesNotExist: this server does not host the collection; its row is left untouched.
    }
  }

  /** Whether the row's main index is actually serving queries — the "last valid index". */
  private static boolean mainServiceable(IndexStatsEntry entry) {
    return entry
        .mainIndex()
        .map(IndexStatsEntry.DetailedIndexStats::status)
        .map(IndexStatusP::statusCode)
        .map(status -> IndexStatus.canServiceQueries(IndexStatusMapper.fromPersisted(status)))
        .orElse(false);
  }

  private static boolean mainDoesNotExist(IndexStatsEntry entry) {
    return entry
        .mainIndex()
        .map(IndexStatsEntry.DetailedIndexStats::status)
        .map(IndexStatusP::statusCode)
        .map(IndexStatusMapper::fromPersisted)
        .filter(status -> status != IndexStatus.StatusCode.DOES_NOT_EXIST)
        .isEmpty();
  }

  private static IndexStatsEntry.DetailedIndexStats synthesizedFailedStatus(
      IncompatibleLatestIndex latestIndex, String message) {
    return new IndexStatsEntry.DetailedIndexStats(
        IndexStatusMapper.toPersisted(IndexStatus.failed(message)),
        latestIndex.definition(),
        latestIndex.userDefinition(),
        Optional.empty());
  }

  private static String invalidDefinitionMessage(
      IncompatibleLatestIndex latestIndex, boolean servingQueries) {
    String message = IndexStatus.INVALID_DEFINITION_MESSAGE_PREFIX + latestIndex.parseError();
    // Matching the Atlas tail, but only when the main index is actually serving queries.
    return servingQueries ? message + ". You are still using your last valid index." : message;
  }

  private static void logUnreportedQuarantine(
      QuarantinedIndex quarantinedIndex, String journalState) {
    LOG.atWarn()
        .addKeyValue("indexId", quarantinedIndex.indexId())
        .addKeyValue("name", quarantinedIndex.name())
        .addKeyValue("database", quarantinedIndex.database())
        .addKeyValue("journalState", journalState)
        .addKeyValue("definitionVersion", quarantinedIndex.definitionVersion())
        .addKeyValue("parseError", quarantinedIndex.parseError())
        .log(
            "No stored definition matches the quarantined "
                + journalState
                + " index's version; deleting its index stats row");
  }

  private static String quarantineMessage(QuarantinedIndex quarantinedIndex) {
    return INIT_PARSE_FAILURE_MESSAGE_PREFIX
        + QUARANTINE_MESSAGE_GUIDANCE
        + quarantinedIndex.parseError();
  }

  /** Delegates dropped-collection AIC cleanup to {@link DroppedCollectionIndexCleaner}. */
  private void removeDroppedCollectionIndexes() {
    this.droppedCollectionCleaner.deleteIndexesForDroppedCollections(
        this.indexInfoProvider.getIndexInfos());
  }

  /**
   * Clears the indexStatsCache and replaces it with all the elements in the provided list.
   *
   * @param indexStatsEntries the entries to load into the cache
   */
  private void reloadIndexStatsCache(Collection<IndexStatsEntry> indexStatsEntries) {
    this.indexStatsCache.clear();
    for (IndexStatsEntry entry : indexStatsEntries) {
      Integer previous = this.indexStatsCache.put(entry.key(), entry.hashCode());
      if (previous != null) {
        LOG.atWarn()
            .addKeyValue("key", entry.key())
            .addKeyValue("previousHashCode", previous)
            .addKeyValue("newHashCode", entry.hashCode())
            .log("Found duplicate index stats keys");
        // A conflict here implies there two indexes were returned from the
        // indexInfoProvider.getIndexInfos() with the same index id.
        // This is considered unexpected state and instead of trying to recover bubble up the
        // exception which will crash the process.
        throw new IllegalArgumentException("duplicate index keys in indexStats collection");
      }
    }
  }

  /**
   * As a best effort, mark the server as shutdown. If this fails the server-state entry will still
   * be garbage collected after 2 hours. This just speeds up detection of servers that are no longer
   * running for use cases such as listSearchIndexes.
   */
  private void attemptToMarkServerAsShutdown() {
    try {
      this.metadataService
          .getServerState()
          .updateOne(this.serverInfo.id(), ServerStateEntry.updateShutdownStatus(true));
    } catch (MetadataServiceException e) {
      LOG.warn(
          "Failed best-effort attempt to mark server state entry as shutdown, continuing shutdown",
          e);
    }
  }
}
