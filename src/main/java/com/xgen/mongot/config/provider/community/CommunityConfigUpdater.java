package com.xgen.mongot.config.provider.community;

import static com.xgen.mongot.util.Check.checkState;

import com.google.common.flogger.FluentLogger;
import com.google.errorprone.annotations.Var;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.mongodb.MongoNamespace;
import com.mongodb.ServerAddress;
import com.xgen.mongot.catalogservice.AuthoritativeIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.catalogservice.TopologyMismatchException;
import com.xgen.mongot.catalogservice.schema.AuthoritativeIndexKey;
import com.xgen.mongot.catalogservice.schema.IndexEntry;
import com.xgen.mongot.config.manager.ConfigManager;
import com.xgen.mongot.config.manager.IncompatibleLatestIndex;
import com.xgen.mongot.config.provider.mongod.ConfigUpdaterUtils;
import com.xgen.mongot.config.updater.ConfigUpdater;
import com.xgen.mongot.config.updater.RetriableConfigUpdateException;
import com.xgen.mongot.config.util.ViewValidator;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.InvalidViewDefinitionException;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import com.xgen.mongot.index.definition.ViewDefinition;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.mongodb.CheckedMongoException;
import com.xgen.mongot.util.mongodb.ConnectionInfo;
import com.xgen.mongot.util.mongodb.MongoDbMetadataClient;
import com.xgen.mongot.util.mongodb.SyncSourceConfig;
import com.xgen.mongot.util.mongodb.serialization.MongoDbCollectionInfos;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CommunityConfigUpdater implements ConfigUpdater {

  private static final Logger LOG = LoggerFactory.getLogger(CommunityConfigUpdater.class);
  private static final FluentLogger FLOGGER = FluentLogger.forEnclosingClass();

  // Number of consecutive update() cycles in which the host was absent from the SDAM topology.
  // A stale URI is retained until this exceeds MISS_THRESHOLD, preventing a single transient
  // heartbeat gap from installing a NoOp manager.
  private static final int MISS_THRESHOLD = 5;

  private static final String UNREADABLE_INDEX_DEFINITIONS_METRIC_NAME =
      "unreadableIndexDefinitions";

  private final AuthoritativeIndexCatalog authoritativeIndexCatalog;
  private final MongoDbMetadataClient mongoDbMetadataClient;
  private final ConfigManager configManager;
  private final FeatureFlags featureFlags;
  private final InitialSyncHostProvider initialSyncHostProvider;
  private final CatalogAccessGuard catalogAccessGuard;

  /**
   * Number of AIC entries whose definition this binary can't parse, as of the last update(). Sits
   * next to the per-index quarantine gauge in the index stats namespace.
   */
  private final AtomicLong unreadableIndexDefinitionsGauge;

  @GuardedBy("this")
  private SyncSourceConfig syncSourceConfig;

  @GuardedBy("this")
  private int mongodHostMissCount;

  @GuardedBy("this")
  private int mongosHostMissCount;

  @GuardedBy("this")
  private volatile boolean closed;

  // Ids whose AIC definition was unparsable on the last update(). Their live definitions are older
  // than the AIC's, so view updates must not write them back over it.
  @GuardedBy("this")
  private Set<ObjectId> lastUnreadableIndexIds;

  public CommunityConfigUpdater(
      AuthoritativeIndexCatalog authoritativeIndexCatalog,
      MongoDbMetadataClient mongoDbMetadataClient,
      ConfigManager configManager,
      FeatureFlags featureFlags,
      SyncSourceConfig initialSyncSourceConfig,
      InitialSyncHostProvider initialSyncHostProvider,
      CatalogAccessGuard catalogAccessGuard,
      MeterRegistry meterRegistry) {
    this.authoritativeIndexCatalog = authoritativeIndexCatalog;
    this.mongoDbMetadataClient = mongoDbMetadataClient;
    this.configManager = configManager;
    this.featureFlags = featureFlags;
    this.syncSourceConfig = initialSyncSourceConfig;
    this.initialSyncHostProvider = initialSyncHostProvider;
    this.catalogAccessGuard = catalogAccessGuard;
    this.unreadableIndexDefinitionsGauge =
        new MetricsFactory(IndexMetricsUpdater.NAMESPACE, meterRegistry)
            .numGauge(UNREADABLE_INDEX_DEFINITIONS_METRIC_NAME);

    this.mongodHostMissCount = 0;
    this.mongosHostMissCount = 0;
    this.closed = false;
    this.lastUnreadableIndexIds = Set.of();
  }

  @Override
  public synchronized void update() throws RetriableConfigUpdateException {
    checkState(!this.closed, "cannot call update() after close()");

    // Refresh the single-host replication URIs via SDAM health checks, then propagate any changes
    // to the metadata client and config manager.
    this.syncSourceConfig = getRefreshedSyncSourceConfig();
    this.mongoDbMetadataClient.maybeUpdateSyncSource(this.syncSourceConfig);
    this.configManager.handleReplicationAndSyncSourceUpdate(this.syncSourceConfig);

    // Refresh the cached topology state and bail out if the configured syncSource.router does not
    // match the actual cluster topology. Doing this fresh check before reading the AIC avoids
    // deleting indexes when, e.g., the catalog database was moved to a different shard and we are
    // connected to mongod without router config.
    try {
      this.catalogAccessGuard.requireTopologyMatch();
    } catch (TopologyMismatchException e) {
      LOG.error("Skipping config updater due to cluster topology mismatch.", e);
      return;
    } catch (CheckedMongoException e) {
      LOG.warn("Skipping; unable to determine cluster topology.", e);
      return;
    }

    // Then try updating all our live indexes with views. This may fail, if the catalog is
    // concurrently modified by another mongot, or for some other transient reason.
    try {
      updateIndexesWithViews();
    } catch (CheckedMongoException | BsonParseException | MetadataServiceException e) {
      FLOGGER.atWarning().atMostEvery(5, TimeUnit.MINUTES).withCause(e).log(
          "Unexpected error when updating view definitions, skipping");
    }

    // Regardless of whether applying view updates succeeded, query the AIC for the updated list of
    // desired index definitions.
    List<IndexEntry> entries;
    try {
      entries = this.authoritativeIndexCatalog.listIndexes();
    } catch (MetadataServiceException e) {
      // CommunityConfigUpdater may have started before mongod is available or we received a
      // transient error because mongod is unavailable.
      // Instead of raising the error, causing the host to crash we simply catch and log the error.
      // On the next run we'll update the config with any potential config changes.
      LOG.warn(
          "Failed calling authoritative index catalog to get latest index definitions, "
              + "will retry on next run.",
          e);
      return;
    }

    // Unparsable entries are still desired; naming them as unreadable keeps reconciliation from
    // dropping their local indexes. The definitions are carried alongside so they can be surfaced
    // to users, who could otherwise see nothing about the index at all.
    List<IndexDefinition> desiredDefinitions = new ArrayList<>();
    Set<ObjectId> unreadableIndexIds = new HashSet<>();
    Map<ObjectId, IncompatibleLatestIndex> unreadableLatestIndexes = new HashMap<>();
    for (IndexEntry entry : entries) {
      IndexDefinition definition;
      // Add only after the parser closes: close() is where unknown fields are rejected.
      try (var parser = BsonDocumentParser.fromRoot(entry.definitionBson()).build()) {
        definition = IndexDefinition.fromBson(parser);
      } catch (BsonParseException e) {
        // This runs every tick, so warn only when the entry first becomes unreadable.
        if (!this.lastUnreadableIndexIds.contains(entry.indexId())) {
          LOG.atWarn()
              .addKeyValue("indexId", entry.indexId())
              .addKeyValue("indexName", entry.indexKey().indexName())
              .addKeyValue("parseError", e.getMessage())
              .log(
                  "Index definition in Authoritative Index Catalog is unparsable; "
                      + "keeping local index as unreadable");
        }
        unreadableIndexIds.add(entry.indexId());
        // No thin-parsed type means no synthesized status; the index keeps the
        // meter-and-log-only behavior.
        IndexDefinition.getTypeFromBson(entry.definitionBson())
            .ifPresent(
                type ->
                    unreadableLatestIndexes.put(
                        entry.indexId(),
                        new IncompatibleLatestIndex(
                            entry.indexId(),
                            type,
                            entry.definitionBson(),
                            entry.customerDefinition(),
                            e.getMessage())));
        continue;
      }
      if (this.lastUnreadableIndexIds.contains(entry.indexId())) {
        LOG.atInfo()
            .addKeyValue("indexId", entry.indexId())
            .addKeyValue("indexName", entry.indexKey().indexName())
            .log("Index definition in Authoritative Index Catalog is readable again");
      }
      desiredDefinitions.add(definition);
    }
    this.lastUnreadableIndexIds = Set.copyOf(unreadableIndexIds);
    this.unreadableIndexDefinitionsGauge.set(unreadableIndexIds.size());

    if (!unreadableIndexIds.isEmpty()) {
      LOG.atWarn()
          .addKeyValue("unreadableIndexCount", unreadableIndexIds.size())
          .addKeyValue(
              "unreadableIndexIds",
              unreadableIndexIds.stream().map(ObjectId::toHexString).sorted().toList())
          .log(
              "Authoritative Index Catalog has index definitions this mongot can't parse; "
                  + "keeping their local indexes as unreadable");
    }

    IndexesByType indexesByType = IndexesByType.fromIndexDefinitions(desiredDefinitions);

    Set<UUID> directMongodCollectionSet =
        this.featureFlags.isEnabled(Feature.SHUT_DOWN_REPLICATION_WHEN_COLLECTION_NOT_FOUND)
            ? ConfigUpdaterUtils.resolveNonexistentUuidsOnDirectMongod(
                this.configManager.getLiveIndexGenerations(),
                this.mongoDbMetadataClient,
                LOG,
                Optional.empty())
            : Set.of();

    this.configManager.update(
        indexesByType.vectorIndexes,
        indexesByType.searchIndexes,
        List.of(),
        directMongodCollectionSet,
        unreadableIndexIds,
        unreadableLatestIndexes);
  }

  @GuardedBy("this")
  private SyncSourceConfig getRefreshedSyncSourceConfig() {
    @Var Optional<ConnectionInfo> mongodHost = this.syncSourceConfig.mongodSingleHostReplicationUri;
    if (mongodHost.isEmpty()
        || !this.initialSyncHostProvider.isMongodHostStillValid(
            new ServerAddress(mongodHost.get().uri().getHosts().getFirst()))) {
      Optional<ConnectionInfo> freshMongodHost =
          this.initialSyncHostProvider.getMongodInitialSyncConnection();
      if (mongodHost.isEmpty()) {
        mongodHost = freshMongodHost;
        this.mongodHostMissCount = 0;
      } else if (++this.mongodHostMissCount >= MISS_THRESHOLD) {
        mongodHost = freshMongodHost;
        this.mongodHostMissCount = 0;
      }
    } else {
      this.mongodHostMissCount = 0;
    }

    @Var Optional<ConnectionInfo> mongosHost = this.syncSourceConfig.mongosSingleHostReplicationUri;
    if (this.syncSourceConfig.isSharded
        && (mongosHost.isEmpty()
            || !this.initialSyncHostProvider.isMongosHostStillValid(
                new ServerAddress(mongosHost.get().uri().getHosts().getFirst())))) {
      Optional<ConnectionInfo> freshMongosHost =
          this.initialSyncHostProvider.getMongosInitialSyncConnection();
      if (mongosHost.isEmpty()) {
        mongosHost = freshMongosHost;
        this.mongosHostMissCount = 0;
      } else if (++this.mongosHostMissCount >= MISS_THRESHOLD) {
        mongosHost = freshMongosHost;
        this.mongosHostMissCount = 0;
      }
    } else if (this.syncSourceConfig.isSharded) {
      this.mongosHostMissCount = 0;
    }

    return this.syncSourceConfig.copyWithUpdatedReplicationUris(mongodHost, mongosHost);
  }

  @GuardedBy("this")
  private void updateIndexesWithViews()
      throws CheckedMongoException, BsonParseException, MetadataServiceException {
    // Leave these to a mongot that can read the AIC definition.
    Set<ObjectId> skippedIndexIds = this.lastUnreadableIndexIds;
    List<IndexDefinition> indexesWithViews =
        this.configManager.getLiveIndexes().stream()
            .filter(index -> index.getView().isPresent())
            .filter(index -> !skippedIndexIds.contains(index.getIndexId()))
            .toList();
    Set<String> usedDatabases =
        indexesWithViews.stream().map(IndexDefinition::getDatabase).collect(Collectors.toSet());

    MongoDbCollectionInfos collectionInfos =
        this.mongoDbMetadataClient.resolveCollectionInfos(usedDatabases);

    for (IndexDefinition existingDefinition : indexesWithViews) {
      ViewDefinition currentView = existingDefinition.getView().orElseThrow();
      ViewDefinition updatedView =
          ViewDefinition.fromCollectionInfos(
              new MongoNamespace(existingDefinition.getDatabase(), currentView.getName()),
              existingDefinition.getCollectionUuid(),
              collectionInfos);

      if (currentView.equals(updatedView)) {
        continue;
      }

      AuthoritativeIndexKey existingIndexKey =
          new AuthoritativeIndexKey(
              existingDefinition.getCollectionUuid(), existingDefinition.getName());

      try {
        ViewValidator.validate(updatedView);
      } catch (InvalidViewDefinitionException e) {
        LOG.atError()
            .addKeyValue("indexId", existingDefinition.getIndexId())
            .addKeyValue("exceptionMessage", e.getMessage())
            .log("Dropping index from catalog");
        this.authoritativeIndexCatalog.deleteIndex(existingIndexKey);
        continue;
      }

      IndexDefinition newDefinition =
          switch (existingDefinition) {
            case SearchIndexDefinition search -> search.withUpdatedViewDefinition(updatedView);
            case VectorIndexDefinition vector -> vector.withUpdatedViewDefinition(updatedView);
          };

      this.authoritativeIndexCatalog.updateIndexDefinition(existingIndexKey, newDefinition);
    }
  }

  private record IndexesByType(
      List<SearchIndexDefinition> searchIndexes, List<VectorIndexDefinition> vectorIndexes) {
    public static IndexesByType fromIndexDefinitions(List<IndexDefinition> indexDefinitions) {
      var result = new IndexesByType(new ArrayList<>(), new ArrayList<>());

      indexDefinitions.forEach(
          index -> {
            switch (index) {
              case SearchIndexDefinition search -> result.searchIndexes().add(search);
              case VectorIndexDefinition vector -> result.vectorIndexes().add(vector);
            }
          });

      return result;
    }
  }

  @Override
  public synchronized void close() {
    LOG.info("Shutting down.");

    this.configManager.close();
    this.closed = true;
  }
}
