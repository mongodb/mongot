package com.xgen.mongot.server.command.search;

import com.google.common.base.Supplier;
import com.xgen.mongot.catalog.IndexCatalog;
import com.xgen.mongot.catalog.InitializedIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataService;
import com.xgen.mongot.config.manager.CachedIndexInfoProvider;
import com.xgen.mongot.config.manager.QuarantinedIndexLookup;
import com.xgen.mongot.cursor.MongotCursorManager;
import com.xgen.mongot.embedding.providers.EmbeddingServiceManager;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.index.definition.config.IndexDefinitionConfig;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.server.command.CommandFactoryMarker;
import com.xgen.mongot.server.command.management.aic.AicManageSearchIndexCommandFactory;
import com.xgen.mongot.server.command.management.definition.ManageSearchIndexCommandDefinition;
import com.xgen.mongot.server.command.registry.CommandRegistry;
import com.xgen.mongot.server.command.search.definition.request.GetMoreCommandDefinition;
import com.xgen.mongot.server.command.search.definition.request.KillCursorsCommandDefinition;
import com.xgen.mongot.server.command.search.definition.request.MaterializeVectorSearchCommandDefinition;
import com.xgen.mongot.server.command.search.definition.request.PlanShardedSearchCommandDefinition;
import com.xgen.mongot.server.command.search.definition.request.SearchCommandDefinition;
import com.xgen.mongot.server.command.search.definition.request.VectorSearchCommandDefinition;
import com.xgen.mongot.util.Bytes;
import com.xgen.mongot.util.mongodb.MongoDbServerInfoProvider;
import io.micrometer.core.instrument.MeterRegistry;

public class SearchCommandsRegister {
  @FunctionalInterface
  public interface CommandRegistrationFunction {
    CommandRegistry register(
        String commandName, CommandFactoryMarker factory, boolean detailedStats);
  }

  public record BootstrapperMetadata(
      String mongotVersion,
      String mongotHostName,
      MongoDbServerInfoProvider mongoDbServerInfoProvider,
      FeatureFlags featureFlags,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {}

  public enum RegistrationMode {
    SECURE {
      @Override
      public CommandRegistrationFunction getRegistrationCommand(CommandRegistry cr) {
        return cr::registerCommand;
      }
    },
    INSECURE {
      @Override
      public CommandRegistrationFunction getRegistrationCommand(CommandRegistry cr) {
        return cr::registerInsecureCommand;
      }
    };

    public abstract CommandRegistrationFunction getRegistrationCommand(CommandRegistry cr);
  }

  /** Registers all mongot-specific wire-protocol commands. */
  public static void register(
      RegistrationMode registrationMode,
      CommandRegistry commandRegistry,
      MongotCursorManager cursorManager,
      MeterRegistry meterRegistry,
      IndexCatalog indexCatalog,
      InitializedIndexCatalog initializedIndexCatalog,
      QuarantinedIndexLookup quarantinedIndexLookup,
      BootstrapperMetadata metadata,
      Bytes bsonSizeSoftLimit,
      Supplier<EmbeddingServiceManager> embeddingServiceManagerSupplier) {
    var registrationCommand = registrationMode.getRegistrationCommand(commandRegistry);

    MetricsFactory searchMetrics = new MetricsFactory("search_metrics", meterRegistry);
    var search =
        new SearchCommand.Factory(
            cursorManager,
            indexCatalog,
            initializedIndexCatalog,
            quarantinedIndexLookup,
            bsonSizeSoftLimit,
            metadata,
            searchMetrics,
            embeddingServiceManagerSupplier);
    var getMore = new GetMoreCommand.Factory(cursorManager, bsonSizeSoftLimit, searchMetrics);
    var planShardedSearch = new PlanShardedSearchCommand.Factory(metadata);
    var killCursors = new KillCursorsCommand.Factory(cursorManager);
    var vectorSearch =
        new VectorSearchCommand.Factory(
            cursorManager,
            indexCatalog,
            initializedIndexCatalog,
            quarantinedIndexLookup,
            bsonSizeSoftLimit,
            embeddingServiceManagerSupplier,
            metadata,
            searchMetrics);

    // Removes read amplification on sharded clusters: the router calls this once before the
    // scatter to embed query text into a queryVector, instead of every shard's mongot embedding it.
    var materializeVectorSearch =
        new MaterializeVectorSearchCommand.Factory(
            indexCatalog, embeddingServiceManagerSupplier, metadata, searchMetrics);

    // TODO(CLOUDP-280897): replace deprecated command with VectorSearchCommand once we disallow
    // running vector queries against search indexes
    var deprecatedVectorSearch =
        new DeprecatedVectorSearchCommand.Factory(
            cursorManager,
            bsonSizeSoftLimit,
            indexCatalog,
            initializedIndexCatalog,
            quarantinedIndexLookup,
            vectorSearch,
            metadata);

    registrationCommand.register(SearchCommandDefinition.NAME, search, true);
    registrationCommand.register(SearchCommandDefinition.SEARCH_BETA_LEGACY_NAME, search, false);
    registrationCommand.register(GetMoreCommandDefinition.NAME, getMore, true);
    registrationCommand.register(PlanShardedSearchCommandDefinition.NAME, planShardedSearch, true);
    registrationCommand.register(KillCursorsCommandDefinition.NAME, killCursors, false);
    registrationCommand.register(VectorSearchCommandDefinition.NAME, deprecatedVectorSearch, true);
    registrationCommand.register(
        MaterializeVectorSearchCommandDefinition.NAME, materializeVectorSearch, true);
  }

  public static void registerIndexManagementCommands(
      RegistrationMode registrationMode,
      CommandRegistry commandRegistry,
      MetadataService metadataService,
      CachedIndexInfoProvider cachedIndexInfoProvider,
      CatalogAccessGuard catalogAccessGuard,
      boolean internalListAllIndexesForTesting,
      IndexDefinitionConfig indexDefinitionConfig,
      MeterRegistry meterRegistry) {
    var registrationCommand = registrationMode.getRegistrationCommand(commandRegistry);
    var indexManagement =
        new AicManageSearchIndexCommandFactory(
            metadataService,
            cachedIndexInfoProvider,
            catalogAccessGuard,
            internalListAllIndexesForTesting,
            indexDefinitionConfig,
            meterRegistry);

    registrationCommand.register(ManageSearchIndexCommandDefinition.NAME, indexManagement, false);
  }
}
