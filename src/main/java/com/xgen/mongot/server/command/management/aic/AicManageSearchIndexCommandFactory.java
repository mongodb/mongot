package com.xgen.mongot.server.command.management.aic;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.collect.ImmutableSet;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataService;
import com.xgen.mongot.config.manager.CachedIndexInfoProvider;
import com.xgen.mongot.index.definition.config.IndexDefinitionConfig;
import com.xgen.mongot.server.command.Command;
import com.xgen.mongot.server.command.management.AbstractManageSearchIndexCommandFactory;
import com.xgen.mongot.server.command.management.IndexManagementCommandContext;
import com.xgen.mongot.server.command.management.definition.CreateSearchIndexesCommandDefinition;
import com.xgen.mongot.server.command.management.definition.DropSearchIndexCommandDefinition;
import com.xgen.mongot.server.command.management.definition.ListSearchIndexesCommandDefinition;
import com.xgen.mongot.server.command.management.definition.UpdateSearchIndexCommandDefinition;
import io.micrometer.core.instrument.MeterRegistry;
import org.bson.BsonDocument;
import org.bson.BsonValue;

public class AicManageSearchIndexCommandFactory extends AbstractManageSearchIndexCommandFactory {

  @VisibleForTesting static final String UNKNOWN_COMMAND_NAME = "unknown";
  private static final String USER_COMMAND_FIELD = "userCommand";
  private static final ImmutableSet<String> COMMAND_NAMES =
      ImmutableSet.of(
          CreateSearchIndexesCommandDefinition.NAME,
          UpdateSearchIndexCommandDefinition.NAME,
          DropSearchIndexCommandDefinition.NAME,
          ListSearchIndexesCommandDefinition.NAME);

  private final MetadataService metadataService;
  private final CachedIndexInfoProvider cachedIndexInfoProvider;
  private final CatalogAccessGuard catalogAccessGuard;
  private final boolean listAllIndexes;
  private final IndexDefinitionConfig indexDefinitionConfig;
  private final AicCommandMetrics commandMetrics;

  public AicManageSearchIndexCommandFactory(
      MetadataService metadataService,
      CachedIndexInfoProvider cachedIndexInfoProvider,
      CatalogAccessGuard catalogAccessGuard,
      boolean internalListAllIndexesForTesting,
      IndexDefinitionConfig indexDefinitionConfig,
      MeterRegistry meterRegistry) {

    this.metadataService = metadataService;
    this.cachedIndexInfoProvider = cachedIndexInfoProvider;
    this.catalogAccessGuard = catalogAccessGuard;
    this.listAllIndexes = internalListAllIndexesForTesting;
    this.indexDefinitionConfig = indexDefinitionConfig;
    this.commandMetrics = new AicCommandMetrics(meterRegistry);
  }

  /**
   * Builds the command for {@code args} and wraps it to record per-command metrics. A request that
   * fails to parse, such as one with an invalid index definition, is recorded as a failure too.
   */
  @Override
  public Command create(BsonDocument args) {
    Stopwatch stopwatch = Stopwatch.createStarted();
    Command command;
    try {
      command = super.create(args);
    } catch (RuntimeException e) {
      this.commandMetrics.recordFailure(
          commandName(args), InstrumentedAicCommand.EXCEPTION_CODE_NAME, stopwatch.elapsed());
      throw e;
    }
    return new InstrumentedAicCommand(command, this.commandMetrics);
  }

  /** Names the command from the field mongod sets in {@code userCommand}, before it is parsed. */
  @VisibleForTesting
  static String commandName(BsonDocument args) {
    BsonValue userCommand = args.get(USER_COMMAND_FIELD);
    if (userCommand != null && userCommand.isDocument()) {
      for (String field : userCommand.asDocument().keySet()) {
        // The $listSearchIndexes aggregation stage arrives with its leading "$".
        String name = field.startsWith("$") ? field.substring(1) : field;
        if (COMMAND_NAMES.contains(name)) {
          return name;
        }
      }
    }
    return UNKNOWN_COMMAND_NAME;
  }

  @Override
  public Command createSearchIndexesCommand(
      IndexManagementCommandContext<CreateSearchIndexesCommandDefinition> commandContext) {
    return new AicCreateSearchIndexesCommand(
        this.metadataService.getAuthoritativeIndexCatalog(),
        this.catalogAccessGuard,
        commandContext.dbName(),
        commandContext.collectionUuid(),
        commandContext.collectionName(),
        commandContext.view(),
        commandContext.definition(),
        this.indexDefinitionConfig);
  }

  @Override
  public Command listSearchIndexesCommand(
      IndexManagementCommandContext<ListSearchIndexesCommandDefinition> commandContext) {
    return new AicListSearchIndexesCommand(
        this.metadataService,
        this.cachedIndexInfoProvider,
        this.catalogAccessGuard,
        commandContext.dbName(),
        commandContext.collectionUuid(),
        commandContext.collectionName(),
        commandContext.view(),
        commandContext.definition(),
        this.listAllIndexes);
  }

  @Override
  public Command updateSearchIndexCommand(
      IndexManagementCommandContext<UpdateSearchIndexCommandDefinition> commandContext) {
    return new AicUpdateSearchIndexCommand(
        this.metadataService.getAuthoritativeIndexCatalog(),
        this.catalogAccessGuard,
        commandContext.dbName(),
        commandContext.collectionUuid(),
        commandContext.collectionName(),
        commandContext.view(),
        commandContext.definition(),
        this.indexDefinitionConfig);
  }

  @Override
  public Command dropSearchIndexCommand(
      IndexManagementCommandContext<DropSearchIndexCommandDefinition> commandContext) {
    return new AicDropSearchIndexCommand(
        this.metadataService.getAuthoritativeIndexCatalog(),
        this.catalogAccessGuard,
        commandContext.dbName(),
        commandContext.collectionUuid(),
        commandContext.collectionName(),
        commandContext.view(),
        commandContext.definition());
  }
}
