package com.xgen.mongot.server.command.management.aic;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_UUID;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.INDEX_NAME;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.xgen.mongot.catalogservice.AuthoritativeIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataService;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.config.manager.CachedIndexInfoProvider;
import com.xgen.mongot.index.definition.config.IndexDefinitionConfig;
import com.xgen.mongot.server.command.Command;
import com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.Test;

public class AicManageSearchIndexCommandFactoryTest {

  @Test
  public void create_wrapsTheBuiltCommand() {
    var factory = factory(mock(MetadataService.class), new SimpleMeterRegistry());

    Command command =
        factory.create(ManageSearchIndexCommandDefinitionBuilder.listCommand().build().toBson());

    assertThat(command).isInstanceOf(InstrumentedAicCommand.class);
    assertThat(((InstrumentedAicCommand) command).delegate())
        .isInstanceOf(AicListSearchIndexesCommand.class);
    assertThat(command.name()).isEqualTo("listSearchIndexes");
  }

  @Test
  public void create_dropOfMissingIndex_recordsIndexNotFoundFailure()
      throws MetadataServiceException {
    var catalog = mock(AuthoritativeIndexCatalog.class);
    when(catalog.listIndexes(COLLECTION_UUID)).thenReturn(List.of());
    var metadataService = mock(MetadataService.class);
    when(metadataService.getAuthoritativeIndexCatalog()).thenReturn(catalog);
    var registry = new SimpleMeterRegistry();
    var factory = factory(metadataService, registry);

    factory
        .create(
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .build()
                .toBson())
        .run();

    assertThat(
            registry
                .get(AicCommandMetrics.NAMESPACE + "." + AicCommandMetrics.COMMAND_FAILURES)
                .tags(
                    AicCommandMetrics.COMMAND_TAG,
                    "dropSearchIndex",
                    AicCommandMetrics.CODE_NAME_TAG,
                    "IndexNotFound")
                .counter()
                .count())
        .isEqualTo(1);
  }

  @Test
  public void create_requestFailsToParse_recordsFailureAndRethrows() {
    var registry = new SimpleMeterRegistry();
    var factory = factory(mock(MetadataService.class), registry);
    BsonDocument args =
        ManageSearchIndexCommandDefinitionBuilder.dropIndex()
            .withIndexName(INDEX_NAME)
            .build()
            .toBson();
    args.getDocument("userCommand").put("name", new BsonInt32(1));

    assertThrows(IllegalArgumentException.class, () -> factory.create(args));

    assertThat(
            registry
                .get(AicCommandMetrics.NAMESPACE + "." + AicCommandMetrics.COMMAND_FAILURES)
                .tags(
                    AicCommandMetrics.COMMAND_TAG,
                    "dropSearchIndex",
                    AicCommandMetrics.CODE_NAME_TAG,
                    InstrumentedAicCommand.EXCEPTION_CODE_NAME)
                .counter()
                .count())
        .isEqualTo(1);
    assertThat(
            registry
                .get(AicCommandMetrics.NAMESPACE + "." + AicCommandMetrics.COMMAND_LATENCY)
                .tags(
                    AicCommandMetrics.COMMAND_TAG,
                    "dropSearchIndex",
                    AicCommandMetrics.OUTCOME_TAG,
                    AicCommandMetrics.FAILED)
                .timer()
                .count())
        .isEqualTo(1);
  }

  @Test
  public void commandName_aggregationListField_returnsListSearchIndexes() {
    var args =
        new BsonDocument("userCommand", new BsonDocument("$listSearchIndexes", new BsonDocument()));

    assertThat(AicManageSearchIndexCommandFactory.commandName(args)).isEqualTo("listSearchIndexes");
  }

  @Test
  public void commandName_noKnownCommandField_returnsUnknown() {
    var args = new BsonDocument("userCommand", new BsonDocument("notACommand", new BsonInt32(1)));

    assertThat(AicManageSearchIndexCommandFactory.commandName(args))
        .isEqualTo(AicManageSearchIndexCommandFactory.UNKNOWN_COMMAND_NAME);
  }

  private static AicManageSearchIndexCommandFactory factory(
      MetadataService metadataService, SimpleMeterRegistry registry) {
    return new AicManageSearchIndexCommandFactory(
        metadataService,
        mock(CachedIndexInfoProvider.class),
        mock(CatalogAccessGuard.class),
        false,
        IndexDefinitionConfig.getDefault(),
        registry);
  }
}
