package com.xgen.mongot.server.command.management.aic;

import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_UUID;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.DATABASE_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.INDEX_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VIEW;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mongodb.MongoException;
import com.xgen.mongot.catalogservice.AuthoritativeIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.catalogservice.TopologyMismatchException;
import com.xgen.mongot.catalogservice.schema.AuthoritativeIndexKey;
import com.xgen.mongot.catalogservice.schema.IndexEntry;
import com.xgen.mongot.server.command.management.definition.DropSearchIndexCommandDefinition;
import com.xgen.mongot.util.mongodb.CheckedMongoException;
import com.xgen.mongot.util.mongodb.Errors;
import com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder;
import java.util.List;
import java.util.Optional;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.types.ObjectId;
import org.junit.Test;

public class AicDropSearchIndexCommandTest {
  @Test
  public void testDropSearchIndex() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing search index.
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME),
                    indexId,
                    1,
                    new BsonDocument(),
                    Optional.empty())));

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    AicDropSearchIndexCommand command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);

    BsonDocument response = command.run();

    assertEquals(1, response.getInt32("ok").getValue());
    verify(mockAic).deleteIndex(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME));
  }

  @Test
  public void testDropSearchIndexById() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing search index.
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME),
                    indexId,
                    1,
                    new BsonDocument(),
                    Optional.empty())));

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexId(indexId)
                .buildSearchIndexCommand();
    AicDropSearchIndexCommand command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);

    BsonDocument response = command.run();

    assertEquals(1, response.getInt32("ok").getValue());
    verify(mockAic).deleteIndex(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME));
  }

  @Test
  public void testDropSearchIndexSucceedsWhenDefinitionUnparsable()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an index whose definitionBson cannot be parsed as an IndexDefinition.
    // Drop should succeed by matching on the top-level indexKey/indexId fields directly.
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME),
                    new ObjectId(),
                    1,
                    new BsonDocument(),
                    Optional.empty())));

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    AicDropSearchIndexCommand command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);

    BsonDocument response = command.run();

    assertEquals(1, response.getInt32("ok").getValue());
    verify(mockAic).deleteIndex(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME));
  }

  @Test
  public void dropSearchIndex_byIdWithUnknownFieldInDefinition_deletesEntry()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME),
                    indexId,
                    1,
                    new BsonDocument("fieldFromTheFuture", new BsonInt32(1)),
                    Optional.empty())));
    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexId(indexId)
                .buildSearchIndexCommand();
    var command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);

    BsonDocument response = command.run();

    assertEquals(1, response.getInt32("ok").getValue());
    verify(mockAic).deleteIndex(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME));
  }

  @Test
  public void testDropMissingSearchIndex() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    when(mockAic.listIndexes(any())).thenReturn(List.of());

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    AicDropSearchIndexCommand command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);

    BsonDocument response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    verify(mockAic, never()).deleteIndex(any());
  }

  @Test
  public void maybeLoadShed_alwaysReturnsFalse() {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    var command =
        new AicDropSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);
    assertFalse(command.maybeLoadShed());
  }

  @Test
  public void testTopologyMismatchExceptionReturnsCommandFailed() throws Exception {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var mockGuard = mock(CatalogAccessGuard.class);
    doThrow(new TopologyMismatchException("router topology mismatch"))
        .when(mockGuard)
        .requireTopologyMatch();

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    var command =
        new AicDropSearchIndexCommand(
            mockAic,
            mockGuard,
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);
    var response = command.run();

    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertEquals(Errors.COMMAND_FAILED.name, response.getString("codeName").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("router topology mismatch"));
    verify(mockAic, never()).deleteIndex(any());
  }

  @Test
  public void testCheckedMongoExceptionReturnsCommandFailed() throws Exception {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var mockGuard = mock(CatalogAccessGuard.class);
    doThrow(new CheckedMongoException(new MongoException("mongo connection failed")))
        .when(mockGuard)
        .requireTopologyMatch();

    var definition =
        (DropSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.dropIndex()
                .withIndexName(INDEX_NAME)
                .buildSearchIndexCommand();
    var command =
        new AicDropSearchIndexCommand(
            mockAic,
            mockGuard,
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.of(VIEW),
            definition);
    var response = command.run();

    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertEquals(Errors.COMMAND_FAILED.name, response.getString("codeName").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("mongo connection failed"));
    verify(mockAic, never()).deleteIndex(any());
  }
}
