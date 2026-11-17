package com.xgen.mongot.server.command.management.aic;

import static com.xgen.testing.BsonTestUtils.bson;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.COLLECTION_UUID;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.DATABASE_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.INDEX_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VECTOR_DIMENSIONS;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VECTOR_INDEX_NAME;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VECTOR_PATH;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VECTOR_QUANTIZATION;
import static com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder.VECTOR_SIMILARITY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.mongodb.MongoException;
import com.xgen.mongot.catalogservice.AuthoritativeIndexCatalog;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.catalogservice.TopologyMismatchException;
import com.xgen.mongot.catalogservice.schema.AuthoritativeIndexKey;
import com.xgen.mongot.catalogservice.schema.IndexEntry;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelCatalog;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig.EmbeddingProvider;
import com.xgen.mongot.index.definition.DocumentFieldDefinition;
import com.xgen.mongot.index.definition.FieldDefinition;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchAutoEmbedFieldDefinition;
import com.xgen.mongot.index.definition.SearchIndexCapabilities;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.StoredSourceDefinition;
import com.xgen.mongot.index.definition.VectorAutoEmbedFieldDefinition;
import com.xgen.mongot.index.definition.VectorDataFieldDefinition;
import com.xgen.mongot.index.definition.VectorFieldSpecification;
import com.xgen.mongot.index.definition.VectorIndexCapabilities;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import com.xgen.mongot.index.definition.VectorIndexingAlgorithm;
import com.xgen.mongot.index.definition.ViewDefinition;
import com.xgen.mongot.index.definition.config.IndexDefinitionConfig;
import com.xgen.mongot.index.query.sort.MongotSortField;
import com.xgen.mongot.index.query.sort.Sort;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.server.command.management.definition.UpdateSearchIndexCommandDefinition;
import com.xgen.mongot.server.command.management.definition.common.NamedSearchIndex;
import com.xgen.mongot.server.command.management.definition.common.UserSearchIndexDefinition;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.mongodb.CheckedMongoException;
import com.xgen.mongot.util.mongodb.Errors;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.EmbeddedDocumentsFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.EmbeddingModelCatalogTestUtils;
import com.xgen.testing.mongot.index.definition.FieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.StringFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.config.IndexDefinitionConfigBuilder;
import com.xgen.testing.mongot.server.command.management.definition.ManageSearchIndexCommandDefinitionBuilder;
import com.xgen.testing.mongot.server.command.management.definition.UserSearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.server.command.management.definition.UserVectorIndexDefinitionBuilder;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.types.ObjectId;
import org.jetbrains.annotations.NotNull;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class AicUpdateSearchIndexCommandTest {

  private static EmbeddingModelCatalogTestUtils.CatalogSnapshot modelCatalogSnapshot;

  @BeforeClass
  public static void snapshotModelCatalog() {
    modelCatalogSnapshot = EmbeddingModelCatalogTestUtils.snapshotCatalog();
  }

  @AfterClass
  public static void restoreModelCatalog() {
    EmbeddingModelCatalogTestUtils.restoreCatalog(modelCatalogSnapshot);
  }

  @Test
  public void testUpdateSearchIndex() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing search index.
    var indexId = new ObjectId();
    var oldDefinitionVersionId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    SearchIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(INDEX_NAME)
                        .mappings(
                            DocumentFieldDefinitionBuilder.builder()
                                .field(
                                    "field",
                                    FieldDefinitionBuilder.builder()
                                        .string(StringFieldDefinitionBuilder.builder().build())
                                        .build())
                                .build())
                        .definitionVersion(1L)
                        .definitionVersionCreatedAt(now)
                        .definitionVersionId(oldDefinitionVersionId)
                        .build())));

    // Make the index dynamic, don't specify index type
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    // Update command succeeds
    BsonDocument updateResponse = command.run();
    assertEquals(1, updateResponse.getInt32("ok").getValue());

    ArgumentCaptor<SearchIndexDefinition> captor =
        ArgumentCaptor.forClass(SearchIndexDefinition.class);
    ArgumentCaptor<BsonDocument> definitionBsonCaptor = ArgumentCaptor.forClass(BsonDocument.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME)),
            captor.capture(),
            definitionBsonCaptor.capture());
    assertNotNull(captor.getValue());
    assertEquals(DATABASE_NAME, captor.getValue().getDatabase());
    assertEquals(COLLECTION_UUID, captor.getValue().getCollectionUuid());
    assertEquals(COLLECTION_NAME, captor.getValue().getLastObservedCollectionName());
    assertEquals(indexId, captor.getValue().getIndexId());
    assertEquals(INDEX_NAME, captor.getValue().getName());
    assertEquals(
        SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
        captor.getValue().getParsedIndexFeatureVersion());
    assertEquals(
        DocumentFieldDefinitionBuilder.builder().dynamic(true).build(),
        captor.getValue().getMappings());
    assertEquals(2L, (long) captor.getValue().getDefinitionVersion().get());
    assertTrue(captor.getValue().getDefinitionVersionCreatedAt().get().isAfter(now));
    assertTrue(captor.getValue().getDefinitionVersionId().isEmpty());
    assertEquals(updateDefinition.definitionBson(), definitionBsonCaptor.getValue());
  }

  @Test
  public void testUpdateVectorIndex() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing vector index.
    var indexId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
                        .withVectorFieldDefaultOptions(
                            VECTOR_PATH, VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION)
                        .withDefinitionVersion(Optional.of(1L))
                        .withDefinitionVersionCreatedAt(Optional.of(now))
                        .build())));

    // Try to increase the number of dimensions, don't specify index type
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .addVectorField(
                            VECTOR_DIMENSIONS + 1,
                            VECTOR_SIMILARITY,
                            VECTOR_QUANTIZATION,
                            VECTOR_PATH)
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    // Update command succeeds
    BsonDocument updateResponse = command.run();
    assertEquals(1, updateResponse.getInt32("ok").getValue());

    ArgumentCaptor<VectorIndexDefinition> captor =
        ArgumentCaptor.forClass(VectorIndexDefinition.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, VECTOR_INDEX_NAME)),
            captor.capture(),
            any());
    assertNotNull(captor.getValue());
    assertEquals(DATABASE_NAME, captor.getValue().getDatabase());
    assertEquals(COLLECTION_UUID, captor.getValue().getCollectionUuid());
    assertEquals(COLLECTION_NAME, captor.getValue().getLastObservedCollectionName());
    assertEquals(indexId, captor.getValue().getIndexId());
    assertEquals(VECTOR_INDEX_NAME, captor.getValue().getName());
    assertEquals(
        SearchIndexCapabilities.CURRENT_FEATURE_VERSION,
        captor.getValue().getParsedIndexFeatureVersion());
    assertTrue(
        captor
            .getValue()
            .getFields()
            .contains(
                new VectorDataFieldDefinition(
                    FieldPath.parse(VECTOR_PATH),
                    new VectorFieldSpecification(
                        VECTOR_DIMENSIONS + 1,
                        VECTOR_SIMILARITY,
                        VECTOR_QUANTIZATION,
                        new VectorIndexingAlgorithm.HnswIndexingAlgorithm()))));
    assertEquals(2L, (long) captor.getValue().getDefinitionVersion().get());
    assertTrue(captor.getValue().getDefinitionVersionCreatedAt().get().isAfter(now));
  }

  @Test
  public void testAutoEmbedFieldUpdate_modelChange_succeeds() throws MetadataServiceException {
    String storedModel = "aic-update-stored-model";
    String updatedModel = "aic-update-new-model";
    registerTestModel(storedModel);
    registerTestModel(updatedModel);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
                        .withAutoEmbedField(VECTOR_PATH, storedModel)
                        .withDefinitionVersion(Optional.of(1L))
                        .withDefinitionVersionCreatedAt(Optional.of(now))
                        .build())));

    // Change the auto-embedding field's model to another registered model - the update is allowed.
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .setFields(
                            List.of(
                                new VectorAutoEmbedFieldDefinition(
                                    updatedModel, FieldPath.parse(VECTOR_PATH))))
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    BsonDocument response = command.run();
    assertEquals(1, response.getInt32("ok").getValue());

    ArgumentCaptor<VectorIndexDefinition> captor =
        ArgumentCaptor.forClass(VectorIndexDefinition.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, VECTOR_INDEX_NAME)),
            captor.capture(),
            any());
    assertTrue(captor.getValue().getModelNamePerPath().containsValue(updatedModel));
  }

  @Test
  public void testAutoEmbedFieldUpdate_unregisteredModel_rejected()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
                        .withAutoEmbedField(VECTOR_PATH, "stored-model")
                        .withDefinitionVersion(Optional.of(1L))
                        .withDefinitionVersionCreatedAt(Optional.of(now))
                        .build())));

    // Change the model to an unregistered one. Auto-embedding field changes are allowed, but the
    // new definition is re-validated like create - so the unregistered model is rejected.
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .setFields(
                            List.of(
                                new VectorAutoEmbedFieldDefinition(
                                    "unregistered-model-" + System.nanoTime(),
                                    FieldPath.parse(VECTOR_PATH))))
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    BsonDocument response = command.run();
    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("are not supported"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testAutoEmbedFieldUpdate_addsRegularVectorField_rejected()
      throws MetadataServiceException {
    String storedModel = "aic-update-mixed-model";
    registerTestModel(storedModel);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
                        .withAutoEmbedField(VECTOR_PATH, storedModel)
                        .withDefinitionVersion(Optional.of(1L))
                        .withDefinitionVersionCreatedAt(Optional.of(now))
                        .build())));

    // Keep the autoEmbed field identical but add a regular type:vector field. The old
    // field-equality check compared only autoEmbed-typed fields, so this used to slip through;
    // re-validating like create rejects the mixed-type definition.
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .setFields(
                            List.of(
                                new VectorAutoEmbedFieldDefinition(
                                    storedModel, FieldPath.parse(VECTOR_PATH)),
                                new VectorDataFieldDefinition(
                                    FieldPath.parse("precomputedEmbedding"),
                                    new VectorFieldSpecification(
                                        VECTOR_DIMENSIONS,
                                        VECTOR_SIMILARITY,
                                        VECTOR_QUANTIZATION,
                                        new VectorIndexingAlgorithm.HnswIndexingAlgorithm()))))
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    BsonDocument response = command.run();
    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(
        response.getString("errmsg").getValue().contains("cannot mix regular vector fields"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testVectorToAutoEmbedConversion_unregisteredModel_rejected()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    Instant now = Instant.now();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
                        .withVectorFieldDefaultOptions(
                            VECTOR_PATH, VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION)
                        .withDefinitionVersion(Optional.of(1L))
                        .withDefinitionVersionCreatedAt(Optional.of(now))
                        .build())));

    // Converting a regular vector index to autoEmbed is allowed, but the conversion used to skip
    // create-validation entirely; re-validating rejects an unregistered model.
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .setFields(
                            List.of(
                                new VectorAutoEmbedFieldDefinition(
                                    "unregistered-model-" + System.nanoTime(),
                                    FieldPath.parse(VECTOR_PATH))))
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    BsonDocument response = command.run();
    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("are not supported"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithUppercaseModel_rejected()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-uppercase-model";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    assertSearchAutoEmbedUpdateRejected(model, model.toUpperCase(), "text", "must be lowercase");
  }

  @Test
  public void testSearchAutoEmbedUpdateWithUppercaseModality_rejected()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-uppercase-modality";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    assertSearchAutoEmbedUpdateRejected(model, model, "TEXT", "must be one of [text]");
  }

  /**
   * Runs an update of an existing Search autoEmbed index whose requested definition is raw BSON, so
   * the mixed-case value reaches the command's own parse step, and asserts a BAD_VALUE response
   * that leaves the catalog untouched.
   */
  private static void assertSearchAutoEmbedUpdateRejected(
      String existingModel, String requestedModel, String requestedModality, String expectedMessage)
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(toIndexEntry(autoEmbedSearchIndex(indexId, existingModel))));

    BsonDocument requestedDefinition =
        bson(
            """
            {
              "mappings": {
                "dynamic": false,
                "fields": {
                  "embedding": {"type": "autoEmbed", "model": "%s", "modality": "%s"}
                }
              }
            }
            """
                .formatted(requestedModel, requestedModality));
    var updateDefinition =
        new UpdateSearchIndexCommandDefinition(
            COLLECTION_NAME,
            Optional.of(indexId),
            Optional.empty(),
            Optional.empty(),
            requestedDefinition);

    BsonDocument response = makeTarget(mockAic, updateDefinition).run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains(expectedMessage));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithDynamicMappings_rejected()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-dynamic";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(toIndexEntry(autoEmbedSearchIndex(indexId, model))));

    // Dynamic mappings are allowed for ordinary Search indexes but rejected for auto-embedding
    // indexes, matching the MMS validation.
    var newMappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(true)
            .field("embedding", searchAutoEmbedField(model))
            .build();
    var updateDefinition =
        updateDefinitionWithSearchMappings(indexId, newMappings, Optional.empty());

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(
        response
            .getString("errmsg")
            .getValue()
            .contains("cannot use dynamic mappings at any level"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithStoredSource_rejected() throws MetadataServiceException {
    String model = "aic-update-search-ae-stored-source";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(toIndexEntry(autoEmbedSearchIndex(indexId, model))));

    // The derived serving definition drops storedSource, so a stored source that stores fields is
    // rejected until stored source is supported for auto-embedding indexes (CLOUDP-363302).
    var newMappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(false)
            .field("embedding", searchAutoEmbedField(model))
            .build();
    var updateDefinition =
        updateDefinitionWithSearchMappings(
            indexId, newMappings, Optional.of(StoredSourceDefinition.createIncludeAll()));

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("cannot use storedSource"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithUnsortableSort_rejected()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-unsortable-sort";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(toIndexEntry(autoEmbedSearchIndex(indexId, model))));

    // Sort on the autoEmbed source (string + autoEmbed) is unsortable; the rule the journal
    // parse enforces must reject at the command path too (CLOUDP-459819).
    var updateDefinition = unsortableAutoEmbedSortUpdate(indexId, model);

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("Sort fields are not sortable"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithUnsortableSortAndInvariantViolation_returnsBadValue()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-unsortable-sort-invariant";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    SearchIndexDefinition stored = autoEmbedSearchIndex(indexId, model);
    // Two catalog entries share a name, so the catalog invariants also fail. The definition-level
    // error must still win, matching the create path.
    when(mockAic.listIndexes(COLLECTION_UUID)).thenReturn(List.of(toIndexEntry(stored)));
    when(mockAic.listIndexDefinitions())
        .thenReturn(List.of(stored, autoEmbedSearchIndex(new ObjectId(), model)));

    var updateDefinition = unsortableAutoEmbedSortUpdate(indexId, model);

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("Sort fields are not sortable"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testSearchAutoEmbedUpdateWithAutoEmbedUnderEmbeddedDocuments_rejected()
      throws MetadataServiceException {
    String model = "aic-update-search-ae-embedded";
    EmbeddingModelCatalogTestUtils.registerAutoEmbedModel(model);

    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(toIndexEntry(autoEmbedSearchIndex(indexId, model))));

    // autoEmbed beneath embeddedDocuments cannot be built from the parsed definition types, so the
    // update rejects the definition while parsing it. The rejection is a client error.
    BsonDocument definitionBson =
        bson(
            """
            {
              "mappings": {
                "dynamic": false,
                "fields": {
                  "sections": {
                    "type": "embeddedDocuments",
                    "dynamic": false,
                    "fields": {
                      "embedding": {
                        "type": "autoEmbed",
                        "model": "%s",
                        "modality": "text"
                      }
                    }
                  }
                }
              }
            }
            """
                .formatted(model));
    var updateDefinition =
        new UpdateSearchIndexCommandDefinition(
            COLLECTION_NAME,
            Optional.of(indexId),
            Optional.empty(),
            Optional.of(IndexDefinition.Type.SEARCH),
            definitionBson);

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();

    assertEquals(0, response.getInt32("ok").getValue());
    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(
        response
            .getString("errmsg")
            .getValue()
            .contains("cannot define fields of type autoEmbed inside an embeddedDocuments field"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  private static void registerTestModel(String modelName) {
    EmbeddingModelCatalog.registerModelConfig(
        modelName,
        EmbeddingModelConfig.create(
            modelName,
            EmbeddingProvider.VOYAGE,
            new EmbeddingServiceConfig.EmbeddingConfig(
                Optional.of("us-east-1"),
                new EmbeddingServiceConfig.VoyageModelConfig(
                    Optional.of(1024),
                    Optional.of(EmbeddingServiceConfig.TruncationOption.START),
                    Optional.of(512),
                    Optional.of(100)),
                new EmbeddingServiceConfig.ErrorHandlingConfig(50, 50L, 10L, 0.1),
                new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                    "test-key", "2024-10-15T22:32:20.925Z"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty(),
                false,
                Optional.empty())));
  }

  @Test
  public void testUpdatingIndexTypeFails() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing vector index.
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .withVectorFieldDefaultOptions(
                            VECTOR_PATH, VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION)
                        .build())));

    // Try to update to a search index
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .searchIndex(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                        .build())
                .buildSearchIndexCommand();
    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    // Update command fails
    BsonDocument updateResponse = command.run();
    assertEquals(0, updateResponse.getInt32("ok").getValue());
    assertEquals(
        Errors.INVALID_INDEX_SPECIFICATION_OPTION.code, updateResponse.getInt32("code").getValue());
    assertEquals(
        "An index's type cannot be changed", updateResponse.getString("errmsg").getValue());
  }

  @Test
  public void testUpdatingIndexWrongType() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return some existing index.
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    VectorIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(indexId)
                        .name(VECTOR_INDEX_NAME)
                        .withVectorFieldDefaultOptions(
                            VECTOR_PATH, VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION)
                        .build())));

    // Try to update to a search index with a vector definition
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .searchIndex(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .addVectorField(
                            VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION, VECTOR_PATH)
                        .build())
                .buildSearchIndexCommand();
    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfig.getDefault());

    // Update command fails
    BsonDocument updateResponse = command.run();
    assertEquals(0, updateResponse.getInt32("ok").getValue());
    // The requested definition is client input, so it is BadValue rather than CommandFailed.
    assertEquals(Errors.BAD_VALUE.code, updateResponse.getInt32("code").getValue());
    assertEquals(Errors.BAD_VALUE.name, updateResponse.getString("codeName").getValue());
    assertEquals("\"mappings\" is required", updateResponse.getString("errmsg").getValue());
  }

  @Test
  public void missingAnalyzerFailsToUpdate() throws BsonParseException, MetadataServiceException {
    this.failsWithCommandFailed(
        "references non-existent analyzers: non-standard",
        bson(
            """
            {
              "name": "some-index",
              "type": "search",
              "definition": {
                "mappings": {"dynamic":  true},
                "analyzer": "non-standard",
              }
            }
            """));
  }

  private void failsWithCommandFailed(String expectedMessage, BsonDocument indexDefinition)
      throws BsonParseException, MetadataServiceException {
    NamedSearchIndex index;
    try (var parser = BsonDocumentParser.fromRoot(indexDefinition).build()) {
      index = NamedSearchIndex.fromBson(parser);
    }

    var objectId = new ObjectId();
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    SearchIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(objectId)
                        .name(index.name())
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true).build())
                        .build())));

    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .searchIndex(index.name())
                .withDefinition(index.definition())
                .buildSearchIndexCommand();

    var command = makeTarget(mockAic, updateDefinition);
    var response = command.run();
    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertEquals(expectedMessage, response.getString("errmsg").getValue());
  }

  private static FieldDefinition searchAutoEmbedField(String model) {
    return FieldDefinitionBuilder.builder()
        .searchAutoEmbed(new SearchAutoEmbedFieldDefinition(model))
        .build();
  }

  private static SearchIndexDefinition autoEmbedSearchIndex(ObjectId indexId, String model) {
    var mappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(false)
            .field("embedding", searchAutoEmbedField(model))
            .build();
    return SearchIndexDefinitionBuilder.builder()
        .database(DATABASE_NAME)
        .collectionUuid(COLLECTION_UUID)
        .lastObservedCollectionName(COLLECTION_NAME)
        .indexId(indexId)
        .name(INDEX_NAME)
        .indexFeatureVersion(SearchIndexCapabilities.CURRENT_FEATURE_VERSION)
        .mappings(mappings)
        .build();
  }

  /** An update whose sort targets the dual-role autoEmbed source, which is not sortable. */
  private static UpdateSearchIndexCommandDefinition unsortableAutoEmbedSortUpdate(
      ObjectId indexId, String model) {
    var newMappings =
        DocumentFieldDefinitionBuilder.builder()
            .dynamic(false)
            .field(
                "description",
                FieldDefinitionBuilder.builder()
                    .string(StringFieldDefinitionBuilder.builder().build())
                    .searchAutoEmbed(new SearchAutoEmbedFieldDefinition(model))
                    .build())
            .build();
    var userDefinition =
        new UserSearchIndexDefinition(
            Optional.empty(),
            Optional.empty(),
            newMappings,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(
                new Sort(
                    ImmutableList.of(
                        new MongotSortField(
                            FieldPath.newRoot("description"), UserFieldSortOptions.DEFAULT_ASC)))),
            Optional.empty(),
            1);
    return (UpdateSearchIndexCommandDefinition)
        ManageSearchIndexCommandDefinitionBuilder.updateIndex()
            .withIndexId(indexId)
            .withDefinition(userDefinition)
            .buildSearchIndexCommand();
  }

  private static UpdateSearchIndexCommandDefinition updateDefinitionWithSearchMappings(
      ObjectId indexId,
      DocumentFieldDefinition mappings,
      Optional<StoredSourceDefinition> storedSource) {
    var userDefinition =
        new UserSearchIndexDefinition(
            Optional.empty(),
            Optional.empty(),
            mappings,
            Optional.empty(),
            storedSource,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            1);
    return (UpdateSearchIndexCommandDefinition)
        ManageSearchIndexCommandDefinitionBuilder.updateIndex()
            .withIndexId(indexId)
            .withDefinition(userDefinition)
            .buildSearchIndexCommand();
  }

  private static @NotNull AicUpdateSearchIndexCommand makeTarget(
      AuthoritativeIndexCatalog mockAic, UpdateSearchIndexCommandDefinition updateDefinition) {
    return new AicUpdateSearchIndexCommand(
        mockAic,
        mock(CatalogAccessGuard.class),
        DATABASE_NAME,
        COLLECTION_UUID,
        COLLECTION_NAME,
        Optional.empty(),
        updateDefinition,
        IndexDefinitionConfig.getDefault());
  }

  private static IndexEntry toIndexEntry(IndexDefinition def) {
    return new IndexEntry(
        new AuthoritativeIndexKey(COLLECTION_UUID, def.getName()),
        def.getIndexId(),
        1,
        def.toBson(),
        Optional.empty());
  }

  @Test
  public void testTopologyMismatchExceptionReturnsCommandFailed() throws Exception {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var mockGuard = mock(CatalogAccessGuard.class);
    doThrow(new TopologyMismatchException("router topology mismatch"))
        .when(mockGuard)
        .requireTopologyMatch();

    var definition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                        .build())
                .buildSearchIndexCommand();
    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mockGuard,
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            definition,
            IndexDefinitionConfig.getDefault());
    var response = command.run();

    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertEquals(Errors.COMMAND_FAILED.name, response.getString("codeName").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("router topology mismatch"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void testCheckedMongoExceptionReturnsCommandFailed() throws Exception {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var mockGuard = mock(CatalogAccessGuard.class);
    doThrow(new CheckedMongoException(new MongoException("mongo connection failed")))
        .when(mockGuard)
        .requireTopologyMatch();

    var definition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                        .build())
                .buildSearchIndexCommand();
    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mockGuard,
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            definition,
            IndexDefinitionConfig.getDefault());
    var response = command.run();

    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertEquals(Errors.COMMAND_FAILED.name, response.getString("codeName").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("mongo connection failed"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void maybeLoadShed_alwaysReturnsFalse() {
    AuthoritativeIndexCatalog mockAic = mock(AuthoritativeIndexCatalog.class);
    var definition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                        .build())
                .buildSearchIndexCommand();
    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            definition,
            IndexDefinitionConfig.getDefault());
    assertFalse(command.maybeLoadShed());
  }

  @Test
  public void testUpdateSearchIndexExceedingMaxNestingLevelRejected()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);

    // Return an existing search index to update.
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                toIndexEntry(
                    SearchIndexDefinitionBuilder.builder()
                        .database(DATABASE_NAME)
                        .collectionUuid(COLLECTION_UUID)
                        .lastObservedCollectionName(COLLECTION_NAME)
                        .indexId(new ObjectId())
                        .name(INDEX_NAME)
                        .mappings(
                            DocumentFieldDefinitionBuilder.builder()
                                .field(
                                    "field",
                                    FieldDefinitionBuilder.builder()
                                        .string(StringFieldDefinitionBuilder.builder().build())
                                        .build())
                                .build())
                        .definitionVersion(1L)
                        .definitionVersionCreatedAt(Instant.now())
                        .build())));

    // Update to a definition that nests two layers of embeddedDocuments fields.
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(INDEX_NAME)
                .withDefinition(
                    UserSearchIndexDefinitionBuilder.builder()
                        .mappings(twoLayerEmbeddedDocumentsMappings())
                        .build())
                .buildSearchIndexCommand();

    var command =
        new AicUpdateSearchIndexCommand(
            mockAic,
            mock(CatalogAccessGuard.class),
            DATABASE_NAME,
            COLLECTION_UUID,
            COLLECTION_NAME,
            Optional.empty(),
            updateDefinition,
            IndexDefinitionConfigBuilder.builder().maxEmbeddedDocumentsNestingLevel(1).build());

    var response = command.run();

    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertEquals(Errors.BAD_VALUE.name, response.getString("codeName").getValue());
    assertTrue(
        response
            .getString("errmsg")
            .getValue()
            .contains(
                "defines 2 layers of embeddedDocuments fields; "
                    + "indexes may nest a maximum of 1 embeddedDocuments inside one another"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  /** Builds mappings that nest two layers of {@code embeddedDocuments} fields. */
  private static DocumentFieldDefinitionBuilder twoLayerEmbeddedDocumentsMappings() {
    return DocumentFieldDefinitionBuilder.builder()
        .field(
            "foo",
            FieldDefinitionBuilder.builder()
                .embeddedDocuments(
                    EmbeddedDocumentsFieldDefinitionBuilder.builder()
                        .dynamic(true)
                        .field(
                            "bar",
                            FieldDefinitionBuilder.builder()
                                .embeddedDocuments(
                                    EmbeddedDocumentsFieldDefinitionBuilder.builder()
                                        .dynamic(true)
                                        .build())
                                .build())
                        .build())
                .build());
  }

  @Test
  public void update_oldDefinitionWithUnknownField_replacesItWithCarriedFields()
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    ViewDefinition view =
        ViewDefinition.existing(
            "myView", List.of(new BsonDocument("$set", new BsonDocument("a", new BsonInt32(1)))));
    BsonDocument oldDefinition =
        SearchIndexDefinitionBuilder.builder()
            .database(DATABASE_NAME)
            .collectionUuid(COLLECTION_UUID)
            .lastObservedCollectionName(COLLECTION_NAME)
            .indexId(indexId)
            .name(INDEX_NAME)
            .view(view)
            .dynamicMapping()
            .definitionVersion(2L)
            .materializedViewNameFormatVersion(3L)
            .build()
            .toBson()
            .append("fieldFromTheFuture", new BsonInt32(1));
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(entryWithDefinition(indexId, oldDefinition)));

    BsonDocument response = makeTarget(mockAic, dynamicSearchUpdate()).run();

    assertEquals(1, response.getInt32("ok").getValue());
    ArgumentCaptor<SearchIndexDefinition> captor =
        ArgumentCaptor.forClass(SearchIndexDefinition.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME)), captor.capture(), any());
    assertEquals(indexId, captor.getValue().getIndexId());
    assertEquals(INDEX_NAME, captor.getValue().getName());
    assertEquals(Optional.of(3L), captor.getValue().getDefinitionVersion());
    assertEquals(Optional.of(view), captor.getValue().getView());
    assertEquals(Optional.of(3L), captor.getValue().getMaterializedViewNameFormatVersion());
  }

  @Test
  public void update_oldDefinitionVersionNotANumber_failsWithoutWriting()
      throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        readableOldDefinition().append("definitionVersion", new BsonString("three")));
  }

  @Test
  public void update_oldTypeUnknown_failsWithoutWriting() throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        readableOldDefinition().append("type", new BsonString("futureType")));
  }

  @Test
  public void update_oldViewNotADocument_failsWithoutWriting() throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        readableOldDefinition().append("view", new BsonString("notAView")));
  }

  @Test
  public void update_oldMaterializedViewNameFormatVersionNotANumber_failsWithoutWriting()
      throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        readableOldDefinition().append("materializedViewNameFormatVersion", new BsonString("one")));
  }

  @Test
  public void update_oldVectorFieldTypeUnknownAfterAutoEmbedField_failsWithoutWriting()
      throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        new BsonDocument("type", new BsonString("vectorSearch"))
            .append(
                "fields",
                new BsonArray(
                    List.of(
                        new BsonDocument("type", new BsonString("autoEmbed"))
                            .append("path", new BsonString(VECTOR_PATH)),
                        new BsonDocument("type", new BsonString("futureFieldType"))
                            .append("path", new BsonString(VECTOR_PATH))))));
  }

  @Test
  public void update_oldVectorDefinitionWithoutFields_failsWithoutWriting()
      throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(new BsonDocument("type", new BsonString("vectorSearch")));
  }

  @Test
  public void update_oldVectorDefinitionWithEmptyFields_failsWithoutWriting()
      throws MetadataServiceException {
    assertUpdateFailsWithoutWriting(
        new BsonDocument("type", new BsonString("vectorSearch")).append("fields", new BsonArray()));
  }

  @Test
  public void update_unreadableAutoEmbedVectorToPlainVector_rejected()
      throws MetadataServiceException {
    String storedModel = "aic-update-unreadable-model";
    registerTestModel(storedModel);
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    BsonDocument oldDefinition =
        VectorIndexDefinitionBuilder.builder()
            .database(DATABASE_NAME)
            .collectionUuid(COLLECTION_UUID)
            .lastObservedCollectionName(COLLECTION_NAME)
            .indexId(indexId)
            .name(VECTOR_INDEX_NAME)
            .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
            .withAutoEmbedField(VECTOR_PATH, storedModel)
            .build()
            .toBson()
            .append("fieldFromTheFuture", new BsonInt32(1));
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, VECTOR_INDEX_NAME),
                    indexId,
                    1,
                    oldDefinition,
                    Optional.empty())));
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .setFields(
                            List.of(
                                new VectorDataFieldDefinition(
                                    FieldPath.parse(VECTOR_PATH),
                                    new VectorFieldSpecification(
                                        VECTOR_DIMENSIONS,
                                        VECTOR_SIMILARITY,
                                        VECTOR_QUANTIZATION,
                                        new VectorIndexingAlgorithm.HnswIndexingAlgorithm()))))
                        .build())
                .buildSearchIndexCommand();

    BsonDocument response = makeTarget(mockAic, updateDefinition).run();

    assertEquals(Errors.BAD_VALUE.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("cannot convert"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  @Test
  public void update_unreadablePlainVectorToPlainVector_succeeds() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    BsonDocument oldDefinition =
        VectorIndexDefinitionBuilder.builder()
            .database(DATABASE_NAME)
            .collectionUuid(COLLECTION_UUID)
            .lastObservedCollectionName(COLLECTION_NAME)
            .indexId(indexId)
            .name(VECTOR_INDEX_NAME)
            .indexFeatureVersion(VectorIndexCapabilities.CURRENT_FEATURE_VERSION)
            .withVectorFieldDefaultOptions(
                VECTOR_PATH, VECTOR_DIMENSIONS, VECTOR_SIMILARITY, VECTOR_QUANTIZATION)
            .withDefinitionVersion(Optional.of(1L))
            .build()
            .toBson()
            .append("fieldFromTheFuture", new BsonInt32(1));
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(
            List.of(
                new IndexEntry(
                    new AuthoritativeIndexKey(COLLECTION_UUID, VECTOR_INDEX_NAME),
                    indexId,
                    1,
                    oldDefinition,
                    Optional.empty())));
    var updateDefinition =
        (UpdateSearchIndexCommandDefinition)
            ManageSearchIndexCommandDefinitionBuilder.updateIndex()
                .withIndexName(VECTOR_INDEX_NAME)
                .withDefinition(
                    UserVectorIndexDefinitionBuilder.builder()
                        .addVectorField(
                            VECTOR_DIMENSIONS + 1,
                            VECTOR_SIMILARITY,
                            VECTOR_QUANTIZATION,
                            VECTOR_PATH)
                        .build())
                .buildSearchIndexCommand();

    BsonDocument response = makeTarget(mockAic, updateDefinition).run();

    assertEquals(1, response.getInt32("ok").getValue());
    ArgumentCaptor<VectorIndexDefinition> captor =
        ArgumentCaptor.forClass(VectorIndexDefinition.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, VECTOR_INDEX_NAME)),
            captor.capture(),
            any());
    assertEquals(indexId, captor.getValue().getIndexId());
    assertEquals(Optional.of(2L), captor.getValue().getDefinitionVersion());
    assertFalse(captor.getValue().isAutoEmbeddingIndex());
    assertFalse(captor.getValue().toBson().containsKey("fieldFromTheFuture"));
  }

  @Test
  public void update_emptyOldDefinition_replacesItWithDefaults() throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    var indexId = new ObjectId();
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(entryWithDefinition(indexId, new BsonDocument())));

    BsonDocument response = makeTarget(mockAic, dynamicSearchUpdate()).run();

    assertEquals(1, response.getInt32("ok").getValue());
    ArgumentCaptor<SearchIndexDefinition> captor =
        ArgumentCaptor.forClass(SearchIndexDefinition.class);
    verify(mockAic)
        .updateIndex(
            eq(new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME)), captor.capture(), any());
    assertEquals(indexId, captor.getValue().getIndexId());
    assertEquals(Optional.of(1L), captor.getValue().getDefinitionVersion());
    assertEquals(Optional.empty(), captor.getValue().getView());
  }

  /**
   * A carried field that is present but unreadable must fail the update rather than be defaulted.
   */
  private static void assertUpdateFailsWithoutWriting(BsonDocument oldDefinition)
      throws MetadataServiceException {
    var mockAic = mock(AuthoritativeIndexCatalog.class);
    when(mockAic.listIndexes(COLLECTION_UUID))
        .thenReturn(List.of(entryWithDefinition(new ObjectId(), oldDefinition)));

    BsonDocument response = makeTarget(mockAic, dynamicSearchUpdate()).run();

    assertEquals(Errors.COMMAND_FAILED.code, response.getInt32("code").getValue());
    assertTrue(response.getString("errmsg").getValue().contains("unrecognized format"));
    verify(mockAic, never()).updateIndex(any(), any(), any());
  }

  private static BsonDocument readableOldDefinition() {
    return SearchIndexDefinitionBuilder.builder()
        .database(DATABASE_NAME)
        .collectionUuid(COLLECTION_UUID)
        .lastObservedCollectionName(COLLECTION_NAME)
        .indexId(new ObjectId())
        .name(INDEX_NAME)
        .dynamicMapping()
        .build()
        .toBson();
  }

  private static IndexEntry entryWithDefinition(ObjectId indexId, BsonDocument definition) {
    return new IndexEntry(
        new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME),
        indexId,
        1,
        definition,
        Optional.empty());
  }

  private static UpdateSearchIndexCommandDefinition dynamicSearchUpdate() {
    return (UpdateSearchIndexCommandDefinition)
        ManageSearchIndexCommandDefinitionBuilder.updateIndex()
            .withIndexName(INDEX_NAME)
            .withDefinition(
                UserSearchIndexDefinitionBuilder.builder()
                    .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true))
                    .build())
            .buildSearchIndexCommand();
  }
}
