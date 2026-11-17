package com.xgen.mongot.index.definition;

import com.google.common.base.Objects;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.Var;
import com.xgen.mongot.index.version.IndexEngine;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DateUtil;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import com.xgen.mongot.util.bson.parser.FieldPathField;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class VectorIndexDefinition implements IndexDefinition {
  private static final Logger LOG = LoggerFactory.getLogger(VectorIndexDefinition.class);

  public static class Fields {
    private static final Field.Required<List<VectorIndexFieldDefinition>> FIELDS =
        Field.builder("fields")
            .classField(VectorIndexFieldDefinition::fromBson)
            .disallowUnknownFields()
            .asList()
            .mustNotBeEmpty()
            .required();

    // Parse-only: fields[*].type from a raw, possibly unreadable, definition. Every element is
    // read, so an invalid type throws regardless of its position. Required and non-empty, as in
    // FIELDS.
    private static final Field.Required<List<VectorIndexFieldDefinition.Type>> FIELD_TYPES =
        Field.builder(FIELDS.getName())
            .classField(
                (DocumentParser parser) ->
                    parser.getField(VectorIndexFieldDefinition.Fields.TYPE).unwrap(),
                type -> Check.unreachable("Serialization not supported for FIELD_TYPES"))
            .allowUnknownFields()
            .asList()
            .mustNotBeEmpty()
            .required();

    /**
     * Optional top-level path to the array field containing embedded documents with vector fields.
     * When present, the vector fields in {@link #FIELDS} whose path is under this root are indexed
     * as nested, and each array element is written as a separate Lucene document in a block. Only
     * one nested root is allowed per index.
     */
    public static final Field.Optional<FieldPath> NESTED_ROOT =
        Field.builder("nestedRoot")
            .classField(FieldPathField::parse, FieldPathField::encode)
            .optional()
            .noDefault();

    /** See {@link VectorIndexCapabilities} for reason for default value to be 3 */
    public static final Field.WithDefault<Integer> INDEX_FEATURE_VERSION =
        Field.builder("indexFeatureVersion").intField().optional().withDefault(3);

    /**
     * Optional top-level option naming the field whose value partitions the index into namespaces,
     * e.g. {@code indexNamespace: { path: "tenantID" }}. Its presence makes the index a vectorlite
     * index, with exactly one {@code type: "vector"} field. Queries against an index with an
     * indexNamespace must supply a matching {@code indexNamespace} equality.
     */
    public static final Field.Optional<IndexNamespaceDefinition> INDEX_NAMESPACE =
        Field.builder("indexNamespace")
            .classField(IndexNamespaceDefinition::fromBson)
            .disallowUnknownFields()
            .optional()
            .noDefault();
  }

  private final ObjectId indexId;
  private final String name;
  private final String database;
  private volatile String lastObservedCollectionName;
  private final UUID collectionUuid;
  private final Optional<ViewDefinition> view;
  private final int numPartitions;
  private final ImmutableList<VectorIndexFieldDefinition> fields;
  private final Optional<FieldPath> nestedRoot;
  private final Optional<IndexNamespaceDefinition> indexNamespace;
  private final int indexFeatureVersion;
  private final Optional<Long> definitionVersion;
  private final Optional<Instant> definitionVersionCreatedAt;
  private final Optional<ObjectId> definitionVersionId;
  private final Optional<StoredSourceDefinition> storedSource;
  private final boolean isAutoEmbeddingIndex;
  private final boolean isCustomVectorEngineIndex;
  private final int parsedAutoEmbeddingFeatureVersion;
  private final ImmutableMap<FieldPath, String> modelNamePerPath;

  private final VectorIndexFieldMapping mappings;
  private final Optional<ObjectId> indexIdAtCreationTime;
  private final Optional<Long> autoEmbeddingDefinitionVersion;
  private final Optional<Long> materializedViewNameFormatVersion;

  /** Constructs a new VectorIndexDefinition for a MongoDB Atlas Search vector index. */
  public VectorIndexDefinition(
      ObjectId indexId,
      String name,
      String database,
      String lastObservedCollectionName,
      UUID collectionUuid,
      Optional<ViewDefinition> view,
      int numPartitions,
      List<VectorIndexFieldDefinition> fields,
      int parsedIndexFeatureVersion,
      Optional<Long> definitionVersion,
      Optional<Instant> definitionVersionCreatedAt,
      Optional<ObjectId> definitionVersionId,
      Optional<StoredSourceDefinition> storedSource,
      Optional<FieldPath> nestedRoot,
      Optional<IndexNamespaceDefinition> indexNamespace,
      Optional<ObjectId> indexIdAtCreationTime,
      Optional<Long> autoEmbeddingDefinitionVersion,
      Optional<Long> materializedViewNameFormatVersion) {
    this.indexId = indexId;
    this.name = name;
    this.database = database;
    this.lastObservedCollectionName = lastObservedCollectionName;
    this.collectionUuid = collectionUuid;
    this.view = view;
    this.numPartitions = numPartitions;
    this.fields = ImmutableList.copyOf(fields);
    this.nestedRoot = nestedRoot;
    this.indexNamespace = indexNamespace;
    this.indexFeatureVersion = parsedIndexFeatureVersion;
    this.definitionVersion = definitionVersion;
    this.definitionVersionCreatedAt = definitionVersionCreatedAt;
    this.definitionVersionId = definitionVersionId;
    this.storedSource = storedSource;
    this.mappings = VectorIndexFieldMapping.create(fields, nestedRoot);
    this.isAutoEmbeddingIndex = calculateIsAutoEmbeddingIndex(fields);
    this.isCustomVectorEngineIndex =
        indexNamespace.isPresent()
            || fields.stream()
                .filter(VectorIndexFieldDefinition::isVectorField)
                .anyMatch(f -> f.asVectorField().specification().isCustomVectorEngine());
    this.parsedAutoEmbeddingFeatureVersion = calculateAutoEmbeddingFeatureVersion(fields);
    this.modelNamePerPath = calculateAutoEmbeddingModelName(fields);

    this.storedSource.ifPresent(
        storedSourceDefinition ->
            Check.checkArg(
                !storedSourceDefinition.isAllIncluded(),
                "storedSource: true is not supported for vector indexes. "
                    + "Accepted values are include, exclude, or false."));
    Check.checkArg(
        validateVectorEngines(fields, indexNamespace.isPresent()).isEmpty(),
        "vector fields must all use the same engine, and a vectorlite index has exactly one vector"
            + " field");
    this.indexIdAtCreationTime = indexIdAtCreationTime;
    this.autoEmbeddingDefinitionVersion = autoEmbeddingDefinitionVersion;
    this.materializedViewNameFormatVersion = materializedViewNameFormatVersion;
  }

  @Override
  public Type getType() {
    return Type.VECTOR_SEARCH;
  }

  @Override
  public ObjectId getIndexId() {
    return this.indexId;
  }

  @Override
  public String getName() {
    return this.name;
  }

  @Override
  public String getDatabase() {
    return this.database;
  }

  @Override
  public UUID getCollectionUuid() {
    return this.collectionUuid;
  }

  @Override
  public String getLastObservedCollectionName() {
    return this.lastObservedCollectionName;
  }

  @Override
  public void setLastObservedCollectionName(String name) {
    this.lastObservedCollectionName = name;
  }

  @Override
  public Optional<ViewDefinition> getView() {
    return this.view;
  }

  @Override
  public int getNumPartitions() {
    return this.numPartitions;
  }

  @Override
  public VectorIndexCapabilities getIndexCapabilities(IndexFormatVersion version) {
    return new VectorIndexCapabilities(version, this.indexFeatureVersion);
  }

  public ImmutableList<VectorIndexFieldDefinition> getFields() {
    return this.fields;
  }

  public Optional<FieldPath> getNestedRoot() {
    return this.mappings.nestedRoot();
  }

  /**
   * Returns the nestedRoot as originally specified in the index definition, bypassing {@link
   * VectorIndexFieldMapping}. Used for validation in {@link
   * com.xgen.atlas.config.provider.mms.ValidatedConfCallResponse}.
   */
  public Optional<FieldPath> getRawNestedRoot() {
    return this.nestedRoot;
  }

  public Optional<IndexNamespaceDefinition> getIndexNamespace() {
    return this.indexNamespace;
  }

  @Override
  public int getParsedIndexFeatureVersion() {
    return this.indexFeatureVersion;
  }

  public VectorIndexFieldMapping getMappings() {
    return this.mappings;
  }

  @Override
  public Optional<Long> getDefinitionVersion() {
    return this.definitionVersion;
  }

  @Override
  public Optional<Instant> getDefinitionVersionCreatedAt() {
    return this.definitionVersionCreatedAt;
  }

  @Override
  public Optional<ObjectId> getDefinitionVersionId() {
    return this.definitionVersionId;
  }

  @Override
  public StoredSourceDefinition getStoredSource() {
    return this.storedSource.orElse(StoredSourceDefinition.defaultValue());
  }

  @Override
  public VectorFieldDefinitionResolver createFieldDefinitionResolver(
      IndexFormatVersion indexFormatVersion) {
    return new VectorFieldDefinitionResolver(this, indexFormatVersion);
  }

  public boolean isCustomVectorEngineIndex() {
    return this.isCustomVectorEngineIndex;
  }

  /**
   * Returns the single vector field routed to the vectorlite engine. In the legacy syntax the field
   * is marked with {@code engine: "custom"}; when the index is vectorlite by virtue of its {@code
   * indexNamespace}, the sole {@code type: "vector"} field is used instead.
   */
  public Optional<VectorIndexVectorFieldDefinition> getVectorliteVectorField() {
    if (!this.isCustomVectorEngineIndex) {
      return Optional.empty();
    }
    return this.fields.stream()
        .filter(VectorIndexFieldDefinition::isVectorField)
        .map(VectorIndexFieldDefinition::asVectorField)
        .filter(f -> f.specification().isCustomVectorEngine())
        .findFirst()
        .or(
            () ->
                this.fields.stream()
                    .filter(VectorDataFieldDefinition.class::isInstance)
                    .map(VectorIndexFieldDefinition::asVectorField)
                    .findFirst());
  }

  @Override
  public IndexEngine engine() {
    return this.isCustomVectorEngineIndex ? IndexEngine.VECTORLITE : IndexEngine.LUCENE;
  }

  @Override
  public boolean isAutoEmbeddingIndex() {
    return this.isAutoEmbeddingIndex;
  }

  @Override
  public Optional<ObjectId> getIndexIdAtCreationTime() {
    return this.indexIdAtCreationTime;
  }

  @Override
  public Optional<Long> getAutoEmbeddingDefinitionVersion() {
    return this.autoEmbeddingDefinitionVersion;
  }

  @Override
  public Optional<Long> getMaterializedViewNameFormatVersion() {
    return this.materializedViewNameFormatVersion;
  }

  /**
   * Returns autoEmbedding feature version if any field requires auto-embedding. Returns 0 if no
   * auto embedding field in index. Returns 1 if auto embedding field is text type and no Mat View
   * needed. Returns 2 if auto embedding field is built on top of Mat View collection. 3+ are
   * reserved for future Mat View collection schemas .
   *
   * <p>Auto-embedding is only supported in {@link VectorIndexDefinition}. A vector index field
   * requires auto-embedding if it is specified with type {@link
   * VectorIndexFieldDefinition.Type#TEXT} or {@link VectorIndexFieldDefinition.Type#AUTO_EMBED}.
   */
  @Override
  public int getParsedAutoEmbeddingFeatureVersion() {
    return this.parsedAutoEmbeddingFeatureVersion;
  }

  /** Returns embedding model per FieldPath */
  @Override
  public ImmutableMap<FieldPath, String> getModelNamePerPath() {
    return this.modelNamePerPath;
  }

  @Override
  public BsonDocument toBson() {
    var builder =
        BsonDocumentBuilder.builder()
            .field(IndexDefinition.Fields.TYPE, this.getType())
            .field(IndexDefinition.Fields.INDEX_ID, this.indexId)
            .field(IndexDefinition.Fields.NAME, this.name)
            .field(IndexDefinition.Fields.DATABASE, this.database)
            .field(
                IndexDefinition.Fields.LAST_OBSERVED_COLLECTION_NAME,
                this.lastObservedCollectionName)
            .field(IndexDefinition.Fields.COLLECTION_UUID, this.collectionUuid)
            .field(IndexDefinition.Fields.VIEW, this.view)
            .field(IndexDefinition.Fields.NUM_PARTITIONS, this.numPartitions)
            .field(Fields.NESTED_ROOT, this.nestedRoot)
            .field(Fields.INDEX_NAMESPACE, this.indexNamespace)
            .field(Fields.FIELDS, this.fields)
            .field(IndexDefinition.Fields.DEFINITION_VERSION, this.definitionVersion)
            .field(
                IndexDefinition.Fields.DEFINITION_VERSION_CREATED_AT,
                this.definitionVersionCreatedAt.map(DATE_FORMAT::format))
            .field(IndexDefinition.Fields.DEFINITION_VERSION_ID, this.definitionVersionId)
            .field(Fields.INDEX_FEATURE_VERSION, this.indexFeatureVersion)
            .field(IndexDefinition.Fields.STORED_SOURCE, this.storedSource)
            .fieldOmitDefaultValue(
                IndexDefinition.Fields.INDEX_ID_AT_CREATION_TIME,
                this.indexIdAtCreationTime,
                this.indexId)
            .field(
                IndexDefinition.Fields.AUTO_EMBEDDING_DEFINITION_VERSION,
                this.autoEmbeddingDefinitionVersion)
            .field(
                IndexDefinition.Fields.MATERIALIZED_VIEW_NAME_FORMAT_VERSION,
                this.materializedViewNameFormatVersion);

    return builder.build();
  }

  public static VectorIndexDefinition fromBson(BsonDocument document) throws BsonParseException {
    // Atlas sends extra fields that we don't care about, such as "createdDate" and
    // "lastUpdatedDate", so ignore any extra fields.
    try (var parser = BsonDocumentParser.fromRoot(document).allowUnknownFields(true).build()) {
      return fromBson(parser);
    }
  }

  public static VectorIndexDefinition fromBson(DocumentParser parser) throws BsonParseException {
    Type type = parser.getField(IndexDefinition.Fields.TYPE).unwrap();
    if (!type.equals(Type.VECTOR_SEARCH)) {
      parser.getContext().handleSemanticError("Expected index of type vectorSearch");
    }

    ObjectId indexId = parser.getField(IndexDefinition.Fields.INDEX_ID).unwrap();
    int parsedIndexFeatureVersion = parser.getField(Fields.INDEX_FEATURE_VERSION).unwrap();
    if (parsedIndexFeatureVersion > VectorIndexCapabilities.CURRENT_FEATURE_VERSION) {
      LOG.warn(
          "indexFeatureVersion [{}] is higher than current IFV [{}] for index [{}]",
          parsedIndexFeatureVersion,
          VectorIndexCapabilities.CURRENT_FEATURE_VERSION,
          indexId);
    }
    var fields = parser.getField(Fields.FIELDS).unwrap();
    var uniquePathsCount =
        fields.stream().map(VectorIndexFieldDefinition::getPath).distinct().count();
    if (uniquePathsCount < fields.size()) {
      parser
          .getContext()
          .handleSemanticError("Vector and filter fields should have distinct paths");
    }

    Optional<StoredSourceDefinition> storedSource =
        parser.getField(IndexDefinition.Fields.STORED_SOURCE).unwrap();
    if (storedSource.isPresent() && storedSource.get().isAllIncluded()) {
      parser.getContext().handleSemanticError("storedSource true not allowed for vector indexes");
    }

    Optional<IndexNamespaceDefinition> indexNamespace =
        parser.getField(Fields.INDEX_NAMESPACE).unwrap();

    Optional<String> engineError = validateVectorEngines(fields, indexNamespace.isPresent());
    if (engineError.isPresent()) {
      parser.getContext().handleSemanticError(engineError.get());
    }

    return new VectorIndexDefinition(
        parser.getField(IndexDefinition.Fields.INDEX_ID).unwrap(),
        parser.getField(IndexDefinition.Fields.NAME).unwrap(),
        parser.getField(IndexDefinition.Fields.DATABASE).unwrap(),
        parser.getField(IndexDefinition.Fields.LAST_OBSERVED_COLLECTION_NAME).unwrap(),
        parser.getField(IndexDefinition.Fields.COLLECTION_UUID).unwrap(),
        parser.getField(IndexDefinition.Fields.VIEW).unwrap(),
        parser.getField(IndexDefinition.Fields.NUM_PARTITIONS).unwrap(),
        fields,
        // Initialize with the minimum of the two IndexFeatureVersion values
        Integer.min(parsedIndexFeatureVersion, VectorIndexCapabilities.CURRENT_FEATURE_VERSION),
        parser.getField(IndexDefinition.Fields.DEFINITION_VERSION).unwrap(),
        DateUtil.parseInstantFromString(
            parser, DATE_FORMAT, IndexDefinition.Fields.DEFINITION_VERSION_CREATED_AT),
        parser.getField(IndexDefinition.Fields.DEFINITION_VERSION_ID).unwrap(),
        storedSource,
        parser.getField(Fields.NESTED_ROOT).unwrap(),
        indexNamespace,
        parser.getField(IndexDefinition.Fields.INDEX_ID_AT_CREATION_TIME).unwrap(),
        parser.getField(IndexDefinition.Fields.AUTO_EMBEDDING_DEFINITION_VERSION).unwrap(),
        parser.getField(IndexDefinition.Fields.MATERIALIZED_VIEW_NAME_FORMAT_VERSION).unwrap());
  }

  /**
   * Vector fields must all use one engine, and a vectorlite index has exactly one vector field: the
   * whole index is routed by engine, and the vectorlite engine indexes a single field.
   *
   * <p>A vectorlite index is either the legacy syntax (a vector field with {@code engine:
   * "custom"}) or the {@code indexNamespace} syntax, in which case the sole {@code type: "vector"}
   * field is routed to the vectorlite engine.
   */
  public static Optional<String> validateVectorEngines(
      List<VectorIndexFieldDefinition> fields, boolean hasIndexNamespace) {
    List<VectorIndexVectorFieldDefinition> vectors =
        fields.stream()
            .filter(VectorIndexFieldDefinition::isVectorField)
            .map(VectorIndexFieldDefinition::asVectorField)
            .toList();
    long custom = vectors.stream().filter(f -> f.specification().isCustomVectorEngine()).count();
    if (hasIndexNamespace) {
      long dataVectorFields =
          vectors.stream().filter(VectorDataFieldDefinition.class::isInstance).count();
      if (dataVectorFields != vectors.size()) {
        return Optional.of(
            "indexNamespace is only supported with vector fields of type \"vector\"");
      }
      if (custom > 0 && custom != dataVectorFields) {
        return Optional.of(
            "vector fields must all use the same engine; cannot mix custom engine and Lucene"
                + " vector fields in one index");
      }
      if (dataVectorFields != 1) {
        return Optional.of("a vectorlite index supports exactly one vector field");
      }
      return Optional.empty();
    }
    if (custom == 0) {
      return Optional.empty();
    }
    if (custom != vectors.size()) {
      return Optional.of(
          "vector fields must all use the same engine; cannot mix custom engine and Lucene vector"
              + " fields in one index");
    }
    if (custom > 1) {
      return Optional.of("a custom engine vector index supports exactly one vector field");
    }
    return Optional.empty();
  }

  public VectorIndexDefinition withUpdatedViewDefinition(ViewDefinition updatedViewDefinition) {
    return new VectorIndexDefinition(
        this.indexId,
        this.name,
        this.database,
        this.lastObservedCollectionName,
        this.collectionUuid,
        Optional.of(updatedViewDefinition),
        this.numPartitions,
        this.fields,
        this.indexFeatureVersion,
        this.definitionVersion,
        this.definitionVersionCreatedAt,
        this.definitionVersionId,
        this.storedSource,
        this.nestedRoot,
        this.indexNamespace,
        this.indexIdAtCreationTime,
        this.autoEmbeddingDefinitionVersion,
        this.materializedViewNameFormatVersion);
  }

  @Override
  public boolean equals(Object o) {
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    VectorIndexDefinition that = (VectorIndexDefinition) o;
    return this.numPartitions == that.numPartitions
        && Objects.equal(this.indexId, that.indexId)
        && Objects.equal(this.name, that.name)
        && Objects.equal(this.database, that.database)
        && Objects.equal(this.lastObservedCollectionName, that.lastObservedCollectionName)
        && Objects.equal(this.collectionUuid, that.collectionUuid)
        && Objects.equal(this.view, that.view)
        && Objects.equal(this.fields, that.fields)
        && Objects.equal(this.nestedRoot, that.nestedRoot)
        && Objects.equal(this.indexNamespace, that.indexNamespace)
        && this.indexFeatureVersion == that.indexFeatureVersion
        && Objects.equal(this.definitionVersion, that.definitionVersion)
        // When serializing to BSON we convert to a string with second granularity (See
        // IndexDefinition#DATE_FORMAT). So the deserialized object equals the original we can only
        // compare with second granularity.
        && Objects.equal(
            this.definitionVersionCreatedAt.map(Instant::getEpochSecond),
            that.definitionVersionCreatedAt.map(Instant::getEpochSecond))
        && Objects.equal(this.definitionVersionId, that.definitionVersionId)
        && Objects.equal(this.storedSource, that.storedSource)
        && Objects.equal(this.mappings, that.mappings)
        && Objects.equal(
            this.indexIdAtCreationTime.orElse(this.indexId),
            that.indexIdAtCreationTime.orElse(that.indexId))
        && Objects.equal(this.autoEmbeddingDefinitionVersion, that.autoEmbeddingDefinitionVersion)
        && Objects.equal(
            this.materializedViewNameFormatVersion, that.materializedViewNameFormatVersion);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(
        this.indexId,
        this.name,
        this.database,
        this.lastObservedCollectionName,
        this.collectionUuid,
        this.view,
        this.numPartitions,
        this.fields,
        this.nestedRoot,
        this.indexNamespace,
        this.indexFeatureVersion,
        this.definitionVersion,
        this.definitionVersionCreatedAt.map(Instant::getEpochSecond),
        this.definitionVersionId,
        this.storedSource,
        this.mappings,
        this.indexIdAtCreationTime.orElse(this.indexId),
        this.autoEmbeddingDefinitionVersion,
        this.materializedViewNameFormatVersion);
  }

  @Override
  public String toString() {
    var collection =
        this.view
            .map(
                view ->
                    String.format(
                        "view '%s' on collection '%s'",
                        view.getName(), this.lastObservedCollectionName))
            .orElse("collection " + this.lastObservedCollectionName);
    return String.format(
        "%s (vector index %s %s (%s) in database %s)",
        this.getIndexId(),
        this.getName(),
        collection,
        this.getCollectionUuid(),
        this.getDatabase());
  }

  /**
   * Whether a raw vector definition is an auto-embedding index, read from {@code fields[*].type}
   * only and with the same rules as a full parse. Throws if {@code fields} is missing or empty, or
   * if any element's type is invalid.
   */
  public static boolean readIsAutoEmbeddingIndexFromBson(BsonDocument document)
      throws BsonParseException {
    try (var parser = BsonDocumentParser.fromRoot(document).allowUnknownFields(true).build()) {
      return hasAutoEmbeddingFieldType(parser.getField(Fields.FIELD_TYPES).unwrap().stream());
    }
  }

  private boolean calculateIsAutoEmbeddingIndex(List<VectorIndexFieldDefinition> fields) {
    return hasAutoEmbeddingFieldType(fields.stream().map(VectorIndexFieldDefinition::getType));
  }

  /** Shared by the parsed and raw paths so both decide auto-embedding by the same rule. */
  private static boolean hasAutoEmbeddingFieldType(Stream<VectorIndexFieldDefinition.Type> types) {
    return types.anyMatch(
        type ->
            type == VectorIndexFieldDefinition.Type.TEXT
                || type == VectorIndexFieldDefinition.Type.AUTO_EMBED);
  }

  private int calculateAutoEmbeddingFeatureVersion(List<VectorIndexFieldDefinition> fields) {
    @Var int highestVersion = 0;
    for (var field : fields) {
      if (field.getType() == VectorIndexFieldDefinition.Type.AUTO_EMBED) {
        return 2;
      }
      if (field.getType() == VectorIndexFieldDefinition.Type.TEXT) {
        highestVersion = 1;
      }
    }
    return highestVersion;
  }

  // TODO(CLOUDP-362123): Integrate this into IndexCapabilities
  private ImmutableMap<FieldPath, String> calculateAutoEmbeddingModelName(
      List<VectorIndexFieldDefinition> fields) {
    ImmutableMap.Builder<FieldPath, String> builder = ImmutableMap.builder();
    for (VectorIndexFieldDefinition field : fields) {
      if (field.isAutoEmbedField()
          && field.asVectorField().specification()
              instanceof VectorFieldAutoEmbeddingSpecification autoEmbedSpec) {

        builder.put(field.getPath(), autoEmbedSpec.modelName());
      }
    }
    return builder.build();
  }
}
