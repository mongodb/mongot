package com.xgen.mongot.index.definition;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.BsonDeserializationTestSuite.TestSpec.valid;
import static com.xgen.testing.BsonDeserializationTestSuite.fromDocument;
import static com.xgen.testing.BsonSerializationTestSuite.TestSpec.create;
import static com.xgen.testing.BsonSerializationTestSuite.load;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.embedding.providers.configs.EmbeddingModelCatalog;
import com.xgen.mongot.embedding.providers.configs.EmbeddingModelConfig;
import com.xgen.mongot.embedding.providers.configs.EmbeddingServiceConfig;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.util.bson.parser.BsonDocumentParser;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.testing.BsonDeserializationTestSuite;
import com.xgen.testing.BsonSerializationTestSuite;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.bson.BsonDocument;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Suite;

@RunWith(Suite.class)
@Suite.SuiteClasses({
  SearchAutoEmbedFieldDefinitionTest.DeserializationTest.class,
  SearchAutoEmbedFieldDefinitionTest.SerializationTest.class,
  SearchAutoEmbedFieldDefinitionTest.DefinitionTest.class
})
public class SearchAutoEmbedFieldDefinitionTest {
  private static final String MODEL = "voyage-3-large";

  @RunWith(Parameterized.class)
  public static class DeserializationTest {
    private static final BsonDeserializationTestSuite<SearchAutoEmbedFieldDefinition> TEST_SUITE =
        fromDocument(
            DefinitionTests.RESOURCES_PATH,
            "autoEmbed-deserialization",
            SearchAutoEmbedFieldDefinition::fromBson);

    private final BsonDeserializationTestSuite.TestSpecWrapper<SearchAutoEmbedFieldDefinition>
        testSpec;

    public DeserializationTest(
        BsonDeserializationTestSuite.TestSpecWrapper<SearchAutoEmbedFieldDefinition> testSpec) {
      this.testSpec = testSpec;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Iterable<
            BsonDeserializationTestSuite.TestSpecWrapper<SearchAutoEmbedFieldDefinition>>
        data() {
      return TEST_SUITE.withExamples(
          valid(
              "model defaults",
              definition(1024, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "null dimensions",
              definition(1024, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "double dimensions",
              definition(256, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "int64 dimensions",
              definition(256, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "custom model defaults",
              definition(
                  "voyage-4-lite",
                  512,
                  VectorSimilarity.COSINE,
                  VectorAutoEmbedQuantization.SCALAR)),
          valid(
              "float default similarity",
              definition(256, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid("explicit settings", advancedDefinition()),
          valid("flat indexing", flatDefinition()),
          valid(
              "minimum dimensions",
              definition(1, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "maximum dimensions",
              definition(8192, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          valid(
              "scalar default similarity",
              definition(256, VectorSimilarity.COSINE, VectorAutoEmbedQuantization.SCALAR)),
          valid(
              "binary default similarity",
              definition(256, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.BINARY)),
          valid(
              "binaryNoRescore default similarity",
              definition(
                  256, VectorSimilarity.EUCLIDEAN, VectorAutoEmbedQuantization.BINARY_NO_RESCORE)));
    }

    @Before
    public void setUp() {
      EmbeddingModelCatalog.clear();
      // These Vector Search defaults differ from Search defaults to catch accidental reuse.
      registerModel(
          MODEL,
          1024,
          VectorAutoEmbedQuantization.FLOAT,
          Optional.of(
              Map.ofEntries(
                  Map.entry("scalar", "dotProduct"),
                  Map.entry("float", "euclidean"),
                  Map.entry("binary", "euclidean"),
                  Map.entry("binaryNoRescore", "euclidean"))));
      registerModel(
          "voyage-4-lite",
          512,
          VectorAutoEmbedQuantization.SCALAR,
          Optional.of(Map.of("scalar", "dotProduct")));
    }

    @After
    public void tearDown() {
      EmbeddingModelCatalog.clear();
    }

    @Test
    public void fromBson_fixture_matchesExpectedDefinitionOrParseError() throws Exception {
      TEST_SUITE.runTest(this.testSpec);
    }
  }

  @RunWith(Parameterized.class)
  public static class SerializationTest {
    private static final BsonSerializationTestSuite<SearchAutoEmbedFieldDefinition> TEST_SUITE =
        load(
            DefinitionTests.RESOURCES_PATH,
            "autoEmbed-serialization",
            SearchAutoEmbedFieldDefinition::fieldTypeToBson);

    private final BsonSerializationTestSuite.TestSpec<SearchAutoEmbedFieldDefinition> testSpec;

    public SerializationTest(
        BsonSerializationTestSuite.TestSpec<SearchAutoEmbedFieldDefinition> testSpec) {
      this.testSpec = testSpec;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Iterable<BsonSerializationTestSuite.TestSpec<SearchAutoEmbedFieldDefinition>>
        data() {
      return List.of(
          create(
              "resolved defaults",
              definition(1024, VectorSimilarity.DOT_PRODUCT, VectorAutoEmbedQuantization.FLOAT)),
          create(
              "custom model defaults",
              definition(
                  "voyage-4-lite",
                  512,
                  VectorSimilarity.COSINE,
                  VectorAutoEmbedQuantization.SCALAR)),
          create("explicit settings", advancedDefinition()),
          create("flat indexing", flatDefinition()));
    }

    @Test
    public void fieldTypeToBson_fixture_matchesExpectedBson() throws Exception {
      TEST_SUITE.runTest(this.testSpec);
    }
  }

  public static class DefinitionTest {
    @Before
    public void setUp() {
      EmbeddingModelCatalog.clear();
      registerModel(MODEL, 1024, VectorAutoEmbedQuantization.FLOAT, Optional.empty());
    }

    @After
    public void tearDown() {
      EmbeddingModelCatalog.clear();
    }

    @Test
    public void constructor_uppercaseModel_throws() {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new SearchAutoEmbedFieldDefinition("Voyage-3-Large"));

      assertThat(exception.getMessage()).contains("must be lowercase");
    }

    @Test
    public void constructor_uppercaseModality_throws() {
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new SearchAutoEmbedFieldDefinition(MODEL, "TEXT"));

      assertThat(exception.getMessage()).contains("must be one of [text]");
    }

    @Test
    public void resolvedSpecConstructor_binaryNoRescoreWithCosine_throws() {
      VectorAutoEmbedFieldSpecification specification =
          new VectorAutoEmbedFieldSpecification(
              256,
              VectorSimilarity.COSINE,
              VectorAutoEmbedQuantization.BINARY_NO_RESCORE,
              new VectorIndexingAlgorithm.HnswIndexingAlgorithm(),
              MODEL,
              "text");

      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new SearchAutoEmbedFieldDefinition(specification));

      assertThat(exception.getMessage()).contains("binaryNoRescore");
      assertThat(exception.getMessage()).contains("euclidean");
    }

    @Test
    public void resolvedSpecConstructor_binaryDimensionsNotMultipleOfEight_throws() {
      VectorAutoEmbedFieldSpecification specification =
          new VectorAutoEmbedFieldSpecification(
              255,
              VectorSimilarity.EUCLIDEAN,
              VectorAutoEmbedQuantization.BINARY,
              new VectorIndexingAlgorithm.HnswIndexingAlgorithm(),
              MODEL,
              "text");

      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () -> new SearchAutoEmbedFieldDefinition(specification));

      assertThat(exception.getMessage()).contains("multiple of 8");
    }

    @Test
    public void toBson_roundTrip_preservesAdvancedVectorConfigs() throws Exception {
      SearchAutoEmbedFieldDefinition original =
          new SearchAutoEmbedFieldDefinition(
              new VectorAutoEmbedFieldSpecification(
                  256,
                  VectorSimilarity.COSINE,
                  VectorAutoEmbedQuantization.SCALAR,
                  new VectorIndexingAlgorithm.HnswIndexingAlgorithm(
                      new VectorFieldSpecification.HnswOptions(32, 200)),
                  "voyage-3-large",
                  "text"));

      SearchAutoEmbedFieldDefinition roundTripped = parse(original.toBson());

      assertThat(roundTripped).isEqualTo(original);
    }

    @Test
    public void fromBson_serializedDefinition_reparsesWithEmptyCatalog() throws Exception {
      BsonDocument bson =
          BsonDocument.parse(
              """
              {
                "type": "autoEmbed",
                "model": "voyage-3-large",
                "modality": "text"
              }
              """);
      SearchAutoEmbedFieldDefinition definition = parse(bson);
      BsonDocument persisted = definition.toBson();

      // A restart can load the config journal before any embedding model is registered.
      EmbeddingModelCatalog.clear();

      assertThat(parse(persisted)).isEqualTo(definition);
    }

    @Test
    public void constructor_modelOnly_usesSearchDefaultSimilarity() {
      EmbeddingModelCatalog.clear();
      registerModel(
          MODEL,
          1024,
          VectorAutoEmbedQuantization.SCALAR,
          Optional.of(Map.of("scalar", "dotProduct")));

      SearchAutoEmbedFieldDefinition definition = new SearchAutoEmbedFieldDefinition(MODEL);

      assertThat(definition.specification().similarity()).isEqualTo(VectorSimilarity.COSINE);
    }

    @Test
    public void fromBson_unregisteredModel_withOmittedFields_throws() {
      EmbeddingModelCatalog.clear();
      BsonDocument bson =
          BsonDocument.parse(
              """
              {
                "type": "autoEmbed",
                "model": "unregistered-model",
                "modality": "text"
              }
              """);

      BsonParseException exception = assertThrows(BsonParseException.class, () -> parse(bson));

      assertThat(exception.getMessage()).contains("unregistered-model");
    }
  }

  private static SearchAutoEmbedFieldDefinition definition(
      int dimensions, VectorSimilarity similarity, VectorAutoEmbedQuantization quantization) {
    return definition(MODEL, dimensions, similarity, quantization);
  }

  private static SearchAutoEmbedFieldDefinition definition(
      String modelName,
      int dimensions,
      VectorSimilarity similarity,
      VectorAutoEmbedQuantization quantization) {
    return new SearchAutoEmbedFieldDefinition(
        new VectorAutoEmbedFieldSpecification(
            dimensions,
            similarity,
            quantization,
            new VectorIndexingAlgorithm.HnswIndexingAlgorithm(),
            modelName,
            "text"));
  }

  private static SearchAutoEmbedFieldDefinition advancedDefinition() {
    return new SearchAutoEmbedFieldDefinition(
        new VectorAutoEmbedFieldSpecification(
            256,
            VectorSimilarity.COSINE,
            VectorAutoEmbedQuantization.SCALAR,
            new VectorIndexingAlgorithm.HnswIndexingAlgorithm(
                new VectorFieldSpecification.HnswOptions(32, 200)),
            MODEL,
            "text"));
  }

  private static SearchAutoEmbedFieldDefinition flatDefinition() {
    return new SearchAutoEmbedFieldDefinition(
        new VectorAutoEmbedFieldSpecification(
            256,
            VectorSimilarity.EUCLIDEAN,
            VectorAutoEmbedQuantization.FLOAT,
            new VectorIndexingAlgorithm.FlatIndexingAlgorithm(),
            MODEL,
            "text"));
  }

  private static void registerModel(
      String modelName,
      int outputDimensions,
      VectorAutoEmbedQuantization quantization,
      Optional<Map<String, String>> similarityByQuantization) {
    EmbeddingModelCatalog.registerModelConfig(
        modelName,
        EmbeddingModelConfig.create(
            modelName,
            EmbeddingServiceConfig.EmbeddingProvider.VOYAGE,
            new EmbeddingServiceConfig.EmbeddingConfig(
                Optional.empty(),
                new EmbeddingServiceConfig.VoyageModelConfig(
                    Optional.of(outputDimensions),
                    Optional.of(EmbeddingServiceConfig.TruncationOption.NONE),
                    Optional.of(100),
                    Optional.of(120_000),
                    Optional.of("text"),
                    Optional.of(quantization),
                    similarityByQuantization),
                EmbeddingServiceConfig.DEFAULT_ERROR_HANDLING_CONFIG,
                new EmbeddingServiceConfig.VoyageEmbeddingCredentials(
                    "token-for-test", "2024-10-15T22:32:20.925Z"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                true,
                Optional.empty())));
  }

  private static SearchAutoEmbedFieldDefinition parse(BsonDocument bson) throws BsonParseException {
    try (BsonDocumentParser parser = BsonDocumentParser.fromRoot(bson).build()) {
      return (SearchAutoEmbedFieldDefinition) FieldTypeDefinition.fromBson(parser);
    }
  }
}
