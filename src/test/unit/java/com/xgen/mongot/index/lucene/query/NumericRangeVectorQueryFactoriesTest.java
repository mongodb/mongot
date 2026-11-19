package com.xgen.mongot.index.lucene.query;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.mongot.util.bson.FloatVector.OriginalType.NATIVE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagConfig;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.VectorIndexCapabilities;
import com.xgen.mongot.index.definition.VectorIndexFilterFieldDefinition;
import com.xgen.mongot.index.definition.VectorSimilarity;
import com.xgen.mongot.index.definition.quantization.VectorQuantization;
import com.xgen.mongot.index.lucene.field.FieldName;
import com.xgen.mongot.index.lucene.query.context.QueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnFloatQuery;
import com.xgen.mongot.index.lucene.query.util.BooleanComposer;
import com.xgen.mongot.index.lucene.util.LuceneDoubleConversionUtils;
import com.xgen.mongot.index.query.VectorSearchQuery;
import com.xgen.mongot.index.query.operators.VectorSearchFilter;
import com.xgen.mongot.index.query.operators.bound.NumericRangeBound;
import com.xgen.mongot.index.query.operators.mql.MqlFilterOperator;
import com.xgen.mongot.index.query.points.DoublePoint;
import com.xgen.mongot.index.query.sort.UserFieldSortOptions;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.index.version.IndexFormatVersion;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.Vector;
import com.xgen.testing.mongot.index.definition.VectorDataFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.query.ApproximateVectorQueryCriteriaBuilder;
import com.xgen.testing.mongot.index.query.VectorQueryBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.ClauseBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.MqlFilterOperatorBuilder;
import com.xgen.testing.mongot.index.query.operators.mql.ValueBuilder;
import com.xgen.testing.mongot.index.query.sort.SortFieldBuilder;
import com.xgen.testing.mongot.index.query.sort.SortSpecBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery.Builder;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.Query;
import org.bson.types.ObjectId;
import org.junit.Test;

public class NumericRangeVectorQueryFactoriesTest {

  private static final IndexMetricsUpdater.QueryingMetricsUpdater metrics =
      new IndexMetricsUpdater.QueryingMetricsUpdater(SearchIndex.mockMetricsFactory());

  private static final String FILTER_PATH = "a";
  private static final String VECTOR_PATH = "vector";
  private static final String DOUBLE_FIELD =
      FieldName.TypeField.NUMBER_DOUBLE.getLuceneFieldName(
          FieldPath.parse(FILTER_PATH), Optional.empty());
  private static final String DOUBLE_V2_FIELD =
      FieldName.TypeField.NUMBER_DOUBLE_V2.getLuceneFieldName(
          FieldPath.parse(FILTER_PATH), Optional.empty());

  @Test
  public void testLong() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(MqlFilterOperatorBuilder.lte().value(ValueBuilder.longNumber(1L)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(Long.MIN_VALUE, 1L), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(-1.0 * Double.MAX_VALUE, 1.0),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    getLuceneVectorTranslation().assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void testInteger() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(MqlFilterOperatorBuilder.gte().value(ValueBuilder.intNumber(1)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(1, Long.MAX_VALUE), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(1.0, 1.0 * Double.MAX_VALUE),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    getLuceneVectorTranslation().assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void testDouble() throws Exception {
    List<MqlFilterOperator> operators =
        List.of(
            MqlFilterOperatorBuilder.gte().value(ValueBuilder.doubleNumber(2)).build(),
            MqlFilterOperatorBuilder.lte().value(ValueBuilder.doubleNumber(9)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(2, Long.MAX_VALUE), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(2.0, 1.0 * Double.MAX_VALUE),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(Long.MIN_VALUE, 9), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(-1.0 * Double.MAX_VALUE, 9),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    getLuceneVectorTranslation().assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void testDoubleNumericV2SemanticsEnabled() throws Exception {
    // Pins the hasDoubleV2OnEveryDocument() gate: a vector index at IFV 4 must target the legacy
    // double
    // point fields even with NUMERIC_V2_SEMANTICS enabled, since pre-CLOUDP-471732 documents
    // carry no doubleV2 field. Vector range queries stay on the legacy fields at every IFV
    // while vector indexes have no index sort; the gate guards future doubleV2 read paths.
    List<MqlFilterOperator> operators =
        List.of(
            MqlFilterOperatorBuilder.gte().value(ValueBuilder.doubleNumber(2)).build(),
            MqlFilterOperatorBuilder.lte().value(ValueBuilder.doubleNumber(9)).build());

    var expected =
        new MongotKnnFloatQuery(
            metrics,
            FeatureFlags.getDefault(),
            "$type:knnVector/vector",
            new float[] {1, 2, 3},
            20,
            new Builder()
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(2, Long.MAX_VALUE), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(2.0, 1.0 * Double.MAX_VALUE),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .add(
                    new ConstantScoreQuery(
                        new Builder()
                            .add(createLongLuceneRangeQueries(Long.MIN_VALUE, 9), Occur.SHOULD)
                            .add(
                                createDoubleLuceneRangeQueries(-1.0 * Double.MAX_VALUE, 9),
                                Occur.SHOULD)
                            .build()),
                    Occur.MUST)
                .build());

    getLuceneVectorTranslationWithNumericV2EnabledRegistry()
        .assertTranslatedTo(getVectorQuery(operators), expected);
  }

  @Test
  public void fromBounds_vectorFeatureVersion4WithIndexSort_usesLegacyDoubleField()
      throws Exception {
    var capabilities = new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 4);

    String query = doubleRangeQuery(capabilities);

    assertThat(query).contains(DOUBLE_FIELD);
    assertThat(query).doesNotContain(DOUBLE_V2_FIELD);
  }

  @Test
  public void fromBounds_vectorFeatureVersion5WithIndexSort_usesDoubleV2Field() throws Exception {
    var capabilities = new VectorIndexCapabilities(IndexFormatVersion.CURRENT, 5);

    String query = doubleRangeQuery(capabilities);

    assertThat(query).contains(DOUBLE_V2_FIELD);
  }

  private VectorSearchQuery getVectorQuery(List<MqlFilterOperator> operators) {
    return VectorQueryBuilder.builder()
        .index("test")
        .criteria(
            ApproximateVectorQueryCriteriaBuilder.builder()
                .path(FieldPath.parse("vector"))
                .numCandidates(20)
                .limit(10)
                .queryVector(Vector.fromFloats(new float[] {1f, 2f, 3f}, NATIVE))
                .filter(
                    new VectorSearchFilter.ClauseFilter(
                        ClauseBuilder.simpleClause()
                            .path(FieldPath.parse(FILTER_PATH))
                            .operators(operators)
                            .build()))
                .build())
        .build();
  }

  private LuceneVectorTranslation getLuceneVectorTranslation() {
    return new LuceneVectorTranslation(
        List.of(
            VectorDataFieldDefinitionBuilder.builder()
                .path(FieldPath.parse(VECTOR_PATH))
                .numDimensions(3)
                .similarity(VectorSimilarity.EUCLIDEAN)
                .quantization(VectorQuantization.NONE)
                .build(),
            VectorIndexFilterFieldDefinition.create(FieldPath.parse(FILTER_PATH))));
  }

  private LuceneVectorTranslation getLuceneVectorTranslationWithNumericV2EnabledRegistry() {
    return new LuceneVectorTranslation(
        List.of(
            VectorDataFieldDefinitionBuilder.builder()
                .path(FieldPath.parse(VECTOR_PATH))
                .numDimensions(3)
                .similarity(VectorSimilarity.EUCLIDEAN)
                .quantization(VectorQuantization.NONE)
                .build(),
            VectorIndexFilterFieldDefinition.create(FieldPath.parse(FILTER_PATH))),
        FeatureFlags.getDefault(),
        createNumericV2EnabledRegistry());
  }

  /**
   * Builds a double range query with an index sort and both V2 flags enabled, so the V2 field is
   * chosen only if the capabilities allow it. A mocked context supplies the index sort, which real
   * vector contexts never have.
   */
  private static String doubleRangeQuery(IndexCapabilities capabilities) throws Exception {
    var context = mock(QueryFactoryContext.class);
    when(context.getIndexCapabilities()).thenReturn(capabilities);
    when(context.getIndexSort())
        .thenReturn(
            Optional.of(
                SortSpecBuilder.builder()
                    .sortField(
                        SortFieldBuilder.builder()
                            .path(FILTER_PATH)
                            .sortOption(UserFieldSortOptions.DEFAULT_ASC)
                            .build())
                    .buildSort()));
    when(context.getMetrics()).thenReturn(metrics);
    var factory =
        new NumericRangeQueryFactory(
            context,
            createRegistryWithEnabled(
                DynamicFeatureFlags.NUMERIC_V2_SEMANTICS,
                DynamicFeatureFlags.INDEX_SORT_RANGE_QUERY_OPTIMIZATION_ENABLED));
    var bound =
        new NumericRangeBound(
            Optional.of(new DoublePoint(2.0)), Optional.of(new DoublePoint(9.0)), true, true);

    return factory
        .fromBounds(bound)
        .apply(FieldPath.parse(FILTER_PATH), Optional.empty())
        .toString();
  }

  private static DynamicFeatureFlagRegistry createNumericV2EnabledRegistry() {
    return createRegistryWithEnabled(DynamicFeatureFlags.NUMERIC_V2_SEMANTICS);
  }

  private static DynamicFeatureFlagRegistry createRegistryWithEnabled(
      DynamicFeatureFlags... flags) {
    var configs =
        Arrays.stream(flags)
            .map(
                flag ->
                    new DynamicFeatureFlagConfig(
                        flag.getName(),
                        DynamicFeatureFlagConfig.Phase.ENABLED,
                        List.of(),
                        List.of(),
                        0,
                        DynamicFeatureFlagConfig.Scope.MONGOT_CLUSTER))
            .toList();
    return new DynamicFeatureFlagRegistry(
        Optional.of(configs), Optional.empty(), Optional.empty(), Optional.of(new ObjectId()));
  }

  private static Query createLongLuceneRangeQueries(long lowerBound, long upperBound) {
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:int64/" + FILTER_PATH, lowerBound, upperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:int64/" + FILTER_PATH, lowerBound, upperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:int64Multiple/" + FILTER_PATH, lowerBound, upperBound));
  }

  private static Query createDoubleLuceneRangeQueries(double lowerBound, double upperBound) {
    long convertedLowerBound = LuceneDoubleConversionUtils.toLong(lowerBound);
    long convertedUpperBound = LuceneDoubleConversionUtils.toLong(upperBound);
    return BooleanComposer.constantScoreDisjunction(
        new IndexOrDocValuesQuery(
            org.apache.lucene.document.LongPoint.newRangeQuery(
                "$type:double/" + FILTER_PATH, convertedLowerBound, convertedUpperBound),
            NumericDocValuesField.newSlowRangeQuery(
                "$type:double/" + FILTER_PATH, convertedLowerBound, convertedUpperBound)),
        org.apache.lucene.document.LongPoint.newRangeQuery(
            "$type:doubleMultiple/" + FILTER_PATH, convertedLowerBound, convertedUpperBound));
  }
}
