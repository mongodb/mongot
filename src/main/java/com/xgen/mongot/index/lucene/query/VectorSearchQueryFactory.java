package com.xgen.mongot.index.lucene.query;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.featureflag.Feature;
import com.xgen.mongot.featureflag.FeatureFlags;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlagRegistry;
import com.xgen.mongot.featureflag.dynamic.DynamicFeatureFlags;
import com.xgen.mongot.index.IndexMetricsUpdater;
import com.xgen.mongot.index.definition.VectorSimilarity;
import com.xgen.mongot.index.definition.quantization.VectorAutoEmbedQuantization;
import com.xgen.mongot.index.definition.quantization.VectorTypeFieldResolver;
import com.xgen.mongot.index.lucene.explain.information.VectorSearchNumCandidatesSpec;
import com.xgen.mongot.index.lucene.explain.knn.InstrumentableKnnByteVectorQuery;
import com.xgen.mongot.index.lucene.explain.knn.InstrumentableKnnFloatVectorQuery;
import com.xgen.mongot.index.lucene.explain.knn.KnnInstrumentationHelper;
import com.xgen.mongot.index.lucene.explain.knn.VectorSearchExplainer;
import com.xgen.mongot.index.lucene.explain.tracing.Explain;
import com.xgen.mongot.index.lucene.query.context.QueryFactoryContext;
import com.xgen.mongot.index.lucene.query.custom.ExactVectorSearchQuery;
import com.xgen.mongot.index.lucene.query.custom.FullScanVectorSearchQuery;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnByteQuery;
import com.xgen.mongot.index.lucene.query.custom.MongotKnnFloatQuery;
import com.xgen.mongot.index.lucene.query.util.MetaIdRetriever;
import com.xgen.mongot.index.lucene.query.util.WrappedToParentBlockJoinQuery;
import com.xgen.mongot.index.lucene.util.LuceneDocumentIdEncoder;
import com.xgen.mongot.index.lucene.util.VectorSearchUtil;
import com.xgen.mongot.index.query.AutoEmbedQueryVectorReconciler;
import com.xgen.mongot.index.query.InvalidQueryException;
import com.xgen.mongot.index.query.operators.ApproximateVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.ExactVectorSearchCriteria;
import com.xgen.mongot.index.query.operators.VectorEmbeddedOptions;
import com.xgen.mongot.index.query.operators.VectorSearchCriteria;
import com.xgen.mongot.index.query.scores.Score;
import com.xgen.mongot.index.query.scores.ValueBoostScore;
import com.xgen.mongot.index.version.IndexCapabilities;
import com.xgen.mongot.util.FieldPath;
import com.xgen.mongot.util.bson.BitVector;
import com.xgen.mongot.util.bson.ByteVector;
import com.xgen.mongot.util.bson.Float16Vector;
import com.xgen.mongot.util.bson.FloatVector;
import com.xgen.mongot.util.bson.Vector;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ScoreMode;
import org.bson.BsonValue;

/**
 * Translates $vectorSearch into a Lucene query. Until we disallow running $vectorSearch against
 * search indexes, this factory is used by both {@link LuceneSearchQueryFactoryDistributor} and
 * {@link LuceneVectorQueryFactoryDistributor}.
 */
class VectorSearchQueryFactory {

  private final QueryFactoryContext factoryContext;
  private final IndexCapabilities indexCapabilities;
  private final VectorSearchFilterQueryFactory vectorSearchFilterQueryFactory;
  private final DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry;

  VectorSearchQueryFactory(
      QueryFactoryContext factoryContext,
      VectorSearchFilterQueryFactory vectorSearchFilterQueryFactory,
      DynamicFeatureFlagRegistry dynamicFeatureFlagRegistry) {
    this.factoryContext = factoryContext;
    this.vectorSearchFilterQueryFactory = vectorSearchFilterQueryFactory;
    this.dynamicFeatureFlagRegistry = dynamicFeatureFlagRegistry;
    this.indexCapabilities = factoryContext.getIndexCapabilities();
  }

  Query fromQuery(VectorSearchCriteria criteria, SingleQueryContext queryContext)
      throws InvalidQueryException, IOException {
    return fromQuery(criteria, queryContext, Optional.empty());
  }

  /**
   * Builds the Lucene query for a vector search criteria. {@code operatorScore} carries the $search
   * vectorSearch operator's score clause, if any: the caller applies it to the returned query
   * (LuceneQueryScorer), i.e. after any top-limit truncation done here, so the exact-search
   * bulk-scoring path is only safe for score shapes that cannot reorder raw vector scores. Callers
   * without a score clause ($vectorSearch) pass {@link Optional#empty()}.
   */
  Query fromQuery(
      VectorSearchCriteria criteria, SingleQueryContext queryContext, Optional<Score> operatorScore)
      throws InvalidQueryException, IOException {

    FieldPath path = criteria.path();
    Optional<Vector> queryVectorOptional = criteria.queryVector();
    if (queryVectorOptional.isEmpty()) {
      throw new InvalidQueryException(
          String.format(
              "Path '%s' is not an auto-embed field; 'query' cannot be used as the vector input."
                  + " Supply 'queryVector' for this field.",
              path));
    }
    @Var Vector queryVector = queryVectorOptional.get();

    // Check if this is an embedded vector field
    Optional<FieldPath> embeddedRoot = determineEmbeddedRoot(path, queryContext);

    if (embeddedRoot.isPresent()
        && !this.factoryContext.getFeatureFlags().isEnabled(Feature.NESTED_VECTOR)) {
      throw new InvalidQueryException("Nested vector search is not supported on this cluster");
    }

    // nestedOptions is optional for embedded vector fields; defaults to scoreMode=max
    if (embeddedRoot.isEmpty() && criteria.embeddedOptions().isPresent()) {
      throw new InvalidQueryException(
          String.format(
              "\"nestedOptions\" requires a vector path within the index's nested root, but '%s'"
                  + " is outside it. Specify a path under the index's \"nestedRoot\" field, or"
                  + " remove \"nestedOptions\" to query '%s' as a standard vector field.",
              path, path));
    }

    this.factoryContext
        .getQueryTimeMappingChecks()
        .validateVectorField(path, embeddedRoot, queryVector.numDimensions());

    // Reconcile with the indexed embedding encoding; see AutoEmbedQueryVectorReconciler.
    Optional<VectorAutoEmbedQuantization> autoEmbedQuantization =
        this.factoryContext.getAutoEmbedQuantization(path);
    if (autoEmbedQuantization.isPresent()) {
      queryVector =
          AutoEmbedQueryVectorReconciler.reconcile(queryVector, autoEmbedQuantization.get(), path);
    }
    // TODO(CLOUDP-413841): regular type:vector (BYOV) queryVectors are not validated here, so a
    // dtype mismatch (e.g. an int8 query against a float-indexed field) silently returns 0 results
    // instead of a clear error.

    // Create query context with embedded root if this is an embedded vector query
    SingleQueryContext effectiveQueryContext =
        embeddedRoot.isPresent() ? queryContext.withEmbeddedRoot(embeddedRoot.get()) : queryContext;

    // Create filter query (applies at leaf/embedded document level)
    Optional<Query> luceneFilter =
        criteria.filter().isPresent()
            ? Optional.of(
                this.vectorSearchFilterQueryFactory.createLuceneFilter(
                    criteria.filter().get(), effectiveQueryContext))
            : Optional.empty();

    // Create parentFilter query (applies at root/parent document level)
    // Always use a root query context (without embedded root) for parentFilter, regardless of
    // the incoming context. This ensures field names are not embedded-prefixed, which would
    // cause the filter to match nothing when AND'ed with ROOT_DOCUMENTS_QUERY.
    Optional<Query> luceneParentFilter =
        criteria.parentFilter().isPresent()
            ? Optional.of(
                this.vectorSearchFilterQueryFactory.createLuceneFilter(
                    criteria.parentFilter().get(),
                    SingleQueryContext.createQueryRoot(queryContext.getIndexReader())))
            : Optional.empty();

    VectorSimilarity indexedVectorSimilarity =
        this.factoryContext.getIndexedVectorSimilarityFunction(path, embeddedRoot);
    if (indexedVectorSimilarity == VectorSimilarity.COSINE && queryVector.isZeroVector()) {
      throw new InvalidQueryException(
          "Cosine similarity cannot be calculated against a zero vector.");
    }

    Vector.VectorType vectorType = queryVector.getVectorType();
    if (indexedVectorSimilarity != VectorSimilarity.EUCLIDEAN
        && vectorType == Vector.VectorType.BIT) {
      throw new InvalidQueryException(
          "Binary vectors can only be used with fields indexed with Euclidean similarity but "
              + "indexed similarity is "
              + indexedVectorSimilarity);
    }

    if (vectorType == Vector.VectorType.FLOAT16) {
      throw new InvalidQueryException(
          "float16 query vectors are not supported by the Lucene engine");
    }

    // The query vector is shared by concurrent partition tasks, so normalize a copy.
    VectorSearchUtil.NormalizedVector normalized =
        VectorSearchUtil.normalizeIfNeeded(
            queryVector, indexedVectorSimilarity, this.indexCapabilities);
    queryVector = normalized.vector();
    String fieldName = getLuceneFieldName(path, embeddedRoot, vectorType);

    Query childQuery;
    switch (criteria) {
      case ApproximateVectorSearchCriteria approximateCriteria:
        if (!Explain.isEnabled() && approximateCriteria.explainOptions().isPresent()) {
          throw new InvalidQueryException(
              "Query must be run in explain mode, because 'explainOptions' are present.");
        }

        // Whether the user omitted numCandidates. The explain path reports the resolved value as
        // AUTO; the regular query path ignores this flag.
        boolean isAutoNumCandidates = approximateCriteria.isAutoNumCandidates();

        // Note on numCandidates for embedded vector queries:
        // For embedded vectors, numCandidates limits the number of child documents retrieved.
        // After block-join aggregation, multiple children may collapse into the same parent,
        // potentially returning fewer than `limit` parent documents. This is expected behavior,
        // consistent with how embeddedDocuments works in search indexes. Users can increase
        // numCandidates to improve recall when documents have many embedded vectors.
        //
        // In auto mode (user omitted numCandidates) this resolves to clamp(ratio * limit, 100,
        // 10000); otherwise it is the user-supplied value. Binary-quantized searches traverse the
        // HNSW graph over binary codes and lose recall at the default ratio, so auto mode uses a
        // larger ratio for them. See ApproximateVectorSearchCriteria.
        int numCandidates =
            approximateCriteria.resolveNumCandidates(
                ApproximateVectorSearchCriteria.isBinaryQuantizedSearch(
                    this.factoryContext.getFieldDefinitionResolver().resolveQuantization(path),
                    queryVector));
        int limit = approximateCriteria.limit();
        ApproximateVectorQueryCreator queryCreator =
            ApproximateVectorQueryCreator.get(
                approximateCriteria,
                fieldName,
                effectiveQueryContext.getIndexReader(),
                this.factoryContext.getFeatureFlags(),
                this.factoryContext.getMetrics());
        childQuery =
            switch (queryVector) {
              case FloatVector floatVector ->
                  queryCreator.query(
                      floatVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              case ByteVector byteVector ->
                  queryCreator.query(
                      byteVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              case BitVector bitVector ->
                  queryCreator.query(
                      bitVector,
                      fieldName,
                      numCandidates,
                      limit,
                      luceneFilter,
                      isAutoNumCandidates);
              // float16 query vectors are only supported by the vectorlite engine.
              // This should be unreachable as we catch this condition before we get the lucene
              // field name.
              case Float16Vector unusedFloat16 ->
                  throw new InvalidQueryException(
                      "float16 query vectors are not supported by the Lucene engine");
            };
        break;

      case ExactVectorSearchCriteria c:
        // Kill switch for the off-heap bulk-scoring exact search path (CLOUDP-316058); see
        // DynamicFeatureFlags.EXACT_VECTOR_SEARCH_BULK_SCORING javadoc. FullScanVectorSearchQuery
        // truncates to a child-level top-limit inside rewrite(), which is only correct when the
        // child query's raw ranking is the final ranking: the ToParentBlockJoinQuery aggregation
        // for embedded fields and the non-embedded parentFilter wrapper below AND their clauses
        // after that truncation (with limit 1, a nearest document whose parent is rejected by
        // parentFilter yields zero results), and a $search score clause is likewise applied by
        // the caller after it (a function or path-boost score can promote a lower-scoring
        // document past the raw top-limit). Queries with an embedded root, a parentFilter, or a
        // ranking-affecting score clause therefore keep the legacy ExactVectorSearchQuery, which
        // truncates in the collector after those clauses apply. FullScanVectorSearchQuery scores
        // via the field's own VectorScorer (values.rescorer), which on pre-normalized (IFV>=5
        // cosine) fields computes dot product against normalized stored vectors, so it needs the
        // normalized queryVector assigned above; the legacy fallback uses the normalized
        // similarity.
        if (embeddedRoot.isEmpty()
            && luceneParentFilter.isEmpty()
            && operatorScore.map(VectorSearchQueryFactory::preservesRawRanking).orElse(true)
            && this.dynamicFeatureFlagRegistry.evaluateClusterInvariant(
                DynamicFeatureFlags.EXACT_VECTOR_SEARCH_BULK_SCORING)) {
          childQuery =
              new FullScanVectorSearchQuery(
                  fieldName, queryVector, luceneFilter.orElse(null), c.limit());
        } else {
          Query vectorFieldExistsQuery = new FieldExistsQuery(fieldName);
          childQuery =
              new ExactVectorSearchQuery(
                  fieldName,
                  queryVector,
                  normalized.similarity().getLuceneSimilarityFunction(),
                  luceneFilter.isPresent()
                      ? new BooleanQuery.Builder()
                          .add(vectorFieldExistsQuery, BooleanClause.Occur.FILTER)
                          .add(luceneFilter.get(), BooleanClause.Occur.FILTER)
                          .build()
                      : vectorFieldExistsQuery);
        }
        break;
    }

    // If this is an embedded vector query, wrap with ToParentBlockJoinQuery.
    // This relies on the vector indexing path (VectorIndexDocumentWrapper,
    // VectorEmbeddedDocumentBuilder) emitting the required meta fields and Lucene block structure:
    // - Root documents have $meta/embeddedRoot: "T" (via addEmbeddedRootField)
    // - Child documents have $meta/embeddedPath: "<path>" (via addEmbeddedPathField)
    // - Documents are written as Lucene blocks with children preceding the parent
    if (embeddedRoot.isPresent()) {
      ScoreMode scoreMode =
          criteria.embeddedOptions().map(this::getScoreMode).orElse(ScoreMode.Max);
      BitSetProducer parentFilterBitSet = new QueryBitSetProducer(parentFilter());

      Query blockJoinQuery =
          new WrappedToParentBlockJoinQuery(childQuery, parentFilterBitSet, scoreMode);

      // If parentFilter is present, combine it with the block join query using AND
      if (luceneParentFilter.isPresent()) {
        // Ensure parentFilter only matches root documents by combining it with ROOT_DOCUMENTS_QUERY
        // This is necessary because in embedded vector indexes, both parent and child documents
        // are indexed in the same Lucene index, and we need to ensure the parentFilter only
        // applies to root documents (those with $meta/embeddedRoot: "T"), not child documents.
        Query scopedParentFilter =
            new BooleanQuery.Builder()
                .add(EmbeddedDocumentQueryFactory.ROOT_DOCUMENTS_QUERY, BooleanClause.Occur.FILTER)
                .add(luceneParentFilter.get(), BooleanClause.Occur.FILTER)
                .build();

        return new BooleanQuery.Builder()
            .add(blockJoinQuery, BooleanClause.Occur.MUST)
            .add(scopedParentFilter, BooleanClause.Occur.FILTER)
            .build();
      }

      return blockJoinQuery;
    }

    // For non-embedded vectors, if parentFilter is present, combine it with the child query
    if (luceneParentFilter.isPresent()) {
      return new BooleanQuery.Builder()
          .add(childQuery, BooleanClause.Occur.MUST)
          .add(luceneParentFilter.get(), BooleanClause.Occur.FILTER)
          .build();
    }

    return childQuery;
  }

  /**
   * True when the operator's score clause cannot change the relative order of the raw vector
   * scores. Any {@link ValueBoostScore} (a strictly positive constant multiplier) preserves that
   * order; function and path-boost scores can reorder, and constant scores collapse all scores to a
   * tie.
   */
  private static boolean preservesRawRanking(Score score) {
    return score instanceof ValueBoostScore;
  }

  private interface ApproximateVectorQueryCreator {

    Query query(
        FloatVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    Query query(
        ByteVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    Query query(
        BitVector vector,
        String field,
        int k,
        int limit,
        Optional<Query> filter,
        boolean isAutoNumCandidates);

    static ApproximateVectorQueryCreator get(
        ApproximateVectorSearchCriteria criteria,
        String fieldName,
        IndexReader indexReader,
        FeatureFlags flags,
        IndexMetricsUpdater.QueryingMetricsUpdater metrics)
        throws IOException {
      if (Explain.getQueryInfo().isPresent()) {
        Optional<ApproximateVectorSearchCriteria.ExplainOptions> explainOptions =
            criteria.explainOptions();

        if (explainOptions.isEmpty()) {
          return new InstrumentableApproximateVectorQueryCreator(
              Explain.getQueryInfo().get(), List.of(), flags, metrics);
        }

        List<VectorSearchExplainer.TracingTarget> targets =
            resolveTraceTargets(explainOptions.get().traceDocuments(), fieldName, indexReader);
        return new InstrumentableApproximateVectorQueryCreator(
            Explain.getQueryInfo().get(), targets, flags, metrics);
      }

      return new RegularApproximateVectorQueryCreator(metrics, flags);
    }

    private static List<VectorSearchExplainer.TracingTarget> resolveTraceTargets(
        List<BsonValue> traceIds, String fieldName, IndexReader indexReader) throws IOException {

      IndexSearcher freshSearcher = new IndexSearcher(indexReader);
      BooleanQuery.Builder idQueryBuilder = new BooleanQuery.Builder();
      for (BsonValue traceId : traceIds) {
        TermQuery idQuery =
            new TermQuery(
                LuceneDocumentIdEncoder.documentIdTerm(
                    LuceneDocumentIdEncoder.encodeDocumentId(traceId)));
        idQueryBuilder.add(new BooleanClause(idQuery, BooleanClause.Occur.SHOULD));
      }

      BooleanQuery.Builder queryBuilder =
          new BooleanQuery.Builder()
              .add(new ConstantScoreQuery(idQueryBuilder.build()), BooleanClause.Occur.MUST)
              .add(
                  new ConstantScoreQuery(new FieldExistsQuery(fieldName)),
                  BooleanClause.Occur.SHOULD);

      MetaIdRetriever metaIdRetriever = MetaIdRetriever.create(indexReader);

      TopDocs res = freshSearcher.search(queryBuilder.build(), traceIds.size());
      List<VectorSearchExplainer.TracingTarget> targets = new ArrayList<>(res.scoreDocs.length);
      for (int i = 0; i < res.scoreDocs.length; i++) {
        int docId = res.scoreDocs[i].doc;
        boolean hasNoVector = res.scoreDocs[i].score < 2;
        VectorSearchExplainer.TracingTarget target =
            new VectorSearchExplainer.TracingTarget(
                metaIdRetriever.getRootMetaId(docId), docId, hasNoVector);
        targets.add(target);
      }
      return targets;
    }

    class RegularApproximateVectorQueryCreator implements ApproximateVectorQueryCreator {

      private final IndexMetricsUpdater.QueryingMetricsUpdater metrics;
      private final FeatureFlags flags;

      private RegularApproximateVectorQueryCreator(
          IndexMetricsUpdater.QueryingMetricsUpdater metrics, FeatureFlags flags) {
        this.metrics = metrics;
        this.flags = flags;
      }

      // isAutoNumCandidates is only consumed by the explain path (see
      // InstrumentableApproximateVectorQueryCreator); the regular query path uses the query-level
      // resolved k directly.
      @Override
      public Query query(
          FloatVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        float[] target = vector.getFloatVector();
        return new MongotKnnFloatQuery(
            this.metrics, this.flags, field, target, k, filter.orElse(null));
      }

      @Override
      public Query query(
          ByteVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getByteVector();
        return new MongotKnnByteQuery(this.metrics, field, target, k, filter.orElse(null));
      }

      @Override
      public Query query(
          BitVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getBitVector();
        return new MongotKnnByteQuery(this.metrics, field, target, k, filter.orElse(null));
      }
    }

    class InstrumentableApproximateVectorQueryCreator implements ApproximateVectorQueryCreator {

      private final VectorSearchExplainer tracingExplainer;
      private final IndexMetricsUpdater.QueryingMetricsUpdater metrics;
      private final FeatureFlags flags;

      private InstrumentableApproximateVectorQueryCreator(
          Explain.QueryInfo explainQueryInfo,
          List<VectorSearchExplainer.TracingTarget> tracingTargets,
          FeatureFlags flags,
          IndexMetricsUpdater.QueryingMetricsUpdater metrics) {
        this.flags = flags;
        this.tracingExplainer =
            explainQueryInfo.getFeatureExplainer(
                VectorSearchExplainer.class, () -> new VectorSearchExplainer(tracingTargets));
        this.metrics = metrics;
      }

      private void setAutoNumCandidatesExplain(int k, boolean isAutoNumCandidates) {
        if (!isAutoNumCandidates) {
          return;
        }
        this.tracingExplainer.setNumCandidates(
            new VectorSearchNumCandidatesSpec(VectorSearchNumCandidatesSpec.Mode.AUTO, k));
      }

      @Override
      public Query query(
          FloatVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        float[] target = vector.getFloatVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return new InstrumentableKnnFloatVectorQuery(
            this.metrics, this.flags, instrumentationHelper, field, target, k, filter.orElse(null));
      }

      @Override
      public Query query(
          ByteVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getByteVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return filterPresent
            ? new InstrumentableKnnByteVectorQuery(
                this.metrics, instrumentationHelper, field, target, k, filter.get())
            : new InstrumentableKnnByteVectorQuery(
                this.metrics, instrumentationHelper, field, target, k);
      }

      @Override
      public Query query(
          BitVector vector,
          String field,
          int k,
          int limit,
          Optional<Query> filter,
          boolean isAutoNumCandidates) {
        byte[] target = vector.getBitVector();
        boolean filterPresent = filter.isPresent();
        setAutoNumCandidatesExplain(k, isAutoNumCandidates);
        KnnInstrumentationHelper instrumentationHelper =
            new KnnInstrumentationHelper(this.tracingExplainer, field, limit, filterPresent);

        return filterPresent
            ? new InstrumentableKnnByteVectorQuery(
                this.metrics, instrumentationHelper, field, target, k, filter.get())
            : new InstrumentableKnnByteVectorQuery(
                this.metrics, instrumentationHelper, field, target, k);
      }
    }
  }

  private String getLuceneFieldName(
      FieldPath fieldPath, Optional<FieldPath> embeddedRoot, Vector.VectorType vectorType)
      throws InvalidQueryException {
    return VectorTypeFieldResolver.resolveTypeField(
            this.factoryContext.getIndexedQuantization(fieldPath, embeddedRoot), vectorType)
        .getLuceneFieldName(fieldPath, embeddedRoot);
  }

  /**
   * Determines the embedded root for a vector field path.
   *
   * <p>A vector field is considered embedded if:
   *
   * <ol>
   *   <li>The query context already has an embedded root, OR
   *   <li>The index has a nestedRoot defined AND the vector field path is a child of that
   *       nestedRoot
   * </ol>
   *
   * <p>Example of an embedded vector field: Given a document structure:
   *
   * <pre>{@code
   * {
   *   "title": "My Document",
   *   "sections": [
   *     { "text": "Introduction", "embedding": [0.1, 0.2, ...] },
   *     { "text": "Conclusion", "embedding": [0.3, 0.4, ...] }
   *   ]
   * }
   * }</pre>
   *
   * <p>With an index definition specifying {@code nestedRoot: "sections"}, the vector field path
   * "sections.embedding" is considered embedded because it resides within the nested array.
   *
   * <p>By design, the index-level {@code nestedRoot} is always used as the embedded root for all
   * vector fields under it, regardless of nesting depth. For example, if {@code nestedRoot} is
   * "sections" and the vector path is "sections.paragraphs.vector", the embedded root is still
   * "sections" (not "sections.paragraphs"). This matches the indexing behavior where all array
   * elements at the nestedRoot level are indexed as separate Lucene documents in a block, and
   * deeper nested structures are flattened within each child document.
   *
   * @param path the vector field path
   * @param queryContext the query context
   * @return Optional containing the embedded root path, or empty if not embedded
   */
  private Optional<FieldPath> determineEmbeddedRoot(
      FieldPath path, SingleQueryContext queryContext) {
    // If already in an embedded context, use that
    if (queryContext.getEmbeddedRoot().isPresent()) {
      return queryContext.getEmbeddedRoot();
    }

    // Check if the index has a nestedRoot defined and the path is a child of it.
    // The nestedRoot is always used as the embedded root - deeper nesting is flattened.
    Optional<FieldPath> nestedRoot = this.factoryContext.getNestedRoot();
    if (nestedRoot.isPresent() && path.isChildOf(nestedRoot.get())) {
      return nestedRoot;
    }

    return Optional.empty();
  }

  /**
   * Converts VectorEmbeddedOptions.ScoreMode to Lucene's ScoreMode.
   *
   * @param embeddedOptions the embedded options containing the score mode
   * @return the corresponding Lucene ScoreMode
   */
  private ScoreMode getScoreMode(VectorEmbeddedOptions embeddedOptions) {
    return switch (embeddedOptions.scoreMode()) {
      case MAX -> ScoreMode.Max;
      case AVG -> ScoreMode.Avg;
    };
  }

  /**
   * Creates a parent filter query for embedded documents.
   *
   * <p>For vector indexes with nested vectors, the parent is always the root document. Vector
   * indexes use a single-level block structure where:
   *
   * <ul>
   *   <li>Each element of the {@code nestedRoot} array becomes a child Lucene document
   *   <li>The MongoDB source document becomes the parent (root) Lucene document
   *   <li>Child documents are joined back to the root document via ToParentBlockJoinQuery
   * </ul>
   *
   * <p>This differs from search indexes which support multi-level embedded document hierarchies.
   * For vector indexes, the {@code nestedRoot} must be set to the array level containing the
   * vectors (e.g., if vectors are at "sections.paragraphs.vector", use {@code nestedRoot:
   * "sections.paragraphs"}).
   *
   * @return a Query that matches root (parent) documents
   */
  private Query parentFilter() {
    // Vector indexes use single-level nesting: child documents always join to root documents.
    // The nestedRoot defines the array level for child documents, and the parent is always root.
    return EmbeddedDocumentQueryFactory.parentFilter(Optional.empty());
  }
}
