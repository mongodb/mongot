package com.xgen.mongot.server.command.management.definition.common;

import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.StoredSourceDefinition;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import java.util.Collections;
import java.util.Optional;

/** Maps an internal {@link IndexDefinition} to its user-facing {@link UserIndexDefinition} form. */
public class UserIndexDefinitionMapper {

  private UserIndexDefinitionMapper() {}

  public static UserIndexDefinition toExternal(IndexDefinition index) {
    return switch (index) {
      case SearchIndexDefinition search ->
          new UserSearchIndexDefinition(
              search.getAnalyzerName(),
              search.getSearchAnalyzerName(),
              search.getMappings(),
              omitDefault(search.getAnalyzers(), Collections.emptyList()),
              omitDefault(search.getStoredSource(), StoredSourceDefinition.defaultValue()),
              search.getTypeSets(),
              search.getSort(),
              search.getSynonyms(),
              search.getNumPartitions());
      case VectorIndexDefinition vector ->
          new UserVectorIndexDefinition(
              vector.getFields(),
              vector.getNumPartitions(),
              omitDefault(vector.getStoredSource(), StoredSourceDefinition.defaultValue()),
              vector.getNestedRoot(),
              vector.getIndexNamespace());
    };
  }

  private static <T> Optional<T> omitDefault(T actual, T defaultValue) {
    if (actual.equals(defaultValue)) {
      return Optional.empty();
    } else {
      return Optional.of(actual);
    }
  }
}
