package com.xgen.mongot.config.manager;

import com.xgen.mongot.index.definition.IndexDefinition;
import java.util.Optional;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;

/**
 * The latest definition of an index, as held by the authoritative source, that this binary could
 * not parse. The name and database are not carried: consumers key on {@code indexId} alone, and
 * that context is logged where the parse fails.
 *
 * @param definition the definition exactly as the authoritative source holds it, unparsed.
 * @param userDefinition the customer-provided form of the definition, when the source has one.
 * @param parseError why the definition could not be parsed.
 */
public record IncompatibleLatestIndex(
    ObjectId indexId,
    IndexDefinition.Type type,
    BsonDocument definition,
    Optional<BsonDocument> userDefinition,
    String parseError) {

  /** The definition's version, read best-effort from the unparsed blob, or empty. */
  public Optional<Long> definitionVersion() {
    return IndexDefinition.getDefinitionVersionFromBson(this.definition);
  }
}
