package com.xgen.mongot.server.command.management.util;

import com.xgen.mongot.util.bson.parser.BsonParseException;

/** Thrown when a persisted IndexDefinition cannot be parsed by this mongot version. */
public class UnparseableIndexDefinitionException extends RuntimeException {

  public UnparseableIndexDefinitionException(BsonParseException cause) {
    super(cause.getMessage(), cause);
  }
}
