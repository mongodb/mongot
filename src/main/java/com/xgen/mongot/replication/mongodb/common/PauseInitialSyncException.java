package com.xgen.mongot.replication.mongodb.common;

import org.bson.types.ObjectId;

/** Exception thrown when initial sync should be paused. */
public class PauseInitialSyncException extends Exception {

  public PauseInitialSyncException(String message) {
    super(message);
  }

  public static PauseInitialSyncException forIndex(ObjectId indexId) {
    return new PauseInitialSyncException("Initial sync for index " + indexId + " is paused");
  }
}
