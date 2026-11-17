package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;

import org.bson.types.ObjectId;
import org.junit.Test;

public class PauseInitialSyncExceptionTest {
  @Test
  public void forIndex_includesIndexIdInMessage() {
    var indexId = new ObjectId("0123456789abcdef01234567");

    var exception = PauseInitialSyncException.forIndex(indexId);

    assertThat(exception)
        .hasMessageThat()
        .isEqualTo("Initial sync for index 0123456789abcdef01234567 is paused");
  }
}
