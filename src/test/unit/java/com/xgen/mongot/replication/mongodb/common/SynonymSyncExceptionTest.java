package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.xgen.mongot.util.mongodb.Errors;
import com.xgen.mongot.util.regex.RegexInterruptedException;
import com.xgen.mongot.util.regex.RegexLimitExceededException;
import java.util.Optional;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.junit.Test;

public class SynonymSyncExceptionTest {
  @Test
  public void wrapIfThrows_regexLimit_failsWithoutRescanning() {
    var failure = new RegexLimitExceededException();

    var translated =
        assertThrows(
            SynonymSyncException.class,
            () ->
                SynonymSyncException.wrapIfThrows(
                    () -> {
                      throw failure;
                    }));

    assertThat(translated.getType()).isEqualTo(SynonymSyncException.Type.FAILED);
    assertThat(translated.getMessage()).isEqualTo(failure.getMessage());
    assertThat(translated.getCause()).isSameInstanceAs(failure);
    assertThat(
            SynonymSyncException.withOpTime(translated, Optional.of(new BsonTimestamp(1, 1)))
                .getCause())
        .isSameInstanceAs(failure);
  }

  @Test
  public void wrapIfThrows_regexInterrupted_isShutdown() {
    var translated =
        assertThrows(
            SynonymSyncException.class,
            () ->
                SynonymSyncException.wrapIfThrows(
                    () -> {
                      throw new RegexInterruptedException();
                    }));

    assertThat(translated.isShutDown()).isTrue();
  }

  @Test
  public void wrapIfThrows_throttlingErrors_areOrdinaryTransientFailures() {
    for (Errors.Error error :
        new Errors.Error[] {
          Errors.INGRESS_REQUEST_RATE_LIMIT_EXCEEDED, Errors.ADMISSION_QUEUE_OVERFLOW
        }) {
      var failure =
          new MongoCommandException(
              new BsonDocument("ok", new BsonInt32(0))
                  .append("code", new BsonInt32(error.code))
                  .append("errmsg", new BsonString("throttled")),
              new ServerAddress());

      var translated =
          assertThrows(
              SynonymSyncException.class,
              () ->
                  SynonymSyncException.wrapIfThrows(
                      () -> {
                        throw failure;
                      }));

      assertThat(translated.getType()).isEqualTo(SynonymSyncException.Type.TRANSIENT);
    }
  }
}
