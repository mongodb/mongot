package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;
import static com.xgen.testing.mongot.mock.replication.mongodb.common.SessionRefresher.mockSessionRefresher;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoNamespace;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.mongodb.Errors;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.RawBsonDocument;
import org.bson.UuidRepresentation;
import org.junit.Test;

public class CollectionScanCommandMongoClientTest {

  private static BsonDocument resumeTokenWithInitialSyncId(UUID initialSyncId) {
    return new BsonDocument()
        .append("$recordId", new BsonInt64(1))
        .append("$initialSyncId", new BsonBinary(initialSyncId, UuidRepresentation.STANDARD));
  }

  private static CollectionScanCommandMongoClient<RuntimeException> newClient() {
    return new CollectionScanCommandMongoClient<>(
        mock(MongoClient.class),
        mockSessionRefresher().register(mock(ClientSession.class)),
        new MetricsFactory("factory", new SimpleMeterRegistry()),
        new MongoNamespace("db", "coll"),
        namespace -> {},
        new CollectionScanCommandMongoClient.FutureWrapper<RuntimeException>() {
          @Override
          public <T> T getOrWrapThrowable(Callable<T> future) {
            try {
              return future.call();
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          }
        },
        RuntimeException::new,
        Optional.empty(),
        Optional.empty()) {
      @Override
      List<RawBsonDocument> openScan() {
        throw new UnsupportedOperationException("not used by this test");
      }
    };
  }

  @Test
  public void checkResponse_resumedFirstBatchMatchesStartAtToken_doesNotThrow() {
    UUID initialSyncId = UUID.randomUUID();
    CollectionScanCommandMongoClient<RuntimeException> client = newClient();

    client.checkResponse(
        Optional.of(resumeTokenWithInitialSyncId(initialSyncId)),
        Optional.of(resumeTokenWithInitialSyncId(initialSyncId)));
  }

  @Test
  public void checkResponse_resumedFirstBatchMismatchesStartAtToken_throwsInitialSyncIdMismatch() {
    BsonDocument startAt = resumeTokenWithInitialSyncId(UUID.randomUUID());
    BsonDocument firstBatchToken = resumeTokenWithInitialSyncId(UUID.randomUUID());
    CollectionScanCommandMongoClient<RuntimeException> client = newClient();

    MongoCommandException e =
        assertThrows(
            MongoCommandException.class,
            () -> client.checkResponse(Optional.of(firstBatchToken), Optional.of(startAt)));

    assertThat(e.getErrorCode()).isEqualTo(Errors.INITIAL_SYNC_ID_MISMATCH.code);
  }

  @Test
  public void checkResponse_resumedFirstBatchMissingToken_throwsMissingField() {
    BsonDocument startAt = resumeTokenWithInitialSyncId(UUID.randomUUID());
    CollectionScanCommandMongoClient<RuntimeException> client = newClient();

    assertThrows(
        MongoCommandException.class,
        () -> client.checkResponse(Optional.empty(), Optional.of(startAt)));
  }

  @Test
  public void checkResponse_notResuming_doesNotThrowEvenWithoutResumeToken() {
    CollectionScanCommandMongoClient<RuntimeException> client = newClient();

    client.checkResponse(Optional.empty(), Optional.empty());
  }
}
