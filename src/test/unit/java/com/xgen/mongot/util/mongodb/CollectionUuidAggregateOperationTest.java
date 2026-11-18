package com.xgen.mongot.util.mongodb;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoNamespace;
import com.mongodb.MongoQueryException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.ServerAddress;
import com.mongodb.connection.ClusterId;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ConnectionId;
import com.mongodb.connection.ServerConnectionState;
import com.mongodb.connection.ServerDescription;
import com.mongodb.connection.ServerId;
import com.mongodb.connection.ServerType;
import com.mongodb.internal.TimeoutContext;
import com.mongodb.internal.TimeoutSettings;
import com.mongodb.internal.async.AsyncBatchCursor;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.internal.binding.AsyncReadBinding;
import com.mongodb.internal.binding.ConnectionSource;
import com.mongodb.internal.binding.ReadBinding;
import com.mongodb.internal.client.model.AggregationLevel;
import com.mongodb.internal.connection.Connection;
import com.mongodb.internal.connection.NoOpSessionContext;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.internal.operation.AggregateOperation;
import com.mongodb.internal.operation.BatchCursor;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonBinaryReader;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.Decoder;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.RawBsonDocumentCodec;
import org.bson.io.ByteBufferBsonInput;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class CollectionUuidAggregateOperationTest {
  private static final MongoNamespace NAMESPACE = new MongoNamespace("database", "source");
  private static final UUID COLLECTION_UUID =
      UUID.fromString("b30889de-ab30-40c7-afed-61f4cf22ddfd");
  private static final BsonTimestamp AFTER_CLUSTER_TIME = new BsonTimestamp(123, 4);
  private static final ServerAddress SERVER = new ServerAddress("source.example", 27017);
  private static final BsonDocument FIRST_DOCUMENT = new BsonDocument("_id", new BsonInt64(7));
  private static final BsonDocument SECOND_DOCUMENT = new BsonDocument("_id", new BsonInt32(8));
  private static final BsonDocument MATCH = BsonDocument.parse("{$match: {_id: {$in: [7, 8]}}}");

  @Test
  public void execute_multipleBatches_preservesUuidReadFloorAndOriginatingServer() {
    var driver = new DriverFixture(ServerType.REPLICA_SET_SECONDARY);
    var context = operationContext();
    when(driver.connection.command(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), batch("firstBatch", 42, FIRST_DOCUMENT)))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), batch("nextBatch", 0, SECOND_DOCUMENT)));

    List<RawBsonDocument> first;
    List<RawBsonDocument> second;
    try (BatchCursor<RawBsonDocument> cursor = operation().execute(driver.binding, context)) {
      first = cursor.next();
      second = cursor.next();
      assertThat(cursor.hasNext()).isFalse();
      assertThat(cursor.getServerAddress()).isEqualTo(SERVER);
    }

    assertThat(first).containsExactly(new RawBsonDocument(FIRST_DOCUMENT, new BsonDocumentCodec()));
    assertThat(second)
        .containsExactly(new RawBsonDocument(SECOND_DOCUMENT, new BsonDocumentCodec()));
    var commands = ArgumentCaptor.forClass(BsonDocument.class);
    var contexts = ArgumentCaptor.forClass(OperationContext.class);
    verify(driver.connection, times(2))
        .command(
            eq(NAMESPACE.getDatabaseName()),
            commands.capture(),
            any(),
            any(),
            any(),
            contexts.capture());
    assertThat(commands.getAllValues().getFirst())
        .isEqualTo(
            new BsonDocument("aggregate", new BsonString(NAMESPACE.getCollectionName()))
                .append("pipeline", new BsonArray(List.of(MATCH)))
                .append("cursor", new BsonDocument("batchSize", new BsonInt32(2)))
                .append("collectionUUID", new BsonBinary(COLLECTION_UUID))
                .append(
                    "readConcern",
                    new BsonDocument("level", new BsonString("majority"))
                        .append("afterClusterTime", AFTER_CLUSTER_TIME)));
    assertThat(commands.getAllValues().get(1))
        .isEqualTo(
            new BsonDocument("getMore", new BsonInt64(42))
                .append("collection", new BsonString(NAMESPACE.getCollectionName()))
                .append("batchSize", new BsonInt32(2)));
    assertThat(contexts.getAllValues().getFirst().getSessionContext())
        .isSameInstanceAs(context.getSessionContext());
    assertThat(contexts.getAllValues().get(1).getSessionContext())
        .isSameInstanceAs(context.getSessionContext());
    verify(driver.binding).getReadConnectionSource(any());
    verify(driver.source, times(2)).getConnection(any());
    verify(driver.source).retain();
    verify(driver.source, times(2)).release();
    verify(driver.connection, times(2)).release();
    verifyNoInteractions(driver.otherSource);
  }

  @Test
  public void execute_catalogAggregation_addsFixedMajorityReadFloorWithoutUuid() {
    var driver = new DriverFixture(ServerType.REPLICA_SET_SECONDARY);
    BsonDocument collection = new BsonDocument("name", new BsonString("renamed"));
    BsonDocument catalogStage = new BsonDocument("$listCatalog", new BsonDocument());
    var operation =
        new CollectionUuidAggregateOperation<>(
            new AggregateOperation<>(
                    new MongoNamespace("admin", "_ignored"),
                    List.of(catalogStage),
                    new BsonDocumentCodec(),
                    AggregationLevel.DATABASE)
                .batchSize(1),
            Optional.empty(),
            AFTER_CLUSTER_TIME);
    BsonDocument response =
        new BsonDocument("ok", new BsonInt32(1))
            .append(
                "cursor",
                new BsonDocument("id", new BsonInt64(0))
                    .append("ns", new BsonString("admin.$cmd.aggregate"))
                    .append("firstBatch", new BsonArray(List.of(collection))));
    when(driver.connection.command(any(), any(), any(), any(), any(), any()))
        .thenAnswer(invocation -> decode(invocation.getArgument(4), response));

    List<BsonDocument> result;
    try (BatchCursor<BsonDocument> cursor = operation.execute(driver.binding, operationContext())) {
      result = cursor.next();
      assertThat(cursor.hasNext()).isFalse();
    }

    assertThat(result).containsExactly(collection);
    var command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(driver.connection).command(eq("admin"), command.capture(), any(), any(), any(), any());
    assertThat(command.getValue())
        .isEqualTo(
            new BsonDocument("aggregate", new BsonInt32(1))
                .append("pipeline", new BsonArray(List.of(catalogStage)))
                .append("cursor", new BsonDocument("batchSize", new BsonInt32(1)))
                .append(
                    "readConcern",
                    new BsonDocument("level", new BsonString("majority"))
                        .append("afterClusterTime", AFTER_CLUSTER_TIME)));
  }

  @Test
  public void execute_getMoreFails_cleansUpOnOriginatingServerAndPreservesFailure() {
    var driver = new DriverFixture(ServerType.REPLICA_SET_SECONDARY);
    var readFailure = commandFailure(11601, "interrupted");
    var cleanupFailure = commandFailure(11602, "cleanup failed");
    when(driver.connection.command(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), batch("firstBatch", 42, FIRST_DOCUMENT)))
        .thenThrow(readFailure)
        .thenThrow(cleanupFailure);

    var thrown =
        assertThrows(
            MongoQueryException.class,
            () -> {
              try (BatchCursor<RawBsonDocument> cursor =
                  operation().execute(driver.binding, operationContext())) {
                cursor.next();
                cursor.next();
              }
            });

    assertThat(thrown.getCode()).isEqualTo(readFailure.getCode());
    assertThat(thrown).hasMessageThat().contains(readFailure.getErrorMessage());
    var commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(driver.connection, times(3))
        .command(any(), commands.capture(), any(), any(), any(), any());
    assertThat(commands.getAllValues().get(2))
        .isEqualTo(
            new BsonDocument("killCursors", new BsonString(NAMESPACE.getCollectionName()))
                .append("cursors", new BsonArray(List.of(new BsonInt64(42)))));
    verify(driver.binding).getReadConnectionSource(any());
    verify(driver.source, times(3)).getConnection(any());
    verify(driver.source, times(2)).release();
    verify(driver.connection, times(3)).release();
    verifyNoInteractions(driver.otherSource);
  }

  @Test
  public void execute_retryableAggregateFailure_doesNotRetryAndReleasesResources() {
    var driver = new DriverFixture(ServerType.REPLICA_SET_SECONDARY);
    var failure = commandFailure(91, "shutdown in progress");
    when(driver.connection.command(any(), any(), any(), any(), any(), any())).thenThrow(failure);

    var thrown =
        assertThrows(
            MongoCommandException.class,
            () -> operation().execute(driver.binding, operationContext()));

    assertThat(thrown).isSameInstanceAs(failure);
    verify(driver.binding).getReadConnectionSource(any());
    verify(driver.source).release();
    verify(driver.source, never()).retain();
    verify(driver.connection).release();
    verifyNoInteractions(driver.otherSource);
  }

  @Test
  public void execute_loadBalancer_preservesConnectionPinningAndReferenceCounts() {
    var driver = new DriverFixture(ServerType.LOAD_BALANCER);
    when(driver.connection.command(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), batch("firstBatch", 42, FIRST_DOCUMENT)))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), batch("nextBatch", 42, SECOND_DOCUMENT)))
        .thenAnswer(
            invocation ->
                decode(invocation.getArgument(4), new BsonDocument("ok", new BsonInt32(1))));

    try (BatchCursor<RawBsonDocument> cursor =
        operation().execute(driver.binding, operationContext())) {
      cursor.next();
      cursor.next();
    }

    verify(driver.connection).markAsPinned(Connection.PinningMode.CURSOR);
    verify(driver.source).getConnection(any());
    verify(driver.connection, times(3)).retain();
    verify(driver.connection, times(4)).release();
    verify(driver.source).retain();
    verify(driver.source, times(2)).release();
    verifyNoInteractions(driver.otherSource);
  }

  @Test
  public void executeAsync_anyOperation_rejectsBeforeSendingUnguardedCommand() {
    var binding = mock(AsyncReadBinding.class);
    SingleResultCallback<AsyncBatchCursor<RawBsonDocument>> callback = (cursor, error) -> {};

    assertThrows(
        UnsupportedOperationException.class,
        () -> operation().executeAsync(binding, operationContext(), callback));

    verifyNoInteractions(binding);
  }

  private static CollectionUuidAggregateOperation<RawBsonDocument> operation() {
    return new CollectionUuidAggregateOperation<>(
        new AggregateOperation<>(NAMESPACE, List.of(MATCH), new RawBsonDocumentCodec())
            .batchSize(2),
        Optional.of(COLLECTION_UUID),
        AFTER_CLUSTER_TIME);
  }

  private static OperationContext operationContext() {
    var sessionContext =
        new NoOpSessionContext() {
          @Override
          public ReadConcern getReadConcern() {
            // The wrapper must explicitly supply majority instead of relying on the context.
            return ReadConcern.LOCAL;
          }

          @Override
          public boolean isCausallyConsistent() {
            return false;
          }

          @Override
          public BsonTimestamp getOperationTime() {
            // Responses from earlier reads must not increase this operation's requested timestamp.
            return new BsonTimestamp(456, 7);
          }
        };
    return OperationContext.simpleOperationContext(new TimeoutContext(TimeoutSettings.DEFAULT))
        .withSessionContext(sessionContext);
  }

  private static BsonDocument batch(String field, long cursorId, BsonDocument document) {
    return new BsonDocument("ok", new BsonInt32(1))
        .append(
            "cursor",
            new BsonDocument("id", new BsonInt64(cursorId))
                .append("ns", new BsonString(NAMESPACE.getFullName()))
                .append(field, new BsonArray(List.of(document))));
  }

  private static <T> T decode(Decoder<T> decoder, BsonDocument response) {
    var raw = new RawBsonDocument(response, new BsonDocumentCodec());
    try (var reader = new BsonBinaryReader(new ByteBufferBsonInput(raw.getByteBuffer()))) {
      return decoder.decode(reader, DecoderContext.builder().build());
    }
  }

  private static MongoCommandException commandFailure(int code, String message) {
    return new MongoCommandException(
        new BsonDocument("ok", new BsonInt32(0))
            .append("code", new BsonInt32(code))
            .append("errmsg", new BsonString(message)),
        SERVER);
  }

  private static class DriverFixture {
    final ReadBinding binding = mock(ReadBinding.class);
    final ConnectionSource source = mock(ConnectionSource.class);
    final ConnectionSource otherSource = mock(ConnectionSource.class);
    final Connection connection = mock(Connection.class);

    DriverFixture(ServerType serverType) {
      var serverDescription =
          ServerDescription.builder()
              .address(SERVER)
              .state(ServerConnectionState.CONNECTED)
              .type(serverType)
              .maxWireVersion(25) // MongoDB 8.0 wire protocol.
              .build();
      var connectionDescription =
          new ConnectionDescription(
              new ConnectionId(new ServerId(new ClusterId(), SERVER)),
              25, // maxWireVersion: MongoDB 8.0 wire protocol.
              serverType,
              100_000, // maxBatchCount: maximum write operations per batch.
              16 * 1024 * 1024, // maxDocumentSize: 16 MiB per BSON document, in bytes.
              48 * 1024 * 1024, // maxMessageSize: 48 MiB per wire message, in bytes.
              List.of()); // compressors: no compression negotiated.
      when(this.binding.getReadPreference()).thenReturn(ReadPreference.secondary());
      when(this.binding.getReadConnectionSource(any())).thenReturn(this.source, this.otherSource);
      when(this.source.getReadPreference()).thenReturn(ReadPreference.secondary());
      when(this.source.getServerDescription()).thenReturn(serverDescription);
      when(this.source.getConnection(any())).thenReturn(this.connection);
      when(this.connection.getDescription()).thenReturn(connectionDescription);
    }
  }
}
