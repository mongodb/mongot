package com.xgen.mongot.util.mongodb;

import com.mongodb.MongoNamespace;
import com.mongodb.ReadPreference;
import com.mongodb.connection.ConnectionDescription;
import com.mongodb.connection.ServerDescription;
import com.mongodb.internal.async.AsyncBatchCursor;
import com.mongodb.internal.async.SingleResultCallback;
import com.mongodb.internal.binding.AsyncReadBinding;
import com.mongodb.internal.binding.ConnectionSource;
import com.mongodb.internal.binding.ReadBinding;
import com.mongodb.internal.connection.Connection;
import com.mongodb.internal.connection.MessageSequences;
import com.mongodb.internal.connection.OperationContext;
import com.mongodb.internal.operation.AggregateOperation;
import com.mongodb.internal.operation.BatchCursor;
import com.mongodb.internal.operation.ReadOperationCursor;
import com.xgen.mongot.util.Check;
import java.util.List;
import java.util.UUID;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.FieldNameValidator;
import org.bson.codecs.Decoder;
import org.jetbrains.annotations.Nullable;

/*
 * Runs an aggregation with an expected collection UUID while the driver manages its cursor.
 *
 * For change streams, the UUID check is an option inside the $changeStream stage. The
 * driver accepts this because it passes through the pipeline BSON:
 *
 * pipeline: [{
 *   $changeStream: {
 *     fullDocument: "updateLookup",
 *     matchCollectionUUIDForUpdateLookup: true
 *   }
 * }]
 *
 * Recovery reads documents directly from the collection's current name. It needs an expected
 * UUID beside pipeline, at the top level of the aggregate command. For example, with other
 * command options omitted:
 *
 * {
 *   aggregate: "renamedCollection",
 *   collectionUUID: expectedUuid,
 *   pipeline: [{ $match: { _id: { $in: ids } } }],
 *   cursor: {}
 * }
 *
 * Driver 5.8 does not expose this top-level option on AggregateOperation. This wrapper
 * adds it before sending the command, so the server checks the name and UUID atomically when
 * opening the cursor. If a rename or name reuse made the resolved name refer to another collection,
 * the lookup fails instead of returning that collection's documents.
 *
 * This wrapper adds the UUID check; the standard driver cursor handles routing. If the
 * aggregation opens a cursor on server A, the driver sends its getMore and cleanup commands to A,
 * using the same session. For a replica set, it may use another pooled connection to A. Separate
 * runCommand calls could select another server, which would not own that cursor.
 *
 * If A becomes unavailable, the cursor read fails. The recovery caller must discard partial
 * results and retry the whole lookup, opening a new cursor on an available server. Read concern and
 * causal consistency control how recent the returned data must be; they do not keep cursor commands
 * on the same server.
 */
public final class CollectionUuidAggregateOperation<T> implements ReadOperationCursor<T> {
  private final UUID collectionUuid;
  private final AggregateOperation<T> aggregate;

  public CollectionUuidAggregateOperation(
      MongoNamespace namespace,
      UUID collectionUuid,
      List<BsonDocument> pipeline,
      Decoder<T> decoder,
      int batchSize) {
    this.collectionUuid = Check.argNotNull(collectionUuid, "collectionUuid");
    Check.argIsPositive(batchSize, "batchSize");
    this.aggregate =
        new AggregateOperation<>(namespace, pipeline, decoder)
            .batchSize(batchSize)
            .retryReads(false);
  }

  public UUID getCollectionUuid() {
    return this.collectionUuid;
  }

  public List<BsonDocument> getPipeline() {
    return this.aggregate.getPipeline();
  }

  public int getBatchSize() {
    return this.aggregate.getBatchSize();
  }

  @Override
  public String getCommandName() {
    return this.aggregate.getCommandName();
  }

  @Override
  public MongoNamespace getNamespace() {
    return this.aggregate.getNamespace();
  }

  @Override
  public BatchCursor<T> execute(ReadBinding binding, OperationContext operationContext) {
    return this.aggregate.execute(
        new UuidReadBinding(binding, new BsonBinary(this.collectionUuid)), operationContext);
  }

  @Override
  public void executeAsync(
      AsyncReadBinding binding,
      OperationContext operationContext,
      SingleResultCallback<AsyncBatchCursor<T>> callback) {
    throw new UnsupportedOperationException(
        "collection UUID aggregation requires synchronous execution");
  }

  private record UuidReadBinding(ReadBinding delegate, BsonBinary collectionUuid)
      implements ReadBinding {
    @Override
    public ReadPreference getReadPreference() {
      return this.delegate.getReadPreference();
    }

    @Override
    public ConnectionSource getReadConnectionSource(OperationContext operationContext) {
      return new UuidConnectionSource(
          this.delegate.getReadConnectionSource(operationContext), this.collectionUuid);
    }

    @Override
    public ConnectionSource getReadConnectionSource(
        int minWireVersion,
        ReadPreference fallbackReadPreference,
        OperationContext operationContext) {
      return new UuidConnectionSource(
          this.delegate.getReadConnectionSource(
              minWireVersion, fallbackReadPreference, operationContext),
          this.collectionUuid);
    }

    @Override
    public ReadBinding retain() {
      this.delegate.retain();
      return this;
    }

    @Override
    public int getCount() {
      return this.delegate.getCount();
    }

    @Override
    public int release() {
      return this.delegate.release();
    }
  }

  private record UuidConnectionSource(ConnectionSource delegate, BsonBinary collectionUuid)
      implements ConnectionSource {
    @Override
    public ServerDescription getServerDescription() {
      return this.delegate.getServerDescription();
    }

    @Override
    public ReadPreference getReadPreference() {
      return this.delegate.getReadPreference();
    }

    @Override
    public Connection getConnection(OperationContext operationContext) {
      return new UuidConnection(this.delegate.getConnection(operationContext), this.collectionUuid);
    }

    @Override
    public ConnectionSource retain() {
      this.delegate.retain();
      return this;
    }

    @Override
    public int getCount() {
      return this.delegate.getCount();
    }

    @Override
    public int release() {
      return this.delegate.release();
    }
  }

  private record UuidConnection(Connection delegate, BsonBinary collectionUuid)
      implements Connection {
    @Override
    public ConnectionDescription getDescription() {
      return this.delegate.getDescription();
    }

    @Override
    public <R> @Nullable R command(
        String database,
        BsonDocument command,
        FieldNameValidator fieldNameValidator,
        @Nullable ReadPreference readPreference,
        Decoder<R> commandResultDecoder,
        OperationContext operationContext) {
      return this.delegate.command(
          database,
          addCollectionUuidToAggregateCommand(command),
          fieldNameValidator,
          readPreference,
          commandResultDecoder,
          operationContext);
    }

    @Override
    public <R> @Nullable R command(
        String database,
        BsonDocument command,
        FieldNameValidator commandFieldNameValidator,
        @Nullable ReadPreference readPreference,
        Decoder<R> commandResultDecoder,
        OperationContext operationContext,
        boolean responseExpected,
        MessageSequences sequences) {
      return this.delegate.command(
          database,
          addCollectionUuidToAggregateCommand(command),
          commandFieldNameValidator,
          readPreference,
          commandResultDecoder,
          operationContext,
          responseExpected,
          sequences);
    }

    private BsonDocument addCollectionUuidToAggregateCommand(BsonDocument command) {
      if (command.getFirstKey().equals("aggregate")) {
        command.append("collectionUUID", this.collectionUuid);
      }
      return command;
    }

    // Required by Connection. Load-balanced cursors use this for the pool's pinning diagnostics.
    @Override
    public void markAsPinned(PinningMode pinningMode) {
      this.delegate.markAsPinned(pinningMode);
    }

    // The driver retains pinned connections. Retain the real connection but keep this wrapper.
    @Override
    public Connection retain() {
      this.delegate.retain();
      return this;
    }

    // Required by ReferenceCounted for tests; the real connection owns the reference count.
    @Override
    public int getCount() {
      return this.delegate.getCount();
    }

    // Driver command and cursor cleanup must release the real connection's reference.
    @Override
    public int release() {
      return this.delegate.release();
    }
  }
}
