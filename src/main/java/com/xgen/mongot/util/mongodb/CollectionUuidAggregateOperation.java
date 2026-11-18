package com.xgen.mongot.util.mongodb;

import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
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
import java.util.Optional;
import java.util.UUID;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.FieldNameValidator;
import org.bson.codecs.Decoder;
import org.jetbrains.annotations.Nullable;

/*
 * Runs recovery aggregations with a fixed majority read timestamp and an optional collection UUID.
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
 * Recovery reads documents directly from the collection's current name. The expected UUID and
 * read concern belong at the top level of the aggregate command. For example:
 *
 * {
 *   aggregate: "renamedCollection",
 *   collectionUUID: expectedUuid,
 *   readConcern: {level: "majority", afterClusterTime: batchEventTime},
 *   pipeline: [{ $match: { _id: { $in: ids } } }],
 *   cursor: {}
 * }
 *
 * Driver 5.11 does not expose collectionUUID or an explicit afterClusterTime on AggregateOperation.
 * This wrapper adds them before sending the command. Catalog resolution uses the same read concern
 * without a UUID check. The timestamp stays fixed even if the session observes newer responses.
 * Document reads check the name and UUID atomically when opening the cursor, so a rename or name
 * reuse fails the read instead of returning a different collection's documents.
 *
 * This wrapper sets the command options; the standard driver cursor handles routing. If the
 * aggregation opens a cursor on server A, the driver sends its getMore and cleanup commands to A,
 * using the same session. For a replica set, it may use another pooled connection to A. Separate
 * runCommand calls could select another server, which would not own that cursor.
 *
 * If A becomes unavailable, the cursor read fails. The recovery caller must discard partial
 * results and retry the whole lookup, opening a new cursor on an available server. Read concern
 * controls how recent the data must be; it does not keep cursor commands on the same server.
 */
public final class CollectionUuidAggregateOperation<T> implements ReadOperationCursor<T> {
  private final Optional<UUID> collectionUuid;
  private final BsonTimestamp afterClusterTime;
  private final AggregateOperation<T> aggregate;
  private final int batchSize;

  public CollectionUuidAggregateOperation(
      AggregateOperation<T> aggregate,
      Optional<UUID> collectionUuid,
      BsonTimestamp afterClusterTime) {
    this.aggregate = Check.argNotNull(aggregate, "aggregate").retryReads(false);
    this.collectionUuid = Check.argNotNull(collectionUuid, "collectionUuid");
    this.afterClusterTime = Check.argNotNull(afterClusterTime, "afterClusterTime");
    this.batchSize = Check.argNotNull(aggregate.getBatchSize(), "batchSize");
    Check.argIsPositive(this.batchSize, "batchSize");
  }

  public Optional<UUID> getCollectionUuid() {
    return this.collectionUuid;
  }

  public BsonTimestamp getAfterClusterTime() {
    return this.afterClusterTime;
  }

  public List<BsonDocument> getPipeline() {
    return this.aggregate.getPipeline();
  }

  public int getBatchSize() {
    return this.batchSize;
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
    BsonDocument options =
        new BsonDocument(
            "readConcern",
            ReadConcern.MAJORITY.asDocument().append("afterClusterTime", this.afterClusterTime));
    this.collectionUuid.ifPresent(uuid -> options.append("collectionUUID", new BsonBinary(uuid)));
    return this.aggregate.execute(new UuidReadBinding(binding, options), operationContext);
  }

  @Override
  public void executeAsync(
      AsyncReadBinding binding,
      OperationContext operationContext,
      SingleResultCallback<AsyncBatchCursor<T>> callback) {
    throw new UnsupportedOperationException(
        "collection UUID aggregation requires synchronous execution");
  }

  private record UuidReadBinding(ReadBinding delegate, BsonDocument aggregateOptions)
      implements ReadBinding {
    @Override
    public ReadPreference getReadPreference() {
      return this.delegate.getReadPreference();
    }

    @Override
    public ConnectionSource getReadConnectionSource(OperationContext operationContext) {
      return new UuidConnectionSource(
          this.delegate.getReadConnectionSource(operationContext), this.aggregateOptions);
    }

    @Override
    public ConnectionSource getReadConnectionSource(
        int minWireVersion,
        ReadPreference fallbackReadPreference,
        OperationContext operationContext) {
      return new UuidConnectionSource(
          this.delegate.getReadConnectionSource(
              minWireVersion, fallbackReadPreference, operationContext),
          this.aggregateOptions);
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

  private record UuidConnectionSource(ConnectionSource delegate, BsonDocument aggregateOptions)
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
      return new UuidConnection(
          this.delegate.getConnection(operationContext), this.aggregateOptions);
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

  private record UuidConnection(Connection delegate, BsonDocument aggregateOptions)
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
        command.putAll(this.aggregateOptions);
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
