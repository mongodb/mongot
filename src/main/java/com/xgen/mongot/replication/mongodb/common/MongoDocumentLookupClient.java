package com.xgen.mongot.replication.mongodb.common;

import com.google.errorprone.annotations.Var;
import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import com.mongodb.internal.operation.BatchCursor;
import com.xgen.mongot.util.BsonUtils;
import com.xgen.mongot.util.Check;
import com.xgen.mongot.util.mongodb.BatchMongoClient;
import com.xgen.mongot.util.mongodb.CollectionInfo;
import com.xgen.mongot.util.mongodb.CollectionUuidAggregateOperation;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.bson.BsonArray;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.io.BasicOutputBuffer;

/*
 * Looks up the current version of source documents by collection UUID and _id.
 *
 * The collection is found by its UUID, so lookups keep working after the collection is renamed
 * and never read a different collection that took over the old name. Read failures propagate to the
 * caller, which owns batch retries. A failed lookup never reports documents as missing.
 *
 * The client must connect to the source mongod or its replica set. For sharded collections, it
 * must stay within the source shard. Results may include writes newer than the requested cluster
 * time. A missing result on this shard does not establish whether a document was deleted or moved.
 */
public final class MongoDocumentLookupClient {
  /** Bounds per-query work even when IDs are small. */
  private static final int MAX_IDS_PER_QUERY = 1_000;

  /** Leaves room for command fields. A single ID over this budget is sent alone. */
  private static final long MAX_ID_BYTES_PER_QUERY = 5L * 1024 * 1024;

  // Driver-managed cursor keeps getMore on the server that opened the cursor, even when other hosts
  // are available.
  private final BatchMongoClient batchMongoClient;

  /**
   * In a discovered replica set, name resolution uses the primary, so the lookup requires an
   * available primary even when secondaries are readable.
   */
  public MongoDocumentLookupClient(BatchMongoClient batchMongoClient) {
    Check.checkArg(
        ReadConcern.MAJORITY.equals(batchMongoClient.getSettings().getReadConcern()),
        "batchMongoClient must use majority read concern");
    this.batchMongoClient = batchMongoClient;
  }

  /*
   * What a lookup found for one requested ID.
   *
   * The server matches IDs by value: numbers of different types are equal, and strings follow
   * the collection's collation. The index keys documents by their exact encoding instead, so 7 and
   * 7L are separate index entries.
   */
  public sealed interface LookupResult permits LookupResult.Found, LookupResult.Absent {

    /** A document whose _id is encoded exactly like the requested ID. Index it. */
    record Found(RawBsonDocument document) implements LookupResult {}

    /**
     * No document with the exact requested _id was returned. If a document equals it by value and
     * its exact ID was also requested, that document is Found under another requested ID in the
     * same lookup, and removing this ID's index entry is safe only when that Found result is
     * applied too.
     */
    record Absent() implements LookupResult {}
  }

  /*
   * Returns what was found for each requested ID, in request order.
   *
   * Reads use majority read concern at or after the supplied cluster time; pass the maximum
   * cluster time of the batch being recovered. Large ID lists are split into queries that share
   * that floor. Each query's metadata response may advance the floor. If any query fails, no
   * partial result is returned.
   *
   * Results match IDs by their exact encoding. Repairing documents whose _id type or encoding
   * changed is outside this client's scope.
   *
   * Apply all results of a lookup together, in one ordered batch, before advancing the
   * checkpoint. An Absent result can rely on a Found result for another ID: if 7 and 7L are both
   * requested and only 7L exists, 7 is Absent and 7L is Found, and deleting 7 is safe only if 7L is
   * indexed too. Filtering or deduplicating away that Found result would drop the document from the
   * index.
   *
   * Callers own asynchronous scheduling, event matching, index submission order, and the total
   * lookup time budget. This client does not set per-command server time limits.
   */
  public List<LookupResult> lookup(
      String databaseName, UUID collectionUuid, List<BsonValue> ids, BsonTimestamp afterClusterTime)
      throws NamespaceResolutionException {
    if (ids.isEmpty()) {
      return List.of();
    }
    MongoDatabase database = this.batchMongoClient.getDatabase(databaseName);
    List<LookupResult> results = new ArrayList<>(ids.size());
    // Queries keep the request order, so their results line up with the requested IDs.
    for (List<RequestedId> batch : batches(ids)) {
      results.addAll(lookupBatch(database, collectionUuid, batch, afterClusterTime));
    }
    return Collections.unmodifiableList(results);
  }

  /** A requested ID with its exact key, encoded once. */
  private record RequestedId(BsonValue id, ByteBuffer key) {}

  /** Looks up one query's IDs and returns their results in request order. */
  private List<LookupResult> lookupBatch(
      MongoDatabase database,
      UUID collectionUuid,
      List<RequestedId> batch,
      BsonTimestamp afterClusterTime)
      throws NamespaceResolutionException {
    BsonArray ids = new BsonArray();
    for (RequestedId requestedId : batch) {
      ids.add(requestedId.id());
    }
    Map<ByteBuffer, RawBsonDocument> documents = new HashMap<>();
    for (RawBsonDocument document :
        findDocuments(database, collectionUuid, ids, afterClusterTime)) {
      documents.put(idKey(document.get("_id")), document);
    }
    List<LookupResult> results = new ArrayList<>(batch.size());
    for (RequestedId requestedId : batch) {
      RawBsonDocument document = documents.get(requestedId.key());
      if (document != null) {
        results.add(new LookupResult.Found(document));
      } else {
        results.add(new LookupResult.Absent());
      }
    }
    return results;
  }

  /**
   * A key that is equal only for identical IDs: same type, value, and field order. The index tells
   * documents apart the same way, so 7 and 7L get different keys.
   */
  private static ByteBuffer idKey(BsonValue id) {
    // Typical IDs encode in under 64 bytes; larger ones grow the buffer.
    try (BasicOutputBuffer buffer = new BasicOutputBuffer(64);
        BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
      BsonUtils.BSON_VALUE_CODEC.encode(
          writer, new BsonDocument("_id", id), BsonUtils.DEFAULT_FAST_CONTEXT);
      return ByteBuffer.wrap(buffer.getInternalBuffer(), 0, buffer.getPosition());
    }
  }

  /**
   * Encodes each ID's key once and splits the IDs into queries that stay within the per-query count
   * and size limits. An ID larger than the size limit goes in a query of its own.
   */
  private static List<List<RequestedId>> batches(List<BsonValue> ids) {
    List<List<RequestedId>> batches = new ArrayList<>();
    @Var List<RequestedId> batch = new ArrayList<>();
    @Var long bytes = 0;
    for (BsonValue id : ids) {
      ByteBuffer key = idKey(id);
      if (!batch.isEmpty()
          && (batch.size() == MAX_IDS_PER_QUERY
              || bytes + key.remaining() > MAX_ID_BYTES_PER_QUERY)) {
        batches.add(batch);
        batch = new ArrayList<>();
        bytes = 0;
      }
      batch.add(new RequestedId(id, key));
      bytes += key.remaining();
    }
    batches.add(batch);
    return batches;
  }

  /**
   * Reads one query. A failed read leaves retries to the caller so it can replay the whole batch.
   *
   * @throws NamespaceResolutionException if no collection has the UUID anymore
   */
  private List<RawBsonDocument> findDocuments(
      MongoDatabase database, UUID collectionUuid, BsonArray ids, BsonTimestamp afterClusterTime)
      throws NamespaceResolutionException {
    try (ClientSession session =
        this.batchMongoClient.openSession(
            ClientSessionOptions.builder().causallyConsistent(true).build())) {

      // Use the batch's event time as the minimum time for the document read.
      session.advanceOperationTime(afterClusterTime);

      // Look up the collection's current name using the UUID.
      // With replica-set discovery, name resolution uses the primary, but aggregation may read
      // from a secondary. Keep both calls in this causal session so the metadata response's
      // operation time advances the aggregate's afterClusterTime. Otherwise, a lagging secondary
      // could still see the old name and reject a lookup using the new name. The document read
      // waits for that time but may include writes newer than the event.
      BsonDocument collection =
          database
              .listCollections(session, BsonDocument.class)
              .filter(CollectionInfo.uuidFilter(collectionUuid))
              .first();
      if (collection == null) {
        // Dropped, or recreated under a new UUID by a cross-database rename or resharding.
        throw NamespaceResolutionException.create();
      }
      String name = collection.getString("name").getValue();
      return readDocuments(database, name, collectionUuid, ids, session);
    }
  }

  /**
   * Runs the query and reads every batch of results. Only a complete result is returned; if reading
   * stops partway, the server cursor is closed and the error is thrown.
   */
  private List<RawBsonDocument> readDocuments(
      MongoDatabase database,
      String name,
      UUID collectionUuid,
      BsonArray ids,
      ClientSession session) {
    List<RawBsonDocument> documents = new ArrayList<>();
    // matchCollectionUUIDForUpdateLookup is an option inside a $changeStream stage. This direct
    // lookup needs the UUID at the top level instead:
    //
    //   {
    //     aggregate: name,
    //     collectionUUID: uuid,
    //     pipeline: [{$match: {_id: {$in: ids}}}],
    //     cursor: {}
    //   }
    //
    // Driver 5.8 has no setter for that option. This wrapper adds it so a rename/name-reuse race
    // fails the read instead of returning documents from a different collection.
    //
    // No collation override: use the collection's collation and its _id index.
    var aggregate =
        new CollectionUuidAggregateOperation<>(
            new MongoNamespace(database.getName(), name),
            collectionUuid,
            List.of(
                new BsonDocument("$match", new BsonDocument("_id", new BsonDocument("$in", ids)))),
            database.getCodecRegistry().get(RawBsonDocument.class),
            ids.size());
    // The driver cursor retains its originating server for getMore and cleanup. Sharing only
    // a session across raw commands would allow them to select different replica-set members.
    try (BatchCursor<RawBsonDocument> cursor =
        this.batchMongoClient.openCursor(aggregate, session)) {
      while (cursor.hasNext()) {
        documents.addAll(cursor.next());
      }
    }
    return documents;
  }
}
