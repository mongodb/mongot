package com.xgen.mongot.catalogservice;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CaseFormat;
import com.google.common.base.Stopwatch;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.UpdateResult;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.Enums;
import com.xgen.mongot.util.bson.parser.DocumentEncodable;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.stream.StreamSupport;
import org.bson.BsonDocument;
import org.bson.conversions.Bson;

/**
 * The MetadataClient exposes all the functionality required to perform CRUD queries on any of the
 * internal mongod metadata collections.
 *
 * <p>Each operation records its latency in the {@code operationLatency} timer, tagged by
 * collection, operation and outcome. The timer starts after the client's lock is acquired, so it
 * measures the database call and not the wait for the lock.
 */
public class MetadataClient<T extends DocumentEncodable> {
  public static final String DATABASE_NAME = "__mdb_internal_search";

  @VisibleForTesting static final String OPERATION_LATENCY = "operationLatency";
  @VisibleForTesting static final String COLLECTION_TAG = "collection";
  @VisibleForTesting static final String OPERATION_TAG = "operation";
  @VisibleForTesting static final String OUTCOME_TAG = "outcome";

  /** The operations this client times; each is tagged with its lowerCamel name. */
  @VisibleForTesting
  enum Operation {
    INSERT,
    REPLACE,
    UPDATE_ONE,
    DELETE,
    DELETE_MANY,
    BULK_REPLACE,
    BULK_DELETE,
    LIST,
    CREATE_INDEX;

    String tagValue() {
      return Enums.convertNameTo(CaseFormat.LOWER_CAMEL, this);
    }
  }

  /** How an operation ended: a failure is tagged with its {@link MetadataServiceException} type. */
  @VisibleForTesting
  enum Outcome {
    SUCCESS,
    TRANSIENT,
    FAILED;

    String tagValue() {
      return Enums.convertNameTo(CaseFormat.LOWER_CAMEL, this);
    }
  }

  private final MongoClient mongoClient;
  private final String databaseName;
  private final String collectionName;
  private final MetricsFactory metricsFactory;

  public MetadataClient(
      MongoClient mongoClient, String collectionName, MetricsFactory metricsFactory) {
    this(mongoClient, DATABASE_NAME, collectionName, metricsFactory);
  }

  @VisibleForTesting
  MetadataClient(
      MongoClient mongoClient,
      String databaseName,
      String collectionName,
      MetricsFactory metricsFactory) {
    this.mongoClient = mongoClient;
    this.databaseName = databaseName;
    this.collectionName = collectionName;
    this.metricsFactory = metricsFactory;
  }

  /**
   * Inserts the document into the metadata collection.
   *
   * @param document the document to be inserted
   * @throws MetadataServiceException if there was an error persisting the entry to the collection,
   *     for example, if an index with the same ID already exists in the collection
   */
  public synchronized void insert(T document) throws MetadataServiceException {
    timed(Operation.INSERT, () -> this.getCollection().insertOne(document.toBson()));
  }

  /**
   * Replaces an existing index entry in the collection with a new value.
   *
   * @param filter filter for the document to replace
   * @param document the document to be inserted
   * @param upsert if this should be an upsert or a strict replacement
   * @throws MetadataServiceException if there was an error persisting the entry to the collection
   */
  public synchronized void replace(BsonDocument filter, T document, boolean upsert)
      throws MetadataServiceException {
    timed(
        Operation.REPLACE,
        () ->
            this.getCollection()
                .replaceOne(filter, document.toBson(), new ReplaceOptions().upsert(upsert)));
  }

  /**
   * Updates a single document, updating specific fields as specified in the update document.
   *
   * @param filter filter to identify the single doc to update
   * @param update bson document describing the fields to update
   * @throws MetadataServiceException if there was an error updating the document
   */
  public synchronized UpdateResult updateOne(BsonDocument filter, BsonDocument update)
      throws MetadataServiceException {
    return timed(Operation.UPDATE_ONE, () -> this.getCollection().updateOne(filter, update));
  }

  /**
   * Deletes a single item in the metadata collection that matches the given filter. If multiple
   * items match, it will delete the first item found based on the internal ordering of the
   * documents.
   *
   * @param filter filter for the document to delete
   * @throws MetadataServiceException if there was an error deleting the specified document
   */
  public synchronized void delete(BsonDocument filter) throws MetadataServiceException {
    timed(Operation.DELETE, () -> this.getCollection().deleteOne(filter));
  }

  /**
   * Deletes a multiple items in the metadata collection that match the given filter.
   *
   * @param filter filter for the documents to delete
   * @throws MetadataServiceException if there was an error deleting the specified document
   */
  public synchronized void deleteMany(BsonDocument filter) throws MetadataServiceException {
    timed(Operation.DELETE_MANY, () -> this.getCollection().deleteMany(filter));
  }

  /**
   * Applies a replaceOne for each filter/object combination in the provided map as a single
   * bulkWrite operation.
   *
   * @param replaceList map of filters and the object to replace the found object with
   * @param ordered if this should be an ordered or unordered bulkWrite
   * @param upsert if this should be an upsert or a strict replacement
   * @throws MetadataServiceException if there was an error applying any of the updates in the list
   */
  public synchronized void bulkReplace(
      Map<BsonDocument, T> replaceList, boolean ordered, boolean upsert)
      throws MetadataServiceException {
    List<ReplaceOneModel<BsonDocument>> replaceOneModels =
        replaceList.entrySet().stream()
            .map(
                e ->
                    new ReplaceOneModel<>(
                        e.getKey(), e.getValue().toBson(), new ReplaceOptions().upsert(upsert)))
            .toList();
    bulkWrite(Operation.BULK_REPLACE, replaceOneModels, ordered);
  }

  /**
   * Applies a deleteOne for each filter in the provided list as a single bulkWrite operation.
   *
   * @param deleteFilters list of filters for each delete operation
   * @param ordered if this should be an ordered or unordered bulkWrite
   * @throws MetadataServiceException if there was an error applying any of the deletes in the list
   */
  public synchronized void bulkDelete(List<BsonDocument> deleteFilters, boolean ordered)
      throws MetadataServiceException {
    List<DeleteOneModel<BsonDocument>> deleteOneModels =
        deleteFilters.stream().map(b -> new DeleteOneModel<BsonDocument>(b)).toList();
    bulkWrite(Operation.BULK_DELETE, deleteOneModels, ordered);
  }

  /**
   * Applies a list of {@link WriteModel} operations using mongo's bulkWrite API. An empty list
   * returns without calling mongod and records no latency sample.
   *
   * @param operation the operation to record the latency under
   * @param docs the list of WriteOperations to apply
   * @param ordered whether this should be an ordered or unordered bulkWrite
   * @throws MetadataServiceException if there was an error persisting the entries into the
   *     collection. Depending on if ordered is set to true or false it will either error after the
   *     first failure or after the entire batch of writes complete.
   */
  private synchronized void bulkWrite(
      Operation operation, List<? extends WriteModel<BsonDocument>> docs, boolean ordered)
      throws MetadataServiceException {
    if (docs.isEmpty()) {
      return;
    }
    timed(
        operation,
        () -> this.getCollection().bulkWrite(docs, new BulkWriteOptions().ordered(ordered)));
  }

  /**
   * Returns all documents in the metadata collection matching the given filter.
   *
   * @param filter filter to apply to the list command
   * @throws MetadataServiceException if there was an error reading from mongod
   */
  public synchronized List<BsonDocument> list(BsonDocument filter) throws MetadataServiceException {
    return timed(
        Operation.LIST,
        () ->
            StreamSupport.stream(this.getCollection().find(filter).spliterator(), false).toList());
  }

  /**
   * Creates a new index on the collection if the index does not yet exist. This command is
   * idempotent and does nothing if the index already exits.
   *
   * @param keys the collection keys to index
   * @param indexOptions options on how to bild the index
   * @throws MetadataServiceException any error that may be thrown by the mongodb client
   */
  public synchronized void createIndex(Bson keys, IndexOptions indexOptions)
      throws MetadataServiceException {
    timed(Operation.CREATE_INDEX, () -> this.getCollection().createIndex(keys, indexOptions));
  }

  /**
   * Runs {@code callable} through {@link MetadataServiceException#wrapIfThrows} and records its
   * latency. A {@link MetadataServiceException} is recorded under its type; any other runtime
   * exception, which {@code wrapIfThrows} rethrows unchanged, is recorded as failed.
   */
  private <R> R timed(Operation operation, Callable<R> callable) throws MetadataServiceException {
    Stopwatch stopwatch = Stopwatch.createStarted();
    try {
      R result = MetadataServiceException.wrapIfThrows(callable);
      timer(operation, Outcome.SUCCESS).record(stopwatch.elapsed());
      return result;
    } catch (MetadataServiceException e) {
      timer(operation, e.isTransient() ? Outcome.TRANSIENT : Outcome.FAILED)
          .record(stopwatch.elapsed());
      throw e;
    } catch (RuntimeException e) {
      timer(operation, Outcome.FAILED).record(stopwatch.elapsed());
      throw e;
    }
  }

  private Timer timer(Operation operation, Outcome outcome) {
    return this.metricsFactory.timer(
        OPERATION_LATENCY,
        Tags.of(
            COLLECTION_TAG, this.collectionName,
            OPERATION_TAG, operation.tagValue(),
            OUTCOME_TAG, outcome.tagValue()));
  }

  private MongoCollection<BsonDocument> getCollection() {
    return this.mongoClient
        .getDatabase(this.databaseName)
        .getCollection(this.collectionName, BsonDocument.class)
        .withWriteConcern(WriteConcern.MAJORITY)
        .withReadPreference(ReadPreference.primary());
  }
}
