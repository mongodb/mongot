package com.xgen.mongot.catalogservice;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.mongodb.MongoException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.bson.parser.DocumentEncodable;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.bson.BsonDocument;
import org.junit.Before;
import org.junit.Test;

/**
 * Covers the latency metrics of {@link MetadataClient}. The collection is a mock because these
 * tests inject database failures; the integration tests cover the operations against mongod.
 */
public class MetadataClientTest {

  private static final String DATABASE = "db";
  private static final String COLLECTION = "indexCatalog";
  private static final String LATENCY_METRIC =
      DefaultMetadataService.METRICS_NAMESPACE + "." + MetadataClient.OPERATION_LATENCY;
  private static final DocumentEncodable DOCUMENT = BsonDocument::new;

  private SimpleMeterRegistry registry;
  private MongoCollection<BsonDocument> collection;
  private MetadataClient<DocumentEncodable> client;

  @Before
  @SuppressWarnings("unchecked")
  public void setUp() {
    this.registry = new SimpleMeterRegistry();
    this.collection = mock(MongoCollection.class);
    MongoClient mongoClient = mock(MongoClient.class);
    MongoDatabase database = mock(MongoDatabase.class);
    when(mongoClient.getDatabase(DATABASE)).thenReturn(database);
    when(database.getCollection(COLLECTION, BsonDocument.class)).thenReturn(this.collection);
    when(this.collection.withWriteConcern(any())).thenReturn(this.collection);
    when(this.collection.withReadPreference(any())).thenReturn(this.collection);
    this.client =
        new MetadataClient<>(
            mongoClient,
            DATABASE,
            COLLECTION,
            new MetricsFactory(DefaultMetadataService.METRICS_NAMESPACE, this.registry));
  }

  @Test
  public void insert_succeeds_recordsSuccess() throws MetadataServiceException {
    this.client.insert(DOCUMENT);

    assertThat(latency("insert", "success").count()).isEqualTo(1);
  }

  @Test
  public void insert_retryableError_recordsTransientAndRethrows() {
    when(this.collection.insertOne(any()))
        .thenThrow(new MongoSocketReadException("connection reset", new ServerAddress()));

    MetadataServiceException e =
        assertThrows(MetadataServiceException.class, () -> this.client.insert(DOCUMENT));

    assertThat(e.isTransient()).isTrue();
    assertThat(latency("insert", "transient").count()).isEqualTo(1);
  }

  @Test
  public void insert_nonRetryableError_recordsFailedAndRethrows() {
    when(this.collection.insertOne(any())).thenThrow(new MongoException(2, "bad value"));

    MetadataServiceException e =
        assertThrows(MetadataServiceException.class, () -> this.client.insert(DOCUMENT));

    assertThat(e.isFailed()).isTrue();
    assertThat(latency("insert", "failed").count()).isEqualTo(1);
  }

  @Test
  public void insert_unexpectedRuntimeException_recordsFailedAndRethrows() {
    var thrown = new IllegalStateException("client closed");
    when(this.collection.insertOne(any())).thenThrow(thrown);

    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> this.client.insert(DOCUMENT));

    assertThat(e).isSameInstanceAs(thrown);
    assertThat(latency("insert", "failed").count()).isEqualTo(1);
  }

  @Test
  public void bulkDelete_emptyList_recordsNothing() throws MetadataServiceException {
    this.client.bulkDelete(List.of(), false);

    assertThat(this.registry.find(LATENCY_METRIC).timer()).isNull();
  }

  @Test
  public void bulkDelete_nonEmptyList_recordsBulkDelete() throws MetadataServiceException {
    this.client.bulkDelete(List.of(new BsonDocument()), false);

    assertThat(latency("bulkDelete", "success").count()).isEqualTo(1);
  }

  @Test
  public void updateOne_recordsUnderLowerCamelOperationName() throws MetadataServiceException {
    this.client.updateOne(new BsonDocument(), new BsonDocument());

    assertThat(latency("updateOne", "success").count()).isEqualTo(1);
  }

  private Timer latency(String operation, String outcome) {
    return this.registry
        .get(LATENCY_METRIC)
        .tags(
            MetadataClient.COLLECTION_TAG,
            COLLECTION,
            MetadataClient.OPERATION_TAG,
            operation,
            MetadataClient.OUTCOME_TAG,
            outcome)
        .timer();
  }
}
