package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoNamespace;
import com.mongodb.MongoSocketReadException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.ServerAddress;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import com.mongodb.internal.operation.BatchCursor;
import com.xgen.mongot.replication.mongodb.common.MongoDocumentLookupClient.LookupResult;
import com.xgen.mongot.util.mongodb.BatchMongoClient;
import com.xgen.mongot.util.mongodb.CollectionUuidAggregateOperation;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class MongoDocumentLookupClientTest {
  private static final String DATABASE = "database";
  private static final UUID COLLECTION_UUID =
      UUID.fromString("00000000-0000-0000-0000-000000000001");
  private static final BsonTimestamp CLUSTER_TIME = new BsonTimestamp(10, 2);
  private static final List<BsonValue> IDS = List.of(new BsonInt32(7));
  private static final ReadPreference READ_PREFERENCE = ReadPreference.secondaryPreferred();
  private static final List<BsonDocument> CATALOG_PIPELINE =
      List.of(
          new BsonDocument("$listCatalog", new BsonDocument()),
          new BsonDocument(
              "$match",
              new BsonDocument("db", new BsonString(DATABASE))
                  .append("md.options.uuid", new BsonBinary(COLLECTION_UUID))),
          new BsonDocument("$project", new BsonDocument("name", new BsonInt32(1))));

  private final ClientSession session = mock(ClientSession.class);
  private final MongoDatabase database = mock(MongoDatabase.class);
  private final MongoDatabase adminDatabase = mock(MongoDatabase.class);
  private final BatchMongoClient batchClient = batchClient(ReadConcern.MAJORITY);
  private final BatchCursor<RawBsonDocument> cursor = cursor();

  @SuppressWarnings("unchecked")
  private final BatchCursor<BsonDocument> catalog = mock(BatchCursor.class);

  private final MongoDocumentLookupClient lookupClient =
      new MongoDocumentLookupClient(this.batchClient);

  @Before
  public void setUp() {
    when(this.batchClient.getDatabase(DATABASE)).thenReturn(this.database);
    when(this.batchClient.getDatabase("admin")).thenReturn(this.adminDatabase);
    when(this.batchClient.openSession(any(ClientSessionOptions.class))).thenReturn(this.session);
    when(this.database.getName()).thenReturn(DATABASE);
    when(this.database.getCodecRegistry())
        .thenReturn(MongoClientSettings.getDefaultCodecRegistry());
    when(this.adminDatabase.getCodecRegistry())
        .thenReturn(MongoClientSettings.getDefaultCodecRegistry());
    when(this.batchClient.<BsonDocument>openCursor(catalogQuery(), eq(this.session)))
        .thenReturn(this.catalog);
    when(this.catalog.hasNext()).thenReturn(true);
    when(this.catalog.next()).thenReturn(List.of(collection("renamed")));
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor);
  }

  @Test
  public void constructor_nonMajorityBatchClient_rejectsConfiguration() {
    var localBatchClient = batchClient(ReadConcern.LOCAL);

    var failure =
        assertThrows(
            IllegalArgumentException.class, () -> new MongoDocumentLookupClient(localBatchClient));

    assertThat(failure)
        .hasMessageThat()
        .contains("batchMongoClient must use majority read concern");
    verify(localBatchClient, never()).openSession(any(ClientSessionOptions.class));
    verify(localBatchClient, never()).close();
  }

  @Test
  public void lookup_emptyIds_returnsEmptyWithoutReads() throws Exception {
    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, List.of(), CLUSTER_TIME);

    assertThat(result).isEmpty();
    assertThrows(UnsupportedOperationException.class, () -> result.add(absent()));
    verifyNoInteractions(
        this.database, this.adminDatabase, this.catalog, this.session, this.cursor);
    verify(this.batchClient, never()).getDatabase(any());
    verify(this.batchClient, never()).openSession(any(ClientSessionOptions.class));
  }

  @Test
  public void lookup_nonemptyResults_rejectCallerMutation() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThrows(UnsupportedOperationException.class, () -> result.add(absent()));
    assertThrows(UnsupportedOperationException.class, () -> result.set(0, absent()));
    assertThrows(UnsupportedOperationException.class, () -> result.remove(0));
    assertThat(result).containsExactly(found(document));
  }

  @Test
  public void lookup_subsequentLookup_resolvesNameAgainWithoutChangingEarlierResults()
      throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    var secondCursor = cursor();
    when(this.catalog.next())
        .thenReturn(List.of(collection("beforeRename")), List.of(collection("afterRename")));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor, secondCursor);

    var firstResult = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);
    var secondResult = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(firstResult).containsExactly(found(document));
    assertThat(secondResult).containsExactly(absent());
    var operations = operations(2);
    assertThat(operations.getFirst().getNamespace())
        .isEqualTo(new MongoNamespace(DATABASE, "beforeRename"));
    assertThat(operations.getLast().getNamespace())
        .isEqualTo(new MongoNamespace(DATABASE, "afterRename"));
    verify(this.catalog, times(2)).next();
    verify(this.batchClient, times(2)).openSession(any(ClientSessionOptions.class));
  }

  @Test
  public void lookup_foundDocument_checksUuidAndMajorityReadFloor() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(found(document));
    verify(this.batchClient).getDatabase(DATABASE);
    verify(this.batchClient).getDatabase("admin");
    var catalogOperation = catalogOperation();
    assertThat(catalogOperation.getNamespace()).isEqualTo(new MongoNamespace("admin", "_ignored"));
    assertThat(catalogOperation.getPipeline())
        .containsExactlyElementsIn(CATALOG_PIPELINE)
        .inOrder();
    assertThat(catalogOperation.getCollectionUuid()).isEmpty();
    assertThat(catalogOperation.getAfterClusterTime()).isEqualTo(CLUSTER_TIME);
    ArgumentCaptor<ClientSessionOptions> sessionOptions = ArgumentCaptor.captor();
    verify(this.batchClient).openSession(sessionOptions.capture());
    assertThat(sessionOptions.getValue().isCausallyConsistent()).isFalse();
    ArgumentCaptor<CollectionUuidAggregateOperation<RawBsonDocument>> operation =
        ArgumentCaptor.captor();
    var order =
        inOrder(this.session, this.adminDatabase, this.catalog, this.batchClient, this.cursor);
    order.verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    order.verify(this.catalog).next();
    order.verify(this.catalog).close();
    order.verify(this.batchClient).openCursor(operation.capture(), eq(this.session));
    order.verify(this.cursor).close();
    order.verify(this.session).close();
    assertThat(operation.getValue().getNamespace())
        .isEqualTo(new MongoNamespace(DATABASE, "renamed"));
    assertThat(operation.getValue().getCollectionUuid()).isEqualTo(Optional.of(COLLECTION_UUID));
    assertThat(operation.getValue().getAfterClusterTime()).isEqualTo(CLUSTER_TIME);
    assertThat(operation.getValue().getPipeline())
        .containsExactly(
            new BsonDocument(
                "$match", new BsonDocument("_id", new BsonDocument("$in", new BsonArray(IDS)))));
    assertThat(operation.getValue().getBatchSize()).isEqualTo(1);
    verify(this.session, never()).advanceOperationTime(any());
    verify(this.batchClient, never()).close();
  }

  @Test
  public void lookup_absentDocument_reportsAbsentAfterSuccessfulRead() throws Exception {
    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(absent());
    var order = inOrder(this.cursor, this.session);
    order.verify(this.cursor).close();
    order.verify(this.session).close();
  }

  @Test
  public void lookup_cursorHasMoreDocuments_exhaustsAndClosesDriverCursor() throws Exception {
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(7));
    BsonDocument secondDocument = new BsonDocument("_id", new BsonInt32(8));
    when(this.cursor.hasNext()).thenReturn(true, true, false);
    when(this.cursor.next())
        .thenReturn(List.of(raw(firstDocument)))
        .thenReturn(List.of(raw(secondDocument)));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt32(8)), CLUSTER_TIME);

    assertThat(result).containsExactly(found(firstDocument), found(secondDocument)).inOrder();
    assertThat(operations(1).getFirst().getBatchSize()).isEqualTo(2);
    var order = inOrder(this.cursor, this.session);
    order.verify(this.cursor).hasNext();
    order.verify(this.cursor).next();
    order.verify(this.cursor).hasNext();
    order.verify(this.cursor).next();
    order.verify(this.cursor).hasNext();
    order.verify(this.cursor).close();
    order.verify(this.session).close();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
  }

  @Test
  public void lookup_uuidMismatch_propagatesWithoutResolvingNameAgain() {
    // The name changed between resolution and aggregate. The caller owns retrying the batch.
    MongoCommandException failure = commandFailure(361);
    when(this.catalog.next()).thenReturn(List.of(collection("old")));
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    var operation = operations(1).getFirst();
    assertThat(operation.getNamespace()).isEqualTo(new MongoNamespace(DATABASE, "old"));
    assertThat(operation.getCollectionUuid()).isEqualTo(Optional.of(COLLECTION_UUID));
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.catalog).next();
    verify(this.session).close();
    verifyNoInteractions(this.cursor);
  }

  @Test
  public void lookup_queryTimesOut_propagatesWithoutRetrying() {
    MongoCommandException failure = commandFailure(50);
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.catalog).next();
    verify(this.session).close();
  }

  @Test
  public void lookup_namespaceNotFound_propagatesWithoutResolvingNameAgain() {
    MongoCommandException failure = commandFailure(26);
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.catalog).next();
    verify(this.session).close();
  }

  @Test
  public void lookup_catalogReadFails_propagatesWithoutRetryingOrReadingDocuments() {
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.catalog.next()).thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    var order = inOrder(this.batchClient, this.session, this.adminDatabase, this.catalog);
    order.verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    order.verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    order.verify(this.catalog).next();
    order.verify(this.catalog).close();
    order.verify(this.session).close();
    verify(this.batchClient, never()).openCursor(documentQuery(), any(ClientSession.class));
    verify(this.batchClient, never()).close();
    verifyNoInteractions(this.cursor);
  }

  @Test
  public void lookup_catalogStageUnsupported_propagatesWithoutReadingDocuments() {
    MongoCommandException failure = commandFailure(40324);
    when(this.batchClient.<BsonDocument>openCursor(catalogQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.session).close();
    verify(this.batchClient, never()).openCursor(documentQuery(), any(ClientSession.class));
    verify(this.database, never())
        .listCollections(any(ClientSession.class), eq(BsonDocument.class));
    verifyNoInteractions(this.catalog, this.cursor);
  }

  @Test
  public void lookup_catalogCursorCloseFails_doesNotReadDocuments() {
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    doThrow(failure).when(this.catalog).close();

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.catalog).close();
    verify(this.session).close();
    verify(this.batchClient, never()).openCursor(documentQuery(), any(ClientSession.class));
    verifyNoInteractions(this.cursor);
  }

  @Test
  public void lookup_droppedCollection_throwsWithoutRetrying() {
    when(this.catalog.hasNext()).thenReturn(false);

    assertThrows(
        NamespaceResolutionException.class,
        () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    var order = inOrder(this.batchClient, this.session, this.adminDatabase, this.catalog);
    order.verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    order.verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    order.verify(this.catalog).hasNext();
    order.verify(this.catalog).close();
    order.verify(this.session).close();
    verify(this.batchClient, never()).openCursor(documentQuery(), any(ClientSession.class));
    verify(this.batchClient, never()).close();
    verifyNoInteractions(this.cursor);
  }

  @Test
  public void lookup_permanentReadFailure_doesNotRetry() {
    MongoCommandException failure = commandFailure(13);
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.catalog).next();
    verify(this.session).close();
  }

  @Test
  public void lookup_transientReadFailure_propagatesWithoutRetrying() {
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.catalog).next();
    verify(this.session).close();
  }

  @Test
  public void lookup_cursorAndCleanupFail_preservesReadFailureWithSuppressedCloseFailures() {
    BsonDocument partialDocument = new BsonDocument("_id", new BsonInt32(7));
    MongoCommandException failure = commandFailure(175);
    MongoCommandException cursorCloseFailure = commandFailure(13);
    var sessionCloseFailure = new IllegalStateException("session close failed");
    when(this.cursor.hasNext()).thenReturn(true).thenThrow(failure);
    when(this.cursor.next()).thenReturn(List.of(raw(partialDocument)));
    doThrow(cursorCloseFailure).when(this.cursor).close();
    doThrow(sessionCloseFailure).when(this.session).close();

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    assertThat(result.getSuppressed())
        .asList()
        .containsExactly(cursorCloseFailure, sessionCloseFailure)
        .inOrder();
    operations(1);
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    var order = inOrder(this.cursor, this.session);
    order.verify(this.cursor).close();
    order.verify(this.session).close();
    verify(this.batchClient, never()).close();
  }

  @Test
  public void lookup_cursorNotFound_discardsPartialResultsAndCleansUpWithoutRestartingQuery() {
    BsonDocument partialDocument = new BsonDocument("_id", new BsonInt32(7));
    MongoCommandException failure = commandFailure(43);
    when(this.cursor.hasNext()).thenReturn(true, true);
    when(this.cursor.next()).thenReturn(List.of(raw(partialDocument))).thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.cursor, times(2)).next();
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    var order = inOrder(this.cursor, this.session);
    order.verify(this.cursor).close();
    order.verify(this.session).close();
  }

  @Test
  public void lookup_cursorCloseFails_throwsAndClosesSession() {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    MongoCommandException failure = commandFailure(13);
    when(this.cursor.next()).thenReturn(List.of(raw(document)));
    doThrow(failure).when(this.cursor).close();

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.session).close();
  }

  @Test
  public void lookup_sessionCloseFails_doesNotReturnCompletedDocuments() {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    var failure = new IllegalStateException("session close failed");
    when(this.cursor.next()).thenReturn(List.of(raw(document)));
    doThrow(failure).when(this.session).close();

    var result =
        assertThrows(
            IllegalStateException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    operations(1);
    verify(this.cursor).close();
  }

  @Test
  public void lookup_unrequestedIdEncoding_reportsAbsentWithoutExtraQuery() throws Exception {
    // The server matches 7 to 7L by value, but only an exact encoding match is reported.
    BsonDocument document = new BsonDocument("_id", new BsonInt64(7));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(absent());
    assertThat(requestedIds(operations(1).getFirst())).containsExactly(new BsonInt32(7));
    verify(this.catalog).next();
  }

  @Test
  public void lookup_mixedExactAndValueMatches_returnsOnlyExactMatchesWithoutExtraQuery()
      throws Exception {
    BsonDocument exact = new BsonDocument("_id", new BsonInt32(7));
    BsonDocument changed = new BsonDocument("_id", new BsonInt64(8));
    when(this.cursor.next()).thenReturn(List.of(raw(exact), raw(changed)));

    var result =
        this.lookupClient.lookup(
            DATABASE,
            COLLECTION_UUID,
            List.of(new BsonInt32(7), new BsonInt32(8), new BsonInt32(9)),
            CLUSTER_TIME);

    assertThat(result).containsExactly(found(exact), absent(), absent()).inOrder();
    assertThat(requestedIds(operations(1).getFirst()))
        .containsExactly(new BsonInt32(7), new BsonInt32(8), new BsonInt32(9))
        .inOrder();
    verify(this.catalog).next();
  }

  @Test
  public void lookup_valueMatchFoundUnderAnotherRequestedId_reportsAbsentWithoutExtraQuery()
      throws Exception {
    // Deleting 7's index entry is safe only if the caller also applies the Found result for 7L.
    BsonDocument document = new BsonDocument("_id", new BsonInt64(7));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt64(7)), CLUSTER_TIME);

    assertThat(result).containsExactly(absent(), found(document)).inOrder();
    operations(1);
  }

  @Test
  public void lookup_repeatedId_returnsDocumentAtEachPosition() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.cursor.next()).thenReturn(List.of(raw(document)));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt32(7)), CLUSTER_TIME);

    assertThat(result).containsExactly(found(document), found(document));
  }

  @Test
  public void lookup_exactlyOneThousandSmallIds_usesOneQuery() throws Exception {
    List<BsonValue> ids =
        IntStream.range(0, 1_000).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME);

    assertThat(result).containsExactlyElementsIn(Collections.nCopies(1_000, absent()));
    var operation = operations(1).getFirst();
    assertThat(requestedIds(operation)).containsExactlyElementsIn(ids).inOrder();
    assertThat(operation.getBatchSize()).isEqualTo(1_000);
  }

  @Test
  public void lookup_moreThanOneThousandIds_preservesOrderAndReadFloor() throws Exception {
    List<BsonValue> ids =
        IntStream.range(0, 1_001).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(0));
    BsonDocument lastDocumentInFirstQuery = new BsonDocument("_id", new BsonInt32(999));
    BsonDocument secondQueryDocument = new BsonDocument("_id", new BsonInt32(1_000));
    when(this.cursor.next()).thenReturn(List.of(raw(lastDocumentInFirstQuery), raw(firstDocument)));
    BatchCursor<RawBsonDocument> secondCursor = cursor(secondQueryDocument);
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor, secondCursor);
    // A response can advance the session time, but every query still uses the event timestamp.
    when(this.session.getOperationTime()).thenReturn(new BsonTimestamp(20, 3));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME);

    assertThat(result).hasSize(1_001);
    assertThat(result.getFirst()).isEqualTo(found(firstDocument));
    assertThat(result.subList(1, 999))
        .containsExactlyElementsIn(Collections.nCopies(998, absent()));
    assertThat(result.subList(999, 1_001))
        .containsExactly(found(lastDocumentInFirstQuery), found(secondQueryDocument))
        .inOrder();
    var operations = operations(2);
    assertThat(requestedIds(operations.getFirst()))
        .containsExactlyElementsIn(ids.subList(0, 1_000))
        .inOrder();
    assertThat(requestedIds(operations.getLast())).containsExactly(new BsonInt32(1_000));
    assertThat(operations.getFirst().getBatchSize()).isEqualTo(1_000);
    assertThat(operations.getLast().getBatchSize()).isEqualTo(1);
    assertThat(catalogOperation().getAfterClusterTime()).isEqualTo(CLUSTER_TIME);
    assertThat(operations.getFirst().getAfterClusterTime()).isEqualTo(CLUSTER_TIME);
    assertThat(operations.getLast().getAfterClusterTime()).isEqualTo(CLUSTER_TIME);
    ArgumentCaptor<ClientSessionOptions> options = ArgumentCaptor.captor();
    verify(this.batchClient).openSession(options.capture());
    assertThat(options.getValue().isCausallyConsistent()).isFalse();
    verify(this.catalog).next();
    verify(this.session, never()).advanceOperationTime(any());
    verify(this.session).close();
    var order =
        inOrder(
            this.session,
            this.adminDatabase,
            this.catalog,
            this.batchClient,
            this.cursor,
            secondCursor);
    order.verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    order.verify(this.catalog).next();
    order.verify(this.catalog).close();
    order.verify(this.batchClient).openCursor(eq(operations.getFirst()), eq(this.session));
    order.verify(this.cursor).close();
    order.verify(this.batchClient).openCursor(eq(operations.getLast()), eq(this.session));
    order.verify(secondCursor).close();
    order.verify(this.session).close();
  }

  @Test
  public void lookup_laterQueryChunkFails_discardsEarlierResultsWithoutRetrying() {
    List<BsonValue> ids =
        IntStream.range(0, 1_001).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(0));
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.cursor.next()).thenReturn(List.of(raw(firstDocument)));
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor)
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    var operations = operations(2);
    assertThat(requestedIds(operations.getFirst()))
        .containsExactlyElementsIn(ids.subList(0, 1_000))
        .inOrder();
    assertThat(requestedIds(operations.getLast())).containsExactly(new BsonInt32(1_000));
    verify(this.batchClient).openCursor(catalogQuery(), eq(this.session));
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    verify(this.session, never()).advanceOperationTime(any());
    verify(this.session).close();
    verify(this.cursor).close();
  }

  @Test
  public void lookup_laterQueryChunkUuidMismatch_discardsEarlierResultsWithoutResolvingNameAgain() {
    List<BsonValue> ids =
        IntStream.range(0, 1_001).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(0));
    MongoCommandException failure = commandFailure(361);
    when(this.cursor.next()).thenReturn(List.of(raw(firstDocument)));
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor)
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    var operations = operations(2);
    assertThat(operations.getFirst().getNamespace())
        .isEqualTo(new MongoNamespace(DATABASE, "renamed"));
    assertThat(operations.getLast().getNamespace()).isEqualTo(operations.getFirst().getNamespace());
    assertThat(operations.getFirst().getCollectionUuid()).isEqualTo(Optional.of(COLLECTION_UUID));
    assertThat(operations.getLast().getCollectionUuid()).isEqualTo(Optional.of(COLLECTION_UUID));
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    verify(this.cursor).close();
    verify(this.session).close();
  }

  @Test
  public void lookup_embeddedIdsWithDifferentFieldOrder_keepsIdsDistinct() throws Exception {
    // MongoDB treats these as different _ids, although Java's BsonDocument.equals does not.
    BsonDocument firstId = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonInt32(2));
    BsonDocument secondId = new BsonDocument("b", new BsonInt32(2)).append("a", new BsonInt32(1));
    BsonDocument firstDocument = new BsonDocument("_id", firstId).append("n", new BsonInt32(1));
    BsonDocument secondDocument = new BsonDocument("_id", secondId).append("n", new BsonInt32(2));
    when(this.cursor.next()).thenReturn(List.of(raw(secondDocument), raw(firstDocument)));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    assertThat(result).containsExactly(found(firstDocument), found(secondDocument)).inOrder();
    BsonArray sentIds = requestedIds(operations(1).getFirst());
    assertThat(sentIds).hasSize(2);
    assertThat(sentIds.get(0).asDocument().keySet()).containsExactly("a", "b").inOrder();
    assertThat(sentIds.get(1).asDocument().keySet()).containsExactly("b", "a").inOrder();
  }

  @Test
  public void lookup_largeCombinedIdPayload_splitsQueriesUsingSameReadFloor() throws Exception {
    BsonString firstId = new BsonString("a".repeat(3 * 1024 * 1024));
    BsonString secondId = new BsonString("b".repeat(3 * 1024 * 1024));
    var secondCursor = cursor();
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor, secondCursor);

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    assertThat(result).containsExactly(absent(), absent());
    var operations = operations(2);
    assertThat(requestedIds(operations.getFirst())).containsExactly(firstId);
    assertThat(requestedIds(operations.getLast())).containsExactly(secondId);
    assertThat(operations.getFirst().getBatchSize()).isEqualTo(1);
    assertThat(operations.getLast().getBatchSize()).isEqualTo(1);
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    verify(this.session, never()).advanceOperationTime(any());
    verify(this.session).close();
  }

  @Test
  public void lookup_idPayloadExactlyFiveMebibytes_usesOneQuery() throws Exception {
    // Each {_id: string} key adds 15 bytes to its UTF-8 string payload.
    BsonString firstId = new BsonString("a".repeat(3 * 1024 * 1024 - 15));
    BsonString secondId = new BsonString("b".repeat(2 * 1024 * 1024 - 15));

    this.lookupClient.lookup(DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    var operation = operations(1).getFirst();
    assertThat(requestedIds(operation)).containsExactly(firstId, secondId).inOrder();
    assertThat(operation.getBatchSize()).isEqualTo(2);
  }

  @Test
  public void lookup_idPayloadOneByteOverFiveMebibytes_splitsQueries() throws Exception {
    BsonString firstId = new BsonString("a".repeat(3 * 1024 * 1024 - 15));
    BsonString secondId = new BsonString("b".repeat(2 * 1024 * 1024 - 14));
    var secondCursor = cursor();
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor, secondCursor);

    this.lookupClient.lookup(DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    var operations = operations(2);
    assertThat(requestedIds(operations.getFirst())).containsExactly(firstId);
    assertThat(requestedIds(operations.getLast())).containsExactly(secondId);
  }

  @Test
  public void lookup_singleLargeId_isolatesItInsteadOfRejectingIt() throws Exception {
    BsonString largeId = new BsonString("a".repeat(6 * 1024 * 1024));
    var secondCursor = cursor();
    var thirdCursor = cursor();
    when(this.batchClient.<RawBsonDocument>openCursor(documentQuery(), eq(this.session)))
        .thenReturn(this.cursor, secondCursor, thirdCursor);

    this.lookupClient.lookup(
        DATABASE,
        COLLECTION_UUID,
        List.of(new BsonInt32(6), largeId, new BsonInt32(7)),
        CLUSTER_TIME);

    var operations = operations(3);
    assertThat(requestedIds(operations.getFirst())).containsExactly(new BsonInt32(6));
    assertThat(requestedIds(operations.get(1))).containsExactly(largeId);
    assertThat(requestedIds(operations.getLast())).containsExactly(new BsonInt32(7));
    verify(this.catalog).next();
    verify(this.batchClient).openSession(any(ClientSessionOptions.class));
    verify(this.session, never()).advanceOperationTime(any());
  }

  private List<CollectionUuidAggregateOperation<?>> operations(int expectedCount) {
    var documentOperations =
        allOperations().stream()
            .filter(operation -> operation.getCollectionUuid().isPresent())
            .toList();
    assertThat(documentOperations).hasSize(expectedCount);
    return documentOperations;
  }

  private CollectionUuidAggregateOperation<?> catalogOperation() {
    var catalogOperations =
        allOperations().stream()
            .filter(operation -> operation.getCollectionUuid().isEmpty())
            .toList();
    assertThat(catalogOperations).hasSize(1);
    return catalogOperations.getFirst();
  }

  private List<CollectionUuidAggregateOperation<?>> allOperations() {
    ArgumentCaptor<CollectionUuidAggregateOperation<?>> operations = ArgumentCaptor.captor();
    verify(this.batchClient, atLeastOnce())
        .openCursor(operations.capture(), any(ClientSession.class));
    return operations.getAllValues();
  }

  private static CollectionUuidAggregateOperation<RawBsonDocument> documentQuery() {
    return argThat(operation -> operation != null && operation.getCollectionUuid().isPresent());
  }

  private static CollectionUuidAggregateOperation<BsonDocument> catalogQuery() {
    return argThat(operation -> operation != null && operation.getCollectionUuid().isEmpty());
  }

  private static BatchMongoClient batchClient(ReadConcern readConcern) {
    var client = mock(BatchMongoClient.class);
    when(client.getSettings())
        .thenReturn(
            MongoClientSettings.builder()
                .readConcern(readConcern)
                .readPreference(READ_PREFERENCE)
                .build());
    return client;
  }

  private static BsonArray requestedIds(CollectionUuidAggregateOperation<?> operation) {
    return operation
        .getPipeline()
        .getFirst()
        .getDocument("$match")
        .getDocument("_id")
        .getArray("$in");
  }

  private static BsonDocument collection(String name) {
    return new BsonDocument("name", new BsonString(name));
  }

  private static BatchCursor<RawBsonDocument> cursor(BsonDocument... documents) {
    @SuppressWarnings("unchecked")
    BatchCursor<RawBsonDocument> cursor = mock(BatchCursor.class);
    when(cursor.hasNext()).thenReturn(true, false);
    when(cursor.next())
        .thenReturn(Arrays.stream(documents).map(MongoDocumentLookupClientTest::raw).toList());
    return cursor;
  }

  private static RawBsonDocument raw(BsonDocument document) {
    return new RawBsonDocument(document, new BsonDocumentCodec());
  }

  private static LookupResult found(BsonDocument document) {
    return new LookupResult.Found(raw(document));
  }

  private static LookupResult absent() {
    return new LookupResult.Absent();
  }

  private static MongoCommandException commandFailure(int code) {
    return new MongoCommandException(
        new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code)),
        new ServerAddress());
  }
}
