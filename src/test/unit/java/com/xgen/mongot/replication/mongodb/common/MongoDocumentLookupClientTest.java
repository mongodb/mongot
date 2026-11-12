package com.xgen.mongot.replication.mongodb.common;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ClientSession;
import com.mongodb.client.ListCollectionsIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.xgen.mongot.replication.mongodb.common.MongoDocumentLookupClient.LookupResult;
import com.xgen.mongot.util.mongodb.CollectionInfo;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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

  private final ClientSession session = mock(ClientSession.class);
  private final MongoClient client = mock(MongoClient.class);
  private final MongoDatabase database = mock(MongoDatabase.class);

  @SuppressWarnings("unchecked")
  private final ListCollectionsIterable<BsonDocument> collections =
      mock(ListCollectionsIterable.class);

  private final MongoDocumentLookupClient lookupClient = new MongoDocumentLookupClient(this.client);

  @Before
  public void setUp() {
    when(this.client.getDatabase(DATABASE)).thenReturn(this.database);
    when(this.client.startSession()).thenReturn(this.session);
    when(this.database.listCollections(BsonDocument.class)).thenReturn(this.collections);
    when(this.collections.filter(any())).thenReturn(this.collections);
    when(this.collections.first()).thenReturn(collection("renamed"));
  }

  @Test
  public void lookup_emptyIds_returnsEmptyWithoutReads() throws Exception {
    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, List.of(), CLUSTER_TIME);

    assertThat(result).isEmpty();
    assertThrows(UnsupportedOperationException.class, () -> result.add(absent()));
    verifyNoInteractions(this.client, this.database, this.collections, this.session);
  }

  @Test
  public void lookup_nonemptyResults_rejectCallerMutation() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThrows(UnsupportedOperationException.class, () -> result.add(absent()));
    assertThrows(UnsupportedOperationException.class, () -> result.set(0, absent()));
    assertThrows(UnsupportedOperationException.class, () -> result.remove(0));
    assertThat(result).containsExactly(found(document));
  }

  @Test
  public void lookup_subsequentLookup_doesNotChangeEarlierResults() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document), cursor(0, "firstBatch"));

    var firstResult = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);
    var secondResult = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(firstResult).containsExactly(found(document));
    assertThat(secondResult).containsExactly(absent());
  }

  @Test
  public void lookup_foundDocument_checksUuidAndMajorityReadFloor() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(found(document));
    verify(this.collections).filter(CollectionInfo.uuidFilter(COLLECTION_UUID));
    verify(this.collections, never()).maxTime(anyLong(), any(TimeUnit.class));
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    assertThat(command.getValue().getString("find").getValue()).isEqualTo("renamed");
    assertThat(command.getValue().get("collectionUUID")).isEqualTo(new BsonBinary(COLLECTION_UUID));
    assertThat(command.getValue().getDocument("readConcern"))
        .isEqualTo(
            new BsonDocument("level", new BsonString("majority"))
                .append("afterClusterTime", CLUSTER_TIME));
    assertThat(command.getValue().getDocument("filter").getDocument("_id").getArray("$in"))
        .containsExactly(new BsonInt32(7));
    // The collection's own collation applies, so the _id index can serve the query.
    assertThat(command.getValue().containsKey("collation")).isFalse();
    assertThat(command.getValue().containsKey("limit")).isFalse();
    assertThat(command.getValue().containsKey("maxTimeMS")).isFalse();
  }

  @Test
  public void lookup_absentDocument_reportsAbsentAfterSuccessfulRead() throws Exception {
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch"));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(absent());
    verify(this.session).close();
  }

  @Test
  public void lookup_cursorHasMoreDocuments_exhaustsCursorUsingSameSession() throws Exception {
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(7));
    BsonDocument secondDocument = new BsonDocument("_id", new BsonInt32(8));
    // The first reply leaves a cursor open; the second one finishes it.
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(
            cursor(123, "firstBatch", firstDocument), cursor(0, "nextBatch", secondDocument));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt32(8)), CLUSTER_TIME);

    assertThat(result).containsExactly(found(firstDocument), found(secondDocument)).inOrder();
    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(2))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(commands.getAllValues().getFirst().containsKey("maxTimeMS")).isFalse();
    assertThat(commands.getAllValues().getLast().getInt64("getMore").getValue()).isEqualTo(123);
    assertThat(commands.getAllValues().getLast().getString("collection").getValue())
        .isEqualTo("renamed");
    assertThat(commands.getAllValues().getLast().containsKey("maxTimeMS")).isFalse();
    verify(this.client).startSession();
    verify(this.session).close();
  }

  @Test
  public void lookup_uuidMismatch_propagatesWithoutResolvingNameAgain() {
    // The name changed between resolution and find. The caller owns retrying the batch.
    MongoCommandException failure = commandFailure(361);
    when(this.collections.first()).thenReturn(collection("old"));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    assertThat(command.getValue().getString("find").getValue()).isEqualTo("old");
    verify(this.database).listCollections(BsonDocument.class);
    verify(this.collections).first();
    verify(this.session).close();
  }

  @Test
  public void lookup_queryTimesOut_propagatesWithoutRetrying() {
    MongoCommandException failure = commandFailure(50);
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.database).listCollections(BsonDocument.class);
    verify(this.collections).first();
    verify(this.database)
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
    verify(this.session).close();
  }

  @Test
  public void lookup_namespaceNotFound_propagatesWithoutResolvingNameAgain() {
    MongoCommandException failure = commandFailure(26);
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.database).listCollections(BsonDocument.class);
    verify(this.collections).first();
    verify(this.database)
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
    verify(this.session).close();
  }

  @Test
  public void lookup_listCollectionsFails_propagatesWithoutRetryingOrReadingDocuments() {
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.collections.first()).thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.database).listCollections(BsonDocument.class);
    verify(this.collections).first();
    verify(this.database, never())
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
    verify(this.client, never()).startSession();
    verifyNoInteractions(this.session);
  }

  @Test
  public void lookup_droppedCollection_throwsWithoutRetrying() {
    when(this.collections.first()).thenReturn(null);

    assertThrows(
        NamespaceResolutionException.class,
        () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    verify(this.collections).first();
    verifyNoInteractions(this.session);
    verify(this.client, times(0)).startSession();
  }

  @Test
  public void lookup_permanentReadFailure_doesNotRetry() {
    MongoCommandException failure = commandFailure(13);
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.collections).first();
    verify(this.database)
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
  }

  @Test
  public void lookup_transientReadFailure_propagatesWithoutRetrying() {
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    verify(this.database).listCollections(BsonDocument.class);
    verify(this.collections).first();
    verify(this.database)
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
    verify(this.session).close();
  }

  @Test
  public void lookup_getMoreAndCleanupFail_preservesReadFailureWithoutRestartingQuery() {
    BsonDocument partialDocument = new BsonDocument("_id", new BsonInt32(7));
    MongoCommandException failure = commandFailure(175);
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(123, "firstBatch", partialDocument)) // find: part of the result
        .thenThrow(failure) // getMore: the read is interrupted
        .thenThrow(commandFailure(13)); // killCursors fails too, which is ignored

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(3))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(commands.getAllValues().getFirst().containsKey("find")).isTrue();
    assertThat(commands.getAllValues().get(1).getInt64("getMore").getValue()).isEqualTo(123);
    assertThat(commands.getAllValues().get(2).getString("killCursors").getValue())
        .isEqualTo("renamed");
    assertThat(commands.getAllValues().get(2).getArray("cursors"))
        .containsExactly(new BsonInt64(123));
    verify(this.collections).first();
    verify(this.client).startSession();
    verify(this.session).close();
  }

  @Test
  public void lookup_cursorNotFound_discardsPartialResultsAndCleansUpWithoutRestartingQuery() {
    BsonDocument partialDocument = new BsonDocument("_id", new BsonInt32(7));
    MongoCommandException failure = commandFailure(43);
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(123, "firstBatch", partialDocument)) // find: part of the result
        .thenThrow(failure) // getMore: the server lost the cursor
        .thenReturn(ok()); // killCursors

    var result =
        assertThrows(
            MongoCommandException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(3))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(commands.getAllValues().getFirst().containsKey("find")).isTrue();
    assertThat(commands.getAllValues().get(1).getInt64("getMore").getValue()).isEqualTo(123);
    assertThat(commands.getAllValues().getLast().getString("killCursors").getValue())
        .isEqualTo("renamed");
    assertThat(commands.getAllValues().getLast().getArray("cursors"))
        .containsExactly(new BsonInt64(123));
    verify(this.collections).first();
    verify(this.client).startSession();
    verify(this.session).close();
  }

  @Test
  public void lookup_unrequestedIdEncoding_reportsAbsentWithoutExtraQuery() throws Exception {
    // Handling _id encoding changes is deferred. The server matches 7 to 7L by value, but this
    // client only reports exact matches and does not issue another query to resolve the change.
    BsonDocument document = new BsonDocument("_id", new BsonInt64(7));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, IDS, CLUSTER_TIME);

    assertThat(result).containsExactly(absent());
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    assertThat(command.getValue().getDocument("filter").getDocument("_id").getArray("$in"))
        .containsExactly(new BsonInt32(7));
    verify(this.collections).first();
  }

  @Test
  public void lookup_mixedExactAndValueMatches_returnsOnlyExactMatchesWithoutExtraQuery()
      throws Exception {
    BsonDocument exact = new BsonDocument("_id", new BsonInt32(7));
    BsonDocument changed = new BsonDocument("_id", new BsonInt64(8));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", exact, changed));

    var result =
        this.lookupClient.lookup(
            DATABASE,
            COLLECTION_UUID,
            List.of(new BsonInt32(7), new BsonInt32(8), new BsonInt32(9)),
            CLUSTER_TIME);

    assertThat(result).containsExactly(found(exact), absent(), absent()).inOrder();
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    assertThat(command.getValue().getDocument("filter").getDocument("_id").getArray("$in"))
        .containsExactly(new BsonInt32(7), new BsonInt32(8), new BsonInt32(9))
        .inOrder();
    verify(this.collections).first();
  }

  @Test
  public void lookup_valueMatchFoundUnderAnotherRequestedId_reportsAbsentWithoutExtraQuery()
      throws Exception {
    // 7L is requested too, so the document is found under it. Deleting 7's index entry is safe only
    // if the caller also applies that Found result.
    BsonDocument document = new BsonDocument("_id", new BsonInt64(7));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt64(7)), CLUSTER_TIME);

    assertThat(result).containsExactly(absent(), found(document)).inOrder();
    verify(this.database)
        .runCommand(eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class));
  }

  @Test
  public void lookup_repeatedId_returnsDocumentAtEachPosition() throws Exception {
    BsonDocument document = new BsonDocument("_id", new BsonInt32(7));
    // The server returns the document once, but each requested position gets it.
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", document));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(new BsonInt32(7), new BsonInt32(7)), CLUSTER_TIME);

    assertThat(result).containsExactly(found(document), found(document));
  }

  @Test
  public void lookup_exactlyOneThousandSmallIds_usesOneQuery() throws Exception {
    List<BsonValue> ids =
        IntStream.range(0, 1_000).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch"));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME);

    assertThat(result).containsExactlyElementsIn(Collections.nCopies(1_000, absent()));
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    assertThat(command.getValue().getDocument("filter").getDocument("_id").getArray("$in"))
        .containsExactlyElementsIn(ids)
        .inOrder();
    assertThat(command.getValue().getInt32("batchSize").getValue()).isEqualTo(1_000);
  }

  @Test
  public void lookup_moreThanOneThousandIds_preservesOrderAndReadFloor() throws Exception {
    List<BsonValue> ids =
        IntStream.range(0, 1_001).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(0));
    BsonDocument lastDocumentInFirstQuery = new BsonDocument("_id", new BsonInt32(999));
    BsonDocument secondQueryDocument = new BsonDocument("_id", new BsonInt32(1_000));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(
            cursor(0, "firstBatch", lastDocumentInFirstQuery, firstDocument),
            cursor(0, "firstBatch", secondQueryDocument));

    var result = this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME);

    assertThat(result).hasSize(1_001);
    assertThat(result.getFirst()).isEqualTo(found(firstDocument));
    assertThat(result.subList(1, 999))
        .containsExactlyElementsIn(Collections.nCopies(998, absent()));
    assertThat(result.subList(999, 1_001))
        .containsExactly(found(lastDocumentInFirstQuery), found(secondQueryDocument))
        .inOrder();
    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(2))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(
            commands
                .getAllValues()
                .getFirst()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactlyElementsIn(ids.subList(0, 1_000))
        .inOrder();
    assertThat(
            commands
                .getAllValues()
                .getLast()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(new BsonInt32(1_000));
    assertThat(
            commands.getAllValues().getFirst().getDocument("readConcern").get("afterClusterTime"))
        .isEqualTo(CLUSTER_TIME);
    assertThat(commands.getAllValues().getLast().getDocument("readConcern").get("afterClusterTime"))
        .isEqualTo(CLUSTER_TIME);
  }

  @Test
  public void lookup_laterQueryChunkFails_discardsEarlierResultsWithoutRetrying() {
    List<BsonValue> ids =
        IntStream.range(0, 1_001).mapToObj(i -> (BsonValue) new BsonInt32(i)).toList();
    BsonDocument firstDocument = new BsonDocument("_id", new BsonInt32(0));
    var failure = new MongoSocketReadException("connection reset", new ServerAddress());
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", firstDocument))
        .thenThrow(failure);

    var result =
        assertThrows(
            MongoSocketReadException.class,
            () -> this.lookupClient.lookup(DATABASE, COLLECTION_UUID, ids, CLUSTER_TIME));

    assertThat(result).isSameInstanceAs(failure);
    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(2))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(
            commands
                .getAllValues()
                .getFirst()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactlyElementsIn(ids.subList(0, 1_000))
        .inOrder();
    assertThat(
            commands
                .getAllValues()
                .getLast()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(new BsonInt32(1_000));
    verify(this.database, times(2)).listCollections(BsonDocument.class);
    verify(this.collections, times(2)).first();
    verify(this.client, times(2)).startSession();
    verify(this.session, times(2)).close();
  }

  @Test
  public void lookup_embeddedIdsWithDifferentFieldOrder_keepsIdsDistinct() throws Exception {
    // MongoDB treats these as two different _ids, although Java's BsonDocument.equals does not.
    BsonDocument firstId = new BsonDocument("a", new BsonInt32(1)).append("b", new BsonInt32(2));
    BsonDocument secondId = new BsonDocument("b", new BsonInt32(2)).append("a", new BsonInt32(1));
    BsonDocument firstDocument = new BsonDocument("_id", firstId).append("n", new BsonInt32(1));
    BsonDocument secondDocument = new BsonDocument("_id", secondId).append("n", new BsonInt32(2));
    // The server returns the documents in the opposite order to the request.
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch", secondDocument, firstDocument));

    var result =
        this.lookupClient.lookup(
            DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    assertThat(result).containsExactly(found(firstDocument), found(secondDocument)).inOrder();
    ArgumentCaptor<BsonDocument> command = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database)
        .runCommand(eq(this.session), command.capture(), eq(RawBsonDocument.class));
    BsonArray sentIds = command.getValue().getDocument("filter").getDocument("_id").getArray("$in");
    assertThat(sentIds).hasSize(2);
    assertThat(sentIds.get(0).asDocument().keySet()).containsExactly("a", "b").inOrder();
    assertThat(sentIds.get(1).asDocument().keySet()).containsExactly("b", "a").inOrder();
  }

  @Test
  public void lookup_largeCombinedIdPayload_splitsQueriesUsingSameReadFloor() throws Exception {
    BsonString firstId = new BsonString("a".repeat(3 * 1024 * 1024));
    BsonString secondId = new BsonString("b".repeat(3 * 1024 * 1024));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch"));

    this.lookupClient.lookup(DATABASE, COLLECTION_UUID, List.of(firstId, secondId), CLUSTER_TIME);

    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(2))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(
            commands
                .getAllValues()
                .getFirst()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(firstId);
    assertThat(
            commands
                .getAllValues()
                .getLast()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(secondId);
    assertThat(
            commands.getAllValues().getFirst().getDocument("readConcern").get("afterClusterTime"))
        .isEqualTo(CLUSTER_TIME);
    assertThat(commands.getAllValues().getLast().getDocument("readConcern").get("afterClusterTime"))
        .isEqualTo(CLUSTER_TIME);
  }

  @Test
  public void lookup_singleLargeId_isolatesItInsteadOfRejectingIt() throws Exception {
    BsonString largeId = new BsonString("a".repeat(6 * 1024 * 1024));
    when(this.database.runCommand(
            eq(this.session), any(BsonDocument.class), eq(RawBsonDocument.class)))
        .thenReturn(cursor(0, "firstBatch"));

    this.lookupClient.lookup(
        DATABASE, COLLECTION_UUID, List.of(largeId, new BsonInt32(7)), CLUSTER_TIME);

    ArgumentCaptor<BsonDocument> commands = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.database, times(2))
        .runCommand(eq(this.session), commands.capture(), eq(RawBsonDocument.class));
    assertThat(
            commands
                .getAllValues()
                .getFirst()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(largeId);
    assertThat(
            commands
                .getAllValues()
                .getLast()
                .getDocument("filter")
                .getDocument("_id")
                .getArray("$in"))
        .containsExactly(new BsonInt32(7));
  }

  private static BsonDocument collection(String name) {
    return new BsonDocument("name", new BsonString(name));
  }

  private static RawBsonDocument cursor(long id, String batchField, BsonDocument... documents) {
    return raw(
        new BsonDocument(
            "cursor",
            new BsonDocument("id", new BsonInt64(id))
                .append(batchField, new BsonArray(List.of(documents)))));
  }

  private static RawBsonDocument ok() {
    return raw(new BsonDocument("ok", new BsonInt32(1)));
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
