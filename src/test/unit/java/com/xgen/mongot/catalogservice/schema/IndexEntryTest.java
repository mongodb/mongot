package com.xgen.mongot.catalogservice.schema;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.util.Optional;
import java.util.UUID;
import org.bson.BsonBinary;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonObjectId;
import org.bson.BsonString;
import org.bson.types.ObjectId;
import org.junit.Test;

public class IndexEntryTest {

  private static final UUID COLLECTION_UUID =
      UUID.fromString("beceffcc-66ee-4339-9092-1147075c7602");
  private static final String INDEX_NAME = "test-index";
  private static final String DATABASE_NAME = "testDb";
  private static final String COLLECTION_NAME = "testColl";

  private static AuthoritativeIndexKey key() {
    return new AuthoritativeIndexKey(COLLECTION_UUID, INDEX_NAME);
  }

  private static SearchIndexDefinition minimalDefinition(ObjectId indexId) {
    return SearchIndexDefinitionBuilder.builder()
        .indexId(indexId)
        .name(INDEX_NAME)
        .database(DATABASE_NAME)
        .collectionUuid(COLLECTION_UUID)
        .lastObservedCollectionName(COLLECTION_NAME)
        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true).build())
        .build();
  }

  @Test
  public void testToBsonAndFromBsonRoundTrip() throws BsonParseException {
    ObjectId indexId = new ObjectId();
    IndexDefinition definition = minimalDefinition(indexId);
    BsonDocument customerDefinitionBson =
        new BsonDocument("customKey", new BsonString("customValue"));

    IndexEntry entry =
        new IndexEntry(key(), indexId, 1, definition.toBson(), Optional.of(customerDefinitionBson));

    BsonDocument bson = entry.toBson();
    IndexEntry roundTripped = IndexEntry.fromBson(bson);
    assertEquals(entry.indexKey(), roundTripped.indexKey());
    assertEquals(entry.indexId(), roundTripped.indexId());
    assertEquals(entry.schemaVersion(), roundTripped.schemaVersion());
    assertEquals(entry.definitionBson(), roundTripped.definitionBson());
    assertTrue(roundTripped.customerDefinition().isPresent());
    assertEquals(customerDefinitionBson, roundTripped.customerDefinition().get());
  }

  @Test
  public void testToBsonAndFromBsonRoundTripWithoutCustomerDefinition() throws BsonParseException {
    ObjectId indexId = new ObjectId();
    IndexDefinition definition = minimalDefinition(indexId);

    IndexEntry entry = new IndexEntry(key(), indexId, 1, definition.toBson(), Optional.empty());

    BsonDocument bson = entry.toBson();
    IndexEntry roundTripped = IndexEntry.fromBson(bson);
    assertEquals(entry.indexKey(), roundTripped.indexKey());
    assertEquals(entry.indexId(), roundTripped.indexId());
    assertEquals(entry.schemaVersion(), roundTripped.schemaVersion());
    assertEquals(entry.definitionBson(), roundTripped.definitionBson());
    assertTrue(
        "customerDefinition should be empty after round-trip",
        roundTripped.customerDefinition().isEmpty());
  }

  @Test
  public void testKeyAsBson() {
    AuthoritativeIndexKey indexKey = key();
    BsonDocument keyBson = IndexEntry.keyAsBson(indexKey);

    assertTrue(keyBson.containsKey("_id"));
    assertEquals(indexKey.toBson(), keyBson.getDocument("_id"));

    IndexEntry entry =
        new IndexEntry(
            indexKey,
            new ObjectId(),
            1,
            minimalDefinition(new ObjectId()).toBson(),
            Optional.empty());
    assertEquals(keyBson, entry.keyBson());
  }

  @Test
  public void testCollectionUuidFilter() {
    BsonDocument filter = IndexEntry.collectionUuidFilter(COLLECTION_UUID);

    assertEquals(1, filter.size());
    assertTrue(filter.containsKey("_id.collectionUuid"));
    BsonBinary binary = filter.getBinary("_id.collectionUuid");
    assertEquals(COLLECTION_UUID, binary.asUuid());
  }

  @Test
  public void testUpdateDefinition() {
    ObjectId indexId = new ObjectId();
    IndexDefinition definition = minimalDefinition(indexId);
    BsonDocument updateDoc = IndexEntry.updateDefinition(definition);

    // Updates.set().toBsonDocument() produces {"$set": {"definition": ...}}
    assertTrue(updateDoc.containsKey("$set"));
    BsonDocument setDoc = updateDoc.getDocument("$set");
    assertTrue(setDoc.containsKey("definition"));
    assertEquals(definition.toBson(), setDoc.getDocument("definition"));
  }

  @Test
  public void testUnknownTopLevelFieldIsIgnored() throws BsonParseException {
    ObjectId indexId = new ObjectId();
    BsonDocument document =
        new BsonDocument("_id", key().toBson())
            .append("indexId", new BsonObjectId(indexId))
            .append("schemaVersion", new BsonInt32(1))
            .append("definition", minimalDefinition(indexId).toBson())
            .append("someFutureField", new BsonBoolean(true));

    IndexEntry entry = IndexEntry.fromBson(document);

    assertEquals(indexId, entry.indexId());
    assertEquals(minimalDefinition(indexId).toBson(), entry.definitionBson());
  }

  @Test
  public void testUnknownKeyFieldFails() {
    // Catalog reads and writes match on the full _id document, so an _id with fields this version
    // does not know about must not parse.
    ObjectId indexId = new ObjectId();
    BsonDocument keyBson = key().toBson().append("someFutureKeyField", new BsonString("future"));
    BsonDocument document =
        new BsonDocument("_id", keyBson)
            .append("indexId", new BsonObjectId(indexId))
            .append("schemaVersion", new BsonInt32(1))
            .append("definition", minimalDefinition(indexId).toBson());

    assertThrows(BsonParseException.class, () -> IndexEntry.fromBson(document));
  }

  @Test
  public void testDefinitionIsKeptAsRawBsonAndNotParsed() throws BsonParseException {
    ObjectId indexId = new ObjectId();
    BsonDocument opaqueDefinition = new BsonDocument("notAnIndexDefinition", new BsonBoolean(true));
    BsonDocument document =
        new BsonDocument("_id", key().toBson())
            .append("indexId", new BsonObjectId(indexId))
            .append("schemaVersion", new BsonInt32(1))
            .append("definition", opaqueDefinition);

    IndexEntry entry = IndexEntry.fromBson(document);

    assertEquals(opaqueDefinition, entry.definitionBson());
  }

  @Test
  public void testMissingRequiredFieldStillFails() {
    ObjectId indexId = new ObjectId();
    BsonDocument missingSchemaVersion =
        new BsonDocument("_id", key().toBson())
            .append("indexId", new BsonObjectId(indexId))
            .append("definition", minimalDefinition(indexId).toBson());

    assertThrows(BsonParseException.class, () -> IndexEntry.fromBson(missingSchemaVersion));
  }

  @Test
  public void testWrongFieldTypeStillFails() {
    ObjectId indexId = new ObjectId();
    BsonDocument wrongIndexIdType =
        new BsonDocument("_id", key().toBson())
            .append("indexId", new BsonInt32(1))
            .append("schemaVersion", new BsonInt32(1))
            .append("definition", minimalDefinition(indexId).toBson());

    assertThrows(BsonParseException.class, () -> IndexEntry.fromBson(wrongIndexIdType));
  }
}
