package com.xgen.mongot.catalogservice.schema;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.testing.mongot.index.definition.DocumentFieldDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import java.util.Optional;
import java.util.UUID;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;
import org.junit.Test;

/** Verifies that a persisted index-stats row tolerates fields this version does not know. */
public class IndexStatsEntryUnknownFieldsTest {

  private static final ObjectId SERVER_ID = new ObjectId("695301d3bb11192ef11c42f6");
  private static final ObjectId INDEX_ID = new ObjectId("695301d3bb11192ef11c42f7");

  @Test
  public void unknownRootField_isIgnored() throws Exception {
    IndexStatsEntry entry = createEntry();
    BsonDocument withUnknownField =
        entry.toBson().append("someFutureRootField", new BsonBoolean(true));

    IndexStatsEntry parsed = IndexStatsEntry.fromBsonDocument(withUnknownField);

    assertEquals(entry, parsed);
  }

  @Test
  public void futureNestedDefinitionField_isPreserved() throws Exception {
    BsonDocument entryBson = createEntry().toBson();
    entryBson
        .getDocument("mainIndex")
        .getDocument("definition")
        .append("someFutureDefinitionField", new BsonBoolean(true));

    IndexStatsEntry parsed = IndexStatsEntry.fromBsonDocument(entryBson);

    assertTrue(parsed.mainIndex().get().definition().containsKey("someFutureDefinitionField"));
  }

  private static IndexStatsEntry createEntry() {
    return new IndexStatsEntry(
        new IndexStatsEntry.IndexStatsKey(SERVER_ID, INDEX_ID),
        IndexDefinition.Type.SEARCH,
        Optional.of(
            new IndexStatsEntry.DetailedIndexStats(
                new IndexStatusP(
                    IndexStatusP.StatusCode.STEADY,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty()),
                createSearchIndexDefinition(),
                Optional.empty())),
        Optional.empty());
  }

  private static SearchIndexDefinition createSearchIndexDefinition() {
    return SearchIndexDefinitionBuilder.builder()
        .indexId(INDEX_ID)
        .name("index")
        .database("database")
        .lastObservedCollectionName("collection")
        .collectionUuid(UUID.fromString("eb6c40ca-f25e-47e8-b48c-02a05b64a5aa"))
        .mappings(DocumentFieldDefinitionBuilder.builder().dynamic(true).build())
        .build();
  }
}
