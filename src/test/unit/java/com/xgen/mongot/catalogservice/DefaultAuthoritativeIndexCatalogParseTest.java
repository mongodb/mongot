package com.xgen.mongot.catalogservice;

import static com.google.common.truth.Truth.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.xgen.mongot.catalogservice.schema.IndexEntry;
import java.util.List;
import org.bson.BsonDocument;
import org.junit.Test;

public class DefaultAuthoritativeIndexCatalogParseTest {

  @Test
  public void listIndexes_unreadableDocument_isSkipped() throws Exception {
    @SuppressWarnings("unchecked")
    MetadataClient<IndexEntry> client = mock(MetadataClient.class);
    when(client.list(any()))
        .thenReturn(
            List.of(
                BsonDocument.parse(
                    "{\"indexId\": {\"$oid\": \"000003e8464f5e2393000000\"},"
                        + " \"schemaVersion\": 1, \"definition\": {}}")));

    DefaultAuthoritativeIndexCatalog catalog = new DefaultAuthoritativeIndexCatalog(client);

    assertThat(catalog.listIndexes()).isEmpty();
  }
}
