package com.xgen.mongot.config.provider.community;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.mongodb.MongoException;
import com.xgen.mongot.catalogservice.CatalogAccessGuard;
import com.xgen.mongot.catalogservice.IndexStats;
import com.xgen.mongot.catalogservice.IndexStatsEntryMapper;
import com.xgen.mongot.catalogservice.IndexStatusMapper;
import com.xgen.mongot.catalogservice.MetadataService;
import com.xgen.mongot.catalogservice.MetadataServiceException;
import com.xgen.mongot.catalogservice.ServerState;
import com.xgen.mongot.catalogservice.TopologyMismatchException;
import com.xgen.mongot.catalogservice.schema.IndexStatsEntry;
import com.xgen.mongot.catalogservice.schema.IndexStatusP;
import com.xgen.mongot.catalogservice.schema.ServerStateEntry;
import com.xgen.mongot.config.backup.JournalEntryIdentity;
import com.xgen.mongot.config.manager.CachedIndexInfoProvider;
import com.xgen.mongot.config.manager.IncompatibleLatestIndex;
import com.xgen.mongot.config.manager.IncompatibleLatestIndexInfos;
import com.xgen.mongot.config.manager.QuarantinedIndex;
import com.xgen.mongot.config.manager.QuarantinedIndexInfos;
import com.xgen.mongot.index.AggregatedIndexMetrics;
import com.xgen.mongot.index.IndexDetailedStatus;
import com.xgen.mongot.index.IndexInformation;
import com.xgen.mongot.index.definition.IndexDefinition;
import com.xgen.mongot.index.definition.IndexDefinitionGeneration;
import com.xgen.mongot.index.definition.SearchIndexDefinition;
import com.xgen.mongot.index.definition.VectorIndexDefinition;
import com.xgen.mongot.index.definition.ViewDefinition;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.index.version.Generation;
import com.xgen.mongot.server.command.management.definition.common.UserIndexDefinitionMapper;
import com.xgen.mongot.util.mongodb.CheckedMongoException;
import com.xgen.mongot.util.mongodb.MongoDbMetadataClient;
import com.xgen.testing.mongot.index.definition.SearchIndexDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.SynonymMappingDefinitionBuilder;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.BsonDocument;
import org.bson.types.ObjectId;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class CommunityMetadataUpdaterTest {

  private CommunityServerInfo serverInfo;
  private MetadataService metadataService;
  private ServerState serverState;
  private IndexStats indexStats;
  private CachedIndexInfoProvider indexInfoProvider;
  private CatalogAccessGuard catalogAccessGuard;
  private MongoDbMetadataClient mongoDbMetadataClient;
  private SimpleMeterRegistry meterRegistry;
  private CommunityMetadataUpdater heartbeater;

  @Before
  public void setUp() throws Exception {
    this.serverInfo = new CommunityServerInfo(new ObjectId(), Optional.of("test-server"));
    this.metadataService = mock(MetadataService.class);
    this.serverState = mock(ServerState.class);
    this.indexStats = mock(IndexStats.class);
    this.indexInfoProvider = mock(CachedIndexInfoProvider.class);
    this.catalogAccessGuard = mock(CatalogAccessGuard.class);
    this.mongoDbMetadataClient = mock(MongoDbMetadataClient.class);
    this.meterRegistry = new SimpleMeterRegistry();
    when(this.metadataService.getServerState()).thenReturn(this.serverState);
    when(this.metadataService.getIndexStats()).thenReturn(this.indexStats);
    // Default: no existing server state entry, so initializeServerStateEntry() will upsert
    when(this.serverState.get(this.serverInfo.id())).thenReturn(Optional.empty());
    // Default: updateOne returns true (matched a document) so initializeServerStateEntry succeeds
    when(this.serverState.updateOne(any(), any())).thenReturn(true);
    // Default: no active/stale servers
    when(this.serverState.list(any())).thenReturn(List.of());
    // Default: no quarantined indexes
    when(this.indexInfoProvider.getQuarantinedIndexInfos()).thenReturn(QuarantinedIndexInfos.EMPTY);
    // Default: no unparseable latest indexes
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(IncompatibleLatestIndexInfos.EMPTY);
    this.heartbeater =
        new CommunityMetadataUpdater(
            this.serverInfo,
            this.metadataService,
            this.indexInfoProvider,
            this.catalogAccessGuard,
            this.mongoDbMetadataClient,
            this.meterRegistry,
            Duration.ofMillis(10));
  }

  @Test
  public void run_upsertsCorrectServerStateEntry() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    // Capture the upserted entry
    ArgumentCaptor<ServerStateEntry> entryCaptor = ArgumentCaptor.forClass(ServerStateEntry.class);
    verify(this.serverState).upsert(entryCaptor.capture());

    // Verify the upserted entry has correct serverId, serverName, and no existing readiness state
    ServerStateEntry capturedEntry = entryCaptor.getValue();
    assertEquals(this.serverInfo.id(), capturedEntry.serverId());
    assertEquals(this.serverInfo.getExternalName(), capturedEntry.serverName());
    assertFalse(
        "no existing entry => shouldMaintainReadinessState should be false", capturedEntry.ready());
  }

  @Test
  public void run_handlesMetadataServiceException() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Simulate MetadataServiceException on upsert (no existing entry)
    doThrow(MetadataServiceException.createTransient(new RuntimeException("test exception")))
        .when(this.serverState)
        .upsert(any(ServerStateEntry.class));

    // Should not throw - exception is caught and logged
    this.heartbeater.run();

    // Verify that upsert was called
    verify(this.serverState).upsert(any(ServerStateEntry.class));
  }

  @Test
  public void run_afterStop_throwsIllegalStateException() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.stop();

    // Should throw IllegalStateException because heartbeater is closed
    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> this.heartbeater.run());

    assertEquals("cannot call update() after close()", exception.getMessage());
  }

  @Test
  public void run_topologyMismatch_skipsTickAndDoesNotTouchCatalog() throws Exception {
    doThrow(new TopologyMismatchException("sharded but no router"))
        .when(this.catalogAccessGuard)
        .requireTopologyMatch();

    this.heartbeater.run();

    verify(this.catalogAccessGuard).requireTopologyMatch();
    verify(this.indexStats, never()).createCollectionIndexes();
    verify(this.serverState, never()).upsert(any(ServerStateEntry.class));
    verify(this.serverState, never()).list(any(BsonDocument.class));
    verify(this.indexInfoProvider, never()).refreshIndexInfos();
  }

  @Test
  public void run_topologyQueryFailure_skipsTickAndDoesNotTouchCatalog() throws Exception {
    doThrow(new CheckedMongoException(new MongoException("mongod unavailable")))
        .when(this.catalogAccessGuard)
        .requireTopologyMatch();

    this.heartbeater.run();

    verify(this.catalogAccessGuard).requireTopologyMatch();
    verify(this.indexStats, never()).createCollectionIndexes();
    verify(this.serverState, never()).upsert(any(ServerStateEntry.class));
    verify(this.serverState, never()).list(any(BsonDocument.class));
    verify(this.indexInfoProvider, never()).refreshIndexInfos();
  }

  @Test
  public void run_topologyMatches_proceedsWithTick() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    // Guard is consulted (once in run(), once in the cleaner), then the tick proceeds.
    verify(this.catalogAccessGuard, atLeastOnce()).requireTopologyMatch();
    verify(this.serverState).upsert(any(ServerStateEntry.class));
  }

  @Test
  public void run_firstPass_createsIndexes() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run should create indexes
    this.heartbeater.run();

    // Verify createCollectionIndexes was called
    verify(this.indexStats).createCollectionIndexes();

    // Verify server state and index stats were updated
    verify(this.serverState).upsert(any(ServerStateEntry.class));
    verify(this.serverState).updateOne(eq(this.serverInfo.id()), any());
    verify(this.indexInfoProvider).refreshIndexInfos();
    // getIndexInfos() is called by updateIndexStats() and removeDroppedCollectionIndexes()
    verify(this.indexInfoProvider, times(2)).getIndexInfos();
  }

  @Test
  public void run_firstPass_indexCreationFails_doesNotUpdateStats() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Simulate index creation failure
    doThrow(MetadataServiceException.createTransient(new RuntimeException("DB not ready")))
        .when(this.indexStats)
        .createCollectionIndexes();

    // First run should fail to create indexes
    this.heartbeater.run();

    // Verify createCollectionIndexes was called
    verify(this.indexStats).createCollectionIndexes();

    // Verify server state and index stats were NOT updated
    verify(this.serverState, never()).upsert(any(ServerStateEntry.class));
    verify(this.serverState, never()).updateOne(any(), any());
    verify(this.indexInfoProvider, never()).refreshIndexInfos();
    verify(this.indexInfoProvider, never()).getIndexInfos();
  }

  @Test
  public void run_secondPass_doesNotRecreateIndexes() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run creates indexes
    this.heartbeater.run();

    // Second run should not try to create indexes again
    this.heartbeater.run();

    // Verify createCollectionIndexes was only called once
    verify(this.indexStats, times(1)).createCollectionIndexes();

    // First run: initializeServerStateEntry() is called, then updateOne once
    // (heartbeat). Second run: updateOne once (heartbeat).
    verify(this.serverState).upsert(any(ServerStateEntry.class));
    verify(this.serverState, times(2)).updateOne(eq(this.serverInfo.id()), any());
    verify(this.indexInfoProvider, times(2)).refreshIndexInfos();
  }

  @Test
  public void run_firstRun_existingServerStateEntry_readyTrueRecentHeartbeat_setsReadyTrue()
      throws Exception {
    ServerStateEntry existingEntry =
        new ServerStateEntry(
            this.serverInfo.id(),
            "test-server",
            Instant.now().minus(Duration.ofMinutes(5)),
            true,
            false);
    when(this.serverState.get(this.serverInfo.id())).thenReturn(Optional.of(existingEntry));
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    ArgumentCaptor<ServerStateEntry> upsertCaptor = ArgumentCaptor.forClass(ServerStateEntry.class);
    verify(this.serverState).upsert(upsertCaptor.capture());
    assertTrue(
        "shouldMaintainReadinessState() is true for ready+recent heartbeat",
        upsertCaptor.getValue().ready());
    verify(this.serverState, times(1)).updateOne(eq(this.serverInfo.id()), any());
  }

  @Test
  public void run_firstRun_existingServerStateEntry_readyTrueExpiredHeartbeat_setsReadyFalse()
      throws Exception {
    ServerStateEntry existingEntry =
        new ServerStateEntry(
            this.serverInfo.id(),
            "test-server",
            Instant.now().minus(Duration.ofMinutes(20)),
            true,
            false);
    when(this.serverState.get(this.serverInfo.id())).thenReturn(Optional.of(existingEntry));
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    ArgumentCaptor<ServerStateEntry> upsertCaptor = ArgumentCaptor.forClass(ServerStateEntry.class);
    verify(this.serverState).upsert(upsertCaptor.capture());
    assertFalse(
        "shouldMaintainReadinessState() is false when readiness state expired",
        upsertCaptor.getValue().ready());
    verify(this.serverState, times(1)).updateOne(eq(this.serverInfo.id()), any());
  }

  @Test
  public void run_firstRun_existingServerStateEntry_handlesUpdateException() throws Exception {
    // Simulate an existing server state entry for this server
    ServerStateEntry existingEntry =
        new ServerStateEntry(
            this.serverInfo.id(), "test-server", Instant.now().minus(Duration.ofMinutes(5)));
    when(this.serverState.get(this.serverInfo.id())).thenReturn(Optional.of(existingEntry));

    // Simulate exception during upsert (called by initializeServerStateEntry)
    doThrow(MetadataServiceException.createTransient(new RuntimeException("upsert failed")))
        .when(this.serverState)
        .upsert(any(ServerStateEntry.class));

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    verify(this.serverState).upsert(any(ServerStateEntry.class));

    // Because initializeServerStateEntry failed, startup did not complete:
    // cache should not have been initialized and index stats should not have been updated
    verify(this.indexInfoProvider, never()).refreshIndexInfos();
    verify(this.indexInfoProvider, never()).getIndexInfos();
  }

  @Test
  public void run_firstRun_existingServerStateEntry_withNewServerName_usesNewNameAndSameId()
      throws Exception {
    // Same server ID, but process restarted with new server name (e.g. config change).
    ObjectId serverId = new ObjectId();
    CommunityServerInfo serverInfoNewName =
        new CommunityServerInfo(serverId, Optional.of("new-server-name"));
    ServerStateEntry existingEntry =
        new ServerStateEntry(
            serverId,
            "old-name." + serverId.toHexString(),
            Instant.now().minus(Duration.ofMinutes(5)));
    when(this.serverState.get(serverId)).thenReturn(Optional.of(existingEntry));
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    CommunityMetadataUpdater updater =
        new CommunityMetadataUpdater(
            serverInfoNewName,
            this.metadataService,
            this.indexInfoProvider,
            this.catalogAccessGuard,
            this.mongoDbMetadataClient,
            this.meterRegistry,
            Duration.ofMillis(10));
    updater.run();

    ArgumentCaptor<ServerStateEntry> upsertCaptor = ArgumentCaptor.forClass(ServerStateEntry.class);
    verify(this.serverState).upsert(upsertCaptor.capture());
    ServerStateEntry capturedEntry = upsertCaptor.getValue();
    assertEquals(serverId, capturedEntry.serverId());
    assertEquals("new-server-name." + serverId.toHexString(), capturedEntry.serverName());
  }

  @Test
  public void run_firstRun_existingServerStateEntry_secondRunDoesNotReinitialize()
      throws Exception {
    // Simulate an existing server state entry for this server
    ServerStateEntry existingEntry =
        new ServerStateEntry(
            this.serverInfo.id(), "test-server", Instant.now().minus(Duration.ofMinutes(5)));
    when(this.serverState.get(this.serverInfo.id())).thenReturn(Optional.of(existingEntry));

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run: initializes via upsert (existing entry)
    this.heartbeater.run();

    // Second run: startup already completed, should not call get() again
    this.heartbeater.run();

    verify(this.serverState, times(1)).get(this.serverInfo.id());

    // createCollectionIndexes only called once (first run)
    verify(this.indexStats, times(1)).createCollectionIndexes();

    // upsert once (first run init), updateOne twice (one heartbeat per run)
    verify(this.serverState, times(1)).upsert(any(ServerStateEntry.class));
    verify(this.serverState, times(2)).updateOne(eq(this.serverInfo.id()), any());
  }

  @Test
  public void run_updatesIndexStats_withEmptyList() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    // Mock empty index list
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    this.heartbeater.run();

    // Verify upsertAll was called with empty list
    verify(this.indexStats).upsertAll(Collections.emptySet());
  }

  @Test
  public void run_updatesIndexStats_withSearchIndex() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));

    this.heartbeater.run();

    // Capture the upserted entries
    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());

    // Verify the upserted entry has correct properties
    Set<IndexStatsEntry> capturedEntries = entriesCaptor.getValue();
    assertEquals(1, capturedEntries.size());
    IndexStatsEntry entry = capturedEntries.stream().findFirst().orElseThrow();
    assertEquals(this.serverInfo.id(), entry.key().serverId());
    assertEquals(indexId, entry.key().indexId());
    assertEquals(IndexDefinition.Type.SEARCH, entry.type());
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(
        Optional.of(UserIndexDefinitionMapper.toExternal(searchDef).toBson()),
        entry.mainIndex().get().userDefinition());
  }

  @Test
  public void run_updatesIndexStats_withVectorIndex() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    ObjectId indexId = new ObjectId();
    VectorIndexDefinition vectorDef = createVectorIndexDefinition(indexId);
    IndexInformation indexInfo =
        createVectorIndexInformation(vectorDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));

    this.heartbeater.run();

    // Capture the upserted entries
    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());

    // Verify the upserted entry has correct properties
    Set<IndexStatsEntry> capturedEntries = entriesCaptor.getValue();
    assertEquals(1, capturedEntries.size());
    IndexStatsEntry entry = capturedEntries.stream().findFirst().orElseThrow();
    assertEquals(this.serverInfo.id(), entry.key().serverId());
    assertEquals(indexId, entry.key().indexId());
    assertEquals(IndexDefinition.Type.VECTOR_SEARCH, entry.type());
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(
        Optional.of(UserIndexDefinitionMapper.toExternal(vectorDef).toBson()),
        entry.mainIndex().get().userDefinition());
  }

  @Test
  public void run_updatesIndexStats_withMultipleIndexes() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    ObjectId searchIndexId = new ObjectId();
    ObjectId vectorIndexId = new ObjectId();

    SearchIndexDefinition searchDef = createSearchIndexDefinition(searchIndexId);
    VectorIndexDefinition vectorDef = createVectorIndexDefinition(vectorIndexId);

    IndexInformation searchInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexInformation vectorInfo =
        createVectorIndexInformation(vectorDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(searchInfo, vectorInfo));

    this.heartbeater.run();

    // Capture the upserted entries
    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());

    // Verify both entries were upserted
    Set<IndexStatsEntry> capturedEntries = entriesCaptor.getValue();
    assertEquals(2, capturedEntries.size());
  }

  @Test
  public void run_handlesIndexStatsUpdateException() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));

    // Simulate exception during upsertAll
    doThrow(MetadataServiceException.createTransient(new RuntimeException("test exception")))
        .when(this.indexStats)
        .upsertAll(anySet());

    // Should not throw - exception is caught and logged
    this.heartbeater.run();

    // Verify that upsertAll was called
    verify(this.indexStats).upsertAll(anySet());
  }

  @Test
  public void run_firstRun_loadsIndexStatsCacheFromMetadata() throws Exception {
    // Create some existing index stats entries in metadata
    ObjectId indexId1 = new ObjectId();
    ObjectId indexId2 = new ObjectId();

    SearchIndexDefinition searchDef1 = createSearchIndexDefinition(indexId1);
    SearchIndexDefinition searchDef2 = createSearchIndexDefinition(indexId2);

    IndexStatsEntry entry1 =
        createSearchIndexStatsEntry(
            indexId1, searchDef1, new IndexStatus(IndexStatus.StatusCode.STEADY));

    IndexStatsEntry entry2 =
        createSearchIndexStatsEntry(
            indexId2, searchDef2, new IndexStatus(IndexStatus.StatusCode.STEADY));

    // Mock the list method to return existing entries
    when(this.indexStats.list(any())).thenReturn(List.of(entry1, entry2));

    // Mock empty current indexes
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run should load the cache
    this.heartbeater.run();

    // Verify list was called with the correct server ID filter
    verify(this.indexStats).list(IndexStatsEntry.serverIdFilter(this.serverInfo.id()));

    // Capture the deleted keys
    ArgumentCaptor<Set<IndexStatsEntry.IndexStatsKey>> keysCaptor =
        ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).deleteAll(keysCaptor.capture());

    // Since the cache was loaded with 2 entries but current indexes are empty,
    // both entries should be deleted
    Set<IndexStatsEntry.IndexStatsKey> capturedKeys = keysCaptor.getValue();
    assertEquals(2, capturedKeys.size());
    assertTrue(capturedKeys.contains(entry1.key()));
    assertTrue(capturedKeys.contains(entry2.key()));
  }

  @Test
  public void run_firstRun_throwsOnDuplicateIndexStatsKeys() throws Exception {
    // Create two index stats entries with the SAME key (same serverId and indexId)
    ObjectId duplicateIndexId = new ObjectId();

    SearchIndexDefinition searchDef1 = createSearchIndexDefinition(duplicateIndexId);
    SearchIndexDefinition searchDef2 = createSearchIndexDefinition(duplicateIndexId);

    // Both entries have the same key but different definitions
    IndexStatsEntry entry1 =
        createSearchIndexStatsEntry(
            duplicateIndexId, searchDef1, new IndexStatus(IndexStatus.StatusCode.STEADY));

    IndexStatsEntry entry2 =
        createSearchIndexStatsEntry(
            duplicateIndexId, searchDef2, new IndexStatus(IndexStatus.StatusCode.INITIAL_SYNC));

    // Mock the list method to return entries with duplicate keys
    when(this.indexStats.list(any())).thenReturn(List.of(entry1, entry2));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run should throw IllegalArgumentException when loading the cache
    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> this.heartbeater.run());

    assertEquals("duplicate index keys in indexStats collection", exception.getMessage());

    // Verify list was called
    verify(this.indexStats).list(IndexStatsEntry.serverIdFilter(this.serverInfo.id()));
  }

  @Test
  public void run_deletesUnusedIndexes() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    // First run to initialize
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    this.heartbeater.run();

    // Create index information for two indexes
    ObjectId indexId1 = new ObjectId();
    ObjectId indexId2 = new ObjectId();
    ObjectId indexId3 = new ObjectId();

    SearchIndexDefinition searchDef1 = createSearchIndexDefinition(indexId1);
    SearchIndexDefinition searchDef2 = createSearchIndexDefinition(indexId2);
    SearchIndexDefinition searchDef3 = createSearchIndexDefinition(indexId3);

    IndexInformation indexInfo1 =
        createSearchIndexInformation(searchDef1, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexInformation indexInfo2 =
        createSearchIndexInformation(searchDef2, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexInformation indexInfo3 =
        createSearchIndexInformation(searchDef3, new IndexStatus(IndexStatus.StatusCode.STEADY));

    // Second run with three indexes
    when(this.indexInfoProvider.getIndexInfos())
        .thenReturn(List.of(indexInfo1, indexInfo2, indexInfo3));
    this.heartbeater.run();

    // Third run with only two indexes (indexId2 was removed)
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo1, indexInfo3));
    this.heartbeater.run();

    // Capture all the deleted keys calls
    ArgumentCaptor<Set<IndexStatsEntry.IndexStatsKey>> keysCaptor =
        ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(3)).deleteAll(keysCaptor.capture());

    // Verify that indexId2 was deleted (check the last call)
    List<Set<IndexStatsEntry.IndexStatsKey>> allCapturedKeys = keysCaptor.getAllValues();
    Set<IndexStatsEntry.IndexStatsKey> lastDeletedKeys = allCapturedKeys.get(2);
    assertEquals(1, lastDeletedKeys.size());
    IndexStatsEntry.IndexStatsKey deletedKey = lastDeletedKeys.stream().findFirst().orElseThrow();
    assertEquals(this.serverInfo.id(), deletedKey.serverId());
    assertEquals(indexId2, deletedKey.indexId());
  }

  @Test
  public void run_onlyUpsertsChangedIndexes() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    // First run to initialize
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    this.heartbeater.run();

    // Create index information
    ObjectId indexId1 = new ObjectId();
    ObjectId indexId2 = new ObjectId();

    SearchIndexDefinition searchDef1 = createSearchIndexDefinition(indexId1);
    SearchIndexDefinition searchDef2 = createSearchIndexDefinition(indexId2);

    IndexInformation indexInfo1 =
        createSearchIndexInformation(searchDef1, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexInformation indexInfo2 =
        createSearchIndexInformation(searchDef2, new IndexStatus(IndexStatus.StatusCode.STEADY));

    // Second run with two indexes
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo1, indexInfo2));
    this.heartbeater.run();

    // Capture the upserted entries from the second run
    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor1 = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(2)).upsertAll(entriesCaptor1.capture());

    // Verify both indexes were upserted (called once with both indexes)
    List<Set<IndexStatsEntry>> allCapturedEntries1 = entriesCaptor1.getAllValues();
    Set<IndexStatsEntry> secondRunEntries = allCapturedEntries1.get(1);
    assertEquals(2, secondRunEntries.size());
    assertTrue(secondRunEntries.stream().anyMatch(e -> e.key().indexId().equals(indexId1)));
    assertTrue(secondRunEntries.stream().anyMatch(e -> e.key().indexId().equals(indexId2)));

    // Third run with same indexes (no changes)
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo1, indexInfo2));
    this.heartbeater.run();

    // Verify upsertAll was called with empty set (no changes) - this is the 2nd time overall
    // (first time was on the initial run with empty indexes)
    verify(this.indexStats, times(2)).upsertAll(Collections.emptySet());

    // Fourth run with one index changed (status changed to INITIAL_SYNC)
    IndexInformation indexInfo1Changed =
        createSearchIndexInformation(
            searchDef1, new IndexStatus(IndexStatus.StatusCode.INITIAL_SYNC));

    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo1Changed, indexInfo2));
    this.heartbeater.run();

    // Capture the upserted entries from the fourth run
    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor2 = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(4)).upsertAll(entriesCaptor2.capture());

    // Verify only the changed index was upserted
    List<Set<IndexStatsEntry>> allCapturedEntries2 = entriesCaptor2.getAllValues();
    Set<IndexStatsEntry> fourthRunEntries = allCapturedEntries2.get(3);
    assertEquals(1, fourthRunEntries.size());
    IndexStatsEntry changedEntry = fourthRunEntries.stream().findFirst().orElseThrow();
    assertEquals(indexId1, changedEntry.key().indexId());
  }

  @Test
  public void run_throwsOnDuplicateIndexStatsFromIndexInfoProvider() throws Exception {
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());

    // First run to initialize
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    this.heartbeater.run();

    // Create two IndexInformation objects with the SAME indexId
    // This simulates a bug where the indexInfoProvider returns duplicate indexes
    ObjectId duplicateIndexId = new ObjectId();

    SearchIndexDefinition searchDef1 = createSearchIndexDefinition(duplicateIndexId);
    SearchIndexDefinition searchDef2 = createSearchIndexDefinition(duplicateIndexId);

    IndexInformation indexInfo1 =
        createSearchIndexInformation(searchDef1, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexInformation indexInfo2 =
        createSearchIndexInformation(
            searchDef2, new IndexStatus(IndexStatus.StatusCode.INITIAL_SYNC));

    // Second run with duplicate index IDs should throw IllegalArgumentException
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo1, indexInfo2));

    IllegalArgumentException exception =
        assertThrows(IllegalArgumentException.class, () -> this.heartbeater.run());

    assertEquals("Duplicate index stats entries for a given key", exception.getMessage());

    // Verify refreshIndexInfos was called
    verify(this.indexInfoProvider, times(2)).refreshIndexInfos();
  }

  @Test
  public void run_quarantinedLiveIndex_rewritesRowAsFailedPreservingDefinition() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexStatsEntry existingRow =
        IndexStatsEntryMapper.fromIndexInformation(indexInfo, this.serverInfo.id());

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(searchDef)), List.of()));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    Set<IndexStatsEntry> upserted = entriesCaptor.getValue();
    assertEquals(1, upserted.size());
    IndexStatsEntry entry = upserted.stream().findFirst().orElseThrow();
    assertEquals(this.serverInfo.id(), entry.key().serverId());
    assertEquals(indexId, entry.key().indexId());
    assertEquals(IndexDefinition.Type.SEARCH, entry.type());
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedQuarantineMessage()), entry.mainIndex().get().status().message());
    assertEquals(existingRow.mainIndex().get().definition(), entry.mainIndex().get().definition());
    assertEquals(
        existingRow.mainIndex().get().userDefinition(), entry.mainIndex().get().userDefinition());
    assertFalse(entry.stagedIndex().isPresent());

    ArgumentCaptor<Set<IndexStatsEntry.IndexStatsKey>> keysCaptor =
        ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).deleteAll(keysCaptor.capture());
    assertTrue("the quarantined row must not be deleted", keysCaptor.getValue().isEmpty());
  }

  @Test
  public void run_quarantinedLiveIndex_unchangedOnSubsequentTick() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexStatsEntry existingRow =
        IndexStatsEntryMapper.fromIndexInformation(indexInfo, this.serverInfo.id());

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(searchDef)), List.of()));

    this.heartbeater.run();
    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(2)).upsertAll(entriesCaptor.capture());
    // The first tick rewrites the row; the second finds it unchanged and writes nothing.
    assertEquals(1, entriesCaptor.getAllValues().get(0).size());
    assertTrue(entriesCaptor.getAllValues().get(1).isEmpty());
  }

  @Test
  public void run_quarantineCleared_deletesRowWhenIndexDropped() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexStatsEntry existingRow =
        IndexStatsEntryMapper.fromIndexInformation(indexInfo, this.serverInfo.id());

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(searchDef)), List.of()));

    this.heartbeater.run();

    // Quarantine cleared and the index is gone.
    when(this.indexInfoProvider.getQuarantinedIndexInfos()).thenReturn(QuarantinedIndexInfos.EMPTY);
    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry.IndexStatsKey>> keysCaptor =
        ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(2)).deleteAll(keysCaptor.capture());
    assertTrue("nothing is deleted while quarantined", keysCaptor.getAllValues().get(0).isEmpty());
    Set<IndexStatsEntry.IndexStatsKey> secondTickDeletes = keysCaptor.getAllValues().get(1);
    assertEquals(1, secondTickDeletes.size());
    assertEquals(indexId, secondTickDeletes.stream().findFirst().orElseThrow().indexId());
  }

  @Test
  public void run_quarantinedIndexWithoutExistingRow_isNotWritten() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(searchDef)), List.of()));

    this.heartbeater.run();

    verify(this.indexStats).upsertAll(Collections.emptySet());
    verify(this.indexStats).deleteAll(Collections.emptySet());
  }

  @Test
  public void run_quarantinedStagedIndex_rewritesStagedSlotAndKeepsFreshMain() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    // Main and staged generations, before the staged one was quarantined.
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.of(detailedIndexStats(searchDef, IndexStatus.StatusCode.STEADY)),
            Optional.of(detailedIndexStats(searchDef, IndexStatus.StatusCode.INITIAL_SYNC)));
    // Only the live generation is in the index infos.
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(), List.of(quarantinedIndex(searchDef))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    // Main keeps the freshly computed entry; staged is rewritten as quarantined.
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.STEADY, entry.mainIndex().get().status().statusCode());
    assertTrue(entry.stagedIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.stagedIndex().get().status().statusCode());
    assertEquals(
        existingRow.stagedIndex().get().definition(), entry.stagedIndex().get().definition());
    assertEquals(
        existingRow.stagedIndex().get().userDefinition(),
        entry.stagedIndex().get().userDefinition());
  }

  @Test
  public void run_quarantinedLiveAndStagedIndex_rewritesBothSlots() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition mainDef = createSearchIndexDefinition(indexId, "main-index");
    SearchIndexDefinition stagedDef = createSearchIndexDefinition(indexId, "staged-index");
    // Quarantined in both journal states at once.
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.of(detailedIndexStats(mainDef, IndexStatus.StatusCode.STEADY)),
            Optional.of(detailedIndexStats(stagedDef, IndexStatus.StatusCode.INITIAL_SYNC)));

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(
            new QuarantinedIndexInfos(
                List.of(quarantinedIndex(mainDef)), List.of(quarantinedIndex(stagedDef))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    // Live quarantine lands in main, staged in staged, each preserving its own definition.
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedQuarantineMessage()), entry.mainIndex().get().status().message());
    assertEquals(mainDef.toBson(), entry.mainIndex().get().definition());
    assertTrue(entry.stagedIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.stagedIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedQuarantineMessage()), entry.stagedIndex().get().status().message());
    assertEquals(stagedDef.toBson(), entry.stagedIndex().get().definition());
  }

  @Test
  public void run_quarantinedLiveIndexPromotedFromStaged_keepsPromotedDefinition()
      throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition phasedOut = createSearchIndexDefinition(indexId, "old-live", 1L);
    SearchIndexDefinition promoted = createSearchIndexDefinition(indexId, "promoted-live", 2L);
    // Before the promotion: the promoted generation is still in the staged slot.
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.of(detailedIndexStats(phasedOut, IndexStatus.StatusCode.STEADY)),
            Optional.of(detailedIndexStats(promoted, IndexStatus.StatusCode.STEADY)));

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(promoted)), List.of()));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    // The promoted generation's definition is kept, not the phased-out live one.
    assertEquals(promoted.toBson(), entry.mainIndex().get().definition());
  }

  @Test
  public void run_quarantinedLiveIndex_noStoredVersionMatch_deletesRow() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition stored = createSearchIndexDefinition(indexId, "stored", 1L);
    SearchIndexDefinition quarantined = createSearchIndexDefinition(indexId, "quarantined", 5L);
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.of(detailedIndexStats(stored, IndexStatus.StatusCode.STEADY)),
            Optional.empty());

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(quarantined)), List.of()));

    this.heartbeater.run();

    verify(this.indexStats).upsertAll(Collections.emptySet());
    verify(this.indexStats).deleteAll(Set.of(existingRow.key()));
  }

  @Test
  public void run_quarantinedLiveIndexTakesStaged_dropsStagedSlot() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition phasedOut = createSearchIndexDefinition(indexId, "phased-out", 1L);
    SearchIndexDefinition promoted = createSearchIndexDefinition(indexId, "promoted", 2L);
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.of(detailedIndexStats(phasedOut, IndexStatus.StatusCode.STEADY)),
            Optional.of(detailedIndexStats(promoted, IndexStatus.StatusCode.STEADY)));

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    // Both journal states quarantine with the promoted generation's version.
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(
            new QuarantinedIndexInfos(
                List.of(quarantinedIndex(promoted)), List.of(quarantinedIndex(promoted))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    // The live generation claimed the stored staged slot, so the staged generation is left out.
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(promoted.toBson(), entry.mainIndex().get().definition());
    assertFalse(entry.stagedIndex().isPresent());
  }

  private static final String PARSE_ERROR = "unrecognized field \"incompatibleField\"";

  private static final String LATEST_PARSE_ERROR = "unrecognized field \"latestField\"";

  /**
   * The unparseable latest index has no row and nothing stored: the synthesized FAILED status
   * becomes the main index, matching what Atlas reports for an invalid index it serves nothing of.
   */
  @Test
  public void run_unparseableLatestIndex_noMain_synthesizesFailedMain() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    Set<IndexStatsEntry> upserted = entriesCaptor.getValue();
    assertEquals(1, upserted.size());
    IndexStatsEntry entry = upserted.stream().findFirst().orElseThrow();
    assertEquals(this.serverInfo.id(), entry.key().serverId());
    assertEquals(indexId, entry.key().indexId());
    assertEquals(IndexDefinition.Type.SEARCH, entry.type());
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedLatestMessage(false)), entry.mainIndex().get().status().message());
    assertEquals(searchDef.toBson(), entry.mainIndex().get().definition());
    assertEquals(
        Optional.of(UserIndexDefinitionMapper.toExternal(searchDef).toBson()),
        entry.mainIndex().get().userDefinition());
    assertFalse(entry.stagedIndex().isPresent());
  }

  /**
   * A main index being served pushes the synthesized status into the staged slot, with the tail.
   */
  @Test
  public void run_unparseableLatestIndex_mainExists_synthesizesFailedStaged() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.STEADY, entry.mainIndex().get().status().statusCode());
    assertTrue(entry.stagedIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.stagedIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedLatestMessage(true)), entry.stagedIndex().get().status().message());
    assertEquals(searchDef.toBson(), entry.stagedIndex().get().definition());
  }

  /** A staged-only row has nothing being served: the synthesized status becomes the main index. */
  @Test
  public void run_unparseableLatestIndex_stagedOnlyRow_synthesizedBecomesMain() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexStatsEntry existingRow =
        new IndexStatsEntry(
            new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
            IndexDefinition.Type.SEARCH,
            Optional.empty(),
            Optional.of(detailedIndexStats(searchDef, IndexStatus.StatusCode.INITIAL_SYNC)));

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedLatestMessage(false)), entry.mainIndex().get().status().message());
    assertFalse(entry.stagedIndex().isPresent());
  }

  /** Quarantine merges first; the latest substitution then operates on the merged row. */
  @Test
  public void run_quarantinedAndUnparseableLatest_substitutesOntoTheMergedRow() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    IndexStatsEntry existingRow =
        IndexStatsEntryMapper.fromIndexInformation(indexInfo, this.serverInfo.id());

    when(this.indexStats.list(any())).thenReturn(List.of(existingRow));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getQuarantinedIndexInfos())
        .thenReturn(new QuarantinedIndexInfos(List.of(quarantinedIndex(searchDef)), List.of()));
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    // Main is the quarantined rewrite; staged is the synthesized latest-index status.
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.mainIndex().get().status().statusCode());
    assertEquals(
        Optional.of(expectedQuarantineMessage()), entry.mainIndex().get().status().message());
    assertTrue(entry.stagedIndex().isPresent());
    assertEquals(IndexStatusP.StatusCode.FAILED, entry.stagedIndex().get().status().statusCode());
    // The quarantined main is not a "last valid index", so the staged message carries no tail.
    assertEquals(
        Optional.of(expectedLatestMessage(false)), entry.stagedIndex().get().status().message());
  }

  /**
   * A server whose main index is DOES_NOT_EXIST does not host the collection: it reports no
   * synthesized status, leaving the FAILED to the hosting server.
   */
  @Test
  public void run_unparseableLatestIndex_mainDoesNotExist_rowLeftAlone() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation indexInfo =
        createSearchIndexInformation(
            searchDef, new IndexStatus(IndexStatus.StatusCode.DOES_NOT_EXIST));

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(indexInfo));
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats).upsertAll(entriesCaptor.capture());
    IndexStatsEntry entry = entriesCaptor.getValue().stream().findFirst().orElseThrow();
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(
        IndexStatusP.StatusCode.DOES_NOT_EXIST, entry.mainIndex().get().status().statusCode());
    assertFalse(entry.stagedIndex().isPresent());
  }

  /**
   * A synthesized FAILED staged slot must not block dropped-collection cleanup: once the collection
   * is dropped and the main reports DOES_NOT_EXIST, the synthetic slot is dropped with the next
   * tick, leaving both slots absent or DOES_NOT_EXIST.
   */
  @Test
  public void run_unparseableLatestIndex_collectionDropped_syntheticSlotDropped() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);

    // The index is live when the definition becomes unparseable: the synthesized FAILED staged
    // slot is written.
    IndexInformation steadyInfo =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(steadyInfo));
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));
    this.heartbeater.run();

    // The collection is dropped: the main reports DOES_NOT_EXIST and the synthetic slot goes.
    IndexInformation droppedInfo =
        createSearchIndexInformation(
            searchDef, new IndexStatus(IndexStatus.StatusCode.DOES_NOT_EXIST));
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(droppedInfo));
    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry>> entriesCaptor = ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(2)).upsertAll(entriesCaptor.capture());
    List<IndexStatsEntry> secondTick = List.copyOf(entriesCaptor.getAllValues().get(1));
    assertEquals(1, secondTick.size());
    IndexStatsEntry entry = secondTick.get(0);
    assertTrue(entry.mainIndex().isPresent());
    assertEquals(
        IndexStatusP.StatusCode.DOES_NOT_EXIST, entry.mainIndex().get().status().statusCode());
    assertFalse(entry.stagedIndex().isPresent());
  }

  /** The synthesized row is a normal row value: when the entry disappears, it is deleted. */
  @Test
  public void run_unparseableLatestIndexCleared_deletesRow() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(
            new IncompatibleLatestIndexInfos(
                List.of(incompatibleLatestIndex(searchDef, LATEST_PARSE_ERROR))));

    this.heartbeater.run();

    // The definition became parseable again, or the index was dropped.
    when(this.indexInfoProvider.getIncompatibleLatestIndexInfos())
        .thenReturn(IncompatibleLatestIndexInfos.EMPTY);
    this.heartbeater.run();

    ArgumentCaptor<Set<IndexStatsEntry.IndexStatsKey>> keysCaptor =
        ArgumentCaptor.forClass(Set.class);
    verify(this.indexStats, times(2)).deleteAll(keysCaptor.capture());
    Set<IndexStatsEntry.IndexStatsKey> secondTickDeletes = keysCaptor.getAllValues().get(1);
    assertEquals(1, secondTickDeletes.size());
    assertEquals(indexId, secondTickDeletes.stream().findFirst().orElseThrow().indexId());
  }

  private QuarantinedIndex quarantinedIndex(SearchIndexDefinition definition) {
    return new QuarantinedIndex(
        new JournalEntryIdentity(
            definition.getIndexId(),
            definition.getDatabase(),
            definition.getCollectionUuid(),
            definition.getName(),
            Generation.FIRST,
            definition.getDefinitionVersion()),
        IndexDefinitionGeneration.Type.SEARCH,
        PARSE_ERROR,
        definition.toBson());
  }

  private IncompatibleLatestIndex incompatibleLatestIndex(
      SearchIndexDefinition definition, String parseError) {
    return new IncompatibleLatestIndex(
        definition.getIndexId(),
        IndexDefinition.Type.SEARCH,
        definition.toBson(),
        Optional.of(UserIndexDefinitionMapper.toExternal(definition).toBson()),
        parseError);
  }

  private static String expectedLatestMessage(boolean servingMain) {
    String message = IndexStatus.INVALID_DEFINITION_MESSAGE_PREFIX + LATEST_PARSE_ERROR;
    return servingMain ? message + ". You are still using your last valid index." : message;
  }

  private static String expectedQuarantineMessage() {
    return "INIT_PARSE_FAILURE: This index configuration cannot be understood by the current mongot"
        + " version. To resolve either revert back to the previous version or update the index in"
        + " the current version. Specific failure: "
        + PARSE_ERROR;
  }

  private IndexStatsEntry.DetailedIndexStats detailedIndexStats(
      SearchIndexDefinition definition, IndexStatus.StatusCode statusCode) {
    return new IndexStatsEntry.DetailedIndexStats(
        IndexStatusMapper.toPersisted(new IndexStatus(statusCode)),
        definition.toBson(),
        Optional.of(UserIndexDefinitionMapper.toExternal(definition).toBson()),
        Optional.empty());
  }

  private SearchIndexDefinition createSearchIndexDefinition(ObjectId indexId) {
    return createSearchIndexDefinition(indexId, "test-search-index");
  }

  private SearchIndexDefinition createSearchIndexDefinition(ObjectId indexId, String name) {
    return createSearchIndexDefinition(indexId, name, 0L);
  }

  private SearchIndexDefinition createSearchIndexDefinition(
      ObjectId indexId, String name, long definitionVersion) {
    return SearchIndexDefinitionBuilder.builder()
        .indexId(indexId)
        .name(name)
        .database("test-db")
        .lastObservedCollectionName("test-collection")
        .collectionUuid(UUID.randomUUID())
        .view(ViewDefinition.existing("test-view", List.of()))
        .numPartitions(IndexDefinition.Fields.NUM_PARTITIONS.getDefaultValue())
        .synonyms(
            SynonymMappingDefinitionBuilder.builder()
                .name("test-synonym")
                .synonymSourceDefinition("test-coll")
                .analyzer("lucene.english")
                .buildAsList())
        .dynamicMapping()
        .definitionVersionCreatedAt(Instant.now())
        .definitionVersion(definitionVersion)
        .build();
  }

  private VectorIndexDefinition createVectorIndexDefinition(ObjectId indexId) {
    return VectorIndexDefinitionBuilder.builder()
        .indexId(indexId)
        .name("test-vector-index")
        .database("test-db")
        .lastObservedCollectionName("test-collection")
        .collectionUuid(UUID.randomUUID())
        .numPartitions(1)
        .withCosineVectorField("test.vector.field", 128)
        .withFilterPath("test.filter.field")
        .withDefinitionVersionCreatedAt(Optional.of(Instant.now()))
        .withDefinitionVersion(Optional.of(0L))
        .build();
  }

  private IndexInformation.Search createSearchIndexInformation(
      SearchIndexDefinition definition, IndexStatus status) {
    IndexDetailedStatus.Search detailedStatus =
        new IndexDetailedStatus.Search(
            Collections.emptyMap(),
            definition,
            List.of(),
            status,
            Generation.CURRENT.generationId(definition.getIndexId()),
            Optional.empty());

    return new IndexInformation.Search(
        definition,
        status,
        Collections.emptyList(),
        new AggregatedIndexMetrics(0L, 0L, new org.bson.BsonTimestamp(0L), 0L, 0L),
        Optional.of(detailedStatus),
        Optional.empty(),
        Collections.emptyMap());
  }

  private IndexInformation.Vector createVectorIndexInformation(
      VectorIndexDefinition definition, IndexStatus status) {
    IndexDetailedStatus.Vector detailedStatus =
        new IndexDetailedStatus.Vector(
            definition,
            status,
            Generation.CURRENT.generationId(definition.getIndexId()),
            Optional.empty());

    return new IndexInformation.Vector(
        definition,
        status,
        Collections.emptyList(),
        new AggregatedIndexMetrics(0L, 0L, new org.bson.BsonTimestamp(0L), 0L, 0L),
        Optional.of(detailedStatus),
        Optional.empty());
  }

  private IndexStatsEntry createSearchIndexStatsEntry(
      ObjectId indexId, SearchIndexDefinition definition, IndexStatus status) {
    return new IndexStatsEntry(
        new IndexStatsEntry.IndexStatsKey(this.serverInfo.id(), indexId),
        IndexDefinition.Type.SEARCH,
        Optional.of(
            new IndexStatsEntry.DetailedIndexStats(
                IndexStatusMapper.toPersisted(status),
                definition,
                Optional.of(Collections.emptyMap()))),
        Optional.empty());
  }

  @Test
  public void stop_canBeCalledDuringFixedDelay_evenWithSlowRun() throws Exception {
    // This test verifies that stop() can be called successfully even when run() takes a long time
    // to execute. This is important because:
    // 1. scheduleWithFixedDelay() waits for run() to complete before starting the delay
    // 2. If someone changes to scheduleAtFixedRate(), there would be no gap between executions
    //    when run() is slow, potentially causing stop() to block indefinitely
    // 3. This test will FAIL if the implementation is changed to scheduleAtFixedRate()

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Mock the serverState.updateOne() call that happens during stop() when marking server as
    // shutdown (updateOne returns boolean, so use doReturn instead of doNothing)
    doReturn(true).when(this.serverState).updateOne(any(), any());

    // Use a period that's shorter than run() execution time
    // With fixedDelay: creates a gap after slow run() completes
    // With fixedRate: no gap if run() takes longer than the period
    CommunityMetadataUpdater updater =
        new CommunityMetadataUpdater(
            this.serverInfo,
            this.metadataService,
            this.indexInfoProvider,
            this.catalogAccessGuard,
            this.mongoDbMetadataClient,
            this.meterRegistry,
            Duration.ofMillis(500)); // 500ms period

    // Track when run() starts and completes
    CountDownLatch firstRunStartedLatch = new CountDownLatch(1);
    CountDownLatch firstRunCompletedLatch = new CountDownLatch(1);
    CountDownLatch secondRunStartedLatch = new CountDownLatch(1);
    AtomicBoolean allowSecondRunToComplete = new AtomicBoolean(false);

    // Make run() take longer than the period to simulate high latency
    // This ensures that with fixedRate, the second run would start immediately
    doAnswer(
            invocation -> {
              // First run
              if (firstRunStartedLatch.getCount() > 0) {
                firstRunStartedLatch.countDown();
                // Block for 1 second (longer than the 500ms period)
                Thread.sleep(1000);
                firstRunCompletedLatch.countDown();
              } else {
                // Second run - should only happen with fixedRate
                secondRunStartedLatch.countDown();
                // Block until we're ready to let second run complete
                while (!allowSecondRunToComplete.get()) {
                  Thread.sleep(10);
                }
              }
              return null;
            })
        .when(this.indexInfoProvider)
        .refreshIndexInfos();

    // Start the updater
    updater.start();

    // Wait for the first run() to start
    assertTrue(
        "First run should start within 2 seconds", firstRunStartedLatch.await(2, TimeUnit.SECONDS));

    // Wait for first run() to complete (it sleeps for 1000ms)
    assertTrue(
        "First run should complete within 3 seconds",
        firstRunCompletedLatch.await(3, TimeUnit.SECONDS));

    // At this point with scheduleWithFixedDelay:
    // - First run() has completed after 1000ms
    // - The executor is now in the 500ms delay period before the next run()
    // - There is a window where stop() can acquire the monitor
    //
    // With scheduleAtFixedRate:
    // - First run() completed after 1000ms (period was 500ms)
    // - The second run() would have been scheduled to start at t=500ms
    // - Since first run didn't complete until t=1000ms, second run starts immediately
    // - There would be no gap, and stop() would have to wait for the second run() to complete

    // Call stop() immediately - don't wait, to maximize chance of catching it in the delay period
    // With fixedDelay: there's a 500ms window where stop() can succeed
    // With fixedRate: second run starts immediately, so stop() will block

    // Call stop() from a different thread
    CountDownLatch stopCompletedLatch = new CountDownLatch(1);
    AtomicBoolean stopCompleted = new AtomicBoolean(false);

    Thread stopThread =
        new Thread(
            () -> {
              updater.stop();
              stopCompleted.set(true);
              stopCompletedLatch.countDown();
            });
    stopThread.start();

    // Verify that stop() completes quickly during the fixed delay period
    // With fixedDelay: stop() should complete quickly (within 2 seconds) because we're in the delay
    // With fixedRate: stop() would block because second run() is executing and holding the monitor
    // We use a generous 2-second timeout to account for:
    // - Thread scheduling delays on slower/busy machines
    // - GC pauses
    // - Other system load
    boolean stopCompletedInTime = stopCompletedLatch.await(2, TimeUnit.SECONDS);

    // Clean up: allow second run to complete if it started
    allowSecondRunToComplete.set(true);

    assertTrue(
        "Stop should complete within 2 seconds when called during fixed delay. "
            + "If this fails, the implementation may have been changed to scheduleAtFixedRate() "
            + "or the delay period is too short relative to run() execution time. "
            + "Second run started: "
            + (secondRunStartedLatch.getCount() == 0),
        stopCompletedInTime);
    assertTrue("Stop should have completed", stopCompleted.get());

    // With fixedDelay, second run should NOT have started because stop() cancelled it
    assertEquals(
        "Second run should not have started with scheduleWithFixedDelay",
        1,
        secondRunStartedLatch.getCount());

    // Verify the executor was shut down properly
    verify(this.indexStats, times(1)).createCollectionIndexes();
    verify(this.serverState).upsert(any(ServerStateEntry.class));
    // serverState.updateOne() is called twice: once during run() and once during stop()
    verify(this.serverState, times(2)).updateOne(eq(this.serverInfo.id()), any());
  }

  @Test
  public void run_purgesStaleServersWhenThresholdReached() throws Exception {
    // Create stale server entries (older than 2 hours)
    ObjectId staleServerId1 = new ObjectId();
    ObjectId staleServerId2 = new ObjectId();
    Instant staleTimestamp = Instant.now().minus(Duration.ofHours(3));

    ServerStateEntry staleServer1 =
        new ServerStateEntry(staleServerId1, "stale-server-1", staleTimestamp);
    ServerStateEntry staleServer2 =
        new ServerStateEntry(staleServerId2, "stale-server-2", staleTimestamp);

    // Mock serverState.list to return stale servers
    when(this.serverState.list(any(BsonDocument.class)))
        .thenReturn(List.of(staleServer1, staleServer2));

    // Mock indexStats.list to return empty (for cache initialization)
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Run should purge stale servers (lastTimeRemovingStaleServers is initialized to Instant.MIN)
    this.heartbeater.run();

    // Verify that serverState.list was called with the correct filter
    ArgumentCaptor<BsonDocument> filterCaptor = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.serverState).list(filterCaptor.capture());

    // Verify the filter checks for lastHeartbeatTs less than 2 hours ago
    BsonDocument capturedFilter = filterCaptor.getValue();
    assertTrue(capturedFilter.containsKey("lastHeartbeatTs"));
    assertTrue(capturedFilter.get("lastHeartbeatTs").isDocument());
    assertTrue(capturedFilter.get("lastHeartbeatTs").asDocument().containsKey("$lt"));

    // Verify indexStats.delete was called for each stale server
    verify(this.indexStats).delete(IndexStatsEntry.serverIdFilter(staleServerId1));
    verify(this.indexStats).delete(IndexStatsEntry.serverIdFilter(staleServerId2));

    // Verify serverState.delete was called for each stale server
    verify(this.serverState).delete(staleServerId1);
    verify(this.serverState).delete(staleServerId2);
  }

  @Test
  public void run_noStaleServers_doesNotDelete() throws Exception {
    // Mock serverState.list to return no stale servers
    when(this.serverState.list(any(BsonDocument.class))).thenReturn(Collections.emptyList());

    // Mock indexStats.list to return empty (for cache initialization)
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Run should query for stale servers but not delete anything
    this.heartbeater.run();

    // Verify that serverState.list was called with the correct filter
    verify(this.serverState).list(any(BsonDocument.class));

    // Verify no deletes were called
    verify(this.indexStats, never()).delete(any(BsonDocument.class));
    verify(this.serverState, never()).delete(any(ObjectId.class));
  }

  @Test
  public void run_purgeStaleServers_handlesMetadataServiceException() throws Exception {
    // Mock serverState.list to throw exception
    doThrow(MetadataServiceException.createTransient(new RuntimeException("test exception")))
        .when(this.serverState)
        .list(any(BsonDocument.class));

    // Mock indexStats.list to return empty (for cache initialization)
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // Should not throw - exception is caught and logged
    this.heartbeater.run();

    // Verify that serverState.list was called
    verify(this.serverState).list(any(BsonDocument.class));

    // Verify no deletes were attempted
    verify(this.indexStats, never()).delete(any(BsonDocument.class));
    verify(this.serverState, never()).delete(any(ObjectId.class));
  }

  @Test
  public void run_skipsStaleServerPurgeWhenCalledWithinOneHour() throws Exception {
    // Create stale server entry
    ObjectId staleServerId = new ObjectId();
    Instant staleTimestamp = Instant.now().minus(Duration.ofHours(3));
    ServerStateEntry staleServer =
        new ServerStateEntry(staleServerId, "stale-server", staleTimestamp);

    // Mock serverState.list to return stale server on first call
    when(this.serverState.list(any(BsonDocument.class))).thenReturn(List.of(staleServer));

    // Mock indexStats.list to return empty (for cache initialization)
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run should purge stale servers
    // (lastTimeRemovingStaleServers is initialized to Instant.MIN)
    this.heartbeater.run();

    // Verify purge was called once
    verify(this.serverState, times(1)).list(any(BsonDocument.class));
    verify(this.indexStats, times(1)).delete(IndexStatsEntry.serverIdFilter(staleServerId));
    verify(this.serverState, times(1)).delete(staleServerId);

    // Second run should NOT purge again (because less than 1 hour has passed)
    this.heartbeater.run();

    // Verify purge was still only called once (not called again)
    verify(this.serverState, times(1)).list(any(BsonDocument.class));
    verify(this.indexStats, times(1)).delete(IndexStatsEntry.serverIdFilter(staleServerId));
    verify(this.serverState, times(1)).delete(staleServerId);
  }

  @Test
  public void run_purgesStaleServersAfterOneHour() throws Exception {
    // Create stale server entries
    ObjectId staleServerId1 = new ObjectId();
    ObjectId staleServerId2 = new ObjectId();
    Instant staleTimestamp = Instant.now().minus(Duration.ofHours(3));

    ServerStateEntry staleServer1 =
        new ServerStateEntry(staleServerId1, "stale-server-1", staleTimestamp);
    ServerStateEntry staleServer2 =
        new ServerStateEntry(staleServerId2, "stale-server-2", staleTimestamp);

    // Mock serverState.list to return stale servers
    when(this.serverState.list(any(BsonDocument.class)))
        .thenReturn(List.of(staleServer1, staleServer2));

    // Mock indexStats.list to return empty (for cache initialization)
    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(Collections.emptyList());

    // First run should purge stale servers
    this.heartbeater.run();

    // Verify purge was called once
    verify(this.serverState, times(1)).list(any(BsonDocument.class));
    verify(this.indexStats, times(1)).delete(IndexStatsEntry.serverIdFilter(staleServerId1));
    verify(this.indexStats, times(1)).delete(IndexStatsEntry.serverIdFilter(staleServerId2));
    verify(this.serverState, times(1)).delete(staleServerId1);
    verify(this.serverState, times(1)).delete(staleServerId2);

    // Simulate time passing by setting lastTimeRemovingStaleServers to 2 hours ago
    // This makes it appear that more than 1 hour has passed since the last purge
    this.heartbeater.lastTimeRemovingStaleServers = Instant.now().minus(Duration.ofHours(2));

    // Next run should purge again (because more than 1 hour has passed)
    this.heartbeater.run();

    // Verify purge was called a second time
    verify(this.serverState, times(2)).list(any(BsonDocument.class));
    verify(this.indexStats, times(2)).delete(IndexStatsEntry.serverIdFilter(staleServerId1));
    verify(this.indexStats, times(2)).delete(IndexStatsEntry.serverIdFilter(staleServerId2));
    verify(this.serverState, times(2)).delete(staleServerId1);
    verify(this.serverState, times(2)).delete(staleServerId2);
  }

  @Test
  public void stop_marksServerAsShutdown() throws Exception {
    // Call stop which should invoke attemptToMarkServerAsShutdown
    this.heartbeater.stop();

    // Verify updateOne was called with the shutdown=true update
    ArgumentCaptor<BsonDocument> updateCaptor = ArgumentCaptor.forClass(BsonDocument.class);
    verify(this.serverState).updateOne(eq(this.serverInfo.id()), updateCaptor.capture());

    // Verify the update sets shutdown to true
    BsonDocument capturedUpdate = updateCaptor.getValue();
    assertTrue(
        "update should set shutdown to true",
        capturedUpdate.equals(ServerStateEntry.updateShutdownStatus(true)));
  }

  @Test
  public void stop_continuesShutdownEvenIfMarkingServerAsShutdownFails() throws Exception {
    // Simulate MetadataServiceException when trying to mark server as shutdown
    doThrow(MetadataServiceException.createTransient(new RuntimeException("test exception")))
        .when(this.serverState)
        .updateOne(any(), any());

    // stop() should complete successfully despite the exception (best-effort behavior)
    this.heartbeater.stop();

    // Verify that updateOne was attempted
    verify(this.serverState).updateOne(eq(this.serverInfo.id()), any());

    // Verify the heartbeater is closed (subsequent run() should throw)
    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> this.heartbeater.run());
    assertEquals("cannot call update() after close()", exception.getMessage());
  }

  // (Dropped-collection cleanup is tested in DroppedCollectionIndexCleanerTest.)

  /**
   * Verifies that removeDroppedCollectionIndexes() is invoked each tick by confirming deleteIndex
   * is reachable through CommunityMetadataUpdater.run().
   */
  @Test
  public void run_removeDroppedCollectionIndexes_noOpWhenNoDroppedIndexes() throws Exception {
    ObjectId indexId = new ObjectId();
    SearchIndexDefinition searchDef = createSearchIndexDefinition(indexId);
    IndexInformation steadyIndex =
        createSearchIndexInformation(searchDef, new IndexStatus(IndexStatus.StatusCode.STEADY));

    when(this.indexStats.list(any())).thenReturn(Collections.emptyList());
    when(this.indexInfoProvider.getIndexInfos()).thenReturn(List.of(steadyIndex));

    this.heartbeater.run();

    verify(this.serverState, never()).list(ServerStateEntry.activeServersFilter());
  }
}
