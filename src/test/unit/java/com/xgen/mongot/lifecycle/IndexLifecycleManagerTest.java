package com.xgen.mongot.lifecycle;

import static com.xgen.mongot.util.FunctionalUtils.nopConsumer;
import static com.xgen.testing.mongot.mock.index.IndexFactory.mockIndexFactory;
import static com.xgen.testing.mongot.mock.index.IndexGeneration.mockIndexGeneration;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.errorprone.annotations.Var;
import com.xgen.mongot.blobstore.BlobstoreException;
import com.xgen.mongot.catalog.InitializedIndexCatalog;
import com.xgen.mongot.index.IndexFactory;
import com.xgen.mongot.index.IndexGeneration;
import com.xgen.mongot.index.InitializedIndex;
import com.xgen.mongot.index.blobstore.BlobstoreSnapshotterManager;
import com.xgen.mongot.index.blobstore.IndexBlobstoreSnapshotter;
import com.xgen.mongot.index.status.IndexStatus;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.replication.ReplicationManager;
import com.xgen.mongot.replication.mongodb.MongoDbReplicationManager;
import com.xgen.testing.mongot.index.definition.VectorIndexDefinitionBuilder;
import com.xgen.testing.mongot.mock.index.SearchIndex;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.bson.types.ObjectId;
import org.junit.Test;

public class IndexLifecycleManagerTest {
  static final Executor EXECUTOR = Executors.newFixedThreadPool(3);
  static final Duration TEST_PRECONDITION_RETRY_DELAY = Duration.ofMillis(10);

  static class Mocks {
    IndexLifecycleManager indexLifecycleManager;
    ReplicationManager replicationManager;
    DefaultLifecycleManager.ReplicationManagerWrapper replicationManagerWrapper;
    IndexGeneration indexGeneration;
    InitializedIndexCatalog initializedIndexCatalog;
    IndexFactory indexFactory;
    BlobstoreSnapshotterManager snapshotterManager;
    IndexLifecycleManager.Metrics metrics;

    public Mocks(
        ReplicationManager replicationManager,
        DefaultLifecycleManager.ReplicationManagerWrapper replicationManagerWrapper,
        IndexFactory indexFactory,
        BlobstoreSnapshotterManager snapshotterManager,
        IndexGeneration indexGeneration,
        InitializedIndexCatalog initializedIndexCatalog,
        IndexLifecycleManager.Metrics metrics,
        IndexLifecycleManager indexLifecycleManager) {
      this.replicationManager = replicationManager;
      this.replicationManagerWrapper = replicationManagerWrapper;
      this.indexGeneration = indexGeneration;
      this.initializedIndexCatalog = initializedIndexCatalog;
      this.indexFactory = indexFactory;
      this.metrics = metrics;
      this.indexLifecycleManager = indexLifecycleManager;
      this.snapshotterManager = snapshotterManager;
    }

    static Mocks create() {
      return create(true);
    }

    static Mocks create(boolean startLifecycle) {
      try {
        return create(startLifecycle, mockIndexGeneration(new ObjectId()));
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }

    static Mocks create(boolean startLifecycle, IndexGeneration indexGeneration) {
      ReplicationManager replicationManager = mock(MongoDbReplicationManager.class);
      var replicationManagerWrapper =
          new DefaultLifecycleManager.ReplicationManagerWrapper(replicationManager);
      AtomicReference<IndexStatus> statusForCreatedIndexes =
          new AtomicReference<>(IndexStatus.steady());
      MetricsFactory metricsFactory = new MetricsFactory("test", new SimpleMeterRegistry());

      try {
        InitializedIndexCatalog initializedIndexCatalog = new InitializedIndexCatalog();
        IndexFactory indexFactory = mockIndexFactory(nopConsumer(), statusForCreatedIndexes::get);
        IndexLifecycleManager.Metrics metrics =
            IndexLifecycleManager.Metrics.create(metricsFactory);
        BlobstoreSnapshotterManager snapshotterManager = mock(BlobstoreSnapshotterManager.class);
        IndexLifecycleManager lifecycleManager =
            startLifecycle
                ? IndexLifecycleManager.create(
                    replicationManagerWrapper,
                    indexGeneration,
                    initializedIndexCatalog,
                    indexFactory,
                    Optional.of(snapshotterManager),
                    EXECUTOR,
                    EXECUTOR,
                    EXECUTOR,
                    metrics)
                : spy(
                    new IndexLifecycleManager(
                        replicationManagerWrapper,
                        indexGeneration,
                        initializedIndexCatalog,
                        indexFactory,
                        Optional.of(snapshotterManager),
                        true,
                        metrics,
                        TEST_PRECONDITION_RETRY_DELAY));
        return new Mocks(
            replicationManager,
            replicationManagerWrapper,
            indexFactory,
            snapshotterManager,
            indexGeneration,
            initializedIndexCatalog,
            metrics,
            lifecycleManager);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  public void testCreation() throws IOException {
    Mocks mocks = Mocks.create();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    try (InitializedIndex initializedIndex =
        mocks
            .initializedIndexCatalog
            .getIndex(mocks.indexGeneration.getGenerationId())
            .orElseThrow()) {
      assertEquals(IndexStatus.StatusCode.STEADY, initializedIndex.getStatus().getStatusCode());
    }
  }

  @Test
  public void testStuckInInitialization() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .when(mocks.indexLifecycleManager)
        .initialize();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    Thread.sleep(100);
    assertEquals(IndexLifecycleManager.State.NOT_STARTED, mocks.indexLifecycleManager.getState());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    countDownLatch.countDown();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testStuckBeforeReplicationStart() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .when(mocks.indexLifecycleManager)
        .startReplication();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    Thread.sleep(100);
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    countDownLatch.countDown();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testReplicationRestart() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    IndexBlobstoreSnapshotter snapshotter = mock(IndexBlobstoreSnapshotter.class);
    when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
        .thenAnswer(x -> Optional.of(snapshotter));

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.replicationManager, times(1)).add(any());

    mocks.replicationManagerWrapper.setReplicationEnabled(false);
    assertEquals(IndexLifecycleManager.State.RUNNING, mocks.indexLifecycleManager.getState());
    mocks.replicationManagerWrapper.setReplicationEnabled(true);
    mocks.indexLifecycleManager.startReplication();
    assertEquals(IndexLifecycleManager.State.RUNNING, mocks.indexLifecycleManager.getState());
    verify(mocks.replicationManager, times(2)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, timeout(10000)).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testReplicationRestartBeforeInitializing() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    IndexBlobstoreSnapshotter snapshotter = mock(IndexBlobstoreSnapshotter.class);
    when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
        .thenAnswer(x -> Optional.of(snapshotter));

    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .when(mocks.indexLifecycleManager)
        .initialize();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    mocks.replicationManagerWrapper.setReplicationEnabled(false);
    assertEquals(IndexLifecycleManager.State.NOT_STARTED, mocks.indexLifecycleManager.getState());
    countDownLatch.countDown();
    Thread.sleep(100);
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    mocks.replicationManagerWrapper.setReplicationEnabled(true);
    mocks.indexLifecycleManager.startReplication();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));

    verify(mocks.replicationManager, atLeast(1)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, timeout(10000)).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testReplicationRestartBeforeReplicating() throws InterruptedException {
    Mocks mocks = Mocks.create(false);

    mocks.replicationManagerWrapper.setReplicationEnabled(false);
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    Thread.sleep(100);
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    mocks.replicationManagerWrapper.setReplicationEnabled(true);
    mocks.indexLifecycleManager.startReplication();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.replicationManager, atLeast(1)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testReplicationRestartWhileReplicating() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .doCallRealMethod()
        .when(mocks.indexLifecycleManager)
        .startReplication();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    mocks.replicationManagerWrapper.setReplicationEnabled(false);

    assertEquals(IndexLifecycleManager.State.INITIALIZED, mocks.indexLifecycleManager.getState());
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    countDownLatch.countDown();
    Thread.sleep(50);
    assertEquals(IndexLifecycleManager.State.INITIALIZED, mocks.indexLifecycleManager.getState());
    verify(mocks.replicationManager, timeout(100).times(0)).add(any());
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    mocks.replicationManagerWrapper.setReplicationEnabled(true);
    mocks.indexLifecycleManager.startReplication();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.replicationManager, times(1)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
  }

  @Test
  public void testDrop() {
    Mocks mocks = Mocks.create(false);
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    mocks.indexLifecycleManager.drop();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED));

    verify(mocks.replicationManager, times(1)).dropIndex(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
  }

  @Test
  public void startLifecycle_snapshotterAbsent_initializesAndReplicatesWithoutFcis() {
    Mocks mocks = Mocks.create(false);
    when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
        .thenReturn(Optional.empty());

    mocks.indexLifecycleManager.startLifecycle(Runnable::run, Runnable::run, Runnable::run);

    assertEquals(IndexLifecycleManager.State.RUNNING, mocks.indexLifecycleManager.getState());
    assertTrue(
        mocks
            .initializedIndexCatalog
            .getIndex(mocks.indexGeneration.getGenerationId())
            .isPresent());
    verify(mocks.snapshotterManager).add(mocks.indexGeneration);
    verify(mocks.replicationManager).add(mocks.indexGeneration);
    verify(mocks.snapshotterManager, never()).scheduleUpload(any());
    assertEquals(0, mocks.metrics.failedDownloadIndexes.count(), 0);
  }

  @Test
  public void testBlobstoreSnapshotter() throws BlobstoreException {
    {
      Mocks mocks = Mocks.create(false);
      mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
      verify(mocks.snapshotterManager, timeout(10000)).add(mocks.indexGeneration);
      verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
    }
    {
      Mocks mocks = Mocks.create(false);
      IndexBlobstoreSnapshotter snapshotter = mock(IndexBlobstoreSnapshotter.class);
      when(snapshotter.shouldDownloadIndex()).thenReturn(false);
      when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
          .thenAnswer(x -> Optional.of(snapshotter));

      mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
      verify(mocks.snapshotterManager, timeout(10000)).add(mocks.indexGeneration);
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING);
      verify(snapshotter, never()).downloadIndex();
    }
    {
      Mocks mocks = Mocks.create(false);
      IndexBlobstoreSnapshotter snapshotter = mock(IndexBlobstoreSnapshotter.class);
      when(snapshotter.shouldDownloadIndex()).thenReturn(true);
      when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
          .thenAnswer(x -> Optional.of(snapshotter));
      CountDownLatch latch = new CountDownLatch(1);
      doAnswer(
              x -> {
                latch.await();
                return null;
              })
          .when(snapshotter)
          .downloadIndex();

      mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DOWNLOADING);
      latch.countDown();
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING);
      verify(snapshotter).downloadIndex();
      verify(mocks.snapshotterManager, timeout(10000)).scheduleUpload(mocks.indexGeneration);
    }
    {
      Mocks mocks = Mocks.create(false);
      IndexBlobstoreSnapshotter snapshotter = mock(IndexBlobstoreSnapshotter.class);
      when(snapshotter.shouldDownloadIndex()).thenReturn(true);
      when(mocks.snapshotterManager.get(mocks.indexGeneration.getGenerationId()))
          .thenAnswer(x -> Optional.of(snapshotter));
      doThrow(new BlobstoreException("Test exception") {}).when(snapshotter).downloadIndex();

      mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING);
      verify(snapshotter).downloadIndex();
      assertEquals(1, mocks.metrics.failedDownloadIndexes.count(), 0);
    }
  }

  @Test
  public void testDropBeforeInitializing() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .doCallRealMethod()
        .when(mocks.indexLifecycleManager)
        .initialize();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    mocks.indexLifecycleManager.drop();
    assertEquals(IndexLifecycleManager.State.DROPPED, mocks.indexLifecycleManager.getState());

    countDownLatch.countDown();
    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    assertEquals(IndexLifecycleManager.State.DROPPED, mocks.indexLifecycleManager.getState());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
  }

  @Test
  public void testDropBeforeReplicating() throws IOException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .doCallRealMethod()
        .when(mocks.indexLifecycleManager)
        .startReplication();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    mocks.indexLifecycleManager.drop();
    countDownLatch.countDown();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED));
    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
  }

  @Test
  public void testDropWhileReplicationShutdown() throws InterruptedException {
    Mocks mocks = Mocks.create(false);
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    // Drop index while replication shutdown.
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    mocks.replicationManagerWrapper.setReplicationEnabled(false);
    mocks.indexLifecycleManager.drop();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    mocks.replicationManagerWrapper.setReplicationEnabled(true);
    mocks.indexLifecycleManager.startReplication();
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    verify(mocks.replicationManager, times(1)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
  }

  @Test
  public void testDropAfterReplicationRestart() throws InterruptedException {
    Mocks mocks = Mocks.create(false);

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    mocks.replicationManagerWrapper.setReplicationEnabled(false);
    mocks.indexLifecycleManager.drop();
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED));
    mocks.indexLifecycleManager.startReplication();
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    verify(mocks.replicationManager, times(1)).add(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
  }

  @Test
  public void testShutdownBeforeReplicating() throws IOException {
    Mocks mocks = Mocks.create(false);
    CountDownLatch countDownLatch = new CountDownLatch(1);

    doAnswer(
            x -> {
              countDownLatch.await();
              x.callRealMethod();
              return null;
            })
        .doCallRealMethod()
        .when(mocks.indexLifecycleManager)
        .startReplication();
    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.INITIALIZED));
    assertEquals(1, mocks.metrics.indexesInInitializedState.get());
    mocks.indexLifecycleManager.shutdown();
    countDownLatch.countDown();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.SHUTDOWN));
    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, never()).dropIndex(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.indexGeneration.getIndex(), never()).drop();
  }

  @Test
  public void testInitializeIndexFailed() throws IOException {
    Mocks mocks = Mocks.create(false);
    doThrow(IOException.class).when(mocks.indexFactory).getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.SHUTDOWN);
    assertEquals(
        IndexStatus.StatusCode.FAILED,
        mocks.indexGeneration.getIndex().getStatus().getStatusCode());
    assertEquals(
        IndexStatus.Reason.INITIALIZATION_FAILED,
        mocks.indexGeneration.getIndex().getStatus().getReason().orElseThrow());
    assertEquals(1.0, mocks.metrics.failedInitializationIndexes.count(), 0.1);
    assertEquals(0, mocks.metrics.failedDropIndexes.count(), 0.1);
    verify(mocks.snapshotterManager).add(mocks.indexGeneration);
    verify(mocks.snapshotterManager, never()).scheduleUpload(mocks.indexGeneration);
    verify(mocks.replicationManager, never()).dropIndex(any());
  }

  @Test
  public void drop_whileInitializing_directoryAlreadyDeleted_isNotAFailedDrop() throws Exception {
    Mocks mocks = Mocks.create(false);
    CountDownLatch initializedIndexCreated = new CountDownLatch(1);
    CountDownLatch blockInitializeCompletion = new CountDownLatch(1);
    InitializedIndex initializedIndex = SearchIndex.mockInitializedIndex(mocks.indexGeneration);
    doThrow(new NoSuchFileException("index")).when(initializedIndex).close();
    doAnswer(
            x -> {
              initializedIndexCreated.countDown();
              blockInitializeCompletion.await();
              return initializedIndex;
            })
        .when(mocks.indexFactory)
        .getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    initializedIndexCreated.await();
    mocks.indexLifecycleManager.drop();
    blockInitializeCompletion.countDown();

    verify(initializedIndex, timeout(5000)).close();
    // The catch runs under the manager's lock; taking it waits for the catch to finish.
    synchronized (mocks.indexLifecycleManager) {
      assertEquals(0, mocks.metrics.failedDropIndexes.count(), 0.1);
    }
    verify(initializedIndex, never()).drop();
  }

  @Test
  public void drop_whileInitializing_otherCloseFailure_isAFailedDrop() throws Exception {
    Mocks mocks = Mocks.create(false);
    CountDownLatch initializedIndexCreated = new CountDownLatch(1);
    CountDownLatch blockInitializeCompletion = new CountDownLatch(1);
    InitializedIndex initializedIndex = SearchIndex.mockInitializedIndex(mocks.indexGeneration);
    doThrow(new IOException("disk error")).when(initializedIndex).close();
    doAnswer(
            x -> {
              initializedIndexCreated.countDown();
              blockInitializeCompletion.await();
              return initializedIndex;
            })
        .when(mocks.indexFactory)
        .getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    initializedIndexCreated.await();
    mocks.indexLifecycleManager.drop();
    blockInitializeCompletion.countDown();

    verify(initializedIndex, timeout(5000)).close();
    synchronized (mocks.indexLifecycleManager) {
      assertEquals(1, mocks.metrics.failedDropIndexes.count(), 0.1);
    }
  }

  @Test
  public void testInitializeIndexFailedAfterDrop() throws Exception {
    Mocks mocks = Mocks.create(false);
    CountDownLatch blockInitializeCompletion = new CountDownLatch(1);
    CountDownLatch initializeCalled = new CountDownLatch(1);
    doAnswer(
            x -> {
              initializeCalled.countDown();
              blockInitializeCompletion.await();
              throw new RuntimeException("test");
            })
        .when(mocks.indexFactory)
        .getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    initializeCalled.await();
    mocks.indexLifecycleManager.drop();
    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    verify(mocks.indexGeneration.getIndex(), never()).drop();
    blockInitializeCompletion.countDown();
    waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED);

    assertNotEquals(
        IndexStatus.StatusCode.FAILED,
        mocks.indexGeneration.getIndex().getStatus().getStatusCode());
    assertEquals(
        Optional.of(IndexStatus.Reason.INDEX_DROPPED),
        mocks.indexGeneration.getIndex().getStatus().getReason());
    assertEquals(0.0, mocks.metrics.failedInitializationIndexes.count(), 0.1);
    assertEquals(0, mocks.metrics.failedDropIndexes.count(), 0.1);

    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, times(1)).dropIndex(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.indexGeneration.getIndex(), timeout(5000).times(1)).drop();
  }

  @Test
  public void testInitializeIndexFailedAfterShutdown() throws Exception {
    Mocks mocks = Mocks.create(false);
    CountDownLatch blockInitializeCompletion = new CountDownLatch(1);
    CountDownLatch initializeCalled = new CountDownLatch(1);
    doAnswer(
            x -> {
              initializeCalled.countDown();
              blockInitializeCompletion.await();
              throw new RuntimeException();
            })
        .when(mocks.indexFactory)
        .getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    initializeCalled.await();
    mocks.indexLifecycleManager.shutdown();
    blockInitializeCompletion.countDown();
    waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.SHUTDOWN);

    assertNotEquals(
        IndexStatus.StatusCode.FAILED,
        mocks.indexGeneration.getIndex().getStatus().getStatusCode());
    assertEquals(Optional.empty(), mocks.indexGeneration.getIndex().getStatus().getReason());
    assertEquals(0.0, mocks.metrics.failedInitializationIndexes.count(), 0.1);
    assertEquals(0, mocks.metrics.failedDropIndexes.count(), 0.1);

    verify(mocks.replicationManager, never()).add(any());
    verify(mocks.replicationManager, never()).dropIndex(any());
    assertEquals(0, mocks.metrics.indexesInInitializedState.get());
    verify(mocks.indexGeneration.getIndex(), never()).drop();
  }

  @Test
  public void testInitializeIndexFailedAndDropFailed() throws IOException, InterruptedException {
    Mocks mocks = Mocks.create(false);
    doThrow(IOException.class).when(mocks.indexFactory).getInitializedIndex(any(), any(), any());
    doThrow(IOException.class).when(mocks.indexGeneration.getIndex()).drop();
    CountDownLatch initializeCalled = new CountDownLatch(1);
    CountDownLatch blockInitializeCompletion = new CountDownLatch(1);
    doAnswer(
            x -> {
              initializeCalled.countDown();
              blockInitializeCompletion.await();
              throw new RuntimeException("test");
            })
        .when(mocks.indexFactory)
        .getInitializedIndex(any(), any(), any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);
    initializeCalled.await();
    mocks.indexLifecycleManager.drop();
    blockInitializeCompletion.countDown();
    waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.DROPPED);
    assertEquals(
        IndexStatus.StatusCode.DOES_NOT_EXIST,
        mocks.indexGeneration.getIndex().getStatus().getStatusCode());
    assertEquals(0.0, mocks.metrics.failedInitializationIndexes.count(), 0.1);
    assertEquals(1.0, mocks.metrics.failedDropIndexes.count(), 0.1);
  }

  @Test
  public void testMultipleInitializeIndexFailures() throws IOException {
    ExecutorService executorService = Executors.newFixedThreadPool(1);
    // Start multiple indexes on same executor.
    {
      Mocks mocks = Mocks.create(false);
      doThrow(IOException.class).when(mocks.indexFactory).getInitializedIndex(any(), any(), any());
      mocks.indexLifecycleManager.startLifecycle(executorService, executorService, executorService);
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.SHUTDOWN);
      assertEquals(
          IndexStatus.StatusCode.FAILED,
          mocks.indexGeneration.getIndex().getStatus().getStatusCode());
      assertEquals(
          IndexStatus.Reason.INITIALIZATION_FAILED,
          mocks.indexGeneration.getIndex().getStatus().getReason().orElseThrow());
    }
    {
      Mocks mocks = Mocks.create(false);
      doThrow(IOException.class).when(mocks.indexFactory).getInitializedIndex(any(), any(), any());
      mocks.indexLifecycleManager.startLifecycle(executorService, executorService, executorService);
      waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.SHUTDOWN);
      assertEquals(
          IndexStatus.StatusCode.FAILED,
          mocks.indexGeneration.getIndex().getStatus().getStatusCode());
      assertEquals(
          IndexStatus.Reason.INITIALIZATION_FAILED,
          mocks.indexGeneration.getIndex().getStatus().getReason().orElseThrow());
      assertEquals(1.0, mocks.metrics.failedInitializationIndexes.count(), 0.1);
    }
    {
      Mocks mocks = Mocks.create(false);
      mocks.indexLifecycleManager.startLifecycle(executorService, executorService, executorService);
      assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
      try (InitializedIndex initializedIndex =
          mocks
              .initializedIndexCatalog
              .getIndex(mocks.indexGeneration.getGenerationId())
              .orElseThrow()) {
        assertEquals(IndexStatus.StatusCode.STEADY, initializedIndex.getStatus().getStatusCode());
      }
    }
  }

  @Test
  public void startLifecycle_preconditionMet_checksOnceAndInitializes() {
    Mocks mocks = Mocks.create(false);

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.indexFactory, times(1)).isReadyToInitialize(any());
  }

  @Test
  public void startLifecycle_slowPreconditionCheck_doesNotBlockCaller() throws Exception {
    Mocks mocks = Mocks.create(false);
    CountDownLatch checkStarted = new CountDownLatch(1);
    CountDownLatch releaseCheck = new CountDownLatch(1);
    doAnswer(
            x -> {
              checkStarted.countDown();
              releaseCheck.await();
              return true;
            })
        .when(mocks.indexFactory)
        .isReadyToInitialize(any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(checkStarted.await(5, TimeUnit.SECONDS));
    assertEquals(IndexLifecycleManager.State.NOT_STARTED, mocks.indexLifecycleManager.getState());
    releaseCheck.countDown();
    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
  }

  @Test
  public void startLifecycle_preconditionUnmet_retriesUntilMetThenInitializes() throws Exception {
    Mocks mocks = Mocks.create(false, customVectorEngineIndexGeneration());
    AtomicBoolean ready = new AtomicBoolean(false);
    doAnswer(x -> ready.get()).when(mocks.indexFactory).isReadyToInitialize(any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    verify(mocks.indexFactory, timeout(5000).atLeast(3)).isReadyToInitialize(any());
    assertEquals(IndexLifecycleManager.State.NOT_STARTED, mocks.indexLifecycleManager.getState());
    verify(mocks.indexFactory, never()).getInitializedIndex(any(), any(), any());

    ready.set(true);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.replicationManager).add(mocks.indexGeneration);
  }

  @Test
  public void startLifecycle_preconditionCheckThrows_retries() throws Exception {
    Mocks mocks = Mocks.create(false, customVectorEngineIndexGeneration());
    doThrow(new RuntimeException("transient"))
        .doReturn(true)
        .when(mocks.indexFactory)
        .isReadyToInitialize(any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.indexFactory, times(2)).isReadyToInitialize(any());
  }

  @Test
  public void startLifecycle_preconditionCheckThrowsError_retries() throws Exception {
    Mocks mocks = Mocks.create(false, customVectorEngineIndexGeneration());
    doThrow(new LinkageError("transient"))
        .doReturn(true)
        .when(mocks.indexFactory)
        .isReadyToInitialize(any());

    mocks.indexLifecycleManager.startLifecycle(EXECUTOR, EXECUTOR, EXECUTOR);

    assertTrue(waitForState(mocks.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
    verify(mocks.indexFactory, times(2)).isReadyToInitialize(any());
  }

  @Test
  public void startLifecycle_preconditionUnmet_doesNotBlockOtherIndexes() throws Exception {
    ExecutorService singleThreadExecutor = Executors.newSingleThreadExecutor();
    Mocks waiting = Mocks.create(false, customVectorEngineIndexGeneration());
    doReturn(false).when(waiting.indexFactory).isReadyToInitialize(any());
    Mocks other = Mocks.create(false);

    try {
      waiting.indexLifecycleManager.startLifecycle(
          singleThreadExecutor, singleThreadExecutor, singleThreadExecutor);
      verify(waiting.indexFactory, timeout(5000).atLeastOnce()).isReadyToInitialize(any());
      other.indexLifecycleManager.startLifecycle(
          singleThreadExecutor, singleThreadExecutor, singleThreadExecutor);

      assertTrue(waitForState(other.indexLifecycleManager, IndexLifecycleManager.State.RUNNING));
      assertEquals(
          IndexLifecycleManager.State.NOT_STARTED, waiting.indexLifecycleManager.getState());
    } finally {
      singleThreadExecutor.shutdownNow();
    }
  }

  @Test
  public void drop_duringPreconditionCheckThatPasses_neverInitializes() throws Exception {
    ExecutorService initExecutor = Executors.newSingleThreadExecutor();
    Mocks mocks = Mocks.create(false, customVectorEngineIndexGeneration());
    CountDownLatch dropped = new CountDownLatch(1);
    doReturn(false)
        .doAnswer(
            x -> {
              mocks.indexLifecycleManager.drop();
              dropped.countDown();
              return true;
            })
        .when(mocks.indexFactory)
        .isReadyToInitialize(any());

    try {
      mocks.indexLifecycleManager.startLifecycle(initExecutor, EXECUTOR, EXECUTOR);
      assertTrue(dropped.await(5, TimeUnit.SECONDS));
      awaitTasksEnqueuedByCurrentTask(initExecutor);

      verify(mocks.indexFactory, never()).getInitializedIndex(any(), any(), any());
      assertEquals(IndexLifecycleManager.State.DROPPED, mocks.indexLifecycleManager.getState());
      verify(mocks.replicationManager, never()).add(any());
      verify(mocks.replicationManager).dropIndex(mocks.indexGeneration.getGenerationId());
    } finally {
      initExecutor.shutdownNow();
    }
  }

  @Test
  public void shutdown_duringPreconditionCheckThatPasses_neverInitializes() throws Exception {
    ExecutorService initExecutor = Executors.newSingleThreadExecutor();
    Mocks mocks = Mocks.create(false, customVectorEngineIndexGeneration());
    CountDownLatch shutDown = new CountDownLatch(1);
    doReturn(false)
        .doAnswer(
            x -> {
              mocks.indexLifecycleManager.shutdown();
              shutDown.countDown();
              return true;
            })
        .when(mocks.indexFactory)
        .isReadyToInitialize(any());

    try {
      mocks.indexLifecycleManager.startLifecycle(initExecutor, EXECUTOR, EXECUTOR);
      assertTrue(shutDown.await(5, TimeUnit.SECONDS));
      awaitTasksEnqueuedByCurrentTask(initExecutor);

      verify(mocks.indexFactory, never()).getInitializedIndex(any(), any(), any());
      assertEquals(IndexLifecycleManager.State.SHUTDOWN, mocks.indexLifecycleManager.getState());
      verify(mocks.replicationManager, never()).add(any());
    } finally {
      initExecutor.shutdownNow();
    }
  }

  /**
   * Waits for the task running on single-threaded {@code executor} to finish, then for any task it
   * enqueued before finishing.
   */
  private static void awaitTasksEnqueuedByCurrentTask(ExecutorService executor) throws Exception {
    executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
    executor.submit(() -> {}).get(5, TimeUnit.SECONDS);
  }

  private static IndexGeneration customVectorEngineIndexGeneration() throws Exception {
    return mockIndexGeneration(
        VectorIndexDefinitionBuilder.builder()
            .indexId(new ObjectId())
            .withCustomEngineVectorField("vector", 3)
            .build());
  }

  // Wait up to 1 minute for the actual state to match the desired state.
  boolean waitForState(
      IndexLifecycleManager indexLifecycleManager, IndexLifecycleManager.State state) {
    try {
      int maxAttempts = 600;
      @Var int attemptCount = 0;
      while (attemptCount < maxAttempts) {
        if (indexLifecycleManager.getState() == state) {
          Thread.sleep(100);
          return true;
        } else {
          Thread.sleep(100);
          attemptCount += 1;
        }
      }
    } catch (InterruptedException e) {
      fail();
    }
    return false;
  }
}
