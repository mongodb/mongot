package com.xgen.mongot.catalogservice;

import com.google.common.annotations.VisibleForTesting;
import com.mongodb.client.MongoClient;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.util.mongodb.MongoClientBuilder;
import com.xgen.mongot.util.mongodb.SyncSourceConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

public class DefaultMetadataService implements MetadataService {

  private static final String MONGO_CLIENT_DESCRIPTION = "mongot metadata service";

  /** Namespace of the metrics recorded by the metadata collections' {@link MetadataClient}s. */
  @VisibleForTesting static final String METRICS_NAMESPACE = "metadataService";

  private final MongoClient mongoClient;
  private final AuthoritativeIndexCatalog authoritativeIndexCatalog;
  private final IndexStats indexStats;
  private final ServerState serverState;

  @VisibleForTesting
  public DefaultMetadataService(
      MongoClient mongoClient,
      AuthoritativeIndexCatalog authoritativeIndexCatalog,
      IndexStats indexStats,
      ServerState serverState) {
    this.mongoClient = mongoClient;
    this.authoritativeIndexCatalog = authoritativeIndexCatalog;
    this.indexStats = indexStats;
    this.serverState = serverState;
  }

  @Override
  public AuthoritativeIndexCatalog getAuthoritativeIndexCatalog() {
    return this.authoritativeIndexCatalog;
  }

  @Override
  public IndexStats getIndexStats() {
    return this.indexStats;
  }

  @Override
  public ServerState getServerState() {
    return this.serverState;
  }

  @Override
  public void close() {
    this.mongoClient.close();
  }

  @VisibleForTesting
  public static MetadataService createForTesting(MongoClient client, String databaseName) {
    MetricsFactory metricsFactory =
        new MetricsFactory(METRICS_NAMESPACE, new SimpleMeterRegistry());
    return new DefaultMetadataService(
        client,
        DefaultAuthoritativeIndexCatalog.createForTesting(client, databaseName, metricsFactory),
        DefaultIndexStats.createForTesting(client, databaseName, metricsFactory),
        DefaultServerState.createForTesting(client, databaseName, metricsFactory));
  }

  public static MetadataService create(
      SyncSourceConfig syncSourceConfig, MeterRegistry meterRegistry) {

    MongoClient client =
        MongoClientBuilder.buildClusterReadWriteClient(
            syncSourceConfig, MONGO_CLIENT_DESCRIPTION, meterRegistry);
    MetricsFactory metricsFactory = new MetricsFactory(METRICS_NAMESPACE, meterRegistry);

    return new DefaultMetadataService(
        client,
        DefaultAuthoritativeIndexCatalog.create(client, metricsFactory),
        DefaultIndexStats.create(client, metricsFactory),
        DefaultServerState.create(client, metricsFactory));
  }
}
