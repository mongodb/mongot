package com.xgen.mongot.config.provider.community;

import com.xgen.mongot.config.provider.community.CommunityReplicationConfig.InitialSyncConfig.BufferlessInitialSyncConfig;
import com.xgen.mongot.replication.mongodb.initialsync.config.InitialSyncConfig;
import java.util.Optional;

/**
 * Maps the Community {@code replication.initialSync.bufferless} config block to the runtime {@link
 * InitialSyncConfig}.
 *
 * <p>Natural-order scan is enabled by default for community / on-prem; {@link
 * BufferlessInitialSyncConfig#getDefault()} supplies the value when the block is absent, and the
 * config field remains as an opt-out.
 */
public final class InitialSyncConfigMapper {

  private InitialSyncConfigMapper() {}

  public static InitialSyncConfig toInitialSyncConfig(
      Optional<CommunityReplicationConfig> replicationConfig) {
    boolean enableNaturalOrderScan =
        replicationConfig
            .flatMap(CommunityReplicationConfig::initialSyncConfig)
            .flatMap(CommunityReplicationConfig.InitialSyncConfig::bufferlessConfig)
            .orElseGet(BufferlessInitialSyncConfig::getDefault)
            .enableNaturalOrderScan();

    return new InitialSyncConfig(
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.of(enableNaturalOrderScan),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty());
  }
}
