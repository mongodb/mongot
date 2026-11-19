package com.xgen.mongot.replication.mongodb.initialsync.config;

import com.xgen.mongot.util.bson.parser.BsonDocumentBuilder;
import com.xgen.mongot.util.bson.parser.BsonParseException;
import com.xgen.mongot.util.bson.parser.DocumentEncodable;
import com.xgen.mongot.util.bson.parser.DocumentParser;
import com.xgen.mongot.util.bson.parser.Field;
import java.time.Duration;
import java.util.Optional;
import org.bson.BsonDocument;
import org.jetbrains.annotations.TestOnly;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * InitialSyncConfig
 *
 * @param collectionScanTime The amount of time to spend on the collection scan phase.
 * @param changeStreamCatchupTimeout The amount of time to spend trying to catch up to the change
 *     stream.
 * @param changeStreamLagTime The amount of time to lag behind the end of the change stream.
 * @param enableParallelNaturalOrderScan Whether the collection scan may be split into multiple
 *     disjoint {@code $recordId} partitions scanned in parallel. Only takes effect when
 *     natural-order scan is also enabled.
 * @param parallelPartitionCount The number of parallel partitions to use when parallel
 *     natural-order scan is enabled.
 * @param parallelScanMaxConcurrentBatches The maximum number of one index's collection-scan batches
 *     that may be indexed at the same time during a parallel natural-order scan. At 1, they are
 *     indexed one at a time. Above 1, the indexing scheduler also gets room for this many batches
 *     per concurrent initial sync.
 */
public record InitialSyncConfig(
    Duration collectionScanTime,
    Duration changeStreamCatchupTimeout,
    Duration changeStreamLagTime,
    boolean useAggregateCommand,
    boolean enableNaturalOrderScan,
    boolean avoidNaturalOrderScanSyncSourceChangeResync,
    boolean enableParallelNaturalOrderScan,
    int parallelPartitionCount,
    int parallelScanMaxConcurrentBatches)
    implements DocumentEncodable {

  /** Parses InitialSyncConfig from the provided DocumentParser. */
  public static InitialSyncConfig fromOuterBson(DocumentParser parser) throws BsonParseException {
    return parser.getField(Fields.BUFFERLESS_CONFIG).unwrap();
  }

  /**
   * These field definitions are used for ser/des tests, on production values from MMS are parsed in
   * MmsConfig.InitialSyncConfig and passed via the constructor below.
   */
  static class Fields {
    public static final Field.Required<Long> COLLECTION_SCAN_TIME_MS =
        Field.builder("collectionScanTimeMs").longField().mustBePositive().required();

    public static final Field.Required<Long> CHANGE_STREAM_CATCHUP_TIMEOUT_MS =
        Field.builder("changeStreamCatchupTimeoutMs").longField().mustBePositive().required();

    public static final Field.Required<Long> CHANGE_STREAM_LAG_TIME_MS =
        Field.builder("changeStreamLagTimeMs").longField().mustBePositive().required();

    public static final Field.Required<Boolean> USE_AGGREGATE_COMMAND =
        Field.builder("useAggregateCommand").booleanField().required();

    public static final Field.WithDefault<Boolean> ENABLE_NATURAL_ORDER_SCAN =
        Field.builder("enableNaturalOrderScan").booleanField().optional().withDefault(false);

    public static final Field.WithDefault<Boolean>
        AVOID_NATURAL_ORDER_SCAN_SYNC_SOURCE_CHANGE_RESYNC =
            Field.builder("avoidNaturalOrderScanSyncSourceChangeResync")
                .booleanField()
                .optional()
                .withDefault(false);

    public static final Field.WithDefault<Boolean> ENABLE_PARALLEL_NATURAL_ORDER_SCAN =
        Field.builder("enableParallelNaturalOrderScan")
            .booleanField()
            .optional()
            .withDefault(false);

    public static final Field.WithDefault<Integer> PARALLEL_PARTITION_COUNT =
        Field.builder("parallelPartitionCount")
            .intField()
            .mustBePositive()
            .optional()
            .withDefault(DEFAULT_PARALLEL_PARTITION_COUNT);

    public static final Field.WithDefault<Integer> PARALLEL_SCAN_MAX_CONCURRENT_BATCHES =
        Field.builder("parallelScanMaxConcurrentBatches")
            .intField()
            .mustBePositive()
            .optional()
            .withDefault(DEFAULT_PARALLEL_SCAN_MAX_CONCURRENT_BATCHES);

    public static final Field.Required<InitialSyncConfig> BUFFERLESS_CONFIG =
        Field.builder("bufferless")
            .classField(InitialSyncConfig::fromBson, InitialSyncConfig::initialSyncConfigToBson)
            .disallowUnknownFields()
            .required();
  }

  private static final Logger LOG = LoggerFactory.getLogger(InitialSyncConfig.class);

  /** Default collection scan time of 5 minutes. */
  private static final Duration DEFAULT_COLLECTION_SCAN_TIME = Duration.ofMinutes(5);

  /** Default change stream catchup time of 5 minutes. */
  private static final Duration DEFAULT_CHANGE_STREAM_CATCHUP_TIMEOUT = Duration.ofMinutes(5);

  /** Default change stream event max lag time of 1 minute. */
  private static final Duration DEFAULT_CHANGE_STREAM_LAG_TIME = Duration.ofMinutes(1);

  /** Default number of parallel partitions used when parallel natural-order scan is enabled. */
  private static final int DEFAULT_PARALLEL_PARTITION_COUNT = 4;

  /** Default number of one index's collection-scan batches indexed at once. */
  public static final int DEFAULT_PARALLEL_SCAN_MAX_CONCURRENT_BATCHES = 1;

  public static InitialSyncConfig fromBson(DocumentParser parser) throws BsonParseException {
    Duration collectionScanTime =
        Duration.ofMillis(parser.getField(Fields.COLLECTION_SCAN_TIME_MS).unwrap());
    Duration changeStreamCatchupTimeout =
        Duration.ofMillis(parser.getField(Fields.CHANGE_STREAM_CATCHUP_TIMEOUT_MS).unwrap());
    Duration changeStreamLagTime =
        Duration.ofMillis(parser.getField(Fields.CHANGE_STREAM_LAG_TIME_MS).unwrap());
    Boolean useAggregateCommand = parser.getField(Fields.USE_AGGREGATE_COMMAND).unwrap();
    Boolean enableNaturalOrderScan = parser.getField(Fields.ENABLE_NATURAL_ORDER_SCAN).unwrap();
    Boolean avoidNaturalOrderScanSyncSourceChangeResync =
        parser.getField(Fields.AVOID_NATURAL_ORDER_SCAN_SYNC_SOURCE_CHANGE_RESYNC).unwrap();
    Boolean enableParallelNaturalOrderScan =
        parser.getField(Fields.ENABLE_PARALLEL_NATURAL_ORDER_SCAN).unwrap();
    Integer parallelPartitionCount = parser.getField(Fields.PARALLEL_PARTITION_COUNT).unwrap();
    Integer parallelScanMaxConcurrentBatches =
        parser.getField(Fields.PARALLEL_SCAN_MAX_CONCURRENT_BATCHES).unwrap();

    return new InitialSyncConfig(
        Optional.of(collectionScanTime),
        Optional.of(changeStreamCatchupTimeout),
        Optional.of(changeStreamLagTime),
        Optional.of(useAggregateCommand),
        Optional.of(enableNaturalOrderScan),
        Optional.of(avoidNaturalOrderScanSyncSourceChangeResync),
        Optional.of(enableParallelNaturalOrderScan),
        Optional.of(parallelPartitionCount),
        Optional.of(parallelScanMaxConcurrentBatches));
  }

  public InitialSyncConfig() {
    this(
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty());
  }

  @TestOnly
  public InitialSyncConfig(boolean avoidNaturalOrderScanSyncSourceChangeResync) {
    this(
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.empty(),
        Optional.of(avoidNaturalOrderScanSyncSourceChangeResync),
        Optional.empty(),
        Optional.empty(),
        Optional.empty());
  }

  @SuppressWarnings("checkstyle:MissingJavadocMethod")
  public InitialSyncConfig(
      Optional<Duration> collectionScanTime,
      Optional<Duration> changeStreamCatchupTimeout,
      Optional<Duration> changeStreamLagTime,
      Optional<Boolean> useAggregateCommand,
      Optional<Boolean> enableNaturalOrderScan,
      Optional<Boolean> avoidNaturalOrderScanSyncSourceChangeResync,
      Optional<Boolean> enableParallelNaturalOrderScan,
      Optional<Integer> parallelPartitionCount,
      Optional<Integer> parallelScanMaxConcurrentBatches) {
    this(
        collectionScanTime.orElse(setDefault("collectionScanTimeMs", DEFAULT_COLLECTION_SCAN_TIME)),
        changeStreamCatchupTimeout.orElse(
            setDefault("changeStreamCatchupTimeoutMs", DEFAULT_CHANGE_STREAM_CATCHUP_TIMEOUT)),
        changeStreamLagTime.orElse(
            setDefault("changeStreamLagTimeMs", DEFAULT_CHANGE_STREAM_LAG_TIME)),
        useAggregateCommand.orElse(true),
        enableNaturalOrderScan.orElse(false),
        avoidNaturalOrderScanSyncSourceChangeResync.orElse(false),
        enableParallelNaturalOrderScan.orElse(false),
        parallelPartitionCount.orElse(DEFAULT_PARALLEL_PARTITION_COUNT),
        parallelScanMaxConcurrentBatches.orElse(DEFAULT_PARALLEL_SCAN_MAX_CONCURRENT_BATCHES));

    useAggregateCommand.ifPresent(
        value ->
            LOG.atInfo()
                .addKeyValue("useAggregateCommand", value)
                .log(
                    "useAggregateCommand was set to but will be "
                        + "ignored as the option is now always enabled"));

    LOG.info("enableNaturalOrderScan is {}", enableNaturalOrderScan.orElse(false));
    LOG.info(
        "avoidNaturalOrderScanSyncSourceChangeResync is {}",
        avoidNaturalOrderScanSyncSourceChangeResync.orElse(false));
    LOG.info("enableParallelNaturalOrderScan is {}", enableParallelNaturalOrderScan.orElse(false));
    LOG.info(
        "parallelPartitionCount is {}",
        parallelPartitionCount.orElse(DEFAULT_PARALLEL_PARTITION_COUNT));
    LOG.info(
        "parallelScanMaxConcurrentBatches is {}",
        parallelScanMaxConcurrentBatches.orElse(DEFAULT_PARALLEL_SCAN_MAX_CONCURRENT_BATCHES));
  }

  @Override
  public BsonDocument toBson() {
    return BsonDocumentBuilder.builder().field(Fields.BUFFERLESS_CONFIG, this).build();
  }

  public BsonDocument initialSyncConfigToBson() {
    return BsonDocumentBuilder.builder()
        .field(Fields.COLLECTION_SCAN_TIME_MS, this.collectionScanTime.toMillis())
        .field(Fields.CHANGE_STREAM_CATCHUP_TIMEOUT_MS, this.changeStreamCatchupTimeout.toMillis())
        .field(Fields.CHANGE_STREAM_LAG_TIME_MS, this.changeStreamLagTime.toMillis())
        .field(Fields.USE_AGGREGATE_COMMAND, this.useAggregateCommand)
        .field(Fields.ENABLE_NATURAL_ORDER_SCAN, this.enableNaturalOrderScan)
        .field(
            Fields.AVOID_NATURAL_ORDER_SCAN_SYNC_SOURCE_CHANGE_RESYNC,
            this.avoidNaturalOrderScanSyncSourceChangeResync)
        .field(Fields.ENABLE_PARALLEL_NATURAL_ORDER_SCAN, this.enableParallelNaturalOrderScan)
        .field(Fields.PARALLEL_PARTITION_COUNT, this.parallelPartitionCount)
        .field(Fields.PARALLEL_SCAN_MAX_CONCURRENT_BATCHES, this.parallelScanMaxConcurrentBatches)
        .build();
  }

  private static Duration setDefault(String field, Duration duration) {
    LOG.atInfo()
        .addKeyValue("field", field)
        .addKeyValue("defaultMs", duration.toMillis())
        .addKeyValue("defaultMinutes", duration.toMinutes())
        .log("Bufferless initial sync config field not provided, using default.");
    return duration;
  }
}
