package com.xgen.mongot.server.command.management.aic;

import com.google.common.annotations.VisibleForTesting;
import com.xgen.mongot.metrics.MetricsFactory;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;

/**
 * Latency and failure metrics for the AIC index management commands, tagged by the command name
 * (createSearchIndexes, updateSearchIndex, dropSearchIndex or listSearchIndexes).
 */
final class AicCommandMetrics {

  @VisibleForTesting static final String NAMESPACE = "indexManagement";
  @VisibleForTesting static final String COMMAND_LATENCY = "commandLatency";
  @VisibleForTesting static final String COMMAND_FAILURES = "commandFailures";
  @VisibleForTesting static final String COMMAND_TAG = "command";
  @VisibleForTesting static final String OUTCOME_TAG = "outcome";
  @VisibleForTesting static final String CODE_NAME_TAG = "codeName";
  @VisibleForTesting static final String SUCCESS = "success";
  @VisibleForTesting static final String FAILED = "failed";

  private final MetricsFactory metricsFactory;

  AicCommandMetrics(MeterRegistry meterRegistry) {
    this.metricsFactory = new MetricsFactory(NAMESPACE, meterRegistry);
  }

  void recordSuccess(String command, Duration elapsed) {
    latency(command, SUCCESS).record(elapsed);
  }

  void recordFailure(String command, String codeName, Duration elapsed) {
    latency(command, FAILED).record(elapsed);
    this.metricsFactory
        .counter(COMMAND_FAILURES, Tags.of(COMMAND_TAG, command, CODE_NAME_TAG, codeName))
        .increment();
  }

  private Timer latency(String command, String outcome) {
    return this.metricsFactory.timer(
        COMMAND_LATENCY, Tags.of(COMMAND_TAG, command, OUTCOME_TAG, outcome));
  }
}
