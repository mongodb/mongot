package com.xgen.mongot.server.command.management.aic;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.xgen.mongot.searchenvoy.grpc.SearchEnvoyMetadata;
import com.xgen.mongot.server.command.Command;
import java.util.List;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/**
 * Wraps an AIC index management command to record its latency and outcome in {@link
 * AicCommandMetrics}.
 *
 * <p>The AIC commands report most errors as an {@code {ok: 0}} response instead of throwing, so the
 * outcome is read from the response: {@code ok: 1} is a success, and anything else is a failure
 * tagged with the response's {@code codeName}. A thrown exception is recorded as a failure and
 * rethrown unchanged.
 */
final class InstrumentedAicCommand implements Command {

  @VisibleForTesting static final String UNKNOWN_CODE_NAME = "Unknown";
  @VisibleForTesting static final String EXCEPTION_CODE_NAME = "Exception";

  private final Command delegate;
  private final AicCommandMetrics metrics;

  InstrumentedAicCommand(Command delegate, AicCommandMetrics metrics) {
    this.delegate = delegate;
    this.metrics = metrics;
  }

  @Override
  public String name() {
    return this.delegate.name();
  }

  @Override
  public BsonDocument run() {
    Stopwatch stopwatch = Stopwatch.createStarted();
    BsonDocument response;
    try {
      response = this.delegate.run();
    } catch (RuntimeException e) {
      this.metrics.recordFailure(name(), EXCEPTION_CODE_NAME, stopwatch.elapsed());
      throw e;
    }

    if (isOk(response)) {
      this.metrics.recordSuccess(name(), stopwatch.elapsed());
    } else {
      this.metrics.recordFailure(name(), codeName(response), stopwatch.elapsed());
    }
    return response;
  }

  @Override
  public ExecutionPolicy getExecutionPolicy() {
    return this.delegate.getExecutionPolicy();
  }

  @Override
  public List<Long> getCreatedCursorIds() {
    return this.delegate.getCreatedCursorIds();
  }

  @Override
  public boolean dependOnCursors() {
    return this.delegate.dependOnCursors();
  }

  @Override
  public List<Long> getAddressedCursorIds() {
    return this.delegate.getAddressedCursorIds();
  }

  @Override
  public void handleSearchEnvoyMetadata(SearchEnvoyMetadata searchEnvoyMetadata) {
    this.delegate.handleSearchEnvoyMetadata(searchEnvoyMetadata);
  }

  @Override
  public void handleRouterMaterialized(boolean routerMaterialized) {
    this.delegate.handleRouterMaterialized(routerMaterialized);
  }

  @Override
  public boolean maybeLoadShed() {
    return this.delegate.maybeLoadShed();
  }

  @VisibleForTesting
  Command delegate() {
    return this.delegate;
  }

  private static boolean isOk(BsonDocument response) {
    BsonValue ok = response.get("ok");
    return ok != null && ok.isNumber() && ok.asNumber().doubleValue() == 1;
  }

  private static String codeName(BsonDocument response) {
    BsonValue codeName = response.get("codeName");
    return codeName != null && codeName.isString()
        ? codeName.asString().getValue()
        : UNKNOWN_CODE_NAME;
  }
}
