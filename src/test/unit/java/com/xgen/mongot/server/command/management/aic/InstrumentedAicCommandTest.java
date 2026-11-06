package com.xgen.mongot.server.command.management.aic;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.xgen.mongot.server.command.Command;
import com.xgen.mongot.server.message.MessageUtils;
import com.xgen.mongot.util.mongodb.Errors;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.function.Supplier;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.junit.Test;

public class InstrumentedAicCommandTest {

  private static final String COMMAND_NAME = "dropSearchIndex";
  private static final String LATENCY_METRIC =
      AicCommandMetrics.NAMESPACE + "." + AicCommandMetrics.COMMAND_LATENCY;
  private static final String FAILURES_METRIC =
      AicCommandMetrics.NAMESPACE + "." + AicCommandMetrics.COMMAND_FAILURES;

  @Test
  public void run_okResponse_recordsSuccessAndReturnsResponseUnchanged() {
    var registry = new SimpleMeterRegistry();
    BsonDocument ok = new BsonDocument("ok", new BsonInt32(1));
    var command =
        new InstrumentedAicCommand(new FakeCommand(() -> ok), new AicCommandMetrics(registry));

    BsonDocument response = command.run();

    assertThat(response).isSameInstanceAs(ok);
    assertThat(latency(registry, AicCommandMetrics.SUCCESS).count()).isEqualTo(1);
    assertThat(
            registry
                .find(LATENCY_METRIC)
                .tag(AicCommandMetrics.OUTCOME_TAG, AicCommandMetrics.FAILED)
                .timer())
        .isNull();
    assertThat(registry.find(FAILURES_METRIC).counter()).isNull();
  }

  @Test
  public void run_errorResponseWithCodeName_recordsFailureWithThatCodeName() {
    var registry = new SimpleMeterRegistry();
    BsonDocument error = MessageUtils.createError(Errors.INDEX_NOT_FOUND, "no such index");
    var command =
        new InstrumentedAicCommand(new FakeCommand(() -> error), new AicCommandMetrics(registry));

    BsonDocument response = command.run();

    assertThat(response).isSameInstanceAs(error);
    assertThat(latency(registry, AicCommandMetrics.FAILED).count()).isEqualTo(1);
    assertThat(failures(registry, "IndexNotFound").count()).isEqualTo(1);
  }

  @Test
  public void run_errorResponseWithoutCodeName_recordsUnknownCodeName() {
    var registry = new SimpleMeterRegistry();
    var command =
        new InstrumentedAicCommand(
            new FakeCommand(() -> MessageUtils.createErrorBody("unknown error")),
            new AicCommandMetrics(registry));

    command.run();

    assertThat(failures(registry, InstrumentedAicCommand.UNKNOWN_CODE_NAME).count()).isEqualTo(1);
  }

  @Test
  public void run_okZero_recordsFailure() {
    var registry = new SimpleMeterRegistry();
    var command =
        new InstrumentedAicCommand(
            new FakeCommand(() -> new BsonDocument("ok", new BsonInt32(0))),
            new AicCommandMetrics(registry));

    command.run();

    assertThat(latency(registry, AicCommandMetrics.FAILED).count()).isEqualTo(1);
  }

  @Test
  public void run_commandThrows_recordsExceptionCodeNameAndRethrows() {
    var registry = new SimpleMeterRegistry();
    var thrown = new IllegalStateException("boom");
    var command =
        new InstrumentedAicCommand(
            new FakeCommand(
                () -> {
                  throw thrown;
                }),
            new AicCommandMetrics(registry));

    IllegalStateException e = assertThrows(IllegalStateException.class, command::run);

    assertThat(e).isSameInstanceAs(thrown);
    assertThat(latency(registry, AicCommandMetrics.FAILED).count()).isEqualTo(1);
    assertThat(failures(registry, InstrumentedAicCommand.EXCEPTION_CODE_NAME).count()).isEqualTo(1);
  }

  @Test
  public void properties_areForwardedToTheWrappedCommand() {
    var command =
        new InstrumentedAicCommand(
            new FakeCommand(() -> new BsonDocument()),
            new AicCommandMetrics(new SimpleMeterRegistry()));

    assertThat(command.name()).isEqualTo(COMMAND_NAME);
    assertThat(command.getExecutionPolicy()).isEqualTo(Command.ExecutionPolicy.ASYNC);
    assertThat(command.maybeLoadShed()).isFalse();
  }

  private static Timer latency(SimpleMeterRegistry registry, String outcome) {
    return registry
        .get(LATENCY_METRIC)
        .tags(AicCommandMetrics.COMMAND_TAG, COMMAND_NAME, AicCommandMetrics.OUTCOME_TAG, outcome)
        .timer();
  }

  private static Counter failures(SimpleMeterRegistry registry, String codeName) {
    return registry
        .get(FAILURES_METRIC)
        .tags(
            AicCommandMetrics.COMMAND_TAG, COMMAND_NAME, AicCommandMetrics.CODE_NAME_TAG, codeName)
        .counter();
  }

  /** A command named like an AIC command that returns, or throws, whatever it is given. */
  private record FakeCommand(Supplier<BsonDocument> response) implements Command {
    @Override
    public String name() {
      return COMMAND_NAME;
    }

    @Override
    public BsonDocument run() {
      return this.response.get();
    }

    @Override
    public ExecutionPolicy getExecutionPolicy() {
      return ExecutionPolicy.ASYNC;
    }

    @Override
    public boolean maybeLoadShed() {
      return false;
    }
  }
}
