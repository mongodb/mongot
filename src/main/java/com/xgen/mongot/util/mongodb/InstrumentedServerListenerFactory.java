package com.xgen.mongot.util.mongodb;

import com.google.common.annotations.VisibleForTesting;
import com.mongodb.AuthenticationMechanism;
import com.mongodb.MongoCredential;
import com.mongodb.MongoException;
import com.mongodb.event.ServerDescriptionChangedEvent;
import com.mongodb.event.ServerListener;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.metrics.ServerStatusDataExtractor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLHandshakeException;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * A factory for creating {@link ServerListener}s that count authentication failures observed while
 * the driver establishes a connection to mongod or mongos.
 *
 * <p>The driver exposes no event that carries the failure cause for a data connection that fails to
 * authenticate, and authentication commands are not reported to a {@code CommandListener}. The
 * monitoring connection's heartbeat failure events report a socket error instead of the server's
 * rejection, but the server description that results from the same heartbeat carries the {@code
 * MongoSecurityException} with the server's error code. That description is therefore the signal
 * this listener counts.
 *
 * <p>Only failures attributable to authentication are counted: an error code in {@link
 * Errors#INVALID_AUTHENTICATION_ERROR_CODES}, or, for x509, any TLS handshake failure, because it
 * prevents the handshake from completing and never becomes a command error. The x509 rule covers a
 * client certificate mongod rejected as well as client-side validation failures (an untrusted,
 * expired, or hostname-mismatched server certificate) and protocol mismatches. Those are counted
 * only for x509 today; a mechanism-independent {@code mongoClient.tls.*} metric is planned so the
 * same failures are visible for SCRAM and OIDC. Failures that happen before the handshake, such as
 * an OIDC token fetch that could not reach the IdP, are not counted here; those belong to the
 * token-fetch metrics.
 *
 * <p>The driver publishes a description change when the description actually changes, so a
 * persistent authentication failure increments the counter on the transition, not once per
 * heartbeat. The counter is registered on the first failure rather than eagerly, so clients that
 * never see one contribute no series. Tags never contain tokens, claims, or other credential
 * material.
 */
public class InstrumentedServerListenerFactory {

  private static final Tags METRIC_TAGS =
      Tags.of(ServerStatusDataExtractor.Scope.REPLICATION.getTag());
  @VisibleForTesting static final String METRIC_NAMESPACE = "mongoClient.auth";
  @VisibleForTesting static final String HANDSHAKE_FAILURE_METRIC = "handshakeFailure";
  @VisibleForTesting static final String STAGE_HANDSHAKE = "handshake";

  private static final String MECHANISM_X509 = "x509";

  private final MetricsFactory metricsFactory;

  public InstrumentedServerListenerFactory(
      String metricsNamespacePrefix, MeterRegistry meterRegistry) {
    this.metricsFactory =
        new MetricsFactory(metricsNamespacePrefix + METRIC_NAMESPACE, meterRegistry, METRIC_TAGS);
  }

  public InstrumentedServerListenerFactory(MeterRegistry meterRegistry) {
    this("", meterRegistry);
  }

  public ServerListener createFor(String clientName, MongoCredential credential) {
    String mechanism = mechanismTag(credential);
    Tags tags =
        Tags.of(
            Tag.of("clientName", clientName),
            Tag.of("mechanism", mechanism),
            Tag.of("stage", STAGE_HANDSHAKE));

    return new InstrumentedServerListener(this.metricsFactory, tags, mechanism);
  }

  /**
   * The low-cardinality mechanism tag for a credential. A credential without an explicit mechanism
   * (a {@code user:password} URI) authenticates with SCRAM.
   */
  @VisibleForTesting
  static String mechanismTag(@Nullable MongoCredential credential) {
    if (credential == null || credential.getAuthenticationMechanism() == null) {
      return "scram";
    }
    AuthenticationMechanism mechanism = credential.getAuthenticationMechanism();
    if (mechanism == AuthenticationMechanism.MONGODB_OIDC) {
      return "oidc";
    }
    if (mechanism == AuthenticationMechanism.MONGODB_X509) {
      return MECHANISM_X509;
    }
    if (mechanism == AuthenticationMechanism.SCRAM_SHA_1) {
      return "scramSha1";
    }
    if (mechanism == AuthenticationMechanism.SCRAM_SHA_256) {
      return "scramSha256";
    }
    if (mechanism == AuthenticationMechanism.PLAIN) {
      return "plain";
    }
    if (mechanism == AuthenticationMechanism.GSSAPI) {
      return "gssapi";
    }
    return "mongodbAws";
  }

  /**
   * Whether the failed heartbeat was caused by mongod rejecting the credential. Walks the cause
   * chain because the connection initializer wraps every failure, including non-authentication
   * ones, in a {@link com.mongodb.MongoSecurityException}.
   */
  @VisibleForTesting
  static boolean isAuthenticationFailure(@Nullable Throwable throwable, String mechanism) {
    for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
      if (cause instanceof MongoException mongoException
          && Errors.INVALID_AUTHENTICATION_ERROR_CODES.contains(mongoException.getCode())) {
        return true;
      }
      // A rejected x509 client certificate fails the TLS handshake, before any command is sent.
      if (MECHANISM_X509.equals(mechanism) && cause instanceof SSLHandshakeException) {
        return true;
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  private static final class InstrumentedServerListener implements ServerListener {

    private final MetricsFactory metricsFactory;
    private final Tags tags;
    private final String mechanism;
    private final AtomicReference<Counter> handshakeFailureCounter = new AtomicReference<>();

    private InstrumentedServerListener(MetricsFactory metricsFactory, Tags tags, String mechanism) {
      this.metricsFactory = metricsFactory;
      this.tags = tags;
      this.mechanism = mechanism;
    }

    @Override
    public void serverDescriptionChanged(@NotNull ServerDescriptionChangedEvent event) {
      Throwable exception = event.getNewDescription().getException();
      if (exception != null && isAuthenticationFailure(exception, this.mechanism)) {
        this.handshakeFailureCounter
            .updateAndGet(
                existing ->
                    existing != null
                        ? existing
                        : this.metricsFactory.counter(HANDSHAKE_FAILURE_METRIC, this.tags))
            .increment();
      }
    }
  }
}
