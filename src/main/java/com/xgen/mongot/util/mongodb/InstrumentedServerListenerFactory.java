package com.xgen.mongot.util.mongodb;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.Var;
import com.mongodb.AuthenticationMechanism;
import com.mongodb.MongoCredential;
import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.event.ServerDescriptionChangedEvent;
import com.mongodb.event.ServerListener;
import com.xgen.mongot.metrics.MetricsFactory;
import com.xgen.mongot.metrics.ServerStatusDataExtractor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import java.io.EOFException;
import java.net.SocketException;
import java.security.cert.CertPathBuilderException;
import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateExpiredException;
import java.security.cert.CertificateNotYetValidException;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

/**
 * A factory for creating {@link ServerListener}s that count failures observed while the driver
 * establishes a connection to mongod or mongos.
 *
 * <p>The driver exposes no event that carries the failure cause for a connection that fails to
 * authenticate, and authentication commands are not reported to a {@code CommandListener}. The
 * monitoring connection's heartbeat failure events report a socket error instead of the server's
 * rejection, but the server description that results from the same heartbeat carries the {@code
 * MongoSecurityException} with the server's error code. That description is therefore the signal
 * this listener reads.
 *
 * <p>Two counters are produced:
 *
 * <ul>
 *   <li>{@code mongoClient.auth.handshakeFailure{mechanism, stage, clientName}} for failures
 *       attributable to authentication: an error code in {@link
 *       Errors#INVALID_AUTHENTICATION_ERROR_CODES}, or, for x509, any TLS handshake failure,
 *       because it prevents the handshake from completing and never becomes a command error.
 *   <li>{@code mongoClient.tls.handshakeFailure{reason, clientName}} for TLS-level failures,
 *       whichever credential the client uses. TLS is negotiated before authentication, so this
 *       counter carries no mechanism tag.
 * </ul>
 *
 * <p>TLS failures reported inside a {@code MongoSecurityException} are ignored: that wrapper means
 * the driver reached the authentication stage, so any TLS exception in the chain came from the OIDC
 * token endpoint or another pre-authentication call, not from the connection to MongoDB.
 *
 * <p>For x509 both counters can increment on the same failure: the authentication counter answers
 * "did authentication fail, for which mechanism", and the TLS counter answers "what did the TLS
 * layer say". SCRAM and OIDC TLS failures appear only in the TLS counter. Failures that happen
 * before the handshake, such as an OIDC token fetch that could not reach the IdP, are counted by
 * neither; those belong to the token-fetch metrics.
 *
 * <p>The driver publishes a description change when the description actually changes, so a
 * persistent failure increments a counter on the transition, not once per heartbeat. Counters are
 * registered on the first failure rather than eagerly, so clients that never see one contribute no
 * series. Tags never contain tokens, claims, certificate text, or other credential material.
 */
public class InstrumentedServerListenerFactory {

  private static final Tags METRIC_TAGS =
      Tags.of(ServerStatusDataExtractor.Scope.REPLICATION.getTag());
  @VisibleForTesting static final String METRIC_NAMESPACE = "mongoClient.auth";
  @VisibleForTesting static final String HANDSHAKE_FAILURE_METRIC = "handshakeFailure";
  @VisibleForTesting static final String STAGE_HANDSHAKE = "handshake";
  @VisibleForTesting static final String TLS_METRIC_NAMESPACE = "mongoClient.tls";

  @VisibleForTesting
  static final String REASON_CLIENT_CERTIFICATE_REJECTED = "clientCertificateRejected";

  @VisibleForTesting
  static final String REASON_SERVER_CERTIFICATE_EXPIRED = "serverCertificateExpired";

  @VisibleForTesting
  static final String REASON_SERVER_CERTIFICATE_UNTRUSTED = "serverCertificateUntrusted";

  @VisibleForTesting static final String REASON_HOSTNAME_MISMATCH = "hostnameMismatch";
  @VisibleForTesting static final String REASON_PROTOCOL_MISMATCH = "protocolMismatch";
  @VisibleForTesting static final String REASON_HANDSHAKE_IO_FAILURE = "handshakeIoFailure";
  @VisibleForTesting static final String REASON_OTHER = "other";

  private static final String MECHANISM_X509 = "x509";
  private static final String TLS_ALERT_PREFIX = "Received fatal alert: ";
  private static final Set<String> CERTIFICATE_ALERTS =
      Set.of(
          "bad_certificate",
          "unknown_ca",
          "certificate_required",
          "certificate_unknown",
          "unsupported_certificate",
          "certificate_expired",
          "certificate_revoked");
  private static final Set<String> PROTOCOL_ALERTS =
      Set.of("protocol_version", "insufficient_security", "no_application_protocol");
  // OpenSSL-based transports report received alerts as "...:tlsv1 alert unknown ca" instead of the
  // JSSE "Received fatal alert: ..." wording.
  private static final Set<String> OPENSSL_CERTIFICATE_ALERT_MARKERS =
      Set.of(
          "alert bad certificate",
          "alert unknown ca",
          "alert certificate required",
          "alert certificate unknown",
          "alert unsupported certificate",
          "alert certificate expired",
          "alert certificate revoked");
  private static final Set<String> OPENSSL_PROTOCOL_ALERT_MARKERS =
      Set.of(
          "alert protocol version", "alert insufficient security", "alert no application protocol");

  private final MetricsFactory authMetricsFactory;
  private final MetricsFactory tlsMetricsFactory;

  public InstrumentedServerListenerFactory(
      String metricsNamespacePrefix, MeterRegistry meterRegistry) {
    this.authMetricsFactory =
        new MetricsFactory(metricsNamespacePrefix + METRIC_NAMESPACE, meterRegistry, METRIC_TAGS);
    this.tlsMetricsFactory =
        new MetricsFactory(
            metricsNamespacePrefix + TLS_METRIC_NAMESPACE, meterRegistry, METRIC_TAGS);
  }

  public InstrumentedServerListenerFactory(MeterRegistry meterRegistry) {
    this("", meterRegistry);
  }

  /**
   * Creates a listener for one client. {@code credential} may be null for a client that does not
   * authenticate; such a client still gets the TLS counter.
   */
  public ServerListener createFor(String clientName, @Nullable MongoCredential credential) {
    Tags clientTags = Tags.of(Tag.of("clientName", clientName));
    if (credential == null) {
      return new InstrumentedServerListener(
          Optional.empty(), clientTags, this.tlsMetricsFactory, null);
    }
    String mechanism = mechanismTag(credential);
    Tags authTags =
        clientTags.and(Tag.of("mechanism", mechanism)).and(Tag.of("stage", STAGE_HANDSHAKE));
    return new InstrumentedServerListener(
        Optional.of(mechanism),
        clientTags,
        this.tlsMetricsFactory,
        new AuthMetrics(this.authMetricsFactory, authTags));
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

  /**
   * The TLS failure reason for a failed connection, or empty when the failure is not TLS-related.
   * Only messages and exception types are inspected; none of this text is exported.
   */
  @VisibleForTesting
  static Optional<String> tlsFailureReason(@Nullable Throwable throwable) {
    @Var boolean sawSslException = false;
    @Var boolean authenticationFailure = false;
    @Var boolean clientCertificateRejected = false;
    @Var boolean certificateExpired = false;
    @Var boolean certificateUntrusted = false;
    @Var boolean hostnameMismatch = false;
    @Var boolean protocolMismatch = false;
    @Var boolean ioFailure = false;

    for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
      switch (cause) {
        case MongoSecurityException ignored -> authenticationFailure = true;
        case SSLException ignored -> sawSslException = true;
        case CertPathBuilderException ignored -> certificateUntrusted = true;
        case CertPathValidatorException ignored -> certificateUntrusted = true;
        case CertificateExpiredException ignored -> certificateExpired = true;
        case CertificateNotYetValidException ignored -> certificateExpired = true;
        case SocketException ignored -> ioFailure = true;
        case EOFException ignored -> ioFailure = true;
        default -> {}
      }
      // Alerts and certificate errors can sit on the SSLException, on a nested
      // CertificateException (OpenSSL wraps hostname failures that way), or on both.
      String message = cause.getMessage();
      if (message != null) {
        for (String alert : alertsIn(message)) {
          clientCertificateRejected |= CERTIFICATE_ALERTS.contains(alert);
          protocolMismatch |= PROTOCOL_ALERTS.contains(alert);
        }
        String lowerMessage = message.toLowerCase(Locale.ROOT);
        clientCertificateRejected |= containsAny(lowerMessage, OPENSSL_CERTIFICATE_ALERT_MARKERS);
        protocolMismatch |= containsAny(lowerMessage, OPENSSL_PROTOCOL_ALERT_MARKERS);
        certificateExpired |= message.contains("validity check failed");
        certificateUntrusted |=
            message.contains("PKIX path building failed")
                || message.contains("unable to find valid certification path");
        hostnameMismatch |=
            message.contains("No subject alternative") || message.contains("No name matching");
        protocolMismatch |=
            message.contains("Unsupported or unrecognized SSL message")
                || message.contains("No appropriate protocol")
                || message.contains("no cipher suites in common")
                // Netty's equivalent of the JSSE plaintext-response error.
                || message.contains("not an SSL/TLS record");
        ioFailure |=
            message.contains("Remote host terminated the handshake")
                // Netty's SslHandshakeTimeoutException carries no socket cause.
                || message.contains("handshake timed out");
      }
      if (cause.getCause() == cause) {
        break;
      }
    }

    if (authenticationFailure || !sawSslException) {
      return Optional.empty();
    }
    if (clientCertificateRejected) {
      return Optional.of(REASON_CLIENT_CERTIFICATE_REJECTED);
    }
    if (certificateExpired) {
      return Optional.of(REASON_SERVER_CERTIFICATE_EXPIRED);
    }
    if (certificateUntrusted) {
      return Optional.of(REASON_SERVER_CERTIFICATE_UNTRUSTED);
    }
    if (hostnameMismatch) {
      return Optional.of(REASON_HOSTNAME_MISMATCH);
    }
    if (protocolMismatch) {
      return Optional.of(REASON_PROTOCOL_MISMATCH);
    }
    if (ioFailure) {
      return Optional.of(REASON_HANDSHAKE_IO_FAILURE);
    }
    return Optional.of(REASON_OTHER);
  }

  private static boolean containsAny(String haystack, Set<String> needles) {
    for (String needle : needles) {
      if (haystack.contains(needle)) {
        return true;
      }
    }
    return false;
  }

  private static Set<String> alertsIn(@Nullable String message) {
    if (message == null || !message.startsWith(TLS_ALERT_PREFIX)) {
      return Set.of();
    }
    return Set.of(message.substring(TLS_ALERT_PREFIX.length()).trim());
  }

  private record AuthMetrics(MetricsFactory factory, Tags tags) {}

  private static final class InstrumentedServerListener implements ServerListener {

    private final Optional<String> mechanism;
    private final Tags clientTags;
    private final MetricsFactory tlsMetricsFactory;
    @Nullable private final AuthMetrics authMetrics;
    private final ConcurrentMap<String, Counter> tlsCounters = new ConcurrentHashMap<>();
    private final AtomicReference<Counter> handshakeFailureCounter = new AtomicReference<>();

    private InstrumentedServerListener(
        Optional<String> mechanism,
        Tags clientTags,
        MetricsFactory tlsMetricsFactory,
        @Nullable AuthMetrics authMetrics) {
      this.mechanism = mechanism;
      this.clientTags = clientTags;
      this.tlsMetricsFactory = tlsMetricsFactory;
      this.authMetrics = authMetrics;
    }

    @Override
    public void serverDescriptionChanged(@NotNull ServerDescriptionChangedEvent event) {
      Throwable exception = event.getNewDescription().getException();
      if (exception == null) {
        return;
      }
      if (this.authMetrics != null
          && this.mechanism.isPresent()
          && isAuthenticationFailure(exception, this.mechanism.get())) {
        this.handshakeFailureCounter
            .updateAndGet(
                existing ->
                    existing != null
                        ? existing
                        : this.authMetrics
                            .factory()
                            .counter(HANDSHAKE_FAILURE_METRIC, this.authMetrics.tags()))
            .increment();
      }
      tlsFailureReason(exception)
          .ifPresent(
              reason ->
                  this.tlsCounters
                      .computeIfAbsent(
                          reason,
                          r ->
                              this.tlsMetricsFactory.counter(
                                  HANDSHAKE_FAILURE_METRIC,
                                  this.clientTags.and(Tag.of("reason", r))))
                      .increment());
    }
  }
}
