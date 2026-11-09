package com.xgen.mongot.util.mongodb;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;

import com.mongodb.MongoClientException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketException;
import com.mongodb.ServerAddress;
import com.mongodb.connection.ClusterId;
import com.mongodb.connection.ServerConnectionState;
import com.mongodb.connection.ServerDescription;
import com.mongodb.connection.ServerId;
import com.mongodb.event.ServerDescriptionChangedEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.security.cert.CertificateException;
import java.util.Optional;
import javax.net.ssl.SSLHandshakeException;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.hamcrest.BaseMatcher;
import org.hamcrest.Description;
import org.hamcrest.Matcher;
import org.junit.Test;

public class InstrumentedServerListenerFactoryTest {

  private static final ServerAddress SERVER_ADDRESS = new ServerAddress("localhost", 27017);
  private static final String METRIC_NAME =
      InstrumentedServerListenerFactory.METRIC_NAMESPACE
          + "."
          + InstrumentedServerListenerFactory.HANDSHAKE_FAILURE_METRIC;
  private static final String TLS_METRIC_NAME =
      InstrumentedServerListenerFactory.TLS_METRIC_NAMESPACE
          + "."
          + InstrumentedServerListenerFactory.HANDSHAKE_FAILURE_METRIC;

  @Test
  public void testCounterRegisteredOnFirstFailureWithTags() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    assertThat(meterRegistry.getMeters(), is(empty()));

    listener.serverDescriptionChanged(event(authenticationFailure(18)));

    assertThat(
        meterRegistry.getMeters(),
        containsInAnyOrder(
            allOf(
                meterWithName(METRIC_NAME),
                meterWithTags(
                    Tags.of(
                        "Scope",
                        "replication",
                        "clientName",
                        "testClient",
                        "mechanism",
                        "scramSha256",
                        "stage",
                        "handshake")))));
  }

  @Test
  public void testMongodRejectionIncrementsCounter() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    listener.serverDescriptionChanged(event(authenticationFailure(18)));
    var counter = counter(meterRegistry, "testClient", "scramSha256");
    listener.serverDescriptionChanged(event(authenticationFailure(18)));

    assertEquals(2.0, counter.count(), 0.0);
  }

  @Test
  public void testUnknownUserIncrementsCounter() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    listener.serverDescriptionChanged(event(authenticationFailure(11)));

    assertEquals(1.0, counter(meterRegistry, "testClient", "scramSha256").count(), 0.0);
  }

  @Test
  public void testNonAuthenticationFailureIsIgnored() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    listener.serverDescriptionChanged(
        event(new MongoSocketException("connection refused", SERVER_ADDRESS)));

    assertThat(meterRegistry.getMeters(), is(empty()));
  }

  @Test
  public void testOidcTokenFetchFailureIsNotCountedAsHandshakeFailure() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var credential = MongoCredential.createOidcCredential(null);
    var listener = factory.createFor("testClient", credential);

    listener.serverDescriptionChanged(
        event(
            new MongoSecurityException(
                credential,
                "Exception authenticating",
                new MongoClientException("could not reach the IdP"))));

    assertThat(meterRegistry.getMeters(), is(empty()));
  }

  @Test
  public void testX509TlsHandshakeFailureIncrementsCounter() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener =
        factory.createFor("testClient", MongoCredential.createMongoX509Credential("CN=client"));

    listener.serverDescriptionChanged(
        event(
            new MongoSocketException(
                "TLS handshake failed", SERVER_ADDRESS, new SSLHandshakeException("bad cert"))));

    assertEquals(1.0, counter(meterRegistry, "testClient", "x509").count(), 0.0);
  }

  @Test
  public void testX509SocketFailureWithoutTlsHandshakeIsIgnored() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener =
        factory.createFor("testClient", MongoCredential.createMongoX509Credential("CN=client"));

    listener.serverDescriptionChanged(
        event(new MongoSocketException("connection refused", SERVER_ADDRESS)));

    assertThat(meterRegistry.getMeters(), is(empty()));
  }

  @Test
  public void testMechanismTag() {
    assertThat(
        InstrumentedServerListenerFactory.mechanismTag(MongoCredential.createOidcCredential(null)),
        is("oidc"));
    assertThat(
        InstrumentedServerListenerFactory.mechanismTag(
            MongoCredential.createMongoX509Credential("CN=client")),
        is("x509"));
    assertThat(
        InstrumentedServerListenerFactory.mechanismTag(
            MongoCredential.createScramSha1Credential("user", "admin", "pwd".toCharArray())),
        is("scramSha1"));
    assertThat(
        InstrumentedServerListenerFactory.mechanismTag(
            MongoCredential.createCredential("user", "admin", "pwd".toCharArray())),
        is("scram"));
    assertThat(InstrumentedServerListenerFactory.mechanismTag(null), is("scram"));
  }

  @Test
  public void testTlsFailureReason() {
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("Received fatal alert: unknown_ca"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_CLIENT_CERTIFICATE_REJECTED)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("validity check failed"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_SERVER_CERTIFICATE_EXPIRED)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(
                new SSLHandshakeException(
                    "PKIX path building failed: unable to find valid certification path"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_SERVER_CERTIFICATE_UNTRUSTED)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(
                new SSLHandshakeException(
                    "No subject alternative names matching IP address 127.0.0.1 found"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_HOSTNAME_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("Unsupported or unrecognized SSL message"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_PROTOCOL_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("Received fatal alert: protocol_version"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_PROTOCOL_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("Remote host terminated the handshake"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_HANDSHAKE_IO_FAILURE)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(
                new SSLHandshakeException(
                    "No subject alternative DNS name matching example.com found."))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_HOSTNAME_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(
                new SSLHandshakeException(
                    "General OpenSslEngine problem",
                    new CertificateException("No name matching example.com found")))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_HOSTNAME_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("error:0A000438:SSL routines::tlsv1 alert unknown ca"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_CLIENT_CERTIFICATE_REJECTED)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(
                new SSLHandshakeException(
                    "error:0A000102:SSL routines::tlsv1 alert protocol version"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_PROTOCOL_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("handshake timed out after 10000ms"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_HANDSHAKE_IO_FAILURE)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("not an SSL/TLS record: 1603010001"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_PROTOCOL_MISMATCH)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            tls(new SSLHandshakeException("something else"))),
        is(Optional.of(InstrumentedServerListenerFactory.REASON_OTHER)));
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            new MongoSocketException("connection refused", SERVER_ADDRESS)),
        is(Optional.empty()));
    assertThat(InstrumentedServerListenerFactory.tlsFailureReason(null), is(Optional.empty()));
  }

  @Test
  public void testTokenFetchTlsFailureIsNotCounted() {
    // The driver wraps an authentication failure in MongoSecurityException, so a TLS exception
    // there came from the OIDC token endpoint, not from the connection to MongoDB.
    assertThat(
        InstrumentedServerListenerFactory.tlsFailureReason(
            new MongoSecurityException(
                MongoCredential.createOidcCredential(null),
                "Exception authenticating",
                new MongoException(
                    "failed to connect to OIDC token endpoint",
                    new SSLHandshakeException("PKIX path building failed")))),
        is(Optional.empty()));
  }

  @Test
  public void testTlsCounterRegisteredOnFirstFailureWithTags() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener =
        factory.createFor("testClient", MongoCredential.createMongoX509Credential("CN=client"));

    assertThat(meterRegistry.getMeters(), is(empty()));

    listener.serverDescriptionChanged(
        event(
            new MongoSocketException(
                "TLS handshake failed",
                SERVER_ADDRESS,
                new SSLHandshakeException("Received fatal alert: bad_certificate"))));

    assertThat(
        meterRegistry.getMeters(),
        containsInAnyOrder(
            allOf(
                meterWithName(TLS_METRIC_NAME),
                meterWithTags(
                    Tags.of(
                        "Scope",
                        "replication",
                        "clientName",
                        "testClient",
                        "reason",
                        InstrumentedServerListenerFactory.REASON_CLIENT_CERTIFICATE_REJECTED))),
            allOf(
                meterWithName(METRIC_NAME),
                meterWithTags(
                    Tags.of(
                        "Scope",
                        "replication",
                        "clientName",
                        "testClient",
                        "mechanism",
                        "x509",
                        "stage",
                        "handshake")))));
  }

  @Test
  public void testScramTlsFailureCountsOnlyTheTlsCounter() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    listener.serverDescriptionChanged(
        event(
            new MongoSocketException(
                "TLS handshake failed",
                SERVER_ADDRESS,
                new SSLHandshakeException("Received fatal alert: unknown_ca"))));

    assertEquals(
        1.0,
        tlsCounter(
                meterRegistry,
                "testClient",
                InstrumentedServerListenerFactory.REASON_CLIENT_CERTIFICATE_REJECTED)
            .count(),
        0.0);
    assertEquals(0, meterRegistry.find(METRIC_NAME).counters().size());
  }

  @Test
  public void testNonTlsFailureCreatesNoTlsCounter() {
    var meterRegistry = new SimpleMeterRegistry();
    var factory = new InstrumentedServerListenerFactory(meterRegistry);
    var listener = factory.createFor("testClient", scramCredential());

    listener.serverDescriptionChanged(
        event(new MongoSocketException("connection refused", SERVER_ADDRESS)));

    assertEquals(0, meterRegistry.find(TLS_METRIC_NAME).counters().size());
  }

  private static MongoCredential scramCredential() {
    return MongoCredential.createScramSha256Credential("user", "admin", "pwd".toCharArray());
  }

  private static Counter tlsCounter(
      SimpleMeterRegistry meterRegistry, String clientName, String reason) {
    return meterRegistry
        .get(TLS_METRIC_NAME)
        .tag("clientName", clientName)
        .tag("reason", reason)
        .counter();
  }

  private static Throwable tls(Throwable cause) {
    return new MongoSocketException("TLS handshake failed", SERVER_ADDRESS, cause);
  }

  private static Counter counter(
      SimpleMeterRegistry meterRegistry, String clientName, String mechanism) {
    return meterRegistry
        .get(METRIC_NAME)
        .tag("clientName", clientName)
        .tag("mechanism", mechanism)
        .tag("stage", InstrumentedServerListenerFactory.STAGE_HANDSHAKE)
        .counter();
  }

  private static MongoSecurityException authenticationFailure(int code) {
    var response =
        new BsonDocument("ok", new BsonDouble(0))
            .append("code", new BsonInt32(code))
            .append("errmsg", new BsonString("Authentication failed."));
    return new MongoSecurityException(
        scramCredential(),
        "Exception authenticating",
        new MongoCommandException(response, SERVER_ADDRESS));
  }

  private static ServerDescriptionChangedEvent event(Throwable throwable) {
    ServerDescription description =
        ServerDescription.builder()
            .address(SERVER_ADDRESS)
            .state(ServerConnectionState.CONNECTING)
            .exception(throwable)
            .build();
    return new ServerDescriptionChangedEvent(
        new ServerId(new ClusterId(), SERVER_ADDRESS), description, description);
  }

  private static Matcher<Meter> meterWithName(String name) {
    return new BaseMatcher<>() {
      @Override
      public boolean matches(Object o) {
        return (o instanceof Meter meter) && meter.getId().getName().equals(name);
      }

      @Override
      public void describeTo(Description description) {
        description.appendText(String.format("meter '%s'", name));
      }
    };
  }

  private static Matcher<Meter> meterWithTags(Tags tags) {
    var tagMatcher = containsInAnyOrder(tags.stream().toArray());

    return new BaseMatcher<>() {
      @Override
      public boolean matches(Object o) {
        return (o instanceof Meter meter) && tagMatcher.matches(meter.getId().getTags());
      }

      @Override
      public void describeTo(Description description) {
        description.appendText("meter with tags ").appendValue(tags);
      }
    };
  }
}
