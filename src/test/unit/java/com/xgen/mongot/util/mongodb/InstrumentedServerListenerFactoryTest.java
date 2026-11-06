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

  private static MongoCredential scramCredential() {
    return MongoCredential.createScramSha256Credential("user", "admin", "pwd".toCharArray());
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
