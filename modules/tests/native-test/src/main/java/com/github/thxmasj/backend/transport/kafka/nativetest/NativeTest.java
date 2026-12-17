package com.github.thxmasj.backend.transport.kafka.nativetest;

import static com.github.thxmasj.backend.core.EntitySelector.entityIdFromSession;
import static com.github.thxmasj.backend.core.EntitySelector.newEntityId;
import static com.github.thxmasj.backend.core.EntityType.Begin;
import static com.github.thxmasj.backend.core.TransitionModelBuilder.WithEvent.onEvent;
import static com.github.thxmasj.backend.core.Tuples.tuple;
import static com.github.thxmasj.backend.core.Validated.invalid;
import static com.github.thxmasj.backend.core.Validated.valid;
import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest.newEntity;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventTrigger;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.Listener;
import com.github.thxmasj.backend.core.State;
import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.core.TransitionModel;
import com.github.thxmasj.backend.core.TransitionModelBuilder.TransitionContext;
import com.github.thxmasj.backend.core.Tuples.Tuple2;
import com.github.thxmasj.backend.core.database.DataSourceBuilder;
import com.github.thxmasj.backend.core.database.Database;
import com.github.thxmasj.backend.core.database.DatabaseClient.Config;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxConsumer;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutbox;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutboxProducer;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnce;
import com.github.thxmasj.backend.transport.outbox.DispatchContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/// Sends two orders by the Kafka outbox, one valid and one which isn't, and consumes them by the Kafka inbox: the first
/// is placed and the second rejected. It exits with 0 when both have their outcomes, and with 1 if they haven't within
/// a minute. Run against the test database, SQL Server on port 11433 (bin/start-mssql.sh), and the Kafka broker on port
/// 19092 (bin/start-kafka.sh), or those of the environment variables `DATABASE_HOST`, `DATABASE_PORT` and
/// `KAFKA_BOOTSTRAP_SERVERS`. With `KAFKA_SASL_PASSWORD` the producer and the consumer log in with SASL `PLAIN` over
/// TLS, as on Azure Event Hubs, as the user `$ConnectionString` with that password, e.g. the connection string of an
/// authorization rule.
public final class NativeTest {

  enum States implements State {
    Done
  }

  static final String topic = "native-test-" + UUID.randomUUID();
  static final Map<String, String> clientProperties = clientProperties();

  static final EventType<String, Void> OrderSubmitted = EventType.of(
      "Order submitted", UUID.fromString("0d4c8e2a-6b1f-4a93-b7e5-3f9a1c6d2e84"), DataType.string(), DataType.none()
  );
  static final EventType<String, Void> OrderPlaced = EventType.of(
      "Order placed", UUID.fromString("5a2e7c9b-1d4f-4e86-a3b0-8c6f2d1e9a57"), DataType.string(), DataType.none()
  );

  static final KafkaOutboxProducer producer = new KafkaOutboxProducer(clientProperties);

  static final AtLeastOnce<KafkaRecord<String>> SendOrder = KafkaOutbox.atLeastOnce(DataType.string())
      .producer(producer)
      .isAttemptAvailable(retry -> retry.attemptNumber() < 10)
      .backoffAlgorithm(_ -> Duration.ofSeconds(1))
      .build("SendOrder", UUID.fromString("e8b3d1f6-2a9c-4c57-91e4-6d0b7a3f5c28"));

  static final EntityType Customer = EntityType.of("Customer", UUID.fromString("7f1a4d8e-3c6b-4b29-a5e0-9d2c8f1b6a43"), () -> Map.of(
      Begin, List.<TransitionModel<?, ?>>of(
          onEvent(OrderSubmitted).to(States.Done)
              .assemble(c -> tuple(c.input(), DispatchContext.of(c)))
              .trigger(SendOrder.requestDispatched())
              .with((Tuple2<String, DispatchContext> d) -> KafkaOutbox.record(topic, d.t2(), d.t1()))
              .on(SendOrder)
              .identifiedBy(newEntityId())
              .output()
      ),
      States.Done, List.of()
  ));

  static final EntityType Order = EntityType.of("Order", UUID.fromString("2b9e6a1d-8f3c-4d75-b0a4-1e7c5f9d3b62"), () -> Map.of(
      Begin, List.<TransitionModel<?, ?>>of(
          onEvent(OrderPlaced).to(States.Done)
              .assemble(TransitionContext::eventReference)
              .trigger(KafkaInbox.RequestCompleted).with(d -> tuple("Placed", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
              .output()
      ),
      States.Done, List.of()
  ));

  static final KafkaInboxRequest<String> PlaceOrder = KafkaInboxRequest.topic(topic)
      .contentParser(record -> record.value() != null && new String(record.value(), StandardCharsets.UTF_8).startsWith("order") ?
          valid(new String(record.value(), StandardCharsets.UTF_8)) :
          invalid("Not an order"))
      .process(OrderPlaced, Order, r -> r.body(), newEntity())
      .build("PlaceOrder", UUID.fromString("c3f7a2e9-4b1d-4f68-8a35-0e9d6b2c7f14"));

  static final KafkaInbox inbox = KafkaInbox.of(List.of(PlaceOrder));

  public static void main(String[] args) throws Exception {
    var placed = new CountDownLatch(1);
    var rejected = new CountDownLatch(1);
    Listener listener = new Listener() {
      @Override
      public void changeAccepted(String correlationId, List<Change> changes) {
        for (Change change : changes) {
          if (change.event() == null)
            continue;
          if (change.event().type().equals("Order placed"))
            placed.countDown();
          if (change.event().type().equals("Request rejected as invalid"))
            rejected.countDown();
        }
      }
    };
    var database = Database.named("mssql");
    var entityTypes = new java.util.ArrayList<EntityType>(inbox.entityTypes());
    entityTypes.addAll(List.of(Order, Customer, SendOrder));
    int exitCode;
    try (StateMachine stateMachine = StateMachine.builder(entityTypes, database, database.client(config("testlogin", "Please_hide_me!")), "kafka-native-" + UUID.randomUUID())
             .createSchema(new DataSourceBuilder(database, config("testadmin", "Please_hide_me_too!")).build(), "Test")
             .listener(listener)
             .build();
         var consumer = new KafkaInboxConsumer(stateMachine, inbox, consumerProperties()).start()) {
      stateMachine.onEvent(EventTrigger.trigger(OrderSubmitted, Customer), "order 1").next().block(Duration.ofSeconds(30));
      stateMachine.onEvent(EventTrigger.trigger(OrderSubmitted, Customer), "something else").next().block(Duration.ofSeconds(30));
      boolean done = placed.await(60, TimeUnit.SECONDS) && rejected.await(60, TimeUnit.SECONDS);
      System.out.println(done ? "The order was placed, and the other record rejected" : "The records didn't get their outcomes in time");
      exitCode = done ? 0 : 1;
    } finally {
      producer.close();
    }
    System.exit(exitCode);
  }

  /// The properties of the producer and the consumer: the bootstrap servers, and SASL `PLAIN` over TLS as on Event Hubs
  /// if there is a password.
  private static Map<String, String> clientProperties() {
    var properties = new HashMap<String, String>();
    properties.put("bootstrap.servers", env("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"));
    String password = System.getenv("KAFKA_SASL_PASSWORD");
    if (password != null) {
      properties.put("security.protocol", "SASL_SSL");
      properties.put("sasl.mechanism", "PLAIN");
      properties.put(
          "sasl.jaas.config",
          "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"" + password + "\";"
      );
    }
    return Map.copyOf(properties);
  }

  private static Map<String, String> consumerProperties() {
    var properties = new HashMap<>(clientProperties);
    properties.put("group.id", "native-test-" + UUID.randomUUID());
    properties.put("auto.offset.reset", "earliest");
    return properties;
  }

  private static String env(String name, String defaultValue) {
    return Objects.requireNonNullElse(System.getenv(name), defaultValue);
  }

  private static Config config(String username, String password) {
    return new Config(
        env("DATABASE_HOST", "localhost"),
        Integer.parseInt(env("DATABASE_PORT", "11433")),
        "work",
        username,
        password,
        true,
        10,
        Duration.ofSeconds(10)
    );
  }
}
