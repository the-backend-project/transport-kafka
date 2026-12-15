package com.github.thxmasj.backend.transport.kafka.inbox;

import static com.github.thxmasj.backend.core.EntitySelector.entityIdFromSession;
import static com.github.thxmasj.backend.core.EntitySelector.newEntityId;
import static com.github.thxmasj.backend.core.EntityType.Begin;
import static com.github.thxmasj.backend.core.TransitionModelBuilder.WithEvent.onEvent;
import static com.github.thxmasj.backend.core.Tuples.tuple;
import static com.github.thxmasj.backend.core.Validated.invalid;
import static com.github.thxmasj.backend.core.Validated.valid;
import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest.newEntity;
import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest.when;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.State;
import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.core.TransitionModel;
import com.github.thxmasj.backend.core.TransitionModelBuilder.TransitionContext;
import com.github.thxmasj.backend.core.Tuples.Tuple2;
import com.github.thxmasj.backend.core.Validated;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.inbox.TestEnvironment.Recorder;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutbox;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutboxProducer;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnce;
import com.github.thxmasj.backend.transport.outbox.DispatchContext;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

class KafkaInboxTest {

  enum States implements State {
    Placed,
    Refused
  }

  static final EventType<Integer, Void> OrderPlaced = EventType.of(
      "Order placed", UUID.fromString("2f9a3c1e-6d4b-4a7e-9c85-1b0e7f3d5a62"), DataType.json(Integer.class), DataType.none()
  );
  static final EventType<Integer, Void> OrderRefused = EventType.of(
      "Order refused", UUID.fromString("8c1d5e7a-3b9f-4d26-a0e4-7f2b6c9d1e38"), DataType.json(Integer.class), DataType.none()
  );

  static final EntityType Order = EntityType.of("Order", UUID.fromString("4e7b2a9d-1c6f-4b38-8e05-9a3d7c2f1b64"), () -> Map.of(
      Begin, List.<TransitionModel<?, ?>>of(
          onEvent(OrderPlaced).to(States.Placed)
              .assemble(TransitionContext::eventReference)
              .trigger(KafkaInbox.RequestCompleted).with(d -> tuple("Placed", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
              .output(),
          onEvent(OrderRefused).to(States.Refused)
              .assemble(TransitionContext::eventReference)
              .trigger(KafkaInbox.InvalidRequestCompleted).with(d -> tuple("Negative amount", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
              .output()
      ),
      States.Placed, List.of(),
      States.Refused, List.of()
  ));

  /// The records the process was given, by the test of the end-to-end flow
  static final List<KafkaRecord<byte[]>> received = new CopyOnWriteArrayList<>();

  static final String topic = "orders-" + UUID.randomUUID();

  static final KafkaInboxRequest<Integer> PlaceOrder = KafkaInboxRequest.topic(topic)
      .contentParser(KafkaInboxTest::amount)
      .process(when("amount >= 0", amount -> amount >= 0), OrderPlaced, Order, r -> {
        received.add(r.message());
        return r.body();
      }, newEntity())
      .process(OrderRefused, Order, r -> r.body(), newEntity())
      .build("PlaceOrder", UUID.fromString("6b3e9d1a-7f2c-4e85-b0d6-3a9c1e7f2b48"));

  static final KafkaInbox inbox = KafkaInbox.of(List.of(PlaceOrder));

  private static Validated<Integer> amount(KafkaRecord<byte[]> record) {
    if (record.value() == null)
      return invalid("No amount");
    try {
      return valid(Integer.parseInt(new String(record.value(), UTF_8)));
    } catch (NumberFormatException e) {
      return invalid("Not an amount: " + new String(record.value(), UTF_8));
    }
  }

  static final Recorder recorder = new Recorder();
  /// The number of transactions to fail before the next one is stored
  static final AtomicInteger failures = new AtomicInteger();
  static StateMachine stateMachine;
  static KafkaInboxConsumer.Running consumer;
  static KafkaProducer<byte[], byte[]> producer;
  static Admin admin;
  static final String group = "inbox-test-" + UUID.randomUUID();

  @BeforeAll
  static void setUp() throws Exception {
    admin = Admin.create(TestEnvironment.kafka(Map.of()));
    admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
    stateMachine = TestEnvironment.stateMachine(
        concat(inbox.entityTypes(), List.of(Order)),
        recorder,
        _ -> failures.getAndUpdate(n -> Math.max(0, n - 1)) > 0 ?
            Mono.error(new IllegalStateException("The database is unavailable")) :
            Mono.empty()
    );
    consumer = new KafkaInboxConsumer(stateMachine, inbox, TestEnvironment.kafka(Map.of(
        "group.id", group,
        "auto.offset.reset", "earliest"
    )))
        .retryBackoff(Duration.ofMillis(200))
        .start();
    producer = new KafkaProducer<>(
        TestEnvironment.kafka(Map.of()),
        new ByteArraySerializer(),
        new ByteArraySerializer()
    );
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (consumer != null)
      consumer.close();
    if (producer != null)
      producer.close();
    if (stateMachine != null)
      stateMachine.close();
    if (admin != null)
      admin.close();
  }

  private static <T> List<T> concat(List<? extends T> a, List<? extends T> b) {
    var list = new java.util.ArrayList<T>(a);
    list.addAll(b);
    return list;
  }

  /// Sends the record and gives its offset
  private static long send(String messageId, String value) throws Exception {
    var record = new ProducerRecord<byte[], byte[]>(topic, null, null, value != null ? value.getBytes(UTF_8) : null);
    if (messageId != null)
      record.headers().add(new RecordHeader(KafkaRecord.MESSAGE_ID, messageId.getBytes(UTF_8)));
    return producer.send(record).get(30, TimeUnit.SECONDS).offset();
  }

  /// Waits up to 30 seconds for the offset of the group to pass the offset
  private static void awaitCommitted(long offset) throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (System.nanoTime() < deadline) {
      OffsetAndMetadata committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
          .get(new TopicPartition(topic, 0));
      if (committed != null && committed.offset() > offset)
        return;
      Thread.sleep(50);
    }
    throw new AssertionError("The offset " + offset + " wasn't committed");
  }

  private static long placed() {
    return recorder.of("Order", "Order placed").size();
  }

  @Test
  void recordIsProcessedAndItsOffsetCommitted() throws Exception {
    long before = placed();
    long offset = send(UUID.randomUUID().toString(), "10");
    awaitCommitted(offset);
    assertThat(placed()).isEqualTo(before + 1);
    assertThat(recorder.of("PlaceOrder", "Request completed")).isNotEmpty();
  }

  @Test
  void recordSentAgainIsProcessedOnce() throws Exception {
    long before = placed();
    String messageId = UUID.randomUUID().toString();
    send(messageId, "20");
    long offset = send(messageId, "20");
    awaitCommitted(offset);
    assertThat(placed()).isEqualTo(before + 1);
    assertThat(recorder.of("PlaceOrder", "Duplicated request completed")).isNotEmpty();
  }

  @Test
  void recordRepeatingAMessageIdWithOtherContentIsRejected() throws Exception {
    long before = placed();
    String messageId = UUID.randomUUID().toString();
    send(messageId, "30");
    long offset = send(messageId, "31");
    awaitCommitted(offset);
    assertThat(placed()).isEqualTo(before + 1);
    assertThat(recorder.of("PlaceOrder", "Request rejected")).isNotEmpty();
  }

  @Test
  void recordWhichCantBeParsedIsStoredAsRejectedWithoutBlockingThePartition() throws Exception {
    long before = placed();
    int rejected = recorder.of("PlaceOrder", "Request rejected as invalid").size();
    send(UUID.randomUUID().toString(), "not an amount");
    send(UUID.randomUUID().toString(), null);
    long offset = send(UUID.randomUUID().toString(), "40");
    awaitCommitted(offset);
    assertThat(recorder.of("PlaceOrder", "Request rejected as invalid")).hasSize(rejected + 2);
    assertThat(placed()).isEqualTo(before + 1);
  }

  @Test
  void recordTheApplicationRejectsIsCommitted() throws Exception {
    int refused = recorder.of("Order", "Order refused").size();
    long offset = send(UUID.randomUUID().toString(), "-1");
    awaitCommitted(offset);
    assertThat(recorder.of("Order", "Order refused")).hasSize(refused + 1);
    assertThat(recorder.of("PlaceOrder", "Invalid request completed")).isNotEmpty();
  }

  @Test
  void recordWithoutMessageIdIsDeduplicatedByItsPosition() throws Exception {
    long before = placed();
    long offset = send(null, "50");
    awaitCommitted(offset);
    assertThat(placed()).isEqualTo(before + 1);
  }

  @Test
  void recordWhoseTransactionFailsIsConsumedAgain() throws Exception {
    long before = placed();
    failures.set(3);
    long offset = send(UUID.randomUUID().toString(), "60");
    awaitCommitted(offset);
    assertThat(failures.get()).isZero();
    assertThat(placed()).isEqualTo(before + 1);
  }

  @Test
  void correlationIdLongerThanTheEventLogStoresIsReplaced() throws Exception {
    long before = placed();
    var record = new ProducerRecord<byte[], byte[]>(topic, null, null, "80".getBytes(UTF_8));
    record.headers().add(new RecordHeader(KafkaRecord.MESSAGE_ID, UUID.randomUUID().toString().getBytes(UTF_8)));
    record.headers().add(new RecordHeader(KafkaRecord.CORRELATION_ID, "x".repeat(37).getBytes(UTF_8)));
    long offset = producer.send(record).get(30, TimeUnit.SECONDS).offset();
    awaitCommitted(offset);
    assertThat(placed()).isEqualTo(before + 1);
    assertThat(recorder.of("Order", "Order placed").getLast().correlationId()).startsWith("SYS-");
  }

  @Test
  void messageIdIsTheHeaderOrThePosition() {
    var record = new KafkaRecord<>("t", 3, 42L, null, null, List.of(), new byte[0]);
    assertThat(KafkaInboxRequest.messageId(record).validValue()).isEqualTo("t-3@42");
    assertThat(KafkaInboxRequest.messageId(record.withHeader(KafkaRecord.MESSAGE_ID, "m")).validValue()).isEqualTo("m");
    assertThat(KafkaInboxRequest.messageId(record.withHeader(KafkaRecord.MESSAGE_ID, " ")).isInvalid()).isTrue();
    assertThat(KafkaInboxRequest.messageId(KafkaRecord.of("t", null, new byte[0])).isInvalid()).isTrue();
  }

  @Test
  void consumerNeedsAGroupAndTheInboxsStateMachine() {
    assertThatThrownBy(() -> new KafkaInboxConsumer(stateMachine, inbox, TestEnvironment.kafka(Map.of())))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("group.id");
    var other = KafkaInbox.of(List.of(PlaceOrder));
    assertThatThrownBy(() -> new KafkaInboxConsumer(stateMachine, other, TestEnvironment.kafka(Map.of("group.id", "g"))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("request routing");
  }

  // The end-to-end flow: a customer sends an order through the Kafka outbox, which the inbox consumes

  static final EventType<Integer, Void> OrderSubmitted = EventType.of(
      "Order submitted", UUID.fromString("a7d3f1b9-2e6c-4f08-8b54-c1e9a3d7f2b6"), DataType.json(Integer.class), DataType.none()
  );

  static AtLeastOnce<KafkaRecord<String>> SendOrder;

  static final EntityType Customer = EntityType.of("Customer", UUID.fromString("e2b6d9f4-8a1c-4e73-95d0-6f3a2c8b1e47"), () -> Map.of(
      Begin, List.<TransitionModel<?, ?>>of(
          onEvent(OrderSubmitted).to(States.Placed)
              .assemble(c -> tuple(c.input(), DispatchContext.of(c)))
              .trigger(SendOrder.requestDispatched())
              .with((Tuple2<Integer, DispatchContext> d) -> KafkaOutbox.record(topic, d.t2(), d.t1().toString()))
              .on(SendOrder)
              .identifiedBy(newEntityId())
              .output()
      ),
      States.Placed, List.of()
  ));

  @Test
  void recordSentByTheOutboxIsConsumedWithItsKeyHeadersAndCorrelationId() throws Exception {
    try (var outboxProducer = new KafkaOutboxProducer(TestEnvironment.kafka(Map.of()))) {
      SendOrder = KafkaOutbox.atLeastOnce(DataType.string())
          .producer(outboxProducer)
          .isAttemptAvailable(retry -> retry.attemptNumber() < 3)
          .backoffAlgorithm(_ -> Duration.ofMillis(100))
          .build("SendOrder", UUID.fromString("c9e1a4d7-3f6b-4b29-8e02-5d7a1c3f9b64"));
      var customerRecorder = new Recorder();
      try (var customers = TestEnvironment.stateMachine(List.of(Customer, SendOrder), customerRecorder)) {
        String correlationId = "e2e-" + UUID.randomUUID().toString().substring(0, 8);
        customers.onEvent(
            com.github.thxmasj.backend.core.EventTrigger.trigger(OrderSubmitted, Customer).withCorrelationId(_ -> correlationId),
            70
        ).next().block(Duration.ofSeconds(30));
        UUID customerId = customerRecorder.await(1, "Customer", "Order submitted").getFirst().entityId();
        customerRecorder.await(1, "SendOrder", "Request accepted");
        var placed = recorder.await(1, r -> r.eventType().equals("Order placed") && r.correlationId().equals(correlationId));
        assertThat(placed).hasSize(1);
        var record = received.stream().filter(r -> correlationId.equals(r.headerValue(KafkaRecord.CORRELATION_ID))).findFirst().orElseThrow();
        assertThat(record.keyString()).isEqualTo(customerId.toString());
        assertThat(record.headerValue(KafkaRecord.MESSAGE_ID)).isNotBlank();
        assertThat(record.headerValue(KafkaRecord.SEQUENCE_NUMBER)).isEqualTo("1");
        assertThat(new String(record.value(), UTF_8)).isEqualTo("70");
      }
    }
  }
}
