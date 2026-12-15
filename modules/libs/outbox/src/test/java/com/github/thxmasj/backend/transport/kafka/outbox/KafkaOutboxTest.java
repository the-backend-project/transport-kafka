package com.github.thxmasj.backend.transport.kafka.outbox;

import static com.github.thxmasj.backend.core.EntitySelector.newEntityId;
import static com.github.thxmasj.backend.core.EntityType.Begin;
import static com.github.thxmasj.backend.core.TransitionModelBuilder.WithEvent.onEvent;
import static com.github.thxmasj.backend.core.Tuples.tuple;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventTrigger;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.State;
import com.github.thxmasj.backend.core.TransitionModel;
import com.github.thxmasj.backend.core.Tuples.Tuple2;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Acknowledged;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Refused;
import com.github.thxmasj.backend.transport.kafka.outbox.TestEnvironment.Recorder;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnce;
import com.github.thxmasj.backend.transport.outbox.DispatchContext;
import com.github.thxmasj.backend.transport.outbox.EventTypes;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class KafkaOutboxTest {

  enum States implements State {
    Sent
  }

  static final EventType<String, Void> Send = EventType.of(
      "Send", UUID.fromString("3d8b1f6e-9a2c-4e57-b4d1-7c0e5a9f2b38"), DataType.string(), DataType.none()
  );

  static final String topic = "outbox-" + UUID.randomUUID();
  static Admin admin;
  static KafkaOutboxProducer producer;

  @BeforeAll
  static void setUp() throws Exception {
    admin = Admin.create(TestEnvironment.kafka(Map.of()));
    admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(30, TimeUnit.SECONDS);
    // Records larger than 2 KB are refused by the producer
    producer = new KafkaOutboxProducer(TestEnvironment.kafka(Map.of("max.request.size", 2048)));
  }

  @AfterAll
  static void tearDown() {
    if (producer != null)
      producer.close();
    if (admin != null)
      admin.close();
  }

  /// An entity type sending the data of its event to the topic by the outbox, with the record the creator makes
  private static EntityType sender(
      AtLeastOnce<KafkaRecord<String>> outbox,
      BiFunction<String, DispatchContext, KafkaRecord<String>> recordCreator
  ) {
    return EntityType.of("Sender", UUID.fromString("9e4a7c2d-1b6f-4d83-a5e0-2f8c6b3d1a97"), () -> Map.of(
        Begin, List.<TransitionModel<?, ?>>of(
            onEvent(Send).to(States.Sent)
                .assemble(c -> tuple(c.input(), DispatchContext.of(c)))
                .trigger(outbox.requestDispatched())
                .with((Tuple2<String, DispatchContext> d) -> recordCreator.apply(d.t1(), d.t2()))
                .on(outbox)
                .identifiedBy(newEntityId())
                .output()
        ),
        States.Sent, List.of()
    ));
  }

  private static AtLeastOnce<KafkaRecord<String>> outbox(KafkaOutboxProducer producer, int attempts) {
    return outbox(producer, attempts, _ -> false);
  }

  private static AtLeastOnce<KafkaRecord<String>> outbox(
      KafkaOutboxProducer producer,
      int attempts,
      java.util.function.Predicate<Refused> isRefusalTransient
  ) {
    return KafkaOutbox.atLeastOnce(DataType.string())
        .producer(producer)
        .inflightTimeout(Duration.ofSeconds(5))
        .isRefusalTransient(isRefusalTransient)
        .isAttemptAvailable(retry -> retry.attemptNumber() < attempts)
        .backoffAlgorithm(_ -> Duration.ofMillis(100))
        .build("SendRecord", UUID.fromString("1c7e3a9f-5d2b-4f68-8e14-b6a0d3c9f2e5"));
  }

  @Test
  void recordIsAcknowledgedWithTheEntityAsKeyAndTheHeaders() throws Exception {
    var outbox = outbox(producer, 3);
    var sender = sender(outbox, (value, context) -> KafkaOutbox.record(topic, context, value));
    var recorder = new Recorder();
    try (var stateMachine = TestEnvironment.stateMachine(List.of(sender, outbox), recorder);
         var consumer = new KafkaConsumer<>(TestEnvironment.kafka(Map.of("group.id", "outbox-test-" + UUID.randomUUID(), "auto.offset.reset", "earliest")), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      stateMachine.onEvent(EventTrigger.trigger(Send, sender).withCorrelationId(_ -> "outbox-test"), "hello").next().block(Duration.ofSeconds(30));
      UUID senderId = recorder.await(1, "Sender", "Send").getFirst().entityId();
      recorder.await(1, "SendRecord", "Request accepted");
      consumer.subscribe(List.of(topic));
      var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
      long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (records.isEmpty() && System.nanoTime() < deadline)
        consumer.poll(Duration.ofMillis(200)).forEach(records::add);
      assertThat(records).hasSize(1);
      var record = records.getFirst();
      assertThat(new String(record.key(), UTF_8)).isEqualTo(senderId.toString());
      assertThat(new String(record.value(), UTF_8)).isEqualTo("hello");
      assertThat(new String(record.headers().lastHeader(KafkaRecord.MESSAGE_ID).value(), UTF_8)).isNotBlank();
      assertThat(new String(record.headers().lastHeader(KafkaRecord.SEQUENCE_NUMBER).value(), UTF_8)).isEqualTo("1");
      assertThat(new String(record.headers().lastHeader(KafkaRecord.CORRELATION_ID).value(), UTF_8)).isEqualTo("outbox-test");
    }
  }

  @Test
  void recordTooLargeIsRefusedPermanently() throws Exception {
    var outbox = outbox(producer, 3);
    var sender = sender(outbox, (value, context) -> KafkaOutbox.record(topic, context, value));
    var recorder = new Recorder();
    try (var stateMachine = TestEnvironment.stateMachine(List.of(sender, outbox), recorder)) {
      stateMachine.onEvent(EventTrigger.trigger(Send, sender), "x".repeat(4096)).next().block(Duration.ofSeconds(30));
      recorder.await(1, "SendRecord", "Request rejected permanently");
      assertThat(recorder.of("SendRecord", "Request accepted")).isEmpty();
    }
  }

  @Test
  void transientRefusalIsSentAgainUntilTheAttemptsRunOut() throws Exception {
    var outbox = outbox(producer, 2, refused -> refused.error().equals("RecordTooLargeException"));
    var sender = sender(outbox, (value, context) -> KafkaOutbox.record(topic, context, value));
    var recorder = new Recorder();
    try (var stateMachine = TestEnvironment.stateMachine(List.of(sender, outbox), recorder)) {
      stateMachine.onEvent(EventTrigger.trigger(Send, sender), "x".repeat(4096)).next().block(Duration.ofSeconds(30));
      recorder.await(1, "SendRecord", "Attempts exhausted");
      assertThat(recorder.of("SendRecord", "Retry scheduled")).hasSize(1);
      assertThat(recorder.of("SendRecord", "Request rejected permanently")).isEmpty();
    }
  }

  @Test
  void recordIsNotSentWithoutTheMetadataOfItsTopic() throws Exception {
    // No broker listens on the port
    try (var unreachable = new KafkaOutboxProducer(Map.of("bootstrap.servers", "localhost:1", "max.block.ms", 500))) {
      var outbox = outbox(unreachable, 2);
      var sender = sender(outbox, (value, context) -> KafkaOutbox.record(topic, context, value));
      var recorder = new Recorder();
      try (var stateMachine = TestEnvironment.stateMachine(List.of(sender, outbox), recorder)) {
        long start = System.nanoTime();
        stateMachine.onEvent(EventTrigger.trigger(Send, sender), "x").next().block(Duration.ofSeconds(30));
        recorder.await(1, "SendRecord", "Attempts exhausted");
        // The outbox goes on when the metadata isn't there in time, rather than when its inflight timeout of five
        // seconds passes, as the record wasn't sent
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
        assertThat(recorder.of("SendRecord", "Retry scheduled")).hasSize(1);
        assertThat(recorder.of("SendRecord", "Timeout expired")).isEmpty();
      }
    }
  }

  @Test
  void recordWithoutMessageIdFailsItsTransition() throws Exception {
    var outbox = outbox(producer, 3);
    var sender = sender(outbox, (value, _) -> KafkaRecord.of(topic, null, value));
    var recorder = new Recorder();
    try (var stateMachine = TestEnvironment.stateMachine(List.of(sender, outbox), recorder)) {
      assertThatThrownBy(() -> stateMachine.onEvent(EventTrigger.trigger(Send, sender), "x").next().block(Duration.ofSeconds(30)))
          .hasStackTraceContaining(KafkaRecord.MESSAGE_ID);
      assertThat(recorder.of("Sender", "Send")).isEmpty();
    }
  }

  @Test
  void failuresTellWhetherTheRecordMayHaveBeenSent() {
    var transport = new KafkaTransport<>(producer, DataType.string());
    assertThat(transport.failure(new BufferExhaustedException("full"))).isEqualTo(KafkaEventTypes.ProducerBufferFull);
    assertThat(transport.failure(new org.apache.kafka.common.errors.TimeoutException("late"))).isEqualTo(EventTypes.TimeoutExpired);
    assertThat(transport.failure(new NetworkException("dropped"))).isNull();
    assertThat(transport.notSent()).containsExactly(KafkaEventTypes.MetadataUnavailable, KafkaEventTypes.ProducerBufferFull);
  }

  @Test
  void repliesAreStoredAsText() {
    var acknowledged = new Acknowledged("orders", 2, 17L, Instant.parse("2026-12-13T10:15:30.123Z"));
    var refused = new Refused("RecordTooLargeException", "The message is 4183 bytes: too large");
    for (KafkaReply reply : List.of(acknowledged, refused, new Refused("X", null)))
      assertThat(KafkaReplyDataType.INSTANCE.unmarshal(KafkaReplyDataType.INSTANCE.marshal(reply))).isEqualTo(reply);
    assertThat(new String(KafkaReplyDataType.INSTANCE.marshal(acknowledged), UTF_8))
        .isEqualTo("Acknowledged orders 2 17 2026-12-13T10:15:30.123Z");
  }
}
