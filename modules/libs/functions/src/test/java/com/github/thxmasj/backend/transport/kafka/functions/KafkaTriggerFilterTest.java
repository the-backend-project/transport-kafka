package com.github.thxmasj.backend.transport.kafka.functions;

import static com.github.thxmasj.backend.core.EntitySelector.entityIdFromSession;
import static com.github.thxmasj.backend.core.EntityType.Begin;
import static com.github.thxmasj.backend.core.TransitionModelBuilder.WithEvent.onEvent;
import static com.github.thxmasj.backend.core.Tuples.tuple;
import static com.github.thxmasj.backend.core.Validated.invalid;
import static com.github.thxmasj.backend.core.Validated.valid;
import static com.github.thxmasj.backend.transport.kafka.functions.KafkaTriggerInvocationTest.batch;
import static com.github.thxmasj.backend.transport.kafka.functions.KafkaTriggerInvocationTest.invocation;
import static com.github.thxmasj.backend.transport.kafka.functions.KafkaTriggerInvocationTest.record;
import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest.newEntity;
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
import com.github.thxmasj.backend.core.Validated;
import com.github.thxmasj.backend.http.Headers;
import com.github.thxmasj.backend.http.HttpRequest;
import com.github.thxmasj.backend.http.HttpRequest.Method;
import com.github.thxmasj.backend.http.HttpResponse;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.functions.TestEnvironment.Recorder;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/// The filter given the invocations the Functions host sends a custom handler for a function with a Kafka trigger, as
/// the HTTP server would, against a state machine on the test database
class KafkaTriggerFilterTest {

  enum States implements State {
    Placed
  }

  static final EventType<Integer, Void> OrderPlaced = EventType.of(
      "Order placed", UUID.fromString("0c4f7a2e-9b1d-4e63-8a57-3d2e6f1b9c84"), DataType.json(Integer.class), DataType.none()
  );

  static final EntityType Order = EntityType.of("Order", UUID.fromString("7a2d9e4b-3c1f-4b86-9e05-2f8c6a1d3b79"), () -> Map.of(
      Begin, List.<TransitionModel<?, ?>>of(
          onEvent(OrderPlaced).to(States.Placed)
              .assemble(TransitionContext::eventReference)
              .trigger(KafkaInbox.RequestCompleted).with(d -> tuple("Placed", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
              .output()
      ),
      States.Placed, List.of()
  ));

  static final String topic = "orders";

  static final KafkaInboxRequest<Integer> PlaceOrder = KafkaInboxRequest.topic(topic)
      .contentParser(KafkaTriggerFilterTest::amount)
      .process(OrderPlaced, Order, r -> r.body(), newEntity())
      .build("PlaceOrder", UUID.fromString("5e8b1c3a-7d2f-4a96-b0e4-9c6d2a1f7e35"));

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
  /// The offsets of the records of the tests, unique across the tests, so that a record without a message id isn't
  /// taken for the record of another test. Each run has a schema of its own.
  static final AtomicInteger offsets = new AtomicInteger();
  static final int partition = 0;
  static StateMachine stateMachine;
  static KafkaTriggerFilter filter;

  @BeforeAll
  static void setUp() {
    var entityTypes = new ArrayList<EntityType>(inbox.entityTypes());
    entityTypes.add(Order);
    stateMachine = TestEnvironment.stateMachine(
        entityTypes,
        recorder,
        _ -> failures.getAndUpdate(n -> Math.max(0, n - 1)) > 0 ?
            Mono.error(new IllegalStateException("The database is unavailable")) :
            Mono.empty()
    );
    filter = KafkaTriggerFilter.of(stateMachine, inbox).function("orders").processingTimeout(Duration.ofSeconds(10));
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (stateMachine != null)
      stateMachine.close();
  }

  private static final HttpResponse<byte[]> NEXT = new HttpResponse<>(404, "Not Found", Headers.none(), new byte[0]);

  private static HttpResponse<byte[]> post(String path, byte[] body) {
    return filter.filter(
        new HttpRequest<>(Method.POST, URI.create("http://127.0.0.1:8080" + path), Headers.of("Content-Type", "application/json"), body),
        _ -> Mono.just(NEXT)
    ).block(Duration.ofSeconds(60));
  }

  private static String order(String messageId, String amount) {
    return messageId == null
        ? record(topic, partition, offsets.incrementAndGet(), null, amount)
        : record(topic, partition, offsets.incrementAndGet(), null, amount, KafkaRecord.MESSAGE_ID, messageId);
  }

  private static long placed() {
    return recorder.of("Order", "Order placed").size();
  }

  private static void assertCompleted(HttpResponse<byte[]> response) {
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type")).contains("application/json");
    var body = JsonMapper.shared().readTree(response.body());
    assertThat(body.path("Outputs").isObject()).isTrue();
    assertThat(body.path("Logs").isArray()).isTrue();
  }

  @Test
  void recordIsProcessedAndTheInvocationCompleted() {
    long before = placed();
    assertCompleted(post("/orders", invocation(order(UUID.randomUUID().toString(), "10"))));
    assertThat(placed()).isEqualTo(before + 1);
  }

  @Test
  void recordDeliveredAgainIsProcessedOnce() {
    long before = placed();
    byte[] invocation = invocation(order(UUID.randomUUID().toString(), "20"));
    assertCompleted(post("/orders", invocation));
    assertCompleted(post("/orders", invocation));
    assertThat(placed()).isEqualTo(before + 1);
    assertThat(recorder.of("PlaceOrder", "Duplicated request completed")).isNotEmpty();
  }

  @Test
  void recordWithoutMessageIdIsDeduplicatedByItsPosition() {
    long before = placed();
    byte[] invocation = invocation(order(null, "25"));
    assertCompleted(post("/orders", invocation));
    assertCompleted(post("/orders", invocation));
    assertThat(placed()).isEqualTo(before + 1);
  }

  @Test
  void recordWhichCantBeParsedIsStoredAsRejectedAndTheInvocationCompleted() {
    int rejected = recorder.of("PlaceOrder", "Request rejected as invalid").size();
    assertCompleted(post("/orders", invocation(order(UUID.randomUUID().toString(), "not an amount"))));
    assertThat(recorder.of("PlaceOrder", "Request rejected as invalid")).hasSize(rejected + 1);
  }

  @Test
  void batchIsProcessedAndTheInvocationCompleted() {
    long before = placed();
    String messageId = UUID.randomUUID().toString();
    assertCompleted(post("/orders", batch(
        order(UUID.randomUUID().toString(), "30"),
        order(UUID.randomUUID().toString(), "31"),
        // A record sent again, in the same batch
        order(messageId, "32"),
        order(messageId, "32")
    )));
    assertThat(placed()).isEqualTo(before + 3);
  }

  @Test
  void invocationWhoseTransactionFailsFailsAndIsProcessedOnceWhenDeliveredAgain() {
    long before = placed();
    byte[] invocation = batch(order(UUID.randomUUID().toString(), "40"), order(UUID.randomUUID().toString(), "41"));
    failures.set(1);
    HttpResponse<byte[]> failed = post("/orders", invocation);
    assertThat(failed.statusCode()).isEqualTo(500);
    assertThat(JsonMapper.shared().readTree(failed.body()).path("Logs").get(0).stringValue()).contains("failed");
    // The host delivers the invocation again
    assertCompleted(post("/orders", invocation));
    assertThat(failures.get()).isZero();
    assertThat(placed()).isEqualTo(before + 2);
  }

  @Test
  void invocationWhichIsntOneOfAKafkaTriggerFails() {
    HttpResponse<byte[]> response = post("/orders", "{\"Data\":{\"record\":\"MTA=\"}}".getBytes(UTF_8));
    assertThat(response.statusCode()).isEqualTo(500);
    assertThat(JsonMapper.shared().readTree(response.body()).path("Logs").get(0).stringValue()).contains("dataType");
  }

  @Test
  void otherRequestsArePassedOn() {
    assertThat(post("/other", invocation(order(UUID.randomUUID().toString(), "50")))).isSameAs(NEXT);
    assertThat(filter.filter(new HttpRequest<>(Method.GET, URI.create("http://127.0.0.1:8080/orders")), _ -> Mono.just(NEXT))
        .block(Duration.ofSeconds(10))).isSameAs(NEXT);
  }

  @Test
  void filterNeedsTheInboxsStateMachineAndFunctionNames() {
    assertThatThrownBy(() -> KafkaTriggerFilter.of(stateMachine, KafkaInbox.of(List.of(PlaceOrder))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("request routing");
    assertThatThrownBy(() -> filter.function("orders/1")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> filter.function("1orders")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> filter.processingTimeout(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
  }
}
