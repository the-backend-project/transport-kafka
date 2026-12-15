package com.github.thxmasj.backend.transport.kafka.outbox;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EventLog;
import com.github.thxmasj.backend.transport.kafka.KafkaDataType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.outbox.DispatchContext;
import com.github.thxmasj.backend.transport.outbox.OutboxRequest;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/// Outbox requests sending Kafka records with a [KafkaOutboxProducer]. They are the outbox requests of
/// `com.github.thxmasj.backend.transport.outbox`, `AtLeastOnce`, with Kafka records as their messages and the broker's
/// [KafkaReply] as their replies:
///
/// ```java
/// KafkaOutboxProducer producer = new KafkaOutboxProducer(Map.of("bootstrap.servers", "localhost:9092"));
/// AtLeastOnce<KafkaRecord<Order>> SendOrder = KafkaOutbox.atLeastOnce(DataType.json(Order.class))
///     .producer(producer)
///     .isAttemptAvailable(retry -> retry.attemptNumber() < 10)
///     .backoffAlgorithm(retry -> Duration.ofSeconds(1L << Math.min(retry.attemptNumber(), 8)))
///     .build("SendOrder", UUID.fromString("..."));
/// ```
///
/// A record is created by [#record(String, DispatchContext, Object)] where it is dispatched, with the entity's id as its
/// key, so that the records of an entity go to the same partition, and the headers `message-id`, `sequence-number` and
/// `correlation-id`:
///
/// ```java
/// .assemble(c -> tuple(c.input(), DispatchContext.of(c)))
/// .trigger(SendOrder.requestDispatched()).with(d -> KafkaOutbox.record("orders", d.t2(), d.t1())).on(SendOrder).identifiedBy(newEntityId())
/// ```
///
/// The outbox doesn't keep the order of the records of an entity, as a record sent again may overtake one sent after
/// it: a consumer which needs them in order puts them in order by the header `sequence-number`.
public final class KafkaOutbox {

  private KafkaOutbox() {}

  /// A builder of outbox requests sending records with values of the data type
  public static <V> KafkaAtLeastOnceBuilder<V> atLeastOnce(DataType<V> valueType) {
    return new KafkaAtLeastOnceBuilder<>(valueType);
  }

  /// A record to send to the topic, dispatched in the context, with the id of the entity dispatching it as its key, and
  /// the headers:
  ///
  /// - `message-id`, a new id, which the record keeps when it is sent again, so that the consumer recognises it;
  /// - `sequence-number`, the number of the event of the transition dispatching the record, in the event log of the
  ///   entity, which grows with every transition, so that a consumer can put the records of an entity in order;
  /// - `correlation-id`, the correlation id of the transition, which the Kafka inbox gives the events the record causes.
  public static <V> KafkaRecord<V> record(String topic, DispatchContext context, V value) {
    return new KafkaRecord<>(
        topic,
        null,
        null,
        null,
        context.processId().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),
        List.of(
            KafkaRecord.Header.of(KafkaRecord.MESSAGE_ID, UUID.randomUUID().toString()),
            KafkaRecord.Header.of(KafkaRecord.SEQUENCE_NUMBER, Integer.toString(context.eventNumber())),
            KafkaRecord.Header.of(KafkaRecord.CORRELATION_ID, context.correlationId())
        ),
        value
    );
  }

  /// The last reply of the broker to a Kafka outbox request that is stored. Empty if no reply is stored, e.g. as the
  /// record is in flight.
  ///
  /// @throws IllegalArgumentException if the outbox request isn't one of Kafka built here
  public static Optional<KafkaReply> reply(OutboxRequest<?> request, EventLog log) {
    valueType(request);
    return request.reply(log).map(reply -> {
      if (!(reply instanceof KafkaReply kafkaReply))
        throw new IllegalArgumentException("The reply of the outbox request " + request.name() + " isn't a Kafka reply: " + reply);
      return kafkaReply;
    });
  }

  /// The data type of the values of the records of a Kafka outbox request, as given to [#atLeastOnce(DataType)]
  ///
  /// @throws IllegalArgumentException if the outbox request isn't one of Kafka built here
  public static DataType<?> valueType(OutboxRequest<?> request) {
    return KafkaDataType.valueType(request.messageType()).orElseThrow(() -> new IllegalArgumentException(
        "The outbox request " + request.name() + " doesn't send Kafka records"
    ));
  }
}
