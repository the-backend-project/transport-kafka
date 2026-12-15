package com.github.thxmasj.backend.transport.kafka.outbox;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/// The Kafka producer of the outboxes of an application, which every Kafka outbox request may share. It is idempotent,
/// so a record the producer retries itself, e.g. after a broker failed over, is stored once, and waits for all in-sync
/// replicas to store a record before it is acknowledged.
///
/// ```java
/// KafkaOutboxProducer producer = new KafkaOutboxProducer(Map.of("bootstrap.servers", "localhost:9092"));
/// ```
///
/// The properties are those of a Kafka producer, except that `enable.idempotence` is true and `acks` is `all`, which
/// idempotence needs, and that the serializers write the keys and values as bytes. A record the outbox sends again,
/// e.g. after its inflight timeout passed, is a new record to the producer, which may be stored twice: the consumer
/// deduplicates it by its message id. Keeping `delivery.timeout.ms` within the outbox's inflight timeout, which needs a
/// lower `request.timeout.ms` too, makes that rarer.
public final class KafkaOutboxProducer implements AutoCloseable {

  private final Producer<byte[], byte[]> producer;

  /// @param properties the properties of the Kafka producer, with at least `bootstrap.servers`
  public KafkaOutboxProducer(Map<String, ?> properties) {
    var checked = new HashMap<String, Object>(properties);
    checked.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
    checked.put(ProducerConfig.ACKS_CONFIG, "all");
    checked.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    checked.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
    this.producer = new KafkaProducer<>(checked);
  }

  Producer<byte[], byte[]> producer() {
    return producer;
  }

  /// Closes the producer, after the records it has been given are sent
  @Override
  public void close() {
    producer.close();
  }
}
