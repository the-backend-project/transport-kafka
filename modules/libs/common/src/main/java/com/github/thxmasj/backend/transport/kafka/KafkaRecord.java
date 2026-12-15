package com.github.thxmasj.backend.transport.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/// A Kafka record, with a value of type `V`: one received by the Kafka inbox, with its partition, offset and timestamp,
/// or one the Kafka outbox sends, which has none of them until the broker has stored it. The key, the values of the
/// headers and the value may be any bytes, as Kafka doesn't say what they are.
///
/// @param topic     the topic of the record
/// @param partition the partition of a record received, or null for one to send, which the producer chooses from the key
/// @param offset    the offset of a record received in its partition, or null for one to send
/// @param timestamp the timestamp of a record received, or null for one to send, which the producer gives the time it is
///                  sent
/// @param key       the key, or null for none
/// @param headers   the headers, in order. A name may be given more than once.
/// @param value     the value, or null for none, e.g. a tombstone on a compacted topic
/// @param <V>       the type of the value
public record KafkaRecord<V>(
    String topic,
    Integer partition,
    Long offset,
    Instant timestamp,
    byte[] key,
    List<Header> headers,
    V value
) {

  /// The name of the header with the id of the message, by which a consumer recognises a record sent again. The Kafka
  /// outbox adds it to every record, and the Kafka inbox deduplicates on it by default.
  public static final String MESSAGE_ID = "message-id";
  /// The name of the header with the sequence number of a record among those of the entity which sent it, which grows
  /// with every record the entity sends, so that a consumer can put the records of an entity in order, as the outbox
  /// doesn't keep it: a record sent again may overtake one sent after it.
  public static final String SEQUENCE_NUMBER = "sequence-number";
  /// The name of the header with the correlation id of the events which sent the record, which the Kafka inbox gives
  /// the events a record causes
  public static final String CORRELATION_ID = "correlation-id";

  /// A header of a record. Its value may be any bytes, or null.
  public record Header(String name, byte[] value) {

    public Header {
      Objects.requireNonNull(name, "name");
    }

    /// A header with the value in UTF-8
    public static Header of(String name, String value) {
      return new Header(name, value != null ? value.getBytes(UTF_8) : null);
    }

    /// The value in UTF-8, or null if it has none
    public String stringValue() {
      return value != null ? new String(value, UTF_8) : null;
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof Header(String n, byte[] v) && name.equals(n) && Arrays.equals(value, v);
    }

    @Override
    public int hashCode() {
      return 31 * name.hashCode() + Arrays.hashCode(value);
    }

    @Override
    public String toString() {
      return name + ": " + stringValue();
    }
  }

  /// @throws NullPointerException if the topic or the headers are null
  /// @throws IllegalArgumentException if the topic is empty
  public KafkaRecord {
    Objects.requireNonNull(topic, "topic");
    if (topic.isEmpty())
      throw new IllegalArgumentException("The topic is empty");
    headers = List.copyOf(headers);
    key = key != null ? key.clone() : null;
  }

  /// A record to send to the topic, with the key in UTF-8, or null for none, and no headers
  public static <V> KafkaRecord<V> of(String topic, String key, V value) {
    return new KafkaRecord<>(topic, null, null, null, key != null ? key.getBytes(UTF_8) : null, List.of(), value);
  }

  @Override
  public byte[] key() {
    return key != null ? key.clone() : null;
  }

  /// The key in UTF-8, or null if the record has none
  public String keyString() {
    return key != null ? new String(key, UTF_8) : null;
  }

  /// The value of the last header with the name, in UTF-8, or null if there is none, as Kafka's
  /// `Headers.lastHeader(..)` gives
  public String headerValue(String name) {
    for (Header header : headers.reversed())
      if (header.name().equals(name))
        return header.stringValue();
    return null;
  }

  /// The record with the header added after the others
  public KafkaRecord<V> withHeader(String name, String value) {
    var headers = new ArrayList<>(this.headers);
    headers.add(Header.of(name, value));
    return new KafkaRecord<>(topic, partition, offset, timestamp, key, headers, value());
  }

  /// The record without the headers with the name
  public KafkaRecord<V> withoutHeader(String name) {
    return new KafkaRecord<>(
        topic,
        partition,
        offset,
        timestamp,
        key,
        headers.stream().filter(h -> !h.name().equals(name)).toList(),
        value
    );
  }

  /// The record with its value mapped by the function, e.g. marshalled
  public <U> KafkaRecord<U> map(Function<V, U> mapper) {
    return new KafkaRecord<>(topic, partition, offset, timestamp, key, headers, value != null ? mapper.apply(value) : null);
  }

  /// Whether the record has the topic, partition, offset, timestamp, key, headers and value of the other. A value of
  /// bytes is compared by its content.
  @Override
  public boolean equals(Object o) {
    return o instanceof KafkaRecord<?> that &&
        topic.equals(that.topic) &&
        Objects.equals(partition, that.partition) &&
        Objects.equals(offset, that.offset) &&
        Objects.equals(timestamp, that.timestamp) &&
        Arrays.equals(key, that.key) &&
        headers.equals(that.headers) &&
        (value instanceof byte[] a && that.value instanceof byte[] b ? Arrays.equals(a, b) : Objects.equals(value, that.value));
  }

  @Override
  public int hashCode() {
    return Objects.hash(topic, partition, offset, timestamp, Arrays.hashCode(key), headers,
        value instanceof byte[] a ? Arrays.hashCode(a) : Objects.hashCode(value));
  }

  /// The topic, partition and offset, and the key, without the headers and the value, which may be large or secret
  @Override
  public String toString() {
    return "KafkaRecord[" + topic + (partition != null ? "-" + partition : "") + (offset != null ? "@" + offset : "") +
        (key != null ? ", key=" + keyString() : "") + "]";
  }
}
