package com.github.thxmasj.backend.transport.kafka.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Acknowledged;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Refused;
import java.time.Instant;

/// Marshals a reply as text, `Acknowledged <topic> <partition> <offset> <timestamp>` or `Refused <error>: <message>`.
/// Unlike JSON, it needs no reflection, so it works in a native image as it is.
final class KafkaReplyDataType implements DataType<KafkaReply> {

  static final KafkaReplyDataType INSTANCE = new KafkaReplyDataType();

  private KafkaReplyDataType() {}

  @Override
  public String name() {
    return "Kafka reply";
  }

  @Override
  public KafkaReply unmarshal(byte[] value) {
    String text = new String(value, UTF_8);
    if (text.startsWith("Acknowledged ")) {
      String[] parts = text.split(" ");
      if (parts.length != 5)
        throw new IllegalArgumentException("Not a Kafka reply: " + text);
      return new Acknowledged(parts[1], Integer.parseInt(parts[2]), Long.parseLong(parts[3]), Instant.parse(parts[4]));
    }
    if (text.startsWith("Refused ")) {
      String refusal = text.substring(8);
      int colon = refusal.indexOf(':');
      return colon < 0 ?
          new Refused(refusal, null) :
          new Refused(refusal.substring(0, colon), refusal.substring(colon + 1).stripLeading());
    }
    throw new IllegalArgumentException("Not a Kafka reply: " + text);
  }

  @Override
  public byte[] marshal(KafkaReply reply) {
    String text = switch (reply) {
      case Acknowledged a -> "Acknowledged " + a.topic() + " " + a.partition() + " " + a.offset() + " " + a.timestamp();
      case Refused r -> "Refused " + r.error() + (r.message() != null ? ": " + r.message() : "");
    };
    return text.getBytes(UTF_8);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof KafkaReplyDataType;
  }

  @Override
  public int hashCode() {
    return KafkaReplyDataType.class.hashCode();
  }
}
