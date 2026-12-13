package com.github.thxmasj.backend.transport.kafka.outbox;

import java.time.Instant;
import java.util.Objects;

/// The reply of the broker to a record the Kafka outbox sends: its acknowledgement, with where the record is stored, or
/// its refusal, e.g. of a record which is too large, or of a topic which doesn't exist or the producer may not write to.
/// A record is sent again after a failure with no reply, e.g. a timeout, but not after a refusal, unless
/// [KafkaAtLeastOnceBuilder#isRefusalTransient] says so.
public sealed interface KafkaReply {

  /// The broker stored the record
  ///
  /// @param partition the partition the record is stored in
  /// @param offset    the offset of the record in the partition
  /// @param timestamp the timestamp of the record
  record Acknowledged(String topic, int partition, long offset, Instant timestamp) implements KafkaReply {

    public Acknowledged {
      Objects.requireNonNull(topic, "topic");
      Objects.requireNonNull(timestamp, "timestamp");
    }
  }

  /// The broker or the producer refused the record, with an error which sending it again won't change
  ///
  /// @param error   the name of the error, the simple name of Kafka's exception, e.g. `RecordTooLargeException`
  /// @param message the message of the error
  record Refused(String error, String message) implements KafkaReply {

    public Refused {
      Objects.requireNonNull(error, "error");
    }
  }
}
