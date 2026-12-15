package com.github.thxmasj.backend.transport.kafka.outbox;

import com.github.thxmasj.backend.core.EventType;
import java.util.UUID;

/// The event types of the failures of a Kafka record, besides those every outbox has (see
/// `com.github.thxmasj.backend.transport.outbox.EventTypes`). A failure after the record was handed to the producer
/// is the outbox's own: `TimeoutExpired` for a timeout, e.g. as `delivery.timeout.ms` passed, and `SendFailed` for any
/// other error which sending again may change, e.g. a broker which isn't available, after both of which the record may
/// have been stored.
public interface KafkaEventTypes {

  /// The producer had no metadata of the topic in time, e.g. as no broker could be reached, so the record wasn't sent
  EventType<Void, Void> MetadataUnavailable = EventType.of(
      "Metadata unavailable",
      UUID.fromString("0b6f8a2e-4c1d-4e93-a7f5-3d9c2b1e8f40")
  );
  /// The producer's buffer was full in time, as records are produced faster than the brokers take them, so the record
  /// wasn't sent
  EventType<Void, Void> ProducerBufferFull = EventType.of(
      "Producer buffer full",
      UUID.fromString("c4a19e7d-2b5f-4f08-9d36-8e1a7c5b2f93")
  );
}
