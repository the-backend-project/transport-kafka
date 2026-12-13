package com.github.thxmasj.backend.transport.kafka.inbox;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.transport.kafka.KafkaDataType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.inbox.InboxEventTypes;
import com.github.thxmasj.backend.transport.inbox.InboxTransport;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.inbox.OutcomeReplies;

/// The event types of the Kafka inbox requests, stored as Kafka records and outcomes, made once for the constants of
/// [KafkaInbox], and what the transitions of the inbox requests are given of Kafka. A record has no authorization, so
/// the refusals are of type [Void], and never given.
final class KafkaInboxEventTypes {

  static final InboxEventTypes<KafkaRecord<byte[]>, Outcome, Void> INSTANCE = InboxEventTypes.of(
      KafkaDataType.forRecord(),
      OutcomeDataType.INSTANCE,
      DataType.none()
  );

  /// The inbox requests and their routing reply with the outcome of each record, which the consumer commits the offset
  /// of unless it failed
  static final InboxTransport<KafkaRecord<byte[]>, Outcome, Void> TRANSPORT = new InboxTransport<>(
      INSTANCE,
      new OutcomeReplies<>(_ -> null),
      "Kafka record",
      "Complete it with one of the reply event types of KafkaInbox, e.g. KafkaInbox.RequestCompleted"
  );

  private KafkaInboxEventTypes() {}
}
