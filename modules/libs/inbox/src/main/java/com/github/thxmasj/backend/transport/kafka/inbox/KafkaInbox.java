package com.github.thxmasj.backend.transport.kafka.inbox;

import static com.github.thxmasj.backend.core.Validated.invalid;
import static com.github.thxmasj.backend.core.Validated.valid;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EntityTypeGroup;
import com.github.thxmasj.backend.core.EventReference;
import com.github.thxmasj.backend.core.EventTrigger;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.Tuples.Tuple2;
import com.github.thxmasj.backend.core.Validated;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.inbox.ReplyEventType;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/// The Kafka inbox of an application: the [KafkaInboxRequest]s it consumes, and its `KafkaRequestRouting` entity type
/// routing a record consumed to the inbox request matching it. The inbox is created from the requests with
/// [#of(List)], and gives the entity types to create the state machine with, and the topics a [KafkaInboxConsumer]
/// subscribes to:
///
/// ```java
/// KafkaInbox inbox = KafkaInbox.of(List.of(OrderPlaced));
/// StateMachine stateMachine = new StateMachine(..., inbox.entityTypes(), ...);
/// KafkaInboxConsumer.Running consumer = new KafkaInboxConsumer(stateMachine, inbox, properties).start();
/// ```
///
/// The outcome of a record is what the inbox request gives it: accepted if the application completes it, rejected if
/// it is invalid, a repeat with other content or the application rejects it, and failed if the application fails to
/// process it. Every outcome is stored with the record, so the consumer commits the offset of a record with any of
/// them: a record consumed again would only get the same outcome. A record whose transaction fails, e.g. as the
/// database is unavailable, has no outcome, as nothing of it is stored, and is consumed again.
public interface KafkaInbox {

  /// Any Kafka inbox request, which an application completes by triggering a reply event type, such as
  /// [#RequestCompleted], on it, identified by the session, without knowing which inbox request it is:
  ///
  /// ```java
  /// .trigger(KafkaInbox.RequestCompleted).with(d -> tuple("Placed", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
  /// ```
  EntityTypeGroup Request = EntityTypeGroup.of(
      "KafkaRequest",
      UUID.fromString("5d1f0a8e-3b7c-4e29-9a64-c2e8f71b0d35"),
      entityType -> entityType instanceof KafkaInboxRequest<?>
  );

  EventType<KafkaRecord<byte[]>, Void> RequestReceived = KafkaInboxEventTypes.INSTANCE.requestReceived();
  /// The application accepted the record, with a description and the event the record caused
  ReplyEventType<Tuple2<String, EventReference>, Outcome> RequestCompleted = KafkaInboxEventTypes.INSTANCE.requestCompleted();
  /// The application rejected the record as invalid, with the reason and the event the record caused, if any. Its
  /// offset is committed.
  ReplyEventType<Tuple2<String, EventReference>, Outcome> InvalidRequestCompleted = KafkaInboxEventTypes.INSTANCE.invalidRequestCompleted();
  /// The application failed to process the record, with the reason and the event the record caused, if any. Its offset
  /// is committed, as the record is stored as failed, and its outcome is repeated if it is consumed again.
  ReplyEventType<Tuple2<String, EventReference>, Outcome> FailedRequestCompleted = KafkaInboxEventTypes.INSTANCE.failedRequestCompleted();
  /// The record's value, message id or entity is invalid
  EventType<String, Outcome> RequestRejectedAsInvalid = KafkaInboxEventTypes.INSTANCE.requestRejectedAsInvalid();
  /// The record repeats the message id of an earlier one with other content
  EventType<com.github.thxmasj.backend.core.Tuples.Tuple3<String, UUID, KafkaRecord<byte[]>>, KafkaRecord<byte[]>> RequestRejected = KafkaInboxEventTypes.INSTANCE.requestRejected();
  /// The record repeats an earlier one, and gets its outcome
  EventType<Outcome, Outcome> DuplicatedRequestCompleted = KafkaInboxEventTypes.INSTANCE.duplicatedRequestCompleted();
  /// The record matches no inbox request of its topic
  EventType<String, Void> RequestRejectedAsUnroutable = KafkaInboxEventTypes.INSTANCE.requestRejectedAsUnroutable();

  /// The inbox of the requests. It asks for no transitions, so that it may be a constant declared before the entity
  /// types the requests trigger events on and what their transitions refer to.
  ///
  /// Every inbox request is checked to take the replies its own processes may give, when the entity types of the inbox
  /// are first asked for, e.g. by the state machine, as for the HTTP inbox.
  ///
  /// @throws IllegalArgumentException if there are no requests
  static KafkaInbox of(List<KafkaInboxRequest<?>> requests) {
    return KafkaInboxEntityTypes.of(requests);
  }

  /// The entity type routing every record consumed to the inbox request matching it, and giving the consumer the
  /// outcome. A record matching no inbox request is rejected as unroutable, and not stored.
  EntityType requestRouting();

  /// The requests the inbox consumes
  List<KafkaInboxRequest<?>> requests();

  /// The topics of the requests, which the consumer subscribes to
  Set<String> topics();

  /// The entity types of the inbox, [#requestRouting()], the inbox requests, and the `MessageIds` and `RequestIndex` of
  /// the transport inbox, to create the state machine with. It also runs the entity types of the application the inbox
  /// requests trigger events on.
  ///
  /// @throws IllegalArgumentException if an inbox request doesn't take a reply its processes may give, which is
  ///                                  checked the first time they are asked for
  List<EntityType> entityTypes();

  /// Triggers a record consumed on a new entity of [#requestRouting()]. The correlation id of the events it triggers is
  /// taken from the header `correlation-id`, which the Kafka outbox adds to every record. A record without the header,
  /// or with one longer than 36 characters, which the event log doesn't store, gets a generated correlation id prefixed
  /// with `SYS-`.
  EventTrigger.Immediate<KafkaRecord<byte[]>, KafkaRecord<byte[]>, ?> trigger();

  /// Parses the value of a record as JSON of the type, and rejects a record without a value or with a value which isn't
  /// JSON of the type. It only parses, as `HttpInbox.jsonParser(type)` does: Bean Validation constraints of the type,
  /// e.g. `@NotNull`, aren't checked. It uses Jackson's reflection, so in a native image the type needs reachability
  /// metadata.
  static <T> Function<KafkaRecord<byte[]>, Validated<T>> jsonParser(Class<T> type) {
    return parser(DataType.json(type));
  }

  /// Parses the value of a record with the data type, and rejects a record without a value or with a value the data
  /// type can't unmarshal
  static <T> Function<KafkaRecord<byte[]>, Validated<T>> parser(DataType<T> valueType) {
    return record -> {
      if (record.value() == null)
        return invalid("The record has no value");
      try {
        return valid(valueType.unmarshal(record.value()));
      } catch (RuntimeException e) {
        return invalid("The value isn't " + valueType.name() + ": " + e.getMessage());
      }
    };
  }
}
