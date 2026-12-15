package com.github.thxmasj.backend.transport.kafka.inbox;

import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox.RequestReceived;
import static com.github.thxmasj.backend.transport.inbox.InboxIndex.Index;
import static com.github.thxmasj.backend.transport.inbox.InboxMessageIds.MessageIds;

import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventTrigger;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.inbox.InboxRouting;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.inbox.RequestDefinition;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/// The entity types of a Kafka inbox. The replies of the requests are checked when the entity types are first asked
/// for, e.g. by the state machine, rather than when the inbox is created, which asks for no transitions, so that the
/// inbox may be a constant declared before the entity types of the application and what their transitions refer to.
final class KafkaInboxEntityTypes implements KafkaInbox {

  private final InboxRouting<KafkaRecord<byte[]>, Outcome, Void> requestRouting;
  private final List<KafkaInboxRequest<?>> requests;
  private final Set<String> topics;
  private volatile List<EntityType> entityTypes;
  private final EventTrigger.Immediate<KafkaRecord<byte[]>, KafkaRecord<byte[]>, ?> trigger;

  private KafkaInboxEntityTypes(List<KafkaInboxRequest<?>> requests) {
    if (requests.isEmpty())
      throw new IllegalArgumentException("A Kafka inbox needs a request");
    this.requestRouting = new InboxRouting<>(
        "KafkaRequestRouting",
        UUID.fromString("b3e7c1d9-0f4a-4a6e-8d52-71c9e2f4a8b6"),
        requests.stream().<RequestDefinition<KafkaRecord<byte[]>, Outcome, Void, ?>>map(KafkaInboxRequest::definition).toList(),
        KafkaInboxEventTypes.TRANSPORT
    );
    this.requests = List.copyOf(requests);
    var topics = new LinkedHashSet<String>();
    requests.forEach(r -> topics.add(r.topic()));
    this.topics = java.util.Collections.unmodifiableSet(topics);
    this.trigger = EventTrigger.trigger(RequestReceived, requestRouting)
        .withCorrelationId(KafkaInboxEntityTypes::correlationId);
  }

  static KafkaInboxEntityTypes of(List<KafkaInboxRequest<?>> requests) {
    return new KafkaInboxEntityTypes(requests);
  }

  /// The longest correlation id the event log stores
  private static final int MAX_CORRELATION_ID_LENGTH = 36;

  /// The correlation id of the header, or a generated one if it has none, or one longer than the event log stores,
  /// which would fail the transaction of the record every time it is consumed, and so block its partition
  private static String correlationId(KafkaRecord<byte[]> record) {
    String correlationId = record.headerValue(KafkaRecord.CORRELATION_ID);
    if (correlationId == null || correlationId.isBlank() || correlationId.length() > MAX_CORRELATION_ID_LENGTH)
      return "SYS-" + ThreadLocalRandom.current().nextLong(1000000000000000000L, Long.MAX_VALUE);
    return correlationId;
  }

  @Override
  public EntityType requestRouting() {
    return requestRouting;
  }

  @Override
  public List<KafkaInboxRequest<?>> requests() {
    return requests;
  }

  @Override
  public Set<String> topics() {
    return topics;
  }

  /// @throws IllegalArgumentException if an inbox request doesn't take a reply its processes may give
  @Override
  public List<EntityType> entityTypes() {
    var entityTypes = this.entityTypes;
    if (entityTypes == null) {
      requestRouting.checkReplies();
      var list = new ArrayList<EntityType>();
      list.add(requestRouting);
      list.addAll(requests);
      list.add(MessageIds);
      list.add(Index);
      entityTypes = this.entityTypes = List.copyOf(list);
    }
    return entityTypes;
  }

  @Override
  public EventTrigger.Immediate<KafkaRecord<byte[]>, KafkaRecord<byte[]>, ?> trigger() {
    return trigger;
  }
}
