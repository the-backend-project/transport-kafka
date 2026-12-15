package com.github.thxmasj.backend.transport.kafka.inbox;

import static com.github.thxmasj.backend.core.Validated.invalid;
import static com.github.thxmasj.backend.core.Validated.valid;

import com.github.thxmasj.backend.core.EntitySelector;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.State;
import com.github.thxmasj.backend.core.TransitionModel;
import com.github.thxmasj.backend.core.Validated;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.inbox.Checks;
import com.github.thxmasj.backend.transport.inbox.InboxProcess;
import com.github.thxmasj.backend.transport.inbox.InboxRequest;
import com.github.thxmasj.backend.transport.inbox.InboxTransitions;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.inbox.RequestDefinition;
import com.github.thxmasj.backend.transport.inbox.Route;
import com.github.thxmasj.backend.transport.inbox.RoutedRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/// A Kafka inbox request: an entity type whose entities are the records of a topic the application consumes, with a
/// value parsed to type `T`, which trigger an event on an entity of the application. `KafkaRequestRouting` routes a
/// record consumed to the first inbox request of its topic matching it, which validates it, deduplicates it by its
/// message id, dispatches it to the application and waits for the application to complete it by triggering a reply
/// event type on it, e.g. [KafkaInbox#RequestCompleted] (see [KafkaInbox#Request]).
///
/// ```java
/// KafkaInboxRequest<Order> OrderPlaced = KafkaInboxRequest
///     .topic("orders")
///     .contentParser(KafkaInbox.jsonParser(Order.class))
///     .process(PlaceOrder, Orders, RoutedRequest::body, newEntity())
///     .build("OrderPlaced", UUID.fromString("..."));
/// ```
///
/// Every record is deduplicated by its message id: by default the header `message-id`, which the Kafka outbox adds to
/// every record, or the topic, partition and offset of a record without it, e.g. `orders-3@42`. A record whose message
/// id is taken by an earlier one gets the outcome of the first, and is not dispatched again, so a record delivered
/// again, e.g. as the consumer stopped before it committed the offset, or sent again by a producer, is processed once.
/// A record is compared with the first one with the message id without its partition, offset and timestamp, which
/// differ for a record sent again.
///
/// A record which can't be parsed, has no message id, or has an entity which can't be found, is stored as rejected,
/// with the reason, and its offset is committed, rather than blocking its partition or being dropped, so it shows in
/// the event log and the backoffice. A record repeating the message id of an earlier one with other content is
/// rejected too. The application rejects a record by completing it with [KafkaInbox#InvalidRequestCompleted].
///
/// @param <T> the type of the parsed value of the record
public final class KafkaInboxRequest<T> implements InboxRequest {

  private final String name;
  private final UUID id;
  private final String topic;
  private final RequestDefinition<KafkaRecord<byte[]>, Outcome, Void, T> definition;
  private final Map<State, List<TransitionModel<?, ?>>> transitions;

  private KafkaInboxRequest(Builder<T> builder, String name, UUID id) {
    this.name = Objects.requireNonNull(name, "name");
    this.id = Objects.requireNonNull(id, "id");
    this.topic = builder.topic;
    List<Process<T, ?>> processes = List.copyOf(builder.processes);
    var checks = new Checks<KafkaRecord<byte[]>, T, Void>(
        builder.contentParser,
        builder.deduplicateOn,
        null,
        processes.stream().map(p -> new Route<KafkaRecord<byte[]>, T>(p.content() == null ? null : p.content().predicate(), p.selector())).toList()
    );
    String topic = builder.topic;
    Predicate<KafkaRecord<byte[]>> matcher = builder.matcher;
    this.definition = new RequestDefinition<>(
        this,
        record -> record.topic().equals(topic) && matcher.test(record),
        checks,
        processes.stream().<InboxProcess<KafkaRecord<byte[]>, T, ?>>map(KafkaInboxRequest::inboxProcess).toList(),
        builder.normalizer,
        List.of(),
        null,
        UnaryOperator.identity(),
        UnaryOperator.identity(),
        _ -> false
    );
    this.transitions = InboxTransitions.of(definition, KafkaInboxEventTypes.TRANSPORT);
  }

  private static <T, U> InboxProcess<KafkaRecord<byte[]>, T, U> inboxProcess(Process<T, U> process) {
    return new InboxProcess<>(
        process.content() != null ? process.content().description() : null,
        process.eventType(),
        process.entityType(),
        process.input()
    );
  }

  /// Starts building an inbox request taking the records of the topic, which the consumer of the inbox subscribes to
  ///
  /// @throws IllegalArgumentException if the topic is empty
  public static ContentStep topic(String topic) {
    Objects.requireNonNull(topic, "topic");
    if (topic.isEmpty())
      throw new IllegalArgumentException("The topic is empty");
    return new ContentStep(topic, _ -> true);
  }

  @Override
  public String name() {
    return name;
  }

  @Override
  public UUID id() {
    return id;
  }

  @Override
  public String toString() {
    return name;
  }

  @Override
  public Map<State, List<TransitionModel<?, ?>>> transitions() {
    return transitions;
  }

  /// The topic of the records of the inbox request
  public String topic() {
    return topic;
  }

  RequestDefinition<KafkaRecord<byte[]>, Outcome, Void, T> definition() {
    return definition;
  }

  /// A predicate on the parsed value of a record, choosing the process of the record
  ///
  /// @param description describes the predicate in the diagram of the inbox request, e.g. `status == Accepted`
  public record Content<T>(String description, Predicate<T> predicate) {

    public Content {
      Objects.requireNonNull(description);
      Objects.requireNonNull(predicate);
    }
  }

  /// A predicate on the parsed value of a record, choosing the process of the record
  ///
  /// @param description describes the predicate in the diagram of the inbox request, e.g. `status == Accepted`
  public static <T> Content<T> when(String description, Predicate<T> predicate) {
    return new Content<>(description, predicate);
  }

  /// The event triggered on the application for a record
  record Process<T, U>(
      Content<T> content,
      EventType<U, ?> eventType,
      EntityType entityType,
      Function<RoutedRequest<KafkaRecord<byte[]>, T>, U> input,
      BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
  ) {}

  /// The step introducing the type of the parsed value of a record, and, optionally, a matcher choosing among the
  /// records of the topic
  public static final class ContentStep {

    private final String topic;
    private final Predicate<KafkaRecord<byte[]>> matcher;

    private ContentStep(String topic, Predicate<KafkaRecord<byte[]>> matcher) {
      this.topic = topic;
      this.matcher = matcher;
    }

    /// Takes only the records of the topic the matcher matches, e.g. by a header with the type of the record, so that
    /// the records of a topic can be inbox requests of their own. The routing tries the inbox requests in the order of
    /// the inbox, and a record of a topic matching none of them is rejected as unroutable, and committed without being
    /// stored.
    public ContentStep matching(Predicate<KafkaRecord<byte[]>> matcher) {
      return new ContentStep(topic, Objects.requireNonNull(matcher));
    }

    /// The value of a record is parsed by the parser, e.g. [KafkaInbox#jsonParser(Class)], and the record is rejected if
    /// it is invalid
    public <T> Builder<T> contentParser(Function<KafkaRecord<byte[]>, Validated<T>> contentParser) {
      return new Builder<>(topic, matcher, Objects.requireNonNull(contentParser));
    }

    /// The value of a record is ignored
    public Builder<Void> noContent() {
      return new Builder<>(topic, matcher, _ -> valid(null));
    }
  }

  /// Builds an inbox request. A process is required, the rest is optional.
  public static final class Builder<T> {

    private final String topic;
    private final Predicate<KafkaRecord<byte[]>> matcher;
    private final Function<KafkaRecord<byte[]>, Validated<T>> contentParser;
    private BiFunction<KafkaRecord<byte[]>, T, Validated<String>> deduplicateOn = (record, _) -> messageId(record);
    private UnaryOperator<KafkaRecord<byte[]>> normalizer = KafkaInboxRequest::withoutPosition;
    private final List<Process<T, ?>> processes = new ArrayList<>();

    private Builder(
        String topic,
        Predicate<KafkaRecord<byte[]>> matcher,
        Function<KafkaRecord<byte[]>, Validated<T>> contentParser
    ) {
      this.topic = topic;
      this.matcher = matcher;
      this.contentParser = contentParser;
    }

    /// The message id of a record, by which a record delivered or sent again is recognised and gets the outcome of the
    /// first one, instead of the header `message-id`, or the topic, partition and offset of a record without it. The
    /// message ids are shared by every inbox of the state machine, so they must be unique across them all.
    public Builder<T> deduplicateOn(BiFunction<KafkaRecord<byte[]>, T, Validated<String>> deduplicateOn) {
      this.deduplicateOn = Objects.requireNonNull(deduplicateOn);
      return this;
    }

    /// Normalizes a record before it is compared with the first record with the same message id, instead of leaving
    /// out its partition, offset and timestamp. A record equal to the first one after normalizing is a repeat, and gets
    /// its outcome, and another is rejected.
    public Builder<T> normalizer(UnaryOperator<KafkaRecord<byte[]>> normalizer) {
      this.normalizer = Objects.requireNonNull(normalizer);
      return this;
    }

    /// The event a record triggers on the application, whatever its content. With processes chosen by the content
    /// before it, it is taken when none of them matches.
    ///
    /// @param eventType  the event type triggered
    /// @param entityType the entity type of the entity the event is triggered on
    /// @param input      creates the data of the event from the record
    /// @param selector   selects the entity the event is triggered on, e.g. [#newEntity()]
    public <U> Builder<T> process(
        EventType<U, ?> eventType,
        EntityType entityType,
        Function<RoutedRequest<KafkaRecord<byte[]>, T>, U> input,
        BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
    ) {
      return addProcess(null, eventType, entityType, input, selector);
    }

    /// The event a record with the content triggers on the application. The processes are tried in the order they are
    /// given, the first one whose content matches is taken, and a record matching none is rejected.
    public <U> Builder<T> process(
        Content<T> content,
        EventType<U, ?> eventType,
        EntityType entityType,
        Function<RoutedRequest<KafkaRecord<byte[]>, T>, U> input,
        BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
    ) {
      return addProcess(Objects.requireNonNull(content), eventType, entityType, input, selector);
    }

    /// The event, without data, a record triggers on the application, whatever its content
    public Builder<T> process(
        EventType<Void, ?> eventType,
        EntityType entityType,
        BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
    ) {
      return addProcess(null, eventType, entityType, _ -> null, selector);
    }

    /// The event, without data, a record with the content triggers on the application
    public Builder<T> process(
        Content<T> content,
        EventType<Void, ?> eventType,
        EntityType entityType,
        BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
    ) {
      return addProcess(Objects.requireNonNull(content), eventType, entityType, _ -> null, selector);
    }

    private <U> Builder<T> addProcess(
        Content<T> content,
        EventType<U, ?> eventType,
        EntityType entityType,
        Function<RoutedRequest<KafkaRecord<byte[]>, T>, U> input,
        BiFunction<KafkaRecord<byte[]>, T, ? extends Validated<? extends EntitySelector>> selector
    ) {
      processes.add(new Process<>(
          content,
          Objects.requireNonNull(eventType),
          Objects.requireNonNull(entityType),
          Objects.requireNonNull(input),
          Objects.requireNonNull(selector)
      ));
      return this;
    }

    /// @throws IllegalArgumentException if the inbox request has no process, or a process without a content predicate
    ///                                  isn't the last one
    public KafkaInboxRequest<T> build(String name, UUID id) {
      return new KafkaInboxRequest<>(this, name, id);
    }
  }

  /// The message id of a record: its header `message-id`, or else its topic, partition and offset, e.g. `orders-3@42`
  static Validated<String> messageId(KafkaRecord<byte[]> record) {
    String header = record.headerValue(KafkaRecord.MESSAGE_ID);
    if (header != null) {
      if (header.isBlank())
        return invalid("The header " + KafkaRecord.MESSAGE_ID + " is blank");
      return valid(header);
    }
    if (record.partition() == null || record.offset() == null)
      return invalid("The record has neither the header " + KafkaRecord.MESSAGE_ID + " nor a partition and offset");
    return valid(record.topic() + "-" + record.partition() + "@" + record.offset());
  }

  /// The record without its partition, offset and timestamp, which differ for a record sent again
  static KafkaRecord<byte[]> withoutPosition(KafkaRecord<byte[]> record) {
    return new KafkaRecord<>(record.topic(), null, null, null, record.key(), record.headers(), record.value());
  }

  /// The existing entity with the id. An entity can't be created with an id from a record, as it would not be
  /// time-ordered.
  public static Validated<EntitySelector> entityId(String s) {
    if (s == null)
      return invalid("Entity id is missing");
    try {
      return valid(EntitySelector.entityId(UUID.fromString(s)));
    } catch (IllegalArgumentException e) {
      return invalid("Entity id is invalid: " + e.getMessage());
    }
  }

  /// The existing entity with the id
  public static Validated<EntitySelector> entityId(UUID uuid) {
    if (uuid == null)
      return invalid("Entity id is missing");
    return valid(EntitySelector.entityId(uuid));
  }

  /// A new entity for every record
  public static <T> BiFunction<KafkaRecord<byte[]>, T, Validated<EntitySelector>> newEntity() {
    return (_, _) -> valid(EntitySelector.newEntity());
  }
}
