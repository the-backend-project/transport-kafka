package com.github.thxmasj.backend.transport.kafka.outbox;

import static com.github.thxmasj.backend.core.Validated.valid;
import static java.util.Objects.requireNonNull;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.core.TransitionModelBuilder.TransitionContext;
import com.github.thxmasj.backend.transport.kafka.KafkaDataType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Acknowledged;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Refused;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnce;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnce.RetryContext;
import com.github.thxmasj.backend.transport.outbox.AtLeastOnceBuilder;
import com.github.thxmasj.backend.transport.outbox.Callback;
import java.time.Duration;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

/// Builder of [AtLeastOnce] outboxes sending Kafka records with values of type `V` with a [KafkaOutboxProducer]. It
/// builds the outbox with the generic `AtLeastOnceBuilder`, in Kafka's terms: a record is accepted when the broker
/// acknowledges it, and rejected when it is refused, permanently unless [#isRefusalTransient] says otherwise. Every
/// reply is valid, as the broker's replies are, so the outbox's settings for replies which aren't valid don't apply.
///
/// The settings without a default must be given before [#build]: [#producer], [#isAttemptAvailable] and
/// [#backoffAlgorithm].
public final class KafkaAtLeastOnceBuilder<V> {

  private final DataType<V> valueType;
  private KafkaOutboxProducer producer;
  private BiFunction<TransitionContext<Void>, KafkaRecord<V>, KafkaRecord<V>> repeatMessageCreator = (_, record) -> record;
  private Duration inflightTimeout = Duration.ofSeconds(10);
  private EntityType processType;
  private Callback<KafkaReply, ?> onSuccess;
  private Predicate<Refused> isRefusalTransient = _ -> false;
  private Predicate<RetryContext> isAttemptAvailable;
  private Function<RetryContext, Duration> backoffAlgorithm;

  KafkaAtLeastOnceBuilder(DataType<V> valueType) {
    this.valueType = requireNonNull(valueType, "valueType");
  }

  /// The producer sending the records
  public KafkaAtLeastOnceBuilder<V> producer(KafkaOutboxProducer producer) {
    this.producer = requireNonNull(producer);
    return this;
  }

  /// Makes the record of a redispatch, a retry or an accepted or dead request sent again, of the record of the original
  /// attempt, which it defaults to. The record sent again should keep the header `message-id`, so that the consumer
  /// recognises it.
  public KafkaAtLeastOnceBuilder<V> repeatMessageCreator(
      BiFunction<TransitionContext<Void>, KafkaRecord<V>, KafkaRecord<V>> repeatMessageCreator
  ) {
    this.repeatMessageCreator = requireNonNull(repeatMessageCreator);
    return this;
  }

  /// How long the broker's reply is waited for, ten seconds by default, after which the record is sent again
  public KafkaAtLeastOnceBuilder<V> inflightTimeout(Duration inflightTimeout) {
    this.inflightTimeout = requireNonNull(inflightTimeout);
    return this;
  }

  /// The entity type of the processes dispatching the records, which the callback is triggered on. None by default,
  /// which is sufficient as long as no callback is given.
  public KafkaAtLeastOnceBuilder<V> processType(EntityType processType) {
    this.processType = processType;
    return this;
  }

  /// The event triggered on the process when the broker acknowledges the record, the first time, with data the adapter
  /// makes of the acknowledgement. None by default.
  public <S> KafkaAtLeastOnceBuilder<V> onSuccess(EventType<S, ?> eventType, Function<Acknowledged, S> dataAdapter) {
    requireNonNull(dataAdapter);
    this.onSuccess = new Callback<>(requireNonNull(eventType), reply -> dataAdapter.apply((Acknowledged) reply));
    return this;
  }

  /// The event, without data, triggered on the process when the broker acknowledges the record, the first time
  public KafkaAtLeastOnceBuilder<V> onSuccess(EventType<Void, ?> eventType) {
    return onSuccess(eventType, _ -> null);
  }

  /// Whether a refusal is transient, so that the record is sent again, e.g. a topic the producer may not write to yet.
  /// By default a refusal is permanent, and the request is dead.
  public KafkaAtLeastOnceBuilder<V> isRefusalTransient(Predicate<Refused> isRefusalTransient) {
    this.isRefusalTransient = requireNonNull(isRefusalTransient);
    return this;
  }

  /// Whether the record is sent again, or given up
  public KafkaAtLeastOnceBuilder<V> isAttemptAvailable(Predicate<RetryContext> isAttemptAvailable) {
    this.isAttemptAvailable = requireNonNull(isAttemptAvailable);
    return this;
  }

  /// How long to wait before the record is sent again
  public KafkaAtLeastOnceBuilder<V> backoffAlgorithm(Function<RetryContext, Duration> backoffAlgorithm) {
    this.backoffAlgorithm = requireNonNull(backoffAlgorithm);
    return this;
  }

  /// @throws NullPointerException if a setting without a default wasn't given
  public AtLeastOnce<KafkaRecord<V>> build(String name, UUID id) {
    var isRefusalTransient = this.isRefusalTransient;
    return AtLeastOnceBuilder.of(
            new KafkaTransport<>(requireNonNull(producer, "producer"), valueType),
            KafkaDataType.forRecord(valueType),
            KafkaReplyDataType.INSTANCE,
            KafkaReplyDataType.INSTANCE
        )
        .repeatMessageCreator(repeatMessageCreator)
        .inflightTimeout(inflightTimeout)
        .processType(processType)
        .onSuccess(onSuccess)
        .replyParser((_, reply) -> valid(reply))
        .isAccepted(reply -> reply instanceof Acknowledged)
        .isFailureTransient(reply -> reply instanceof Refused refused && isRefusalTransient.test(refused))
        // Every reply of the broker is valid
        .isRejectedByInvalidReply(_ -> false)
        .isFailureByInvalidReplyTransient(_ -> true)
        .isAttemptAvailable(requireNonNull(isAttemptAvailable, "isAttemptAvailable"))
        .backoffAlgorithm(requireNonNull(backoffAlgorithm, "backoffAlgorithm"))
        .build(name, id);
  }
}
