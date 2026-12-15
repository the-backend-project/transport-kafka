package com.github.thxmasj.backend.transport.kafka.outbox;

import static com.github.thxmasj.backend.transport.kafka.outbox.KafkaEventTypes.MetadataUnavailable;
import static com.github.thxmasj.backend.transport.kafka.outbox.KafkaEventTypes.ProducerBufferFull;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Acknowledged;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaReply.Refused;
import com.github.thxmasj.backend.transport.outbox.EventTypes;
import com.github.thxmasj.backend.transport.outbox.Transport;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.producer.BufferExhaustedException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/// Sends the records of an outbox, with values of type `V`, with a [KafkaOutboxProducer], and gives the broker's reply
final class KafkaTransport<V> implements Transport<KafkaRecord<V>, KafkaReply> {

  private final KafkaOutboxProducer producer;
  private final DataType<V> valueType;

  KafkaTransport(KafkaOutboxProducer producer, DataType<V> valueType) {
    this.producer = producer;
    this.valueType = valueType;
  }

  /// Sends the record once the producer has the metadata of its topic, waiting for it at most the time given, and
  /// gives the acknowledgement, or the refusal of an error which sending again won't change. The producer may block
  /// while it waits for the metadata or room in its buffer, so it is called on a thread which may block.
  @Override
  public Mono<KafkaReply> send(KafkaRecord<V> record, Duration maxWait) {
    // Fails before the record is handed to the producer: with a refusal for an error which waiting won't change, e.g.
    // a topic the producer may not write to, and else as the record certainly wasn't sent
    Mono<KafkaReply> beforeSend = Mono.fromCallable(() -> producer.producer().partitionsFor(record.topic()))
        .subscribeOn(Schedulers.boundedElastic())
        .timeout(maxWait)
        .then(Mono.<KafkaReply>empty())
        .onErrorResume(KafkaTransport::isRefusal, e -> Mono.just(refused(e)))
        .onErrorMap(e -> !(e instanceof NoMetadataException), NoMetadataException::new);
    return beforeSend.switchIfEmpty(Mono.<KafkaReply>create(sink -> producer.producer().send(producerRecord(record), (metadata, exception) -> {
          if (exception == null)
            sink.success(new Acknowledged(
                metadata.topic(),
                metadata.partition(),
                metadata.offset(),
                metadata.hasTimestamp() ? Instant.ofEpochMilli(metadata.timestamp()) : Instant.EPOCH
            ));
          else if (isRefusal(exception))
            sink.success(refused(exception));
          else
            sink.error(exception);
        })).subscribeOn(Schedulers.boundedElastic()));
  }

  /// Whether the failure is an error of Kafka which sending again won't change, e.g. a record which is too large
  private static boolean isRefusal(Throwable failure) {
    return failure instanceof ApiException && !(failure instanceof RetriableException);
  }

  private static Refused refused(Throwable failure) {
    return new Refused(failure.getClass().getSimpleName(), failure.getMessage());
  }

  private ProducerRecord<byte[], byte[]> producerRecord(KafkaRecord<V> record) {
    var headers = new ArrayList<Header>();
    for (KafkaRecord.Header header : record.headers())
      headers.add(new RecordHeader(header.name(), header.value()));
    return new ProducerRecord<>(
        record.topic(),
        record.partition(),
        record.timestamp() != null ? record.timestamp().toEpochMilli() : null,
        record.key(),
        record.value() != null ? valueType.marshal(record.value()) : null,
        headers
    );
  }

  /// @throws IllegalArgumentException if the record hasn't one header `message-id`, by which the consumer deduplicates
  ///                                  it, or has an offset, which only a record received has
  @Override
  public KafkaRecord<V> checked(KafkaRecord<V> record) {
    long messageIds = record.headers().stream().filter(h -> h.name().equals(KafkaRecord.MESSAGE_ID)).count();
    if (messageIds != 1)
      throw new IllegalArgumentException(
          "The record " + record + " has " + messageIds + " headers " + KafkaRecord.MESSAGE_ID + ", where it needs one, " +
          "by which the consumer deduplicates it. Create it with KafkaOutbox.record(..)."
      );
    if (record.offset() != null)
      throw new IllegalArgumentException("The record " + record + " has an offset, which only a record received has");
    return record;
  }

  @Override
  public List<EventType<Void, Void>> notSent() {
    return List.of(MetadataUnavailable, ProducerBufferFull);
  }

  /// `MetadataUnavailable` if the producer had no metadata of the topic in time, `ProducerBufferFull` if its buffer
  /// had no room in time, which both fail before the record is sent, and `TimeoutExpired` for the producer's own
  /// timeout, `delivery.timeout.ms`, after which the record may have been stored
  @Override
  public EventType<Void, Void> failure(Throwable failure) {
    return switch (failure) {
      case NoMetadataException _ -> MetadataUnavailable;
      case BufferExhaustedException _ -> ProducerBufferFull;
      case org.apache.kafka.common.errors.TimeoutException _ -> EventTypes.TimeoutExpired;
      default -> null;
    };
  }

  /// The producer had no metadata of the topic in time
  private static final class NoMetadataException extends RuntimeException {

    private NoMetadataException(Throwable cause) {
      super("No metadata of the topic: " + cause.getMessage(), cause);
    }
  }
}
