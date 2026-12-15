package com.github.thxmasj.backend.transport.kafka.inbox.internal;

import static java.lang.System.Logger.Level.WARNING;

import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/// Processes the records of a Kafka inbox, however they were received: polled by the consumer of the inbox, or
/// delivered by the Azure Functions host. Each record is triggered on the inbox's routing, in a transaction of the
/// state machine, and has an outcome once the transaction is committed. The records of a partition are processed one
/// at a time, in order, until one fails, and the partitions in parallel.
///
/// Shared by the modules of the Kafka transport only.
public final class RecordProcessor {

  private static final System.Logger logger = System.getLogger(RecordProcessor.class.getName());

  private final StateMachine stateMachine;
  private final KafkaInbox inbox;
  private final Duration processingTimeout;

  /// @throws IllegalArgumentException if the state machine doesn't run the inbox's routing
  public RecordProcessor(StateMachine stateMachine, KafkaInbox inbox, Duration processingTimeout) {
    this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    this.inbox = Objects.requireNonNull(inbox, "inbox");
    this.processingTimeout = Objects.requireNonNull(processingTimeout, "processingTimeout");
    if (!stateMachine.runs(inbox.requestRouting()))
      throw new IllegalArgumentException(
          "The state machine doesn't run the request routing of the inbox. Create it with the entity types of the same " +
          "inbox the records are given to."
      );
  }

  /// The time a record may take to get its outcome, after which it has failed
  public Duration processingTimeout() {
    return processingTimeout;
  }

  /// What became of the records of a partition: the offset after the last one with an outcome, or null if none has
  /// one, and the offset of the record which failed and why, which are null if none did
  public record PartitionResult(String topic, Integer partition, Long nextOffset, Long failedOffset, Throwable failure) {

    public boolean failed() {
      return failure != null;
    }
  }

  /// Processes the records, grouped by their topic and partition in the order they are given, and gives the result of
  /// each partition, in the order the partitions first appear. A partition stops at the first record which fails, and
  /// the records after it have no outcome.
  public Mono<List<PartitionResult>> process(List<KafkaRecord<byte[]>> records) {
    Map<List<Object>, List<KafkaRecord<byte[]>>> partitions = new LinkedHashMap<>();
    for (KafkaRecord<byte[]> record : records)
      partitions.computeIfAbsent(partitionKey(record), _ -> new ArrayList<>()).add(record);
    return Flux.fromIterable(partitions.values())
        .flatMapSequential(this::processPartition)
        .collectList();
  }

  private static List<Object> partitionKey(KafkaRecord<byte[]> record) {
    // Arrays.asList, unlike List.of, takes a null partition
    return Arrays.asList(record.topic(), record.partition());
  }

  private Mono<PartitionResult> processPartition(List<KafkaRecord<byte[]>> records) {
    String topic = records.getFirst().topic();
    Integer partition = records.getFirst().partition();
    return Flux.fromIterable(records)
        .concatMap(record -> outcome(record)
            .map(_ -> new PartitionResult(topic, partition, record.offset() != null ? record.offset() + 1 : null, null, null))
            .onErrorResume(e -> {
              logger.log(WARNING, "The record " + position(record) + " of the Kafka inbox failed, and is to be delivered again", e);
              return Mono.just(new PartitionResult(topic, partition, null, record.offset(), e));
            }))
        .takeUntil(PartitionResult::failed)
        .reduce((last, next) -> new PartitionResult(
            topic,
            partition,
            next.nextOffset() != null ? next.nextOffset() : last.nextOffset(),
            next.failedOffset(),
            next.failure()
        ));
  }

  private static String position(KafkaRecord<byte[]> record) {
    return record.topic() + "-" + record.partition() + "@" + record.offset();
  }

  private Mono<Outcome> outcome(KafkaRecord<byte[]> record) {
    return Mono.defer(() -> stateMachine.onEvent(inbox.trigger(), record, processingTimeout)
        // The first event is the record received, the second the outcome
        .skip(1)
        .next()
        .map(event -> (Outcome) event.getUnmarshalledData())
        .switchIfEmpty(Mono.error(() -> new IllegalStateException("No outcome")))
        .timeout(processingTimeout));
  }
}
