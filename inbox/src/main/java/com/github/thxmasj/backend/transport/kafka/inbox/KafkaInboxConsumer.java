package com.github.thxmasj.backend.transport.kafka.inbox;

import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.WARNING;

import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/// Consumes the records of the topics of a [KafkaInbox] into the state machine, with a Kafka consumer of a consumer
/// group. Each record is triggered on the inbox's routing, in a transaction of the state machine, and its offset is
/// committed only once the transaction is committed, so a record is processed at least once, and once only as the inbox
/// deduplicates it by its message id.
///
/// The records of a partition are processed one at a time, in order, and the partitions of a poll in parallel. The
/// offsets of the records with an outcome are committed after each poll, whatever the outcome, as it is stored with the
/// record (see [KafkaInbox]). A record whose transaction fails, or which has no outcome within the processing timeout,
/// stops its partition: the consumer seeks back to it, and consumes it again after the retry backoff, so that a record
/// is never skipped, e.g. while the database is unavailable.
///
/// ```java
/// KafkaInboxConsumer.Running consumer = new KafkaInboxConsumer(stateMachine, inbox, Map.of(
///         "bootstrap.servers", "localhost:9092",
///         "group.id", "orders"))
///     .start();
/// ...
/// consumer.close();
/// ```
///
/// The properties are those of a Kafka consumer, except that the consumer commits the offsets itself, so
/// `enable.auto.commit` is false, and that it reads the keys and values as bytes, so the deserializers are set. The
/// records of a poll, at most `max.poll.records`, are processed before the next poll, which must come within
/// `max.poll.interval.ms`, or the consumer leaves the group: the records of a partition take up to the processing
/// timeout each, so lower `max.poll.records` if they may take long.
public final class KafkaInboxConsumer {

  private static final System.Logger logger = System.getLogger(KafkaInboxConsumer.class.getName());

  private final StateMachine stateMachine;
  private final KafkaInbox inbox;
  private final Map<String, Object> properties;
  private final Duration processingTimeout;
  private final Duration retryBackoff;
  private final Duration pollTimeout;

  /// A consumer with a processing timeout of 30 seconds and a retry backoff of one second
  ///
  /// @param properties the properties of the Kafka consumer, with at least `bootstrap.servers` and `group.id`
  /// @throws IllegalArgumentException if the state machine doesn't run the inbox's routing, or the properties have no
  ///                                  `group.id`, which committing the offsets needs
  public KafkaInboxConsumer(StateMachine stateMachine, KafkaInbox inbox, Map<String, ?> properties) {
    this(stateMachine, inbox, checked(properties), Duration.ofSeconds(30), Duration.ofSeconds(1), Duration.ofMillis(500));
    if (!stateMachine.runs(inbox.requestRouting()))
      throw new IllegalArgumentException(
          "The state machine doesn't run the request routing of the inbox. Create it with the entity types of the same " +
          "inbox the consumer is given."
      );
  }

  private KafkaInboxConsumer(
      StateMachine stateMachine,
      KafkaInbox inbox,
      Map<String, Object> properties,
      Duration processingTimeout,
      Duration retryBackoff,
      Duration pollTimeout
  ) {
    this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
    this.inbox = Objects.requireNonNull(inbox, "inbox");
    this.properties = properties;
    this.processingTimeout = processingTimeout;
    this.retryBackoff = retryBackoff;
    this.pollTimeout = pollTimeout;
  }

  private static Map<String, Object> checked(Map<String, ?> properties) {
    var checked = new HashMap<String, Object>(properties);
    if (checked.get(ConsumerConfig.GROUP_ID_CONFIG) == null)
      throw new IllegalArgumentException("The consumer of a Kafka inbox needs a " + ConsumerConfig.GROUP_ID_CONFIG + " to commit the offsets");
    checked.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    checked.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    checked.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    return Map.copyOf(checked);
  }

  /// The consumer with the time a record may take to get its outcome, after which it is consumed again, 30 seconds by
  /// default
  ///
  /// @throws IllegalArgumentException if the timeout isn't positive
  public KafkaInboxConsumer processingTimeout(Duration processingTimeout) {
    return new KafkaInboxConsumer(stateMachine, inbox, properties, positive(processingTimeout, "processingTimeout"), retryBackoff, pollTimeout);
  }

  /// The consumer with the time a partition waits before a record whose transaction failed is consumed again, one
  /// second by default
  ///
  /// @throws IllegalArgumentException if the backoff is negative
  public KafkaInboxConsumer retryBackoff(Duration retryBackoff) {
    Objects.requireNonNull(retryBackoff, "retryBackoff");
    if (retryBackoff.isNegative())
      throw new IllegalArgumentException("The retry backoff " + retryBackoff + " is negative");
    return new KafkaInboxConsumer(stateMachine, inbox, properties, processingTimeout, retryBackoff, pollTimeout);
  }

  private static Duration positive(Duration duration, String name) {
    Objects.requireNonNull(duration, name);
    if (duration.isNegative() || duration.isZero())
      throw new IllegalArgumentException("The " + name + " " + duration + " isn't positive");
    return duration;
  }

  /// Subscribes to the topics of the inbox and consumes their records on a thread of its own, until it is closed
  public Running start() {
    var running = new PollLoop();
    running.thread.start();
    return running;
  }

  /// A consumer which is consuming, until it is closed
  public interface Running extends AutoCloseable {

    /// Stops consuming once the records being processed have their outcomes, commits their offsets, and leaves the
    /// consumer group. Records polled but not processed are consumed again, by this or another consumer of the group.
    @Override
    void close();
  }

  /// What became of the records of a partition of a poll: the offset to commit, of the record after the last one with
  /// an outcome, or null if none has one, and whether a record failed, which the partition is sought back to
  private record PartitionResult(TopicPartition partition, Long nextOffset, Long failedOffset) {}

  private final class PollLoop implements Running {

    private final Thread thread = Thread.ofPlatform().name("kafka-inbox-consumer").unstarted(this::run);
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final Map<TopicPartition, Instant> pausedUntil = new ConcurrentHashMap<>();
    private volatile boolean closing;

    private void run() {
      try (var consumer = new KafkaConsumer<byte[], byte[]>(properties)) {
        consumer.subscribe(inbox.topics(), new ConsumerRebalanceListener() {
          @Override
          public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            partitions.forEach(pausedUntil::remove);
          }

          @Override
          public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}
        });
        while (!closing) {
          resumeDue(consumer);
          ConsumerRecords<byte[], byte[]> records = consumer.poll(pollTimeout);
          if (!records.isEmpty())
            process(consumer, records);
        }
      } catch (RuntimeException e) {
        logger.log(ERROR, "The consumer of the Kafka inbox stopped", e);
      } finally {
        stopped.countDown();
      }
    }

    private void resumeDue(KafkaConsumer<byte[], byte[]> consumer) {
      var now = Instant.now();
      var due = new ArrayList<TopicPartition>();
      pausedUntil.forEach((partition, until) -> {
        if (!until.isAfter(now))
          due.add(partition);
      });
      if (due.isEmpty())
        return;
      due.forEach(pausedUntil::remove);
      var assigned = consumer.assignment();
      consumer.resume(due.stream().filter(assigned::contains).toList());
    }

    private void process(KafkaConsumer<byte[], byte[]> consumer, ConsumerRecords<byte[], byte[]> records) {
      List<PartitionResult> results = Flux.fromIterable(records.partitions())
          .flatMap(partition -> processPartition(partition, records.records(partition)))
          .collectList()
          .block();
      var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
      for (PartitionResult result : results) {
        if (result.nextOffset() != null)
          offsets.put(result.partition(), new OffsetAndMetadata(result.nextOffset()));
        if (result.failedOffset() != null) {
          consumer.seek(result.partition(), result.failedOffset());
          consumer.pause(List.of(result.partition()));
          pausedUntil.put(result.partition(), Instant.now().plus(retryBackoff));
        }
      }
      if (offsets.isEmpty())
        return;
      try {
        consumer.commitSync(offsets);
      } catch (RuntimeException e) {
        // The records are consumed again, by this or another consumer, and get the outcomes they have
        logger.log(WARNING, "The offsets " + offsets + " of the Kafka inbox weren't committed", e);
      }
    }

    /// Processes the records of the partition in order, until one fails
    private Mono<PartitionResult> processPartition(TopicPartition partition, List<ConsumerRecord<byte[], byte[]>> records) {
      return Flux.fromIterable(records)
          .concatMap(record -> outcome(record)
              .map(_ -> new PartitionResult(partition, record.offset() + 1, null))
              .onErrorResume(e -> {
                logger.log(WARNING, "The record " + partition + "@" + record.offset() + " of the Kafka inbox failed, and is consumed again", e);
                return Mono.just(new PartitionResult(partition, null, record.offset()));
              }))
          .takeUntil(result -> result.failedOffset() != null)
          .reduce((last, next) -> new PartitionResult(
              partition,
              next.nextOffset() != null ? next.nextOffset() : last.nextOffset(),
              next.failedOffset()
          ));
    }

    private Mono<Outcome> outcome(ConsumerRecord<byte[], byte[]> record) {
      return Mono.defer(() -> stateMachine.onEvent(inbox.trigger(), kafkaRecord(record), processingTimeout)
          // The first event is the record received, the second the outcome
          .skip(1)
          .next()
          .map(event -> (Outcome) event.getUnmarshalledData())
          .switchIfEmpty(Mono.error(() -> new IllegalStateException("No outcome")))
          .timeout(processingTimeout));
    }

    @Override
    public void close() {
      // Not woken up, which would fail the commit of the records being processed: the loop stops after the poll, which
      // returns within the poll timeout
      closing = true;
      try {
        if (!stopped.await(processingTimeout.multipliedBy(2).plusSeconds(30).toMillis(), TimeUnit.MILLISECONDS))
          logger.log(WARNING, "The consumer of the Kafka inbox didn't stop in time");
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /// The record as the inbox takes it
  static KafkaRecord<byte[]> kafkaRecord(ConsumerRecord<byte[], byte[]> record) {
    var headers = new ArrayList<KafkaRecord.Header>();
    for (Header header : record.headers())
      headers.add(new KafkaRecord.Header(header.key(), header.value()));
    return new KafkaRecord<>(
        record.topic(),
        record.partition(),
        record.offset(),
        record.timestamp() >= 0 ? Instant.ofEpochMilli(record.timestamp()) : null,
        record.key(),
        headers,
        record.value()
    );
  }
}
