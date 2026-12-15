/// The Kafka outbox: produces Kafka records from the transitions of a state machine, with the outbox of
/// transport-outbox and an idempotent Kafka producer.
module com.github.thxmasj.backend.transport.kafka.outbox {
  // The records are KafkaRecords
  requires transitive com.github.thxmasj.backend.transport.kafka;
  // The outbox requests are those of transport-outbox, with Kafka records as their messages
  requires transitive com.github.thxmasj.backend.transport.outbox;
  requires kafka.clients;

  exports com.github.thxmasj.backend.transport.kafka.outbox;
}
