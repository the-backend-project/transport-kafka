/// The Kafka inbox: consumes Kafka records into the state machine, with the inbox of transport-inbox, which
/// deduplicates them by their message id and routes them to an event on an entity of the application.
module com.github.thxmasj.backend.transport.kafka.inbox {
  // The records are KafkaRecords
  requires transitive com.github.thxmasj.backend.transport.kafka;
  // The inbox requests are built on transport-inbox, and expose its types, e.g. RoutedRequest, Outcome and
  // ReplyEventType
  requires transitive com.github.thxmasj.backend.transport.inbox;
  requires kafka.clients;

  exports com.github.thxmasj.backend.transport.kafka.inbox;
}
