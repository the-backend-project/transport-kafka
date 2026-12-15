/// Takes the Kafka records the Azure Functions host delivers to a custom handler, with its Kafka trigger, into the Kafka
/// inbox, as a filter of the HTTP server the custom handler is.
module com.github.thxmasj.backend.transport.kafka.functions {
  // The records are given to a KafkaInbox
  requires transitive com.github.thxmasj.backend.transport.kafka.inbox;
  // The filter is an HttpServer.Filter of the HTTP inbox
  requires transitive com.github.thxmasj.backend.http.inbox;

  exports com.github.thxmasj.backend.transport.kafka.functions;
}
