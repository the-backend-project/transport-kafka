package com.github.thxmasj.backend.transport.kafka.diagrams;

import static com.github.thxmasj.backend.core.EntityType.Begin;
import static com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest.newEntity;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.EventType;
import com.github.thxmasj.backend.diagram.StateDiagramFormatter;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxRequest;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutbox;
import com.github.thxmasj.backend.transport.kafka.outbox.KafkaOutboxProducer;
import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/// Draws the diagrams of the README into `docs/images`: the state diagrams of a Kafka inbox request and of a Kafka
/// outbox request. Run from the repository root.
public final class Main {

  private static final String directory = "docs/images/";

  private Main() {}

  public static void main(String[] args) throws IOException {
    var orderPlaced = EventType.of("Order placed", UUID.fromString("5a2e7c9b-1d4f-4e86-a3b0-8c6f2d1e9a57"), DataType.string(), DataType.none());
    var orders = EntityType.of("Order", UUID.fromString("2b9e6a1d-8f3c-4d75-b0a4-1e7c5f9d3b62"), () -> Map.of(Begin, List.of()));
    var placeOrder = KafkaInboxRequest.topic("orders")
        .contentParser(KafkaInbox.parser(DataType.string()))
        .process(orderPlaced, orders, r -> r.body(), newEntity())
        .build("PlaceOrder", UUID.fromString("c3f7a2e9-4b1d-4f68-8a35-0e9d6b2c7f14"));
    stateDiagram("kafka-inbox-request", placeOrder);
    // The producer connects only when it sends
    try (var producer = new KafkaOutboxProducer(Map.of("bootstrap.servers", "localhost:9092"))) {
      var sendOrder = KafkaOutbox.atLeastOnce(DataType.string())
          .producer(producer)
          .isAttemptAvailable(retry -> retry.attemptNumber() < 10)
          .backoffAlgorithm(_ -> Duration.ofSeconds(1))
          .build("SendOrder", UUID.fromString("e8b3d1f6-2a9c-4c57-91e4-6d0b7a3f5c28"));
      stateDiagram("kafka-outbox-request", sendOrder);
    }
  }

  private static void stateDiagram(String fileName, EntityType entityType) throws IOException {
    System.out.println(new StateDiagramFormatter(entityType).formatToImage(new File(directory, fileName + ".svg")));
  }
}
