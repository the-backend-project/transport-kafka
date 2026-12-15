package com.github.thxmasj.backend.transport.kafka.outbox;

import com.github.thxmasj.backend.core.EntityType;
import com.github.thxmasj.backend.core.Listener;
import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.core.database.DataSourceBuilder;
import com.github.thxmasj.backend.core.database.Database;
import com.github.thxmasj.backend.core.database.DatabaseClient.Config;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.function.Predicate;
import reactor.core.publisher.Mono;

/// The test database, SQL Server on port 11433 (bin/start-mssql.sh), and the Kafka broker on port 19092
/// (bin/start-kafka.sh)
final class TestEnvironment {

  static final String BOOTSTRAP_SERVERS = System.getProperty("kafka.bootstrap.servers", "localhost:19092");

  private static final Database database = Database.named("mssql");

  private TestEnvironment() {}

  /// A state machine on a new schema of the test database, telling the recorder what it stores
  ///
  /// @param delayer delays the storing of a transaction's changes, or fails it
  static StateMachine stateMachine(
      List<? extends EntityType> entityTypes,
      Recorder recorder,
      Function<List<String>, Mono<Void>> delayer
  ) {
    return StateMachine.builder(entityTypes, database, database.client(config("testlogin", "Please_hide_me!")), "kafka-" + UUID.randomUUID())
        .createSchema(new DataSourceBuilder(database, config("testadmin", "Please_hide_me_too!")).build(), "Test")
        .listener(recorder)
        .delayer(delayer)
        .build();
  }

  static StateMachine stateMachine(List<? extends EntityType> entityTypes, Recorder recorder) {
    return stateMachine(entityTypes, recorder, _ -> Mono.empty());
  }

  static Map<String, Object> kafka(Map<String, Object> properties) {
    var all = new java.util.HashMap<String, Object>(properties);
    all.put("bootstrap.servers", BOOTSTRAP_SERVERS);
    return all;
  }

  private static Config config(String username, String password) {
    return new Config("localhost", 11433, "work", username, password, true, 10, Duration.ofSeconds(10));
  }

  /// The events the state machine stores, by entity type and event type
  static final class Recorder implements Listener {

    record Recorded(String entityType, UUID entityId, String eventType, String correlationId) {}

    private final List<Recorded> recorded = new CopyOnWriteArrayList<>();

    @Override
    public void changeAccepted(String correlationId, List<Change> changes) {
      for (Change change : changes)
        // A delayed event is yet to happen
        if (change.event() != null && !(change.event() instanceof Change.DelayedEvent))
          recorded.add(new Recorded(change.entity().entityType(), change.entity().id(), change.event().type(), correlationId));
    }

    @Override
    public void transitionFailed(String correlationId, EntityType entityType, UUID entityId, com.github.thxmasj.backend.core.EventType<?, ?> eventType, Throwable failure) {
      System.err.println("Transition of " + eventType.name() + " on " + entityType.name() + " failed: " + failure);
    }

    @Override
    public void actionFailed(String correlationId, EntityType entityType, UUID entityId, String action, Throwable failure) {
      System.err.println("Action " + action + " on " + entityType.name() + " failed: " + failure);
      failure.printStackTrace();
    }

    List<Recorded> recorded() {
      return List.copyOf(recorded);
    }

    List<Recorded> of(String entityType, String eventType) {
      return recorded.stream().filter(r -> r.entityType().equals(entityType) && r.eventType().equals(eventType)).toList();
    }

    /// Waits up to 30 seconds for the events matching the predicate to be as many as the count
    List<Recorded> await(int count, Predicate<Recorded> predicate) {
      long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
      while (System.nanoTime() < deadline) {
        var matching = recorded.stream().filter(predicate).toList();
        if (matching.size() >= count)
          return matching;
        try {
          Thread.sleep(50);
        } catch (InterruptedException e) {
          throw new IllegalStateException(e);
        }
      }
      throw new AssertionError("Fewer than " + count + " events matching in " + recorded);
    }

    List<Recorded> await(int count, String entityType, String eventType) {
      return await(count, r -> r.entityType().equals(entityType) && r.eventType().equals(eventType));
    }
  }
}
