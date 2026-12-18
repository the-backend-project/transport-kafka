# Kafka transport

A Kafka inbox and outbox for the state machine of [the backend project](https://the-backend-project.github.io/backend/):
the inbox consumes records into the state machine, and the outbox produces records from its transitions, as the HTTP
inbox and outbox do for HTTP. They are built on the transport-agnostic inbox and outbox of the backend, so a record
is deduplicated by its message id, routed to an event on an entity, and sent at least once, as an HTTP request is.

Kafka is an optional transport: the core of the backend doesn't depend on it, and an application that doesn't use Kafka
doesn't have these modules. How the Kafka transport behaves, and how it compares to HTTP, is described in
[Kafka](https://the-backend-project.github.io/backend/kafka/) in the backend's documentation. This README says how an
application adds it.

## Modules

The modules are laid out as the backend's are, under `modules`: the libraries, which applications depend on, in
`libs`, and the modules the project runs on its own code, which aren't published, in `tests` and `tools`.

```
modules/libs/common/        kafka-common: KafkaRecord, and its data type, which stores a record in the event log as text
modules/libs/inbox/         kafka-inbox: KafkaInboxRequest, KafkaInbox and KafkaInboxConsumer
modules/libs/outbox/        kafka-outbox: KafkaOutbox, KafkaAtLeastOnceBuilder and KafkaOutboxProducer
modules/libs/functions/     kafka-functions: KafkaTriggerFilter, which takes the records the Azure Functions host delivers
modules/tests/native-test/  kafka-native-test: an application run as a native image by bin/native-test.sh
modules/tools/diagrams/     kafka-diagrams: draws the diagrams below into docs/images, run by bin/draw-diagrams.sh
```

The modules use [`kafka-clients`](https://kafka.apache.org/documentation/#api), Kafka's own client library, rather
than a reactive wrapper: `reactor-kafka` is no longer maintained.

## Adding the Kafka transport

The modules are published to GitHub Packages, like the backend's libraries, which needs a token with `read:packages`
also for a public package. Add the repository and the modules to the application's pom:

```xml
<repositories>
  <repository>
    <id>github-transport-kafka</id>
    <url>https://maven.pkg.github.com/the-backend-project/transport-kafka</url>
  </repository>
</repositories>

<dependency>
  <groupId>com.github.thxmasj.backend</groupId>
  <artifactId>kafka-inbox</artifactId>
  <version>${transport-kafka.version}</version>
</dependency>
<dependency>
  <groupId>com.github.thxmasj.backend</groupId>
  <artifactId>kafka-outbox</artifactId>
  <version>${transport-kafka.version}</version>
</dependency>
```

with the token in `~/.m2/settings.xml`, as a server with the id of the repository. A module of the application
requires `com.github.thxmasj.backend.transport.kafka.inbox` or `com.github.thxmasj.backend.transport.kafka.outbox`.

## The inbox

An inbox request takes the records of a topic, parses their values and triggers an event on an entity of the
application, which completes the record by triggering a reply event type on `KafkaInbox.Request`:

```java
KafkaInboxRequest<Order> PlaceOrder = KafkaInboxRequest.topic("orders")
    .contentParser(KafkaInbox.jsonParser(Order.class))
    .process(OrderPlaced, Orders, RoutedRequest::body, newEntity())
    .build("PlaceOrder", UUID.fromString("..."));

// In the transitions of Orders
onEvent(OrderPlaced).to(Placed)
    .assemble(TransitionContext::eventReference)
    .trigger(KafkaInbox.RequestCompleted).with(d -> tuple("Placed", d)).on(KafkaInbox.Request).identifiedBy(entityIdFromSession())
    .output()
```

The inbox gives the entity types to create the state machine with, and a consumer of a consumer group consumes the
records of the topics of its requests:

```java
KafkaInbox inbox = KafkaInbox.of(List.of(PlaceOrder));
StateMachine stateMachine = ... // with inbox.entityTypes() and the application's entity types
KafkaInboxConsumer.Running consumer = new KafkaInboxConsumer(stateMachine, inbox, Map.of(
        "bootstrap.servers", "localhost:9092",
        "group.id", "orders",
        "auto.offset.reset", "earliest"))
    .start();
```

- **Deduplication.** A record is deduplicated by the header `message-id`, which the Kafka outbox adds, or by its topic,
  partition and offset, e.g. `orders-3@42`, if it has none. `deduplicateOn(..)` gives another message id. A record
  repeating an earlier one gets its outcome, and isn't dispatched again. It is compared with the first one without its
  partition, offset and timestamp, and a record with the message id and other content is rejected.
- **Offsets.** The offset of a record is committed once its transaction is committed, after every poll, so a record is
  processed at least once, and once only because of the deduplication. The records of a partition are processed in
  order, and the partitions of a poll in parallel.
- **Records that can't be processed.** A record whose value can't be parsed, without a message id, or whose entity
  can't be found, is stored as rejected, with the reason, and committed, so that it shows in the event log and the
  backoffice rather than blocking its partition. There is no dead-letter topic. A record whose transaction fails, e.g.
  as the database is unavailable, has nothing stored, and is consumed again after the retry backoff, one second by
  default, without the records after it in its partition being processed first.
- **Correlation ids.** The events of a record get the correlation id of the header `correlation-id`, or a generated one
  prefixed with `SYS-` if it has none, or one longer than the 36 characters the event log stores.

The consumer's properties are those of a Kafka consumer, with `group.id` required, `enable.auto.commit` false and the
deserializers of bytes. The records of a poll are processed before the next poll, which must come within
`max.poll.interval.ms`: lower `max.poll.records` if the records may take long.

The state diagram of an inbox request, as `bin/draw-diagrams.sh` draws it from the one above:

![State diagram of a Kafka inbox request: a record received is rejected as invalid, rejected as a repeat or dispatched, and completed](docs/images/kafka-inbox-request.svg)

## The outbox

An outbox request sends the records an entity dispatches with an idempotent producer, which every outbox request of
the application may share:

```java
KafkaOutboxProducer producer = new KafkaOutboxProducer(Map.of("bootstrap.servers", "localhost:9092"));

AtLeastOnce<KafkaRecord<Order>> SendOrder = KafkaOutbox.atLeastOnce(DataType.json(Order.class))
    .producer(producer)
    .isAttemptAvailable(retry -> retry.attemptNumber() < 10)
    .backoffAlgorithm(retry -> Duration.ofSeconds(1L << Math.min(retry.attemptNumber(), 8)))
    .build("SendOrder", UUID.fromString("..."));

// In the transitions of the entity dispatching the record
onEvent(OrderConfirmed).to(Confirmed)
    .assemble(c -> tuple(c.input(), DispatchContext.of(c)))
    .trigger(SendOrder.requestDispatched()).with(d -> KafkaOutbox.record("orders", d.t2(), d.t1())).on(SendOrder).identifiedBy(newEntityId())
    .output()
```

- **The record.** `KafkaOutbox.record(..)` gives the record the id of the entity dispatching it as its key, so that the
  records of an entity go to the same partition, and the headers `message-id`, a new id the record keeps when it is
  sent again, `sequence-number`, the number of the event dispatching it in the entity's event log, and
  `correlation-id`. A record without one `message-id` fails the transition dispatching it.
- **Replies.** The broker's acknowledgement accepts the record. A refusal, an error sending again won't change, e.g. a
  record too large or a topic the producer may not write to, rejects it permanently, unless `isRefusalTransient(..)`
  says otherwise. Every reply is valid, so the outbox's paths for replies that aren't, in the diagram below, are never
  taken.
- **Failures.** A record is sent again after the backoff when the producer has no metadata of the topic in time
  (`Metadata unavailable`) or its buffer is full (`Producer buffer full`), before which the record certainly wasn't
  sent, and after a timeout (`Timeout expired`), e.g. `delivery.timeout.ms`, or another error (`Send failed`), after
  which it may have been stored. A record sent again may be stored twice: the consumer deduplicates it by its message
  id.
- **Ordering.** The outbox doesn't keep the order of the records of an entity, as a record sent again may overtake one
  sent after it. A consumer that needs them in order puts them in order by `sequence-number`.

The producer's properties are those of a Kafka producer, with `enable.idempotence` true, `acks` `all` and the
serializers of bytes. Keeping `delivery.timeout.ms` within the outbox's inflight timeout, ten seconds by default, makes
records stored twice rarer.

There is no at-most-once Kafka outbox yet, as no application has needed one: a consumer deduplicates the records it
gets more than once, so sending a record again does no harm.

The state diagram of an outbox request:

![State diagram of a Kafka outbox request: in flight until the broker's reply accepts or refuses it, or a failure schedules a retry, and dead when the attempts run out](docs/images/kafka-outbox-request.svg)

## Native images

The modules work in a native image. They carry the reachability metadata `kafka-clients` needs with the default
configuration, in plain text, and logging in with SASL `PLAIN` over TLS, as the clients do on Azure Event Hubs
(`security.protocol` `SASL_SSL`, `sasl.mechanism` `PLAIN` and the `PlainLoginModule` in `sasl.jaas.config`, with the
user `$ConnectionString` and the connection string of an authorization rule as the password), in
`META-INF/native-image`: without it, a native image fails to create the consumer or the producer. The broker's
certificate is checked against the default trust store, which a native image takes from the JDK it was built with.
`bin/native-test.sh` builds the application of `native-test` as a native image, which sends records by the outbox and
consumes them by the inbox, in plain text and then with SASL `PLAIN` over TLS, and CI runs it. Other configurations,
e.g. other SASL mechanisms, such as `OAUTHBEARER` for a managed identity, or compression, aren't tested, and may need
more metadata. `kafka-functions` carries no metadata of its own, as it reads the invocations with Jackson's tree model,
without reflection, but `native-test` doesn't run it.

## Records delivered by the Azure Functions host

On Azure Functions an app scales to zero, and a consumer polling Kafka stops with it. There the Functions host consumes
the records, with the Kafka trigger of a function, and sends each invocation of the function to the application, a
[custom handler](https://learn.microsoft.com/azure/azure-functions/functions-custom-handlers), as a `POST` to the
function's name, e.g. `/orders`. `KafkaTriggerFilter`, of the module `kafka-functions`, answers it in the application's
HTTP server, before the request reaches the HTTP inbox, and takes the records into the Kafka inbox:

```java
KafkaInbox inbox = KafkaInbox.of(List.of(PlaceOrder));
StateMachine stateMachine = ... // with inbox.entityTypes(), httpInbox.entityTypes() and the application's entity types
new NettyHttpServer(stateMachine, httpInbox)
    .filter(KafkaTriggerFilter.of(stateMachine, inbox).function("orders"))
    .listen(port);
```

Filters see a request in the order they are added, and the host calls the custom handler on localhost without
credentials. So add the `KafkaTriggerFilter` before any filter which authenticates, rejects or rewrites requests, or
the invocations don't reach it as the host sent them.

An application with no HTTP requests of its own gives the server `HttpInbox.of(List.of())`. The module requires
`com.github.thxmasj.backend.transport.kafka.functions`, and the artifact is `kafka-functions`.

- **The same inbox.** A record delivered by the host is parsed, routed and deduplicated as one polled by
  `KafkaInboxConsumer` is, with the same inbox requests: by the header `message-id`, or else its topic, partition and
  offset. The host delivers a record at least once, too.
- **Answers.** An invocation is answered with `200 OK` once every record of it has an outcome: completed, or stored as
  rejected. It is answered with `500 Internal Server Error` if a record's transaction fails, e.g. as the database is
  unavailable, or the record has no outcome within the processing timeout, 30 seconds by default, so that the host
  delivers the invocation again. The records of it which had outcomes are then repeats.
- **Batches.** With `"cardinality": "MANY"` an invocation has a batch of records, whose partitions are processed in
  parallel and the records of a partition in order, until one fails. A batch takes up to the processing timeout for
  each record of a partition, so `maxBatchSize`, the response timeout of the `NettyHttpServer`, 30 seconds by default,
  and the `functionTimeout` of the host must allow for it, or the invocation fails every time.
- **The format.** The trigger must have `"dataType": "string"`, which gives the filter the whole record as JSON, with
  its position, key and headers. A value which isn't text loses bytes that way, and `"dataType": "binary"` gives the
  value only, so it isn't taken: such an invocation fails. The key is taken as text, as with the default
  `"keyDataType": "string"`.

By default the host commits the offsets of an invocation that failed, and the records are lost, unlike with the
consumer. [deploy-azure](https://github.com/the-backend-project/deploy-azure) generates the functions and the settings
of the host which have it deliver them again, from its `kafkaTriggers` configuration, each function consuming an event
hub of Azure Event Hubs (see
[Kafka on Event Hubs](https://github.com/the-backend-project/deploy-azure#kafka-on-event-hubs) in its README). In other
deployments, to have the host deliver the records again until they are processed, as the consumer does, turn that off
and retry without end in `host.json`:

```json
{
  "version": "2.0",
  "extensionBundle": {
    "id": "Microsoft.Azure.Functions.ExtensionBundle",
    "version": "[4.0.0, 5.0.0)"
  },
  "extensions": {
    "kafka": {
      "commitOnFailure": false,
      "maxRetries": -1
    }
  }
}
```

and give the function a retry policy with a backoff, as the host retries at once otherwise, in its `function.json`,
e.g. `orders/function.json`:

```json
{
  "bindings": [
    {
      "type": "kafkaTrigger",
      "direction": "in",
      "name": "records",
      "topic": "orders",
      "brokerList": "%KAFKA_BROKERS%",
      "consumerGroup": "orders",
      "dataType": "string",
      "cardinality": "MANY"
    }
  ],
  "retry": {
    "strategy": "exponentialBackoff",
    "maxRetryCount": -1,
    "minimumInterval": "00:00:01",
    "maximumInterval": "00:01:00"
  }
}
```

On Event Hubs, as deploy-azure generates it, the trigger has these settings besides those above:
`"protocol": "saslSsl"`, `"authenticationMode": "plain"`, `"username": "$ConnectionString"`, and the connection string
of an authorization rule on the namespace as the `"password"`, e.g. `"%EVENTHUBS_CONNECTION_STRING%"` from an app
setting. The `brokerList` is the namespace's Kafka endpoint, `<namespace>.servicebus.windows.net:9093`.

`commitOnFailure` and `maxRetries` are settings of version 4.3.0 of the Kafka extension, in the extension bundle 4.x,
which aren't in Microsoft's documentation yet. They are read in
[`KafkaOptions`](https://github.com/Azure/azure-functions-kafka-extension/blob/dev/src/Microsoft.Azure.WebJobs.Extensions.Kafka/Config/KafkaOptions.cs)
of the extension. The Flex Consumption plan supports custom handlers and the Kafka trigger. The filter is tested with
invocations written as the host's source code writes them, not against a running host.

## Building and testing

The tests need SQL Server on port 11433, started by `bin/start-mssql.sh`, and a Kafka broker in KRaft mode on port
19092, started by `bin/start-kafka.sh`, both with Docker or Podman. The broker also listens on port 19093 with SASL
`PLAIN` over TLS, with a certificate generated when it starts, for `bin/native-test.sh`:

```sh
bin/start-mssql.sh
bin/start-kafka.sh
mvn verify
```

With the jars built, `bin/native-test.sh` checks the native image, and `bin/draw-diagrams.sh` draws the diagrams again
after the inbox or outbox requests change. Reading the backend's libraries from GitHub Packages needs a token with
`read:packages` in `~/.m2/settings.xml`, for the server `github`.

## Releasing

A release is a tag, such as `0.4.0`, with a GitHub release of it. The workflow [Release](.github/workflows/release.yml)
makes it, with the shared workflow of
[the-backend-project/agents](https://github.com/the-backend-project/agents#releasing): every Monday, if a pull request
was merged since the last release, or when someone who can write to the repository starts it, from the Actions tab or
with `/release`. Below 1.0.0 the version is the next minor version if one of the pull requests since the last release
has the label `breaking`, which a pull request that a repository using the modules has to adapt to gets, with a section
`## How to adapt`, and the next patch version otherwise. The workflow
[Publish package to GitHub Packages](.github/workflows/maven-deploy.yml), which the release starts, then sets the
version of the poms to the tag and publishes the modules, and the release opens an issue in each repository of the
organization whose poms use them. The poms on `main` keep the version `0-SNAPSHOT`, which a release doesn't change.
