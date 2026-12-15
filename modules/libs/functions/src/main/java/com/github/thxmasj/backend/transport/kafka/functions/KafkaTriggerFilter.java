package com.github.thxmasj.backend.transport.kafka.functions;

import static java.lang.System.Logger.Level.WARNING;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.thxmasj.backend.core.StateMachine;
import com.github.thxmasj.backend.http.Headers;
import com.github.thxmasj.backend.http.HttpRequest;
import com.github.thxmasj.backend.http.HttpRequest.Method;
import com.github.thxmasj.backend.http.HttpResponse;
import com.github.thxmasj.backend.http.inbox.HttpServer;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import com.github.thxmasj.backend.transport.kafka.inbox.KafkaInbox;
import com.github.thxmasj.backend.transport.kafka.inbox.internal.RecordProcessor;
import com.github.thxmasj.backend.transport.kafka.inbox.internal.RecordProcessor.PartitionResult;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import reactor.core.publisher.Mono;
import tools.jackson.databind.json.JsonMapper;

/// Takes the Kafka records the Azure Functions host delivers to a custom handler into a [KafkaInbox], where an app
/// scales to zero and a [com.github.thxmasj.backend.transport.kafka.inbox.KafkaInboxConsumer] would stop with it. The
/// host consumes the records with the Kafka trigger of a function, and sends each invocation of the function to the
/// custom handler as a `POST` to the function's name, e.g. `/orders`, which the filter answers in the HTTP server of the
/// application, the custom handler, before the request reaches its HTTP inbox:
///
/// ```java
/// new NettyHttpServer(stateMachine, httpInbox)
///     .filter(KafkaTriggerFilter.of(stateMachine, kafkaInbox).function("orders"))
///     .listen(port);
/// ```
///
/// Filters see a request in the order they are added, and the host calls the custom handler without credentials, so
/// the filter is added before any filter which authenticates, rejects or rewrites requests.
///
/// The records are processed as the consumer processes those it polls: parsed, routed and deduplicated by the inbox,
/// each in a transaction of the state machine, the records of a partition in order and the partitions in parallel. The
/// host delivers a record at least once, as the consumer does, and a record delivered again gets the outcome of the
/// first.
///
/// The invocation is answered with `200 OK` once every record of it has an outcome, stored with the record, which a
/// record delivered again would only get again, and with `500 Internal Server Error` if a record's transaction fails,
/// e.g. as the database is unavailable, or the record has no outcome within the processing timeout, so that the host
/// delivers the records of the invocation again. An invocation which isn't one of a Kafka trigger with
/// `"dataType": "string"` is answered with `500 Internal Server Error` too, as the host would skip its records
/// otherwise. Both answers have the JSON body the host expects of a custom handler.
///
/// The host only delivers a record again if the function and the host are configured to, see the README: by default it
/// commits the offset of a failed invocation, and the records are lost.
public final class KafkaTriggerFilter implements HttpServer.Filter {

  private static final System.Logger logger = System.getLogger(KafkaTriggerFilter.class.getName());
  /// The names Azure Functions allows: a letter, followed by letters, digits, `_` and `-`
  private static final Pattern FUNCTION_NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_-]{0,126}");
  private static final byte[] COMPLETED = """
      {"Outputs":{},"Logs":[],"ReturnValue":null}""".getBytes(UTF_8);

  private final StateMachine stateMachine;
  private final KafkaInbox inbox;
  private final Set<String> paths;
  private final RecordProcessor processor;

  private KafkaTriggerFilter(StateMachine stateMachine, KafkaInbox inbox, Set<String> paths, Duration processingTimeout) {
    this.stateMachine = stateMachine;
    this.inbox = inbox;
    this.paths = paths;
    this.processor = new RecordProcessor(stateMachine, inbox, processingTimeout);
  }

  /// A filter taking the records of no function yet, with a processing timeout of 30 seconds
  ///
  /// @throws IllegalArgumentException if the state machine doesn't run the inbox's routing
  public static KafkaTriggerFilter of(StateMachine stateMachine, KafkaInbox inbox) {
    return new KafkaTriggerFilter(
        Objects.requireNonNull(stateMachine, "stateMachine"),
        Objects.requireNonNull(inbox, "inbox"),
        Set.of(),
        Duration.ofSeconds(30)
    );
  }

  /// The filter also taking the invocations of the function with the name, which has a Kafka trigger of the topics of
  /// the inbox
  ///
  /// @throws IllegalArgumentException if the name isn't a name of a function: a letter, followed by letters, digits,
  ///                                  `_` and `-`
  public KafkaTriggerFilter function(String name) {
    Objects.requireNonNull(name, "name");
    if (!FUNCTION_NAME.matcher(name).matches())
      throw new IllegalArgumentException("Not the name of a function: " + name);
    var paths = new LinkedHashSet<>(this.paths);
    paths.add("/" + name);
    return new KafkaTriggerFilter(stateMachine, inbox, Set.copyOf(paths), processor.processingTimeout());
  }

  /// The filter with the time a record may take to get its outcome, after which the invocation is answered as failed,
  /// 30 seconds by default. The records of a partition are processed one after the other, so an invocation with a batch
  /// may take as long for each record, which the timeouts of the HTTP server and the host must allow.
  ///
  /// @throws IllegalArgumentException if the timeout isn't positive
  public KafkaTriggerFilter processingTimeout(Duration processingTimeout) {
    Objects.requireNonNull(processingTimeout, "processingTimeout");
    if (processingTimeout.isNegative() || processingTimeout.isZero())
      throw new IllegalArgumentException("The processingTimeout " + processingTimeout + " isn't positive");
    return new KafkaTriggerFilter(stateMachine, inbox, paths, processingTimeout);
  }

  @Override
  public Mono<HttpResponse<byte[]>> filter(
      HttpRequest<byte[]> request,
      Function<HttpRequest<byte[]>, Mono<HttpResponse<byte[]>>> next
  ) {
    if (request.method() != Method.POST || !paths.contains(request.uri().getPath()))
      return next.apply(request);
    List<KafkaRecord<byte[]>> records;
    try {
      records = KafkaTriggerInvocation.records(request.body());
    } catch (IllegalArgumentException e) {
      String reason = "The invocation of " + request.uri().getPath() + " isn't one of a Kafka trigger with the dataType " +
          "string, and is to be delivered again: " + e.getMessage();
      logger.log(WARNING, reason);
      return Mono.just(failed(reason));
    }
    return processor.process(records).map(results -> {
      List<PartitionResult> failed = results.stream().filter(PartitionResult::failed).toList();
      if (failed.isEmpty())
        return completed();
      return failed(failed.stream()
          .map(r -> "The record " + r.topic() + "-" + r.partition() + "@" + r.failedOffset() + " failed: " + r.failure())
          .toList()
          .toString());
    });
  }

  private static HttpResponse<byte[]> completed() {
    return new HttpResponse<>(200, "OK", Headers.of("Content-Type", "application/json"), COMPLETED);
  }

  /// The host takes nothing of a failed invocation's answer but its status, but expects JSON all the same
  private static HttpResponse<byte[]> failed(String reason) {
    String body = "{\"Outputs\":{},\"Logs\":[" + JsonMapper.shared().writeValueAsString(reason) + "],\"ReturnValue\":null}";
    return new HttpResponse<>(500, "Internal Server Error", Headers.of("Content-Type", "application/json"), body.getBytes(UTF_8));
  }
}
