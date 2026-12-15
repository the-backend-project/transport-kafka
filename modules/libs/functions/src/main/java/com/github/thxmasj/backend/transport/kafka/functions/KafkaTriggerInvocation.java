package com.github.thxmasj.backend.transport.kafka.functions;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/// Reads the records of an invocation of a function with a Kafka trigger, as the Functions host sends it to a custom
/// handler: a JSON object whose `Data` has the trigger's binding, the only binding of the function, and whose `Metadata`
/// is left alone, as the host takes the values of its record's fields from it and writes them with less precision.
///
/// With `"dataType": "string"`, the Kafka trigger gives the binding a record as the JSON of its `KafkaEventData`, with
/// the fields `Topic`, `Partition`, `Offset`, `Timestamp`, `Key`, `Value` and `Headers`, a header having a `Key` and a
/// `Value` in base64, and, with `"cardinality": "MANY"`, an array of them. The host writes a string as a JSON string,
/// so the record is a JSON string of the record's JSON, and a batch a JSON string of an array of such strings: both are
/// read, as are the records and arrays themselves.
///
/// The key is taken as text, as with the default `keyDataType` of `string`, and a number as its digits. The value is
/// the text the trigger gives, in UTF-8: a value which isn't text loses bytes with `"dataType": "string"`, and
/// `"dataType": "binary"` gives the value only, without the position, key and headers of the record, so it isn't read.
final class KafkaTriggerInvocation {

  private static final JsonMapper json = JsonMapper.shared();

  private KafkaTriggerInvocation() {}

  /// The records of the invocation, in the order the host gives them
  ///
  /// @throws IllegalArgumentException if the invocation isn't one of a Kafka trigger with `"dataType": "string"`
  static List<KafkaRecord<byte[]>> records(byte[] invocation) {
    if (invocation == null || invocation.length == 0)
      throw new IllegalArgumentException("The invocation has no body");
    JsonNode root = parse(new String(invocation, UTF_8));
    JsonNode data = root.path("Data");
    if (!data.isObject())
      throw new IllegalArgumentException("The invocation has no Data");
    if (data.size() != 1)
      throw new IllegalArgumentException(
          "The Data of the invocation has " + data.size() + " bindings, where a function of the Kafka inbox has one, its " +
          "Kafka trigger"
      );
    JsonNode trigger = unwrapped(data.values().iterator().next());
    if (trigger.isObject())
      return List.of(record(trigger));
    if (trigger.isArray()) {
      var records = new ArrayList<KafkaRecord<byte[]>>();
      for (JsonNode element : trigger.values()) {
        JsonNode record = unwrapped(element);
        if (!record.isObject())
          throw new IllegalArgumentException("An element of the batch isn't a Kafka record: " + record.getNodeType());
        records.add(record(record));
      }
      return List.copyOf(records);
    }
    throw new IllegalArgumentException(
        "The trigger's data isn't a Kafka record or an array of them, as with the dataType string: " + trigger.getNodeType()
    );
  }

  private static JsonNode parse(String text) {
    try {
      return json.readTree(text);
    } catch (JacksonException e) {
      throw new IllegalArgumentException("Not JSON: " + e.getOriginalMessage());
    }
  }

  /// The JSON in the JSON strings, which the host writes strings as, until it is something else
  private static JsonNode unwrapped(JsonNode node) {
    while (node.isString())
      node = parse(node.stringValue());
    return node;
  }

  private static KafkaRecord<byte[]> record(JsonNode record) {
    String topic = string(field(record, "Topic"), "Topic");
    if (topic == null || topic.isEmpty())
      throw new IllegalArgumentException("The record has no Topic");
    return new KafkaRecord<>(
        topic,
        Math.toIntExact(number(field(record, "Partition"), "Partition")),
        number(field(record, "Offset"), "Offset"),
        timestamp(field(record, "Timestamp")),
        bytes(text(field(record, "Key"), "Key")),
        headers(field(record, "Headers")),
        bytes(string(field(record, "Value"), "Value"))
    );
  }

  /// The field, named as `KafkaEventData` has it, or in camel case
  private static JsonNode field(JsonNode record, String name) {
    JsonNode field = record.path(name);
    if (field.isMissingNode())
      field = record.path(Character.toLowerCase(name.charAt(0)) + name.substring(1));
    return field;
  }

  private static long number(JsonNode node, String name) {
    if (node.isIntegralNumber())
      return node.longValue();
    if (node.isString()) {
      try {
        return Long.parseLong(node.stringValue());
      } catch (NumberFormatException _) {
        // Not a number, as below
      }
    }
    throw new IllegalArgumentException("The " + name + " of the record isn't a number: " + node);
  }

  private static String string(JsonNode node, String name) {
    if (node.isMissingNode() || node.isNull())
      return null;
    if (!node.isString())
      throw new IllegalArgumentException("The " + name + " of the record isn't a string: " + node.getNodeType());
    return node.stringValue();
  }

  /// A string, or a number as its digits, e.g. a key of the `keyDataType` `long`
  private static String text(JsonNode node, String name) {
    if (node.isIntegralNumber())
      return node.asString();
    return string(node, name);
  }

  private static byte[] bytes(String text) {
    return text != null ? text.getBytes(UTF_8) : null;
  }

  /// The timestamp of the record, written as an ISO date and time, with or without its offset, which is UTC, or null if
  /// it has none, as `KafkaEventData` gives a record without one the earliest time it has
  private static Instant timestamp(JsonNode node) {
    String text = string(node, "Timestamp");
    if (text == null || text.isBlank())
      return null;
    Instant timestamp;
    try {
      timestamp = OffsetDateTime.parse(text).toInstant();
    } catch (DateTimeParseException _) {
      try {
        timestamp = LocalDateTime.parse(text).toInstant(ZoneOffset.UTC);
      } catch (DateTimeParseException e) {
        throw new IllegalArgumentException("The Timestamp of the record isn't a date and time: " + text);
      }
    }
    return timestamp.isBefore(Instant.EPOCH) ? null : timestamp;
  }

  private static List<KafkaRecord.Header> headers(JsonNode node) {
    if (node.isMissingNode() || node.isNull())
      return List.of();
    if (!node.isArray())
      throw new IllegalArgumentException("The Headers of the record aren't an array: " + node.getNodeType());
    var headers = new ArrayList<KafkaRecord.Header>();
    for (JsonNode header : node.values()) {
      String name = string(field(header, "Key"), "header's Key");
      if (name == null)
        throw new IllegalArgumentException("A header of the record has no Key");
      String value = string(field(header, "Value"), "header's Value");
      try {
        headers.add(new KafkaRecord.Header(name, value != null ? Base64.getDecoder().decode(value) : null));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("The value of the header " + name + " isn't base64: " + e.getMessage());
      }
    }
    return headers;
  }
}
