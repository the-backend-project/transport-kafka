package com.github.thxmasj.backend.transport.kafka.functions;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

import com.github.thxmasj.backend.transport.kafka.KafkaRecord;
import java.time.Instant;
import java.util.Base64;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

/// The invocations are written as the Kafka extension and the Functions host write them: the extension writes a
/// record's `KafkaEventData` as JSON, with Json.NET, and the host writes a string, such as that JSON, or the array of
/// them of a batch, as a JSON string in the `Data` of the invocation.
class KafkaTriggerInvocationTest {

  private static final JsonMapper json = JsonMapper.shared();

  /// A record as the Kafka extension writes it, with the fields in the order of `KafkaEventData`
  static String record(String topic, int partition, long offset, String key, String value, String... headers) {
    var headerJson = new StringBuilder("[");
    for (int i = 0; i < headers.length; i += 2) {
      if (i > 0)
        headerJson.append(',');
      headerJson.append("{\"Key\":").append(quoted(headers[i])).append(",\"Value\":")
          .append(headers[i + 1] == null ? "null" : quoted(Base64.getEncoder().encodeToString(headers[i + 1].getBytes(UTF_8))))
          .append('}');
    }
    headerJson.append(']');
    return "{\"Offset\":" + offset + ",\"Partition\":" + partition + ",\"Topic\":" + quoted(topic) +
        ",\"Timestamp\":\"2026-12-13T10:15:30.123Z\",\"Value\":" + (value == null ? "null" : quoted(value)) +
        ",\"LeaderEpoch\":0,\"IsPartitionEOF\":false,\"Key\":" + (key == null ? "null" : quoted(key)) +
        ",\"Headers\":" + headerJson + "}";
  }

  static String quoted(String s) {
    return json.writeValueAsString(s);
  }

  /// An invocation of one record, as the host sends it: the record's JSON as a JSON string
  static byte[] invocation(String record) {
    return ("{\"Data\":{\"record\":" + quoted(record) + "},\"Metadata\":{\"Offset\":\"0\",\"sys\":{\"MethodName\":\"orders\"}}}")
        .getBytes(UTF_8);
  }

  /// An invocation of a batch, as the host sends it: a JSON string of the array of the records' JSON strings
  static byte[] batch(String... records) {
    var array = new StringBuilder("[");
    for (int i = 0; i < records.length; i++)
      array.append(i > 0 ? "," : "").append(quoted(records[i]));
    array.append(']');
    return ("{\"Data\":{\"records\":" + quoted(array.toString()) + "},\"Metadata\":{\"OffsetArray\":\"[0]\"}}").getBytes(UTF_8);
  }

  @Test
  void recordIsReadWithItsPositionKeyHeadersAndValue() {
    var records = KafkaTriggerInvocation.records(invocation(record("orders", 3, 42, "k", "10", "message-id", "m-1", "empty", null)));
    assertThat(records).hasSize(1);
    KafkaRecord<byte[]> record = records.getFirst();
    assertThat(record.topic()).isEqualTo("orders");
    assertThat(record.partition()).isEqualTo(3);
    assertThat(record.offset()).isEqualTo(42L);
    assertThat(record.timestamp()).isEqualTo(Instant.parse("2026-12-13T10:15:30.123Z"));
    assertThat(record.keyString()).isEqualTo("k");
    assertThat(record.headerValue(KafkaRecord.MESSAGE_ID)).isEqualTo("m-1");
    assertThat(record.headers()).containsExactly(KafkaRecord.Header.of("message-id", "m-1"), new KafkaRecord.Header("empty", null));
    assertThat(new String(record.value(), UTF_8)).isEqualTo("10");
  }

  @Test
  void batchIsReadInOrder() {
    var records = KafkaTriggerInvocation.records(batch(
        record("orders", 0, 7, null, "1"),
        record("orders", 1, 3, null, "2"),
        record("orders", 0, 8, null, "3")
    ));
    assertThat(records).extracting(KafkaRecord::partition, KafkaRecord::offset)
        .containsExactly(
            tuple(0, 7L),
            tuple(1, 3L),
            tuple(0, 8L)
        );
  }

  @Test
  void recordsWhichArentWrittenAsStringsAreReadToo() {
    String record = record("orders", 0, 1, null, "5");
    var direct = KafkaTriggerInvocation.records(("{\"Data\":{\"record\":" + record + "}}").getBytes(UTF_8));
    var array = KafkaTriggerInvocation.records(("{\"Data\":{\"records\":[" + record + "]}}").getBytes(UTF_8));
    assertThat(direct).isEqualTo(array);
    assertThat(direct.getFirst().offset()).isEqualTo(1L);
  }

  @Test
  void recordWithoutKeyValueHeadersOrTimestampIsRead() {
    String record = "{\"Offset\":\"5\",\"Partition\":0,\"Topic\":\"orders\",\"Timestamp\":\"0001-01-01T00:00:00\",\"Value\":null,\"Key\":null,\"Headers\":null}";
    KafkaRecord<byte[]> read = KafkaTriggerInvocation.records(invocation(record)).getFirst();
    assertThat(read.offset()).isEqualTo(5L);
    assertThat(read.timestamp()).isNull();
    assertThat(read.key()).isNull();
    assertThat(read.headers()).isEmpty();
    assertThat(read.value()).isNull();
  }

  @Test
  void numericKeyIsReadAsItsDigits() {
    String record = "{\"Offset\":1,\"Partition\":0,\"Topic\":\"orders\",\"Timestamp\":\"2026-12-13T10:15:30\",\"Value\":\"x\",\"Key\":12345}";
    KafkaRecord<byte[]> read = KafkaTriggerInvocation.records(invocation(record)).getFirst();
    assertThat(read.keyString()).isEqualTo("12345");
    assertThat(read.timestamp()).isEqualTo(Instant.parse("2026-12-13T10:15:30Z"));
  }

  @Test
  void invocationWhichIsntOneOfAKafkaTriggerWithStringsIsRefused() {
    // The dataType binary gives the value only, in base64
    assertThatThrownBy(() -> KafkaTriggerInvocation.records("{\"Data\":{\"record\":\"MTA=\"}}".getBytes(UTF_8)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KafkaTriggerInvocation.records(new byte[0]))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no body");
    assertThatThrownBy(() -> KafkaTriggerInvocation.records("{\"Metadata\":{}}".getBytes(UTF_8)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no Data");
    assertThatThrownBy(() -> KafkaTriggerInvocation.records(("{\"Data\":{\"a\":" + quoted(record("t", 0, 0, null, "1")) + ",\"b\":\"x\"}}").getBytes(UTF_8)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("2 bindings");
    assertThatThrownBy(() -> KafkaTriggerInvocation.records(invocation("{\"Offset\":1,\"Partition\":0,\"Value\":\"x\"}")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Topic");
    assertThatThrownBy(() -> KafkaTriggerInvocation.records(invocation(
        "{\"Offset\":1,\"Partition\":0,\"Topic\":\"t\",\"Headers\":[{\"Key\":\"h\",\"Value\":\"not base64!\"}]}")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("base64");
  }

  @Test
  void invocationsOfTheTestsAreJsonOfTheHostsShape() {
    // The record's JSON is a string in Data, and the batch a string of an array of strings
    assertThat(json.readTree(invocation(record("t", 0, 0, null, "1"))).path("Data").path("record").isString()).isTrue();
    var batch = json.readTree(batch(record("t", 0, 0, null, "1"))).path("Data").path("records");
    assertThat(batch.isString()).isTrue();
    assertThat(json.readTree(batch.stringValue()).get(0).isString()).isTrue();
  }
}
