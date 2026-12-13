package com.github.thxmasj.backend.transport.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord.Header;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class KafkaDataTypeTest {

  @Test
  void receivedRecordReadsLikeTheRecord() {
    var record = new KafkaRecord<>(
        "orders",
        3,
        42L,
        Instant.parse("2026-12-13T10:15:30.123Z"),
        "order-1".getBytes(UTF_8),
        List.of(Header.of("message-id", "m-1"), Header.of("sequence-number", "7")),
        "{\"id\":1}".getBytes(UTF_8)
    );
    byte[] bytes = KafkaDataType.forRecord().marshal(record);
    assertThat(new String(bytes, UTF_8)).isEqualTo("""
        orders 3 42 2026-12-13T10:15:30.123Z
        Key: order-1
        Header message-id: m-1
        Header sequence-number: 7

        {"id":1}""");
    assertThat(KafkaDataType.forRecord().unmarshal(bytes)).isEqualTo(record);
  }

  @Test
  void recordToSendHasNoPartitionOffsetNorTimestamp() {
    var record = KafkaRecord.of("orders", null, "x".getBytes(UTF_8));
    byte[] bytes = KafkaDataType.forRecord().marshal(record);
    assertThat(new String(bytes, UTF_8)).isEqualTo("orders - - -\n\nx");
    assertThat(KafkaDataType.forRecord().unmarshal(bytes)).isEqualTo(record);
  }

  @Test
  void nullValueAndNullHeaderValueAreKeptApartFromEmptyOnes() {
    var record = new KafkaRecord<byte[]>(
        "t", 0, 1L, null, new byte[0], List.of(new Header("a", null), new Header("b", new byte[0])), null
    );
    byte[] bytes = KafkaDataType.forRecord().marshal(record);
    assertThat(new String(bytes, UTF_8)).isEqualTo("t 0 1 -\nKey: \nHeader a\nHeader b: \n");
    var parsed = KafkaDataType.forRecord().unmarshal(bytes);
    assertThat(parsed).isEqualTo(record);
    assertThat(parsed.value()).isNull();
    var empty = KafkaDataType.forRecord().unmarshal(KafkaDataType.forRecord().marshal(new KafkaRecord<>("t", 0, 1L, null, null, List.of(), new byte[0])));
    assertThat(empty.value()).isEqualTo(new byte[0]);
  }

  @Test
  void bytesWhichArentPrintableUtf8ArePercentEncoded() {
    byte[] binary = {0, (byte) 0xff, '%', 'a', '\n'};
    var record = new KafkaRecord<>(
        "t",
        null,
        null,
        null,
        binary,
        List.of(new Header("na:me\n", binary), Header.of("utf8", "blåbær 100%")),
        binary
    );
    byte[] bytes = KafkaDataType.forRecord().marshal(record);
    assertThat(new String(bytes, UTF_8)).startsWith("""
        t - - -
        Key: %00%FF%25a%0A
        Header na%3Ame%0A: %00%FF%25a%0A
        Header utf8: blåbær 100%25
        """);
    assertThat(KafkaDataType.forRecord().unmarshal(bytes)).isEqualTo(record);
  }

  @Test
  void valueOfItsDataType() {
    DataType<KafkaRecord<String>> type = KafkaDataType.forRecord(DataType.string());
    var record = KafkaRecord.of("t", "k", "hello").withHeader("h", "v");
    assertThat(type.unmarshal(type.marshal(record))).isEqualTo(record);
    assertThat(KafkaDataType.valueType(type)).contains(DataType.string());
    assertThat(KafkaDataType.valueType(KafkaDataType.forRecord())).isEmpty();
    assertThat(type).isEqualTo(KafkaDataType.forRecord(DataType.string()));
  }

  @Test
  void textWhichIsntARecordIsRefused() {
    assertThatThrownBy(() -> KafkaDataType.forRecord().unmarshal("orders 1\n".getBytes(UTF_8)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KafkaDataType.forRecord().unmarshal("orders - - -\nFoo: bar\n".getBytes(UTF_8)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void headersAreLookedUpByTheirLastValue() {
    var record = KafkaRecord.of("t", null, "v").withHeader("h", "1").withHeader("h", "2");
    assertThat(record.headerValue("h")).isEqualTo("2");
    assertThat(record.withoutHeader("h").headers()).isEmpty();
    assertThat(record.headerValue("missing")).isNull();
  }
}
