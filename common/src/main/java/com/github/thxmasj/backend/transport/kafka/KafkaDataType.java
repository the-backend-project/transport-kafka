package com.github.thxmasj.backend.transport.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.transport.kafka.KafkaRecord.Header;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/// The data types of Kafka records, as they are stored in the event log: as text, which reads like the record, with the
/// value as it is. A record is stored as a line with its topic, partition, offset and timestamp, a dash for each it has
/// not, a line with its key if it has one, a line for each header, and, if it has a value, an empty line followed by the
/// value:
///
/// ```
/// orders 3 42 2026-12-13T10:15:30.123Z
/// Key: 0198c2a4-6f1e-7b3a-9d2c-5e8f1a2b3c4d
/// Header message-id: 0198c2a4-7a10-7c4e-8b1f-2d3e4f5a6b7c
/// Header sequence-number: 7
///
/// {"orderId":"..."}
/// ```
///
/// The key, the names and the values of the headers are written in UTF-8, with `%` and the bytes which aren't printable
/// percent-encoded, and every byte from 0x80 too if they aren't UTF-8. A header without a value has no colon. The
/// format needs no reflection, so it works in a native image as it is.
public final class KafkaDataType {

  private KafkaDataType() {}

  /// The data type of records with their values as bytes. It has no state, so every call gives the same instance.
  public static DataType<KafkaRecord<byte[]>> forRecord() {
    return RECORD;
  }

  /// The data type of records with their values of the data type
  public static <V> DataType<KafkaRecord<V>> forRecord(DataType<V> valueType) {
    return new RecordDataType<>(Objects.requireNonNull(valueType, "valueType"));
  }

  /// The data type of the values of a data type of records made by [#forRecord(DataType)], or empty for any other data
  /// type, e.g. [#forRecord()]
  public static Optional<DataType<?>> valueType(DataType<?> recordType) {
    return recordType instanceof RecordDataType<?> r ? Optional.of(r.valueType) : Optional.empty();
  }

  private static final DataType<KafkaRecord<byte[]>> RECORD = new DataType<>() {
    @Override
    public String name() {
      return "Kafka record";
    }

    @Override
    public KafkaRecord<byte[]> unmarshal(byte[] value) {
      return parse(value);
    }

    @Override
    public byte[] marshal(KafkaRecord<byte[]> record) {
      return format(record);
    }
  };

  private static final class RecordDataType<V> implements DataType<KafkaRecord<V>> {

    private final DataType<V> valueType;

    private RecordDataType(DataType<V> valueType) {
      this.valueType = valueType;
    }

    @Override
    public String name() {
      return "Kafka record<" + valueType.name() + ">";
    }

    @Override
    public KafkaRecord<V> unmarshal(byte[] value) {
      return parse(value).map(valueType::unmarshal);
    }

    @Override
    public byte[] marshal(KafkaRecord<V> record) {
      return format(record.map(valueType::marshal));
    }

    @Override
    public boolean equals(Object o) {
      return o instanceof RecordDataType<?> that && valueType.equals(that.valueType);
    }

    @Override
    public int hashCode() {
      return valueType.hashCode();
    }
  }

  static byte[] format(KafkaRecord<byte[]> record) {
    var text = new StringBuilder()
        .append(record.topic()).append(' ')
        .append(record.partition() != null ? record.partition().toString() : "-").append(' ')
        .append(record.offset() != null ? record.offset().toString() : "-").append(' ')
        .append(record.timestamp() != null ? record.timestamp().toString() : "-").append('\n');
    if (record.key() != null)
      text.append("Key: ").append(encode(record.key(), false)).append('\n');
    for (Header header : record.headers()) {
      text.append("Header ").append(encode(header.name().getBytes(UTF_8), true));
      if (header.value() != null)
        text.append(": ").append(encode(header.value(), false));
      text.append('\n');
    }
    byte[] head = text.toString().getBytes(UTF_8);
    if (record.value() == null)
      return head;
    byte[] bytes = Arrays.copyOf(head, head.length + 1 + record.value().length);
    bytes[head.length] = '\n';
    System.arraycopy(record.value(), 0, bytes, head.length + 1, record.value().length);
    return bytes;
  }

  /// @throws IllegalArgumentException if the bytes aren't a record in the format
  static KafkaRecord<byte[]> parse(byte[] bytes) {
    int position = 0;
    List<String> lines = new ArrayList<>();
    byte[] value = null;
    while (position < bytes.length) {
      int end = indexOf(bytes, (byte) '\n', position);
      if (end < 0)
        throw new IllegalArgumentException("Not a Kafka record: a line doesn't end");
      if (end == position) {
        value = Arrays.copyOfRange(bytes, end + 1, bytes.length);
        break;
      }
      lines.add(new String(bytes, position, end - position, UTF_8));
      position = end + 1;
    }
    if (lines.isEmpty())
      throw new IllegalArgumentException("Not a Kafka record: the line with the topic is missing");
    String[] first = lines.getFirst().split(" ");
    if (first.length != 4)
      throw new IllegalArgumentException("Not a Kafka record: " + lines.getFirst());
    byte[] key = null;
    List<Header> headers = new ArrayList<>();
    for (String line : lines.subList(1, lines.size())) {
      if (line.startsWith("Key: ") && key == null && headers.isEmpty()) {
        key = decode(line.substring(5));
      } else if (line.startsWith("Header ")) {
        String header = line.substring(7);
        int colon = header.indexOf(": ");
        if (colon < 0)
          headers.add(new Header(new String(decode(header), UTF_8), null));
        else
          headers.add(new Header(new String(decode(header.substring(0, colon)), UTF_8), decode(header.substring(colon + 2))));
      } else {
        throw new IllegalArgumentException("Not a line of a Kafka record: " + line);
      }
    }
    return new KafkaRecord<>(
        first[0],
        first[1].equals("-") ? null : Integer.valueOf(first[1]),
        first[2].equals("-") ? null : Long.valueOf(first[2]),
        first[3].equals("-") ? null : Instant.parse(first[3]),
        key,
        headers,
        value
    );
  }

  private static int indexOf(byte[] bytes, byte b, int from) {
    for (int i = from; i < bytes.length; i++)
      if (bytes[i] == b)
        return i;
    return -1;
  }

  /// The bytes in UTF-8, with `%` and the bytes which aren't printable percent-encoded, and every byte from 0x80 too if
  /// they aren't UTF-8. The colon is encoded too in a name, which a colon ends.
  private static String encode(byte[] bytes, boolean name) {
    boolean utf8 = isUtf8(bytes);
    var out = new ByteArrayOutputStream();
    for (byte b : bytes) {
      int c = b & 0xff;
      boolean encoded = c < 0x20 || c == 0x7f || c == '%' || (name && c == ':') || (!utf8 && c >= 0x80);
      if (encoded) {
        out.write('%');
        out.write(Character.toUpperCase(Character.forDigit(c >> 4, 16)));
        out.write(Character.toUpperCase(Character.forDigit(c & 0xf, 16)));
      } else {
        out.write(c);
      }
    }
    return out.toString(UTF_8);
  }

  private static byte[] decode(String text) {
    byte[] bytes = text.getBytes(UTF_8);
    var out = new ByteArrayOutputStream();
    for (int i = 0; i < bytes.length; i++) {
      if (bytes[i] == '%') {
        if (i + 2 >= bytes.length)
          throw new IllegalArgumentException("Not percent-encoded: " + text);
        int high = Character.digit(bytes[i + 1], 16);
        int low = Character.digit(bytes[i + 2], 16);
        if (high < 0 || low < 0)
          throw new IllegalArgumentException("Not percent-encoded: " + text);
        out.write(high << 4 | low);
        i += 2;
      } else {
        out.write(bytes[i]);
      }
    }
    return out.toByteArray();
  }

  private static boolean isUtf8(byte[] bytes) {
    try {
      UTF_8.newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes));
      return true;
    } catch (CharacterCodingException e) {
      return false;
    }
  }
}
