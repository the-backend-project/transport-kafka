package com.github.thxmasj.backend.transport.kafka.inbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.thxmasj.backend.core.DataType;
import com.github.thxmasj.backend.transport.inbox.Outcome;
import com.github.thxmasj.backend.transport.inbox.Outcome.Status;

/// Marshals an outcome as its status, followed by a colon and the reason if it has one, e.g. `Rejected: Invalid
/// request body: ...`. Unlike JSON, it needs no reflection, so it works in a native image as it is.
final class OutcomeDataType implements DataType<Outcome> {

  static final OutcomeDataType INSTANCE = new OutcomeDataType();

  private OutcomeDataType() {}

  @Override
  public String name() {
    return "outcome";
  }

  @Override
  public Outcome unmarshal(byte[] value) {
    String text = new String(value, UTF_8);
    int colon = text.indexOf(": ");
    Status status = Status.valueOf(colon < 0 ? text : text.substring(0, colon));
    return new Outcome(status, colon < 0 ? null : text.substring(colon + 2));
  }

  @Override
  public byte[] marshal(Outcome outcome) {
    return (outcome.reason() == null ? outcome.status().name() : outcome.status().name() + ": " + outcome.reason())
        .getBytes(UTF_8);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof OutcomeDataType;
  }

  @Override
  public int hashCode() {
    return OutcomeDataType.class.hashCode();
  }
}
