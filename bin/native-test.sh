#!/bin/sh
# Builds the application of native-test as a native image, in the GraalVM container, and runs it against the test
# database and the Kafka broker (bin/start-mssql.sh and bin/start-kafka.sh), which it reaches on the host's network. It
# fails unless the record sent by the Kafka outbox is consumed by the Kafka inbox. Build the jars first:
#
#   mvn package -DskipTests
#   bin/native-test.sh
#
# NATIVE_IMAGE_OPTS passes extra options to native-image, e.g. -Ob for the quick build mode, which CI uses.
set -e
cd "$(dirname "$0")/.."

# GraalVM Community 25 (multi-arch index digest), the image the backend's apps are built with
image=ghcr.io/graalvm/native-image-community:25i5-25.0.5.0.3-ol10@sha256:2800b5bd11cbb9bf11c92591d05ea37d9a735522bdc0e86827302d998843ad79

docker run --rm \
  --volume "$PWD/modules/tests/native-test/target:/app" \
  --workdir /app \
  "$image" \
  ${NATIVE_IMAGE_OPTS} -march=compatibility -o /app/kafka-native-test -jar /app/kafka-native-test.jar

# The executable needs the C library of the image it was built in
docker run --rm \
  --network=host \
  --volume "$PWD/modules/tests/native-test/target:/app" \
  --entrypoint /app/kafka-native-test \
  "$image"
