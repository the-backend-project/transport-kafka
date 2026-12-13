#!/bin/sh
# Starts a Kafka broker for the tests on port 19092, a single node in KRaft mode, which is its own controller. The
# broker keeps nothing when it stops. A broker started earlier, which a container named kafka is, is replaced after
# asking, or, without a terminal, e.g. in CI, the script fails instead.
set -e

# The multi-arch index digest of the image, of the Kafka version of the client the modules use
image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
port=19092

if docker container inspect kafka > /dev/null 2>&1; then
  if [ ! -t 0 ]; then
    echo "A container named kafka exists. Remove it with: docker rm -f kafka" >&2
    exit 1
  fi
  printf 'A container named kafka exists, e.g. a broker started earlier. Remove it and start a new one? [y/N] '
  read -r answer
  case "$answer" in
    y | Y | yes) docker rm -f kafka > /dev/null ;;
    *) exit 1 ;;
  esac
fi

# The broker listens on 9092 in the container, and tells the clients to connect to the published port on localhost.
# Its internal topics have one replica, as there is one broker, and a consumer group starts at once rather than
# waiting for more members.
docker run \
  --rm \
  --detach \
  --name=kafka \
  --publish="$port":9092 \
  --env=KAFKA_NODE_ID=1 \
  --env=KAFKA_PROCESS_ROLES=broker,controller \
  --env=KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  --env=KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:"$port" \
  --env=KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  --env=KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  --env=KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  --env=KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  --env=KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  --env=KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  --env=KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  "$image" > /dev/null

# Waits until the broker has started, for at most a minute. A client in the container can't tell, as the broker sends
# it to the published port, which only the host has.
for _ in $(seq 1 60); do
  if docker logs kafka 2>&1 | grep -q 'Kafka Server started'; then
    echo "Kafka is listening on localhost:$port"
    exit 0
  fi
  sleep 1
done
docker logs --tail 50 kafka >&2
echo "Kafka didn't start" >&2
exit 1
