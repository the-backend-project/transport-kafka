#!/bin/sh
# Starts a Kafka broker for the tests on port 19092, a single node in KRaft mode, which is its own controller. The
# broker keeps nothing when it stops. It also listens on port 19093 with SASL PLAIN over TLS, as Azure Event Hubs does,
# for bin/native-test.sh: the user is $ConnectionString, with the password below, and the broker's certificate, for
# localhost, is generated when it starts and trusted by the trust store /etc/kafka/secrets/truststore.p12 in the
# container, whose password is changeit. A broker started earlier, which a container named kafka is, is replaced after
# asking, or, without a terminal, e.g. in CI, the script fails instead.
set -e

# The multi-arch index digest of the image, of the Kafka version of the client the modules use
image=apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
port=19092
sasl_port=19093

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

# The broker listens on 9092 in the container, and tells the clients to connect to the published port on localhost,
# and with SASL on 9094 likewise. Its internal topics have one replica, as there is one broker, and a consumer group
# starts at once rather than waiting for more members. The image wants the key store, the files with its passwords
# and the JAAS configuration, with the users of SASL PLAIN, in /etc/kafka/secrets: they are written there before the
# broker starts.
docker run \
  --rm \
  --detach \
  --name=kafka \
  --publish="$port":9092 \
  --publish="$sasl_port":9094 \
  --env=KAFKA_NODE_ID=1 \
  --env=KAFKA_PROCESS_ROLES=broker,controller \
  --env=KAFKA_LISTENERS=PLAINTEXT://:9092,SASL_SSL://:9094,CONTROLLER://:9093 \
  --env=KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:"$port",SASL_SSL://localhost:"$sasl_port" \
  --env=KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  --env=KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
  --env=KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SASL_SSL:SASL_SSL \
  --env=KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
  --env=KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/secrets/jaas.conf \
  --env=KAFKA_SSL_KEYSTORE_FILENAME=kafka.p12 \
  --env=KAFKA_SSL_KEYSTORE_CREDENTIALS=password \
  --env=KAFKA_SSL_KEY_CREDENTIALS=password \
  --env=KAFKA_SSL_KEYSTORE_TYPE=PKCS12 \
  --env=KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  --env=KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  --env=KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  --env=KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  --env=KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
  "$image" \
  sh -c '
    set -e
    cd /etc/kafka/secrets
    echo kafka-test > password
    keytool -genkeypair -alias kafka -keyalg EC -dname CN=localhost -ext SAN=dns:localhost,ip:127.0.0.1 -validity 30 \
      -keystore kafka.p12 -storetype PKCS12 -storepass kafka-test -keypass kafka-test 2> /dev/null
    keytool -exportcert -rfc -alias kafka -keystore kafka.p12 -storepass kafka-test -file kafka.pem 2> /dev/null
    keytool -importcert -noprompt -alias kafka -file kafka.pem -keystore truststore.p12 -storetype PKCS12 \
      -storepass changeit 2> /dev/null
    cat > jaas.conf <<"EOF"
KafkaServer {
  org.apache.kafka.common.security.plain.PlainLoginModule required
  user_$ConnectionString="Endpoint=sb://localhost/;SharedAccessKeyName=native-test;SharedAccessKey=kafka-test";
};
EOF
    exec /etc/kafka/docker/run
  ' > /dev/null

# Waits until the broker has started, for at most a minute. A client in the container can't tell, as the broker sends
# it to the published port, which only the host has.
for _ in $(seq 1 60); do
  if docker logs kafka 2>&1 | grep -q 'Kafka Server started'; then
    echo "Kafka is listening on localhost:$port, and with SASL on localhost:$sasl_port"
    exit 0
  fi
  sleep 1
done
docker logs --tail 50 kafka >&2
echo "Kafka didn't start" >&2
exit 1
