#!/bin/sh
# Draws the diagrams of the README into docs/images, from the entity types of the Kafka inbox and outbox. Run it after
# changing them, and commit the diagrams. Needs Graphviz.
set -e
cd "$(dirname "$0")/.."
mvn -B -q package -am -pl :kafka-diagrams -DskipTests "$@"
java -jar modules/tools/diagrams/target/kafka-diagrams.jar
