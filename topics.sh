#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
for topic in traffic-input traffic-analytics traffic-alerts traffic-late; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done
