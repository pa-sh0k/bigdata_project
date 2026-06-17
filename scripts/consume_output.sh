#!/usr/bin/env bash
set -e

docker compose exec kafka \
    /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server localhost:9092 \
        --topic iot-aggregates \
        --from-beginning
