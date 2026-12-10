#!/usr/bin/env bash
# Starts the system in Kafka mode (B1, B2, B3, B4, B5). Two matching-engine instances run in one group.
export COMPOSE_FILE=docker-compose.yml:docker-compose.kafka.yml:docker-compose.kafka-bonus.yml
docker compose up -d --scale outbox=0 --scale engine=0 --scale notifier=0 --scale kafka-engine=2
docker compose ps --format "table {{.Name}}\t{{.Status}}"
