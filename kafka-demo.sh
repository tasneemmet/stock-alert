#!/usr/bin/env bash
# Demo for the Kafka bonus. Run after: bash kafka-up.sh
export COMPOSE_FILE=docker-compose.yml:docker-compose.kafka.yml:docker-compose.kafka-bonus.yml
API=http://127.0.0.1:8000/api/alerts
H=(-H "Accept: application/json" -H "Content-Type: application/json")
KC=/opt/kafka/bin/kafka-consumer-groups.sh
psql() { docker exec alerts_postgres psql -P pager=off -U alerts_user -d alerts_db -c "$1"; }
step() {
  [ -n "$STARTED" ] && { echo; read -r -p ">>> Screenshot taken? Press Enter for the next step..." _; }
  STARTED=1
  clear
  printf '==================================================\n  %s\n==================================================\n\n' "$1"
}

step "B1) prices topic: 12 partitions, engine instances share one consumer group"
docker exec alerts_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic prices | head -1
docker exec alerts_kafka $KC --bootstrap-server localhost:9092 --describe --group matching-engine --members

step "B2) price crosses the target: engine -> alerts.triggered -> notifier"
R=$(curl -s -X POST "$API" "${H[@]}" -d '{"user_id":600,"symbol":"KTEST","target_price":10,"direction":"above"}')
echo "$R"
ID=$(echo "$R" | grep -o '"id":[0-9]*' | head -1 | cut -d: -f2)
sleep 4
docker exec alerts_redis redis-cli xadd prices '*' symbol KTEST price 11 ts $(date +%s%3N) > /dev/null
sleep 5
psql "select a.id, a.status, n.status as notification from alerts a join notifications n on n.alert_id = a.id where a.id = $ID;"
docker compose logs kafka-notifier --tail 3

step "B5) kill one engine instance: the other takes over its partitions"
VICTIM=$(docker compose ps -q kafka-engine | head -1)
docker kill "$VICTIM" > /dev/null
echo "Killed one engine instance. Waiting for the group to rebalance..."
sleep 20
docker exec alerts_kafka $KC --bootstrap-server localhost:9092 --describe --group matching-engine --members
R=$(curl -s -X POST "$API" "${H[@]}" -d '{"user_id":700,"symbol":"KILLTEST","target_price":10,"direction":"above"}')
ID=$(echo "$R" | grep -o '"id":[0-9]*' | head -1 | cut -d: -f2)
sleep 4
docker exec alerts_redis redis-cli xadd prices '*' symbol KILLTEST price 11 ts $(date +%s%3N) > /dev/null
sleep 6
echo "The alert was still triggered after the kill:"
psql "select a.id, a.status, n.status as notification from alerts a join notifications n on n.alert_id = a.id where a.id = $ID;"

step "B4) consumer lag and the dead letter topic"
docker exec alerts_kafka $KC --bootstrap-server localhost:9092 --describe --group notifier-kafka
echo
echo "Messages in alerts.dlq (0 means no failures):"
docker exec alerts_kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic alerts.dlq
