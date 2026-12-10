#!/usr/bin/env bash
# Demo for the stock alert system. Run after: docker compose up -d --build
API=http://127.0.0.1:8000/api/alerts
H=(-H "Accept: application/json" -H "Content-Type: application/json")
psql() { docker exec alerts_postgres psql -P pager=off -U alerts_user -d alerts_db -c "$1"; }
step() {
  [ -n "$STARTED" ] && { echo; read -r -p ">>> Screenshot taken? Press Enter for the next step..." _; }
  STARTED=1
  clear
  printf '==================================================\n  %s\n==================================================\n\n' "$1"
}
post() { curl -s -w "  -> HTTP %{http_code}\n" -X POST "$API" "${H[@]}" "${@:2}" -d "$1"; }

step "1) Create an alert: notify when E2E reaches 100"
R=$(post '{"user_id":100,"symbol":"E2E","target_price":100,"direction":"above"}')
echo "$R"
ID=$(echo "$R" | grep -o '"id":[0-9]*' | head -1 | cut -d: -f2)
sleep 3

step "2) A price of 105 arrives"
docker exec alerts_redis redis-cli xadd prices '*' symbol E2E price 105 ts $(date +%s%3N) > /dev/null
sleep 3
psql "select a.id, a.status, n.status as notification from alerts a join notifications n on n.alert_id = a.id where a.id = $ID;"
docker compose logs notifier --tail 3

step "3) Redis goes down, the API still answers 201"
docker stop alerts_redis > /dev/null
post '{"user_id":200,"symbol":"DEMO","target_price":50,"direction":"above"}'
docker start alerts_redis > /dev/null
sleep 10
echo "Alert reached Redis after restart:"
docker exec alerts_redis redis-cli zrange alerts:DEMO:above 0 -1 withscores

step "4) Same Idempotency-Key twice: 201 then 200, same id"
KEY="demo-$(date +%s)"
post '{"user_id":300,"symbol":"DEMO","target_price":60,"direction":"above"}' -H "Idempotency-Key: $KEY"
post '{"user_id":300,"symbol":"DEMO","target_price":60,"direction":"above"}' -H "Idempotency-Key: $KEY"

step "5) The same trigger replayed 10 times: one notification"
for i in $(seq 10); do
  docker exec alerts_redis redis-cli xadd triggers '*' alert_id "$ID" user_id 100 symbol E2E price 105 ts $(date +%s%3N) > /dev/null
done
sleep 3
psql "select count(*) as notifications from notifications where alert_id = $ID;"
