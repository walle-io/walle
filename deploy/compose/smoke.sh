#!/usr/bin/env bash
# Brings the compose example up, sends one change through it, checks the operator commands and a
# clean stop, then removes everything. Extra arguments are compose global flags, for example
#   smoke.sh -f docker-compose.yml -f docker-compose.separate-db.yml
#   WALLE_CONFIG_FILE=walle.kafka.yaml smoke.sh --profile kafka
set -euo pipefail
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-walle-compose-smoke}"
dc() { docker compose "$@"; }
trap 'dc "$@" down -v >/dev/null 2>&1 || true' EXIT

dc "$@" up -d --wait --wait-timeout 120
curl -fsS 127.0.0.1:9464/readyz >/dev/null
echo "smoke: readyz ok"

# The management API: the demo token from docker-compose.yml lists the pipelines; no token is 401.
token="${WALLE_API_TOKEN:-walle.demo.IWtyXh4SvBHwnR30IMlx7XLTHglNqbkFr2MzmNYmyeQ}"
pipelines=$(curl -fsS -H "authorization: Bearer $token" 127.0.0.1:8464/api/v1/pipelines)
grep -q '"id":"orders-to-hook"' <<<"$pipelines" \
  || { echo "smoke: GET /api/v1/pipelines lacks orders-to-hook: $pipelines" >&2; exit 1; }
status=$(curl -sS -o /dev/null -w '%{http_code}' 127.0.0.1:8464/api/v1/pipelines)
[ "$status" = 401 ] || { echo "smoke: GET /api/v1/pipelines without a token gave $status" >&2; exit 1; }
echo "smoke: api ok"

id=$(date +%s)
dc "$@" exec -T postgres psql -U postgres -d app -v ON_ERROR_STOP=1 \
  -c "insert into public.orders values ($id, 'new', 9.5)"

found=
for _ in $(seq 30); do
  if dc "$@" logs receiver 2>/dev/null | grep -q "\\b$id\\b"; then found=1; break; fi
  sleep 1
done
[ -n "$found" ] || { echo "smoke: webhook never received order $id" >&2; dc "$@" logs walle >&2; exit 1; }
echo "smoke: webhook received order $id"

if printf '%s\n' "$@" | grep -qx kafka; then
  # kafka-native ships no CLI tools: read with the JVM image on the compose network.
  msg=$(docker run --rm --network "${COMPOSE_PROJECT_NAME}_default" apache/kafka:4.3.2 \
    /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic cdc.main.public.orders --from-beginning --max-messages 1 --timeout-ms 30000 \
    --consumer-property isolation.level=read_committed)
  grep -q "\\b$id\\b" <<<"$msg" || { echo "smoke: kafka record missing order $id: $msg" >&2; exit 1; }
  echo "smoke: kafka received order $id"
fi

out=$(dc "$@" run --rm walle migrate --dry-run)
echo "$out"
grep -q "up to date" <<<"$out"

dc "$@" stop -t 30 walle
code=$(dc "$@" ps -a --format json walle | grep -o '"ExitCode":[0-9]*' | head -1 | cut -d: -f2)
[ "$code" = 0 ] || { echo "smoke: walle exited with ${code:-unknown}" >&2; exit 1; }
echo "smoke: ok"
