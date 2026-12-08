#!/usr/bin/env bash
# Brings the compose example up, sends one change through it, checks the operator commands and a
# clean stop, then removes everything. Extra arguments are compose global flags, for example
#   smoke.sh -f docker-compose.yml -f docker-compose.separate-db.yml
#   WALLE_CONFIG_FILE=walle.kafka.yaml smoke.sh --profile kafka
#   WALLE_CONFIG_FILE=walle.nats.yaml smoke.sh --profile nats
#   WALLE_CONFIG_FILE=walle.sqs.yaml smoke.sh --profile aws
#   WALLE_CONFIG_FILE=walle.redis.yaml smoke.sh --profile redis
#   smoke.sh --profile oidc    (also selects walle.oidc.yaml, and checks sign-in redirects to Dex)
set -euo pipefail
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-walle-compose-smoke}"
oidc=
if printf '%s\n' "$@" | grep -qx oidc; then
  oidc=1
  export WALLE_CONFIG_FILE="${WALLE_CONFIG_FILE:-walle.oidc.yaml}"
fi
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

# The web UI: index.html with the CSP, and a hashed asset the browser may cache forever.
index=$(mktemp)
headers=$(curl -fsS -D - -o "$index" 127.0.0.1:8464/)
head -1 <<<"$headers" | grep -q ' 200' || { echo "smoke: GET / is not 200: $headers" >&2; exit 1; }
grep -qi '^content-security-policy:' <<<"$headers" \
  || { echo "smoke: GET / has no content-security-policy: $headers" >&2; exit 1; }
asset=$(grep -o '/assets/[^"]*\.js' "$index" | head -1 || true)
rm -f "$index"
[ -n "$asset" ] || { echo "smoke: index.html references no /assets/*.js" >&2; exit 1; }
headers=$(curl -fsS -D - -o /dev/null "127.0.0.1:8464$asset")
grep -qi '^cache-control:.*immutable' <<<"$headers" \
  || { echo "smoke: $asset is not immutable: $headers" >&2; exit 1; }
echo "smoke: ui ok"

if [ -n "$oidc" ]; then
  # walle answers 503 until its first discovery of Dex has finished, then redirects to Dex.
  location=
  for _ in $(seq 30); do
    headers=$(curl -sS -D - -o /dev/null '127.0.0.1:8464/auth/login?return_to=/' || true)
    if head -1 <<<"$headers" | grep -q ' 302'; then
      location=$(grep -i '^location:' <<<"$headers" | tr -d '\r' | cut -d' ' -f2-)
      break
    fi
    sleep 1
  done
  case "$location" in
    http://dex.localhost:5556/dex/auth?*code_challenge_method=S256*) ;;
    *) echo "smoke: /auth/login did not redirect to Dex with PKCE: ${location:-$headers}" >&2
       dc "$@" logs walle >&2; exit 1 ;;
  esac
  echo "smoke: oidc login redirects to dex"
fi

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

if printf '%s\n' "$@" | grep -qx aws; then
  # The change is one message of the FIFO queue; read it with the aws CLI on the compose network.
  msg=
  for _ in $(seq 30); do
    msg=$(dc "$@" run --rm -T --entrypoint aws aws-init sqs receive-message \
      --queue-url http://moto:5000/123456789012/cdc.fifo --message-attribute-names All \
      --wait-time-seconds 1 2>/dev/null || true)
    grep -q "\\b$id\\b" <<<"$msg" && break
  done
  grep -q "\\b$id\\b" <<<"$msg" || { echo "smoke: sqs message missing order $id: $msg" >&2; exit 1; }
  grep -q 'walle-idempotency-key' <<<"$msg" \
    || { echo "smoke: sqs message has no walle attributes: $msg" >&2; exit 1; }
  echo "smoke: sqs received order $id"
fi

if printf '%s\n' "$@" | grep -qx redis; then
  entries=
  for _ in $(seq 30); do
    entries=$(dc "$@" exec -T redis valkey-cli xrange cdc.main.public.orders - + 2>/dev/null || true)
    grep -q "\\b$id\\b" <<<"$entries" && break
    sleep 1
  done
  grep -q "\\b$id\\b" <<<"$entries" || { echo "smoke: redis stream missing order $id: $entries" >&2; exit 1; }
  echo "smoke: redis received order $id"
fi

out=$(dc "$@" run --rm walle migrate --dry-run)
echo "$out"
grep -q "up to date" <<<"$out"

dc "$@" stop -t 30 walle
code=$(dc "$@" ps -a --format json walle | grep -o '"ExitCode":[0-9]*' | head -1 | cut -d: -f2)
[ "$code" = 0 ] || { echo "smoke: walle exited with ${code:-unknown}" >&2; exit 1; }
echo "smoke: ok"
