#!/usr/bin/env bash
# Brings the compose example up, sends one change through it, checks the operator commands and a
# clean stop, then removes everything. Run without arguments, it then does the same with the system
# DB in SQLite (docker-compose.sqlite.yml), adding a restart and a kill -9 during a burst of
# inserts. Extra arguments are compose global flags (and skip the SQLite pass), for example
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
sq() { docker compose -f docker-compose.yml -f docker-compose.sqlite.yml "$@"; }
trap 'dc "$@" down -v >/dev/null 2>&1 || true; sq down -v >/dev/null 2>&1 || true' EXIT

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
  msg=$(dc "$@" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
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
[ "$#" -eq 0 ] || { echo "smoke: ok"; exit 0; }

# The SQLite pass: the same stack with docker-compose.sqlite.yml, so walle's system DB is the file
# /var/lib/walle/walle.db on the volume walle-data (Linux, so SQLite's fsync is a real one).
dc down -v >/dev/null 2>&1
echo "smoke: sqlite pass"
sq up -d --wait --wait-timeout 120

# Waits up to $2 seconds for the receiver to log the insert of every order in $1 (a list of ids).
wait_orders() {
  local deadline=$((SECONDS + $2)) logs missing
  while :; do
    logs=$(sq logs receiver 2>/dev/null || true)
    missing=
    for id in $1; do
      grep -qF "\"after\":{\"id\":{\"t\":\"int\",\"v\":$id}" <<<"$logs" || missing="$missing $id"
    done
    [ -n "$missing" ] || return 0
    if [ "$SECONDS" -ge "$deadline" ]; then
      echo "smoke: webhook never received order(s)$missing" >&2; sq logs walle >&2; exit 1
    fi
    sleep 1
  done
}
insert() {
  sq exec -T postgres psql -U postgres -d app -v ON_ERROR_STOP=1 -qc "insert into public.orders values ($1, 'new', 9.5)"
}

insert 1
wait_orders 1 30
echo "smoke: sqlite: webhook received order 1"

out=$(sq exec -T walle walle log status)
echo "$out"
# Proof that the system DB is the SQLite file: the cluster commands refuse it by name.
if out=$(sq exec -T walle walle cluster status 2>&1); then
  echo "smoke: walle cluster status succeeded, so the system DB is not SQLite: $out" >&2; exit 1
fi
grep -qF "this one is SQLite (" <<<"$out" \
  || { echo "smoke: walle cluster status did not name the SQLite system DB: $out" >&2; exit 1; }
echo "smoke: sqlite: log status ok, system DB is SQLite"

sq restart walle
insert 2
wait_orders 2 60
echo "smoke: sqlite: order 2 arrived after a restart"

# kill -9 while a burst of single-row transactions runs: after the restart every acked insert arrives.
burst=$(seq 1000 1299)
sq exec -T postgres psql -U postgres -d app -v ON_ERROR_STOP=1 -qc \
  "do \$\$ begin for i in 1000..1299 loop insert into public.orders values (i, 'new', 9.5); commit; perform pg_sleep(0.01); end loop; end \$\$" &
burst_pid=$!
sleep 1
sq kill -s KILL walle
echo "smoke: sqlite: walle killed with SIGKILL mid-burst"
sq up -d --wait --wait-timeout 120 walle
wait "$burst_pid" || { echo "smoke: the insert burst failed" >&2; exit 1; }
wait_orders "$burst" 90
echo "smoke: sqlite: all 300 orders of the burst arrived after kill -9"

# Beside the running process: a no-op migrate exits 0 without the data-file lock, and a second
# walle process (the image's default command, walle run) on the same file is refused.
out=$(sq run --rm -T walle migrate)
echo "$out"
grep -q "up to date" <<<"$out"
if out=$(timeout 60 docker compose -f docker-compose.yml -f docker-compose.sqlite.yml run --rm -T walle 2>&1); then
  echo "smoke: a second walle run on the same file was not refused: $out" >&2; exit 1
fi
grep -qF "another walle process is running on /var/lib/walle/walle.db (lock /var/lib/walle/walle.db.lock)" <<<"$out" \
  || { echo "smoke: the second walle run failed without the lock message: $out" >&2; exit 1; }
echo "smoke: sqlite: no-op migrate ok, second walle run refused"

sq stop -t 30 walle
code=$(sq ps -a --format json walle | grep -o '"ExitCode":[0-9]*' | head -1 | cut -d: -f2)
[ "$code" = 0 ] || { echo "smoke: sqlite: walle exited with ${code:-unknown}" >&2; exit 1; }
echo "smoke: ok"
