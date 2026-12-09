#!/usr/bin/env bash
# DIAGNOSTIC ONLY (do not merge). Restarts supervised kafka-native brokers in a loop, the way
# walle_testkit::kafka does (same supervisor and stop script), and reports every restart whose
# launch does not reach "Kafka Server started" within 90 s.
# usage: soak.sh <outdir> <parallel> <restarts>
out=$1 par=$2 n=$3
mkdir -p "$out"
sup='trap '"'"'kill -TERM "$(cat /tmp/walle-broker.pid)" 2>/dev/null; exit 0'"'"' TERM
: > /tmp/walle-broker.exits
while true; do
  if [ -e /tmp/walle-broker-down ]; then sleep 0.05; continue; fi
  started=$(date +%s)
  /etc/kafka/docker/run &
  echo $! > /tmp/walle-broker.pid
  wait $!
  code=$?
  now=$(date +%s)
  echo "$now exit $code" >> /tmp/walle-broker.exits
  if [ ! -e /tmp/walle-broker-down ] && [ $((now - started)) -lt 5 ]; then sleep 1; fi
done'
stop='touch /tmp/walle-broker-down
pid=$(cat /tmp/walle-broker.pid)
kill -0 "$pid" 2>/dev/null || exit 0
before=$(wc -l < /tmp/walle-broker.exits)
kill -TERM "$pid" 2>/dev/null
for _ in $(seq 600); do kill -0 "$pid" 2>/dev/null || { for _ in $(seq 40); do [ "$(wc -l < /tmp/walle-broker.exits)" -gt "$before" ] && exit 0; sleep 0.05; done; exit 0; }; sleep 0.05; done
kill -KILL "$pid"'
one() {
  local port=$1 name=diag-soak-$1
  docker rm -f "$name" >/dev/null 2>&1
  docker run -d --name "$name" -p "$port:9092" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,BROKER://0.0.0.0:9094 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$port,BROKER://localhost:9094 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=BROKER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_NUM_PARTITIONS=4 \
    "${SOAK_IMAGE:-apache/kafka:4.3.2}" bash -c "$sup" >/dev/null
  started() { docker logs "$name" 2>&1 | grep -c "Kafka Server started"; }
  waitn() { local i; for i in $(seq 900); do [ "$(started)" -ge "$1" ] && return 0; sleep 0.1; done; return 1; }
  waitn 1 || { echo "port $port: first start did not finish in 90 s"; docker logs --tail 20 "$name"; }
  local it slow=0
  for it in $(seq "$n"); do
    docker exec "$name" bash -c "$stop"
    local t0; t0=$(date +%s%N)
    docker exec "$name" rm -f /tmp/walle-broker-down
    if ! waitn $((it + 1)); then
      echo "port $port restart $it: HUNG (no 'Kafka Server started' in 90 s)"
      docker exec "$name" sh -c 'cat /tmp/walle-broker.exits; ls /proc | grep -c "^[0-9]"'
      docker logs --tail 8 "$name"
      slow=$((slow + 1))
      docker rm -f "$name" >/dev/null
      return
    fi
    local ms=$(( ($(date +%s%N) - t0) / 1000000 ))
    [ "$ms" -gt 5000 ] && echo "port $port restart $it: slow ${ms} ms"
  done
  echo "port $port: $n restarts done"
  docker rm -f "$name" >/dev/null
}
for k in $(seq "$par"); do one $((39100 + k)) > "$out/soak-$k.log" 2>&1 & done
wait
cat "$out"/soak-*.log
