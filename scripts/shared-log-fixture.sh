#!/usr/bin/env bash
# Regenerates crates/log-sql/tests/fixtures/shared-log-0016.sql.gz (and .expected.json): the
# system DB of a walle that predates log namespaces (migration 0017), with every kind of state
# the upgrade must keep. See crates/log-sql/tests/fixtures/README.md for what the dump holds.
#
# Usage: scripts/shared-log-fixture.sh [REVISION]   (default 22a8d1d, the main commit before 0017)
#
# Needs git, cargo, docker, curl and python3. Builds walle at REVISION in a temporary git worktree
# (the binary stays cached under target/old-bin/), runs it against two throwaway Postgres
# containers (sources a and b on Postgres 17, the system DB on Postgres 15 so that the dump,
# taken with the server's own pg_dump, restores on every supported server) and a local webhook
# receiver, then dumps schemas walle and etl. Re-runnable: everything it starts is removed on exit.
set -euo pipefail

REV=${1:-22a8d1d}
ROOT=$(git rev-parse --show-toplevel)
SHORT=$(git -C "$ROOT" rev-parse --short=7 "${REV}^{commit}")
CACHE=$ROOT/target/old-bin
SRC=$CACHE/src-$SHORT
TARGET=$CACHE/target-$SHORT
BIN=$TARGET/debug/walle
OUT=$ROOT/crates/log-sql/tests/fixtures
DUMP=$OUT/shared-log-0016.sql.gz
EXPECTED=$OUT/shared-log-0016.expected.json
WORK=$(mktemp -d "${TMPDIR:-/tmp}/walle-shared-log-fixture.XXXXXX")
SRC_C=walle-fixture-source-$$
SYS_C=walle-fixture-system-$$
WALLE_PID=
RECEIVER_PID=

log() { printf '%s fixture: %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

cleanup() {
    local status=$?
    set +e
    [ -n "$WALLE_PID" ] && kill -KILL "$WALLE_PID" 2>/dev/null
    [ -n "$RECEIVER_PID" ] && kill "$RECEIVER_PID" 2>/dev/null
    docker rm -f "$SRC_C" "$SYS_C" >/dev/null 2>&1
    if [ -d "$SRC" ]; then
        git -C "$ROOT" worktree remove --force "$SRC" >/dev/null 2>&1
        git -C "$ROOT" worktree prune
    fi
    if [ "$status" -ne 0 ]; then
        log "failed (status $status); walle's logs:"
        tail -n 40 "$WORK"/walle-*.log >&2 2>/dev/null
    fi
    rm -rf "$WORK"
    exit "$status"
}
trap cleanup EXIT

free_port() {
    python3 -I -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# wait_for <description> <seconds> <command...>: poll every 0.5 s until the command succeeds.
wait_for() {
    local what=$1 secs=$2
    shift 2
    local deadline=$((SECONDS + secs))
    until "$@" >/dev/null 2>&1; do
        if [ "$SECONDS" -ge "$deadline" ]; then
            log "timed out after ${secs}s waiting for: $what"
            return 1
        fi
        sleep 0.5
    done
    log "ok: $what"
}

# --- 1. The old binary ---------------------------------------------------------------------------
if [ -x "$BIN" ]; then
    log "using the cached walle $SHORT at $BIN"
else
    log "building walle $SHORT (no default features: the webhook sink is all this needs)"
    mkdir -p "$CACHE"
    git -C "$ROOT" worktree add --detach "$SRC" "$SHORT" >/dev/null
    (cd "$SRC" && CARGO_TARGET_DIR=$TARGET cargo build -p walle --bin walle --no-default-features)
fi
"$BIN" --version >&2

# --- 2. Postgres ---------------------------------------------------------------------------------
log "starting postgres:17 (sources) and postgres:15 (system DB)"
docker run -d --name "$SRC_C" -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 postgres:17 \
    -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 >/dev/null
docker run -d --name "$SYS_C" -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=walle \
    -p 127.0.0.1::5432 postgres:15 >/dev/null
for c in "$SRC_C" "$SYS_C"; do
    # The entrypoint's initdb server listens on the socket only, so probe TCP.
    wait_for "$c accepts TCP connections" 60 docker exec "$c" pg_isready -q -h 127.0.0.1 -U postgres
done
SRC_PORT=$(docker port "$SRC_C" 5432/tcp | head -n1 | sed 's/.*://')
SYS_PORT=$(docker port "$SYS_C" 5432/tcp | head -n1 | sed 's/.*://')

src_sql() { docker exec -i "$SRC_C" psql -X -q -v ON_ERROR_STOP=1 -U postgres -d "$1"; }
sys_query() { docker exec "$SYS_C" psql -X -A -t -q -v ON_ERROR_STOP=1 -U postgres -d walle -c "$1"; }
# sys_true <sql>: succeeds when the query returns `t`.
sys_true() { [ "$(sys_query "$1")" = t ]; }

for s in a b; do
    echo "CREATE DATABASE src_$s;" | src_sql postgres
done
src_sql src_a <<'SQL'
CREATE TABLE items (id int PRIMARY KEY, v text NOT NULL);
CREATE PUBLICATION walle_pub FOR TABLE items;
SQL
src_sql src_b <<'SQL'
CREATE TABLE items (id int PRIMARY KEY, v text NOT NULL);
CREATE TABLE bulk (id int PRIMARY KEY, v text NOT NULL);
INSERT INTO bulk SELECT g, 'row ' || g FROM generate_series(1, 4000) AS g;
CREATE PUBLICATION walle_pub FOR TABLE items, bulk;
SQL

# --- 3. The webhook receiver ---------------------------------------------------------------------
RECEIVER_PORT=$(free_port)
cat >"$WORK/receiver.py" <<'PY'
"""Answers 500 to any pa_alo batch holding key 7, 200 to everything else; logs every change."""
import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

port, log_path = int(sys.argv[1]), sys.argv[2]
out = open(log_path, "a", buffering=1)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        pipeline = self.headers.get("walle-pipeline", "")
        changes = body.get("changes", [])
        keys = [c["key"]["id"]["v"] for c in changes]
        refused = pipeline == "pa_alo" and 7 in keys
        for c in changes:
            out.write(json.dumps({
                "pipeline": pipeline,
                "partition": int(self.headers.get("walle-partition", "-1")),
                "offset": c.get("offset"),
                "source": c["source_id"],
                "table": c["table"],
                "op": c["op"],
                "key": c["key"]["id"]["v"],
                "origin": c["origin"]["kind"],
                "idempotency_key": c["idempotency_key"],
                "status": 500 if refused else 200,
            }) + "\n")
        self.send_response(500 if refused else 200)
        self.send_header("content-length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


HTTPServer(("127.0.0.1", port), Handler).serve_forever()
PY
python3 -I "$WORK/receiver.py" "$RECEIVER_PORT" "$WORK/received.jsonl" &
RECEIVER_PID=$!
touch "$WORK/received.jsonl"

# received <pipeline> <key> [op]: the receiver accepted (200) that change of the pipeline.
received() {
    python3 -I - "$WORK/received.jsonl" "$@" <<'PY'
import json, sys
path, pipeline, key = sys.argv[1], sys.argv[2], int(sys.argv[3])
op = sys.argv[4] if len(sys.argv) > 4 else None
for line in open(path):
    r = json.loads(line)
    if r["pipeline"] == pipeline and r["key"] == key and r["status"] == 200 and op in (None, r["op"]):
        sys.exit(0)
sys.exit(1)
PY
}

# --- 4. walle ------------------------------------------------------------------------------------
ADMIN_PORT=$(free_port)
API_PORT=$(free_port)
API=http://127.0.0.1:$API_PORT/api/v1
hook() { echo "http://127.0.0.1:$RECEIVER_PORT/$1"; }

# write_config <file> <with pa_gone: yes|no>
write_config() {
    cat >"$1" <<YAML
system_db: postgres://postgres:postgres@127.0.0.1:$SYS_PORT/walle
log:
  partitions: 4
  retention: { interval: 200ms }
admin: { listen: "127.0.0.1:$ADMIN_PORT" }
api: { listen: "127.0.0.1:$API_PORT" }
shutdown_timeout: 10s
sources:
  - id: a
    kind: postgres
    connection: postgres://postgres:postgres@127.0.0.1:$SRC_PORT/src_a
    publication: walle_pub
  - id: b
    kind: postgres
    connection: postgres://postgres:postgres@127.0.0.1:$SRC_PORT/src_b
    publication: walle_pub
    backfill: { chunk_size: 25, max_rows_per_second: 50, max_tables: 1 }
pipelines:
  - id: pa_alo
    source: a
    sink: { kind: webhook, config: { url: "$(hook pa_alo)" } }
    on_failure: { retry: { initial: 100ms, max: 200ms, max_attempts: 3 } }
  - id: pa_paused
    source: a
    sink: { kind: webhook, config: { url: "$(hook pa_paused)" } }
  - id: pb_old
    source: b
    sink: { kind: webhook, config: { url: "$(hook pb_old)" } }
    backlog: { discard: old, max_messages: 20 }
YAML
    if [ "$2" = yes ]; then
        cat >>"$1" <<YAML
  - id: pa_gone
    source: a
    sink: { kind: webhook, config: { url: "$(hook pa_gone)" } }
YAML
    fi
}

start_walle() {
    log "starting walle with $1"
    "$BIN" --config "$1" --log info >"$WORK/walle-$2.log" 2>&1 &
    WALLE_PID=$!
    wait_for "walle is ready" 90 curl -sf "http://127.0.0.1:$ADMIN_PORT/readyz"
}

stop_walle() {
    kill -TERM "$WALLE_PID"
    wait "$WALLE_PID" || true
    WALLE_PID=
    log "walle stopped"
}

control() { # control <pipeline> pause|resume (a resume takes no reason)
    local body='{}'
    [ "$2" = pause ] && body='{"reason":"fixture"}'
    curl -sf -X POST -H 'content-type: application/json' -d "$body" "$API/pipelines/$1/$2" >/dev/null
    log "$2 $1"
}

pipeline_state_is() { curl -sf "$API/pipelines/$1" | grep -q "\"state\":\"$2\""; }

insert() { # insert <source> <first key> <last key>: one transaction per row
    local k
    for k in $(seq "$2" "$3"); do echo "INSERT INTO items VALUES ($k, 'v1');"; done | src_sql "src_$1"
}
update() { # update <source> <first key> <last key>: one transaction per row
    local k
    for k in $(seq "$2" "$3"); do echo "UPDATE items SET v = 'v2' WHERE id = $k;"; done | src_sql "src_$1"
}

CONFIG1=$WORK/walle-1.yaml
CONFIG2=$WORK/walle-2.yaml
write_config "$CONFIG1" yes
write_config "$CONFIG2" no

# Run 1: every pipeline delivers keys 1..12 of a and 1..5 of b; pa_alo parks key 7 dead.
start_walle "$CONFIG1" 1
insert a 1 12
insert b 1 5
for p in pa_paused pa_gone; do
    for k in $(seq 1 12); do wait_for "$p received a/$k" 60 received "$p" "$k"; done
done
for k in 1 2 3 4 5 6 8 9 10 11 12; do wait_for "pa_alo received a/$k" 60 received pa_alo "$k"; done
for k in $(seq 1 5); do wait_for "pb_old received b/$k" 60 received pb_old "$k"; done
wait_for "pa_alo parked key 7 dead" 60 \
    sys_true "SELECT count(*) > 0 FROM walle.parked WHERE pipeline = 'pa_alo' AND status = 'dead'"

# pa_paused stays paused from here on (the pause is a row, so it holds across restarts): its
# backlog crosses the upgrade. pb_old is paused until its backlog passes max_messages and the
# janitor raises its floors (a discard record), then resumed.
control pa_paused pause
control pb_old pause
wait_for "pa_paused is paused" 30 pipeline_state_is pa_paused paused
wait_for "pb_old is paused" 30 pipeline_state_is pb_old paused
insert b 100 159
wait_for "pb_old recorded a discard" 60 \
    sys_true "SELECT count(*) > 0 FROM walle.log_discards WHERE pipeline = 'pb_old'"
control pb_old resume
wait_for "pb_old delivers again" 60 received pb_old 159

# More changes of a: key 7's update parks behind its dead insert, pa_paused falls behind.
update a 1 12
for k in $(seq 1 12); do wait_for "pa_gone received the update of a/$k" 60 received pa_gone "$k" update; done
wait_for "pa_alo received the update of a/12" 60 received pa_alo 12 update
stop_walle

# Run 2: pa_gone is removed from the config, so its group is an orphan (with a backlog).
start_walle "$CONFIG2" 2
insert a 13 20
for k in $(seq 13 20); do wait_for "pa_alo received a/$k" 60 received pa_alo "$k"; done
wait_for "pa_gone's group is an orphan" 90 \
    sys_true "SELECT count(*) > 0 FROM walle.log_orphans WHERE grp = 'pa_gone'"

# A backfill of b's bulk table (4000 rows at 50 rows/s), killed mid-way with the process.
"$BIN" backfill start --config "$CONFIG2" --source b --table public.bulk --log warn >&2
wait_for "the backfill of b copied some chunks" 60 \
    sys_true "SELECT count(*) > 0 FROM walle.backfills WHERE source_id = 'b' AND state = 'running' AND chunks >= 4"
log "killing walle mid-backfill"
kill -KILL "$WALLE_PID"
wait "$WALLE_PID" 2>/dev/null || true
WALLE_PID=

# --- 5. The fixture ------------------------------------------------------------------------------
mkdir -p "$OUT"
docker exec "$SYS_C" pg_dump -U postgres --schema=walle --schema=etl --no-owner --no-privileges walle \
    | gzip -9n >"$DUMP"
kill "$RECEIVER_PID"
RECEIVER_PID=
python3 -I - "$WORK/received.jsonl" "$EXPECTED" "$SHORT" <<'PY'
import json, sys
src, dst, rev = sys.argv[1:4]
records = [json.loads(line) for line in open(src)]
by_pipeline = {}
for r in records:
    by_pipeline.setdefault(r.pop("pipeline"), []).append(r)
with open(dst, "w") as f:
    json.dump({"revision": rev, "received": by_pipeline}, f, indent=1, sort_keys=True)
    f.write("\n")
PY
log "wrote $DUMP ($(wc -c <"$DUMP" | tr -d ' ') bytes) and $EXPECTED"
sys_query "SELECT 'consumer_offsets ' || count(*) FROM walle.consumer_offsets
           UNION ALL SELECT 'log_batches ' || count(*) FROM walle.log_batches
           UNION ALL SELECT 'parked ' || count(*) FROM walle.parked
           UNION ALL SELECT 'log_floors ' || count(*) FROM walle.log_floors
           UNION ALL SELECT 'log_discards ' || count(*) FROM walle.log_discards
           UNION ALL SELECT 'log_orphans ' || count(*) FROM walle.log_orphans
           UNION ALL SELECT 'backfills ' || count(*) FROM walle.backfills" >&2
