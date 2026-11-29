#!/usr/bin/env bash
# Checks the web UI baked into the image (default walle:dev, or $IMAGE): the UI's license file is
# in the image, and a walle (`--roles=api`) started on a throwaway Postgres serves index.html with the CSP and an
# immutable hashed asset. Needs Docker; removes what it starts.
set -euo pipefail
image="${IMAGE:-walle:dev}"
name="walle-image-ui-smoke-$$"
cfg=$(mktemp)
cleanup() {
  docker rm -f "$name-walle" "$name-pg" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
  rm -f "$cfg" "$cfg.html"
}
trap cleanup EXIT

# The licenses of the bundled JavaScript ship in the image.
docker create --name "$name-walle" "$image" >/dev/null
docker cp "$name-walle:/usr/share/doc/walle/THIRD-PARTY-LICENSES-UI.txt" - >/dev/null
docker rm -f "$name-walle" >/dev/null
echo "image-ui-smoke: licenses ok"

# One token (the demo token of deploy/compose, public) so the API may listen beyond loopback.
cat >"$cfg" <<'YAML'
system_db: postgres://postgres:postgres@pg:5432/postgres
system_db_migrations: auto
api:
  listen: "0.0.0.0:8464"
  auth:
    methods: [tokens]
    tokens:
      - { id: demo, hash: "$argon2id$v=19$m=19456,t=2,p=1$GH1XAJRPpzV+VM3tYgJcjw$GKZ68ojfnbxCkpxlL57iYeYiROLMDoa3FqMW40POzxU", role: operator }
YAML
chmod 644 "$cfg"
docker network create "$name" >/dev/null
docker run -d --name "$name-pg" --network "$name" --network-alias pg -e POSTGRES_PASSWORD=postgres postgres:17 >/dev/null
until docker exec "$name-pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do sleep 1; done
docker run -d --name "$name-walle" --network "$name" -p 127.0.0.1::8464 \
  -v "$cfg:/etc/walle/walle.yaml:ro" "$image" --roles=api >/dev/null
port=$(docker port "$name-walle" 8464/tcp | head -1 | sed 's/.*://')

headers=
for _ in $(seq 60); do
  if headers=$(curl -fsS -D - -o "$cfg.html" "127.0.0.1:$port/" 2>/dev/null); then break; fi
  sleep 1
done
[ -n "$headers" ] || { echo "image-ui-smoke: GET / never answered" >&2; docker logs "$name-walle" >&2; exit 1; }
grep -qi '^content-security-policy:' <<<"$headers" \
  || { echo "image-ui-smoke: GET / has no content-security-policy: $headers" >&2; exit 1; }
grep -q '<div id="root"' "$cfg.html" || { echo "image-ui-smoke: GET / is not the UI" >&2; exit 1; }
asset=$(grep -o '/assets/[^"]*\.js' "$cfg.html" | head -1)
curl -fsS -D - -o /dev/null "127.0.0.1:$port$asset" | grep -qi '^cache-control:.*immutable' \
  || { echo "image-ui-smoke: $asset is not immutable" >&2; exit 1; }
echo "image-ui-smoke: ok"
