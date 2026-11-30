# NATS test fixtures

Everything here is for tests only. Nothing is a secret, and none of it may be used outside them:
the keys and the credentials are committed to the repository.

## `tls/`

A throwaway CA, a server certificate (SANs `localhost` and `127.0.0.1`) and a client certificate,
all ECDSA P-256 and valid for 100 years. The CA key was deleted after signing, so the set cannot
be extended; regenerate the whole set to change it.

```sh
cd crates/testkit/fixtures/nats/tls
D=36500
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout ca.key \
  -out ca.pem -days $D -subj "/CN=walle-test-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
mk() { # name common-name extended-key-usage subject-alt-names
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -keyout $1.key.tmp \
    -out $1.csr -subj "/CN=$2"
  printf "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=$3\n$4\n" > $1.ext
  openssl x509 -req -in $1.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out $1.pem \
    -days $D -extfile $1.ext
  openssl pkcs8 -topk8 -nocrypt -in $1.key.tmp -out $1.key
  rm $1.key.tmp $1.csr $1.ext
}
mk server localhost serverAuth "subjectAltName=DNS:localhost,IP:127.0.0.1"
mk client walle-test-client clientAuth "subjectAltName=DNS:walle-test-client"
rm ca.key ca.srl
```

## `operator/`

Operator-mode (JWT) fixtures: operator `walle-test`, the system account `SYS`, account `A` with
JetStream enabled (no limits), and user `u` in `A`. Nothing expires. `NatsServerConfig::Operator`
uses `operator.jwt`, `sys.jwt`/`sys.pub`, `a.jwt`/`a.pub` (a `resolver: MEMORY` with
`resolver_preload`) and hands out `u.creds`. Regenerate with:

```sh
cd crates/testkit/fixtures/nats/operator
docker run --rm -v "$PWD:/out" natsio/nats-box sh -c '
set -e
nsc add operator walle-test --sys
nsc edit operator --require-signing-keys=false
nsc add account A
nsc edit account A --js-mem-storage -1 --js-disk-storage -1 --js-streams -1 --js-consumer -1
nsc add user u --account A
nsc generate creds --account A --name u > /out/u.creds
nsc describe operator --raw > /out/operator.jwt
nsc describe account SYS --raw > /out/sys.jwt
nsc describe account A --raw > /out/a.jwt
nsc describe account A --field sub | tr -d "\"" > /out/a.pub
nsc describe account SYS --field sub | tr -d "\"" > /out/sys.pub
chmod a+r /out/*'
```

Check a regeneration by starting a server with the config that `NatsServerConfig::Operator`
builds and running `nats --creds u.creds account info` (the output has a "JetStream Account
Information" section).
