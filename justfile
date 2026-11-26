default: ci

fmt:
    cargo fmt --all --check

clippy:
    cargo clippy --workspace --all-targets -- -D warnings

test:
    cargo test --workspace

# Integration tests (need Docker); Postgres version from WALLE_TEST_PG (default 17), Kafka from
# WALLE_TEST_KAFKA (default 4.3.2).
it:
    cargo test --workspace -- --ignored

ci: fmt clippy test
