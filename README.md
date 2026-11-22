# walle

Open-source, horizontally scalable change data capture: Postgres → durable internal log → workers → sinks.
Built in Rust on top of [supabase/etl](https://github.com/supabase/etl).

Status: early scaffold. Design record: [HANDOFF.md](HANDOFF.md).

## Development

```bash
just ci   # fmt + clippy + tests
```

Licensed under Apache-2.0.
