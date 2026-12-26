---
title: stdout
description: The development sink that prints one JSON change per line.
sidebar:
  order: 1
---

`kind: stdout` writes every change to walle's standard output as one JSON object per line. It is
meant for development and debugging: writes are blocking, so it is not for production.

```yaml
pipelines:
  - id: debug
    source: main
    sink: { kind: stdout }
```

- **Config**: none. Omit `config`, or write `{}`; any option is a startup error (see
  [Sink `stdout`](/walle/reference/configuration/#sink-stdout)).
- **Format**: each line is one change object in payload v1, the same object the
  [webhook sink](/walle/sinks/webhook/) sends as an element of `changes` (with its `offset`),
  without the `version`/`changes` wrapper.
- **Delivery**: `at_least_once` (default) or `at_most_once`; `exactly_once` is rejected at
  startup.
- **Failures**: the sink stops at the first failure in a batch (an encoding or write error):
  nothing after it is written, and the rest of the batch is reported retryable, so changes are
  never written past a failed one.
- **Replays**: a [replayed](/walle/operations/replay/) change has a `replay` field with the replay's
  `id`, the live idempotency key (`of`) and the replay's `epoch`.
- **Routing**: the stdout sink declares no `route` fields.

walle's own log lines also go to stdout, so the two are interleaved; change lines are the JSON
objects with an `idempotency_key`.
