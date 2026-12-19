---
title: Developing transforms
description: Try a pipeline's transforms on real recent changes, from the web UI, the API or the CLI, and turn those changes into test data for your Python functions.
sidebar:
  order: 1
---

You can try a pipeline's transforms on real changes before you deliver anything. A **dry run**
takes the newest changes walle still holds for a pipeline and runs them through the pipeline's
stages: the built-in [transforms](/walle/concepts/routing/#transforms), the
[enrichment](/walle/concepts/routing/#enrichment), the [Python functions](/walle/concepts/python/)
and the route. It shows what each change would turn into, or why it would not be delivered.
A dry run delivers nothing, parks nothing, retries nothing and commits nothing.

There are three ways in:

- the **Try** tab on a pipeline's page in the [web UI](/walle/operations/web-ui/);
- the API: `POST /api/v1/pipelines/{pipeline}/dry-run` and `GET /api/v1/pipelines/{pipeline}/samples`;
- the CLI: `walle dev run` and `walle dev export`.

An **export** writes the same changes to a JSON Lines file. It is the input of the Python SDK's
test helper, so your functions can be tested on real data (see
[Test a function on exported changes](#test-a-function-on-exported-changes)).

## Where the changes come from

walle keeps no history for this. A dry run reads the changes that are still in the internal log
for the pipeline, newest first. The log deletes a delivered change after `log.retention.keep`,
which defaults to `0s`, so with the defaults there is almost nothing left to try against.

To keep changes to try against, set a window:

```yaml
log:
  retention:
    keep: 1h # delivered changes stay at least this long
```

See [Retention and backlog limits](/walle/concepts/retention/) for what a longer `keep` costs in
disk space.

When the log holds fewer changes than you asked for, a dry run waits for new ones. The wait
defaults to 10 seconds. The API allows at most 20 seconds, the CLI at most 10 minutes. The
response tells you how many samples were already in the log and how many arrived while it waited.
When the log held none of the pipeline's changes, it adds a hint to set `log.retention.keep`.

You can narrow the samples to one table (`schema.table`) and one operation (`insert`, `update`,
`delete`, `truncate`, `message` or `read`, which is a backfill row).

## Which code runs

The server and your editor can hold different code, so it matters which one runs.

- The **web UI and the API** run the pipeline as the server **deployed** it: the transforms and
  Python functions the server loaded when it started. The server never accepts code from a
  request.
- **`walle dev run` and `walle dev export`** run **your** `walle.yaml` and function files, as they
  are on your machine right now. They read the internal log and the enrichment databases without
  writing to either.

So the loop is: edit a function, run `walle dev run`, read the result, repeat. Deploy when it
looks right, then use the Try tab to check the deployed pipeline.

```sh
walle dev run --config walle.yaml --pipeline orders-to-stdout --last 5
```

The CLI opens the log named in the config, so run it where that log is reachable. `walle dev run`
exits 0 whatever the outcomes of the changes were, and 1 when the config cannot be loaded or a
connection fails. `--json` prints the same JSON as the API.

## What a dry run shows

Each sample has:

- its partition and offset in the log;
- the change **as your Python functions receive it**. This is the change after enrichment and the
  built-in transforms, so masks and hashes are already applied;
- an outcome.

walle never returns the raw log row. A dry run shows no more than delivery would.

The outcome is one of:

| Outcome       | Meaning                                                                                                                                     |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `delivered`   | The outputs the sink would receive, each with the route its `route` expressions chose.                                                      |
| `filtered`    | The change was dropped. The reason says by what: `table`, `op`, `filter`, `drop_if`, `explode_empty` or `python`.                           |
| `failed`      | A stage rejected the change. It names the stage (`filter`, `route`, `columns`, `compute`, `enrich`, `python` or `schema`) and the message.  |
| `would_retry` | A failure that delivery would retry: an enrichment lookup error, a Python timeout, or dry runs being at their stuck-call limit (see below). |

The message of a failure is the text that delivery would put in the dead-letter queue.

The response also counts the samples found, the ones that arrived while waiting, and the log
entries read. Samples are newest first.

If a table's schema version is not known to walle, the columns are named by their position (`"1"`,
`"2"`, and so on), the same as delivery does.

| Light                                                                                             | Dark                                                                                            |
| ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| ![The Try tab with a dry run's results, light](../../../assets/screenshots/try-results-light.png) | ![The Try tab with a dry run's results, dark](../../../assets/screenshots/try-results-dark.png) |

The tab shows how each change turned out and the change as the functions receive it. Each column
is one line: its name, its value and its type. A null, a `JSON_NULL`, `INFINITY` and `-INFINITY`,
and `END_OF_DAY` show as labels, so they cannot be mistaken for text, and a long value is cut short
with the whole value on hover. **Raw JSON**, on each sample, shows the exact payload instead. When there
are no samples yet, it says so and points at `log.retention.keep`:

| Light                                                                                  | Dark                                                                                 |
| -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| ![The Try tab with no samples, light](../../../assets/screenshots/try-empty-light.png) | ![The Try tab with no samples, dark](../../../assets/screenshots/try-empty-dark.png) |

## Export changes for tests

An export holds **row changes only**: inserts, updates, deletes and backfill reads. Python functions
only ever receive those, and `walle.testing.load_changes` reads only those. An export samples only
row changes, so `limit` (`--last`) counts the changes it can hold: a truncate or a message in the
log is passed over, and it is not counted as skipped. Asking for one with `op=truncate` or
`op=message` is refused: the API answers `400` and the CLI stops with the same message before it
connects to anything. A dry run still accepts every op.

An export writes one change per line, as JSON Lines, in walle's payload format. Each line is the
change as your Python functions receive it, after enrichment and the built-in transforms. A change
that a built-in transform filters out is not exported. A change a built-in fans out
(`explode`) is exported once per output.

The **export is oldest first**, the order in which the changes happened and in which a test should
replay them. The **dry run is newest first**.

```sh
walle dev export --pipeline orders-to-stdout --last 100 --out changes.jsonl
```

Over the API, `GET /api/v1/pipelines/{pipeline}/samples?limit=100` answers
`application/jsonl`.

### An empty export

When there is nothing to export (the log holds none of the pipeline's changes, or every change
sampled was filtered or skipped before the functions), walle does not write an empty file, so an
empty export never replaces a fixture:

- the CLI writes nothing, and leaves the `--out` file as it was. It prints why on stderr and
  **exits 4**;
- the API answers `200` with an empty body, and says why in the `walle-hint` header;
- the web UI saves nothing and shows "Nothing to download" with the reason.

### A partial export

A change can fail or need a retry before it reaches the Python functions, for example when an
enrichment database is down. Such a change cannot be exported, so the file would be shorter than
you asked for, and a test built on it would quietly cover less than you think.

walle does not hide that:

- the CLI prints `N changes skipped: <reason>` on stderr, with the first one's full reason, still
  writes the file, and **exits 3**. Pass `--allow-partial` to exit 0;
- the API sets the response headers `walle-skipped` (how many) and `walle-skipped-reason`: the
  stage the first one was left out at, as `<stage> failed` or `would_retry`. The header never
  carries the message, because a message can quote row data. A dry run of the same changes shows
  the full message;
- the web UI downloads the file through the page, shows the same warning, and asks you to confirm
  before it saves a partial file.

![A partial export warning in the Try tab, light](../../../assets/screenshots/try-partial-download-light.png)

![A partial export warning in the Try tab, dark](../../../assets/screenshots/try-partial-download-dark.png)

### Test a function on exported changes

`walle.testing.load_changes` reads the file, and `run` calls your function the way walle does:

```python
from walle.testing import load_changes, run
from orders import tag_order


def test_tag_order() -> None:
    outs = run(tag_order, load_changes("changes.jsonl"))
    assert outs[0].after is not None and outs[0].after["source_op"] == "insert"
```

Run it with pytest. Commit a small, reviewed export as a fixture, and check that it holds no data
you should not keep in a repository: the masks in `columns` are already applied, but nothing else is.
See [Testing functions](/walle/concepts/python/#testing-functions) for what `run` does with batch
functions.

## Who may use it

| What                                        | Needs                               | Why                                            |
| ------------------------------------------- | ----------------------------------- | ---------------------------------------------- |
| Dry run (API), the Try tab and its download | the `operator` role and `data:read` | it runs code and queries, and returns row data |
| Export (API)                                | the `viewer` role and `data:read`   | it returns row data, like the live tail        |

A viewer with `data:read` can export through the API, but does not see the Try tab, so it has no
download button there.

See [Roles and data:read](/walle/operations/api-and-tokens/#roles-and-dataread). Both calls are
written to the audit log with their parameters (`limit`, `table`, `op` and `wait_ms`) and never
with row data, and both count against the mutation rate limit.

`walle dev` does not use the API, so it has no role. Whoever can read the log and the enrichment
databases from where it runs can use it.

## Limits

- API and web UI: `limit` is 1 to 200 (default 20). `wait_ms` is 0 to 20000 milliseconds (default
  10000).
- CLI: `--last` is 1 to 10,000 (default 20 for `run`, 100 for `export`). `--wait` is at most 10
  minutes (default 10s).
- A dry run reads at most 50,000 log entries looking for matches.
- One dry run or export runs at a time per pipeline in a process. A second one answers `409`.
- The CLI's exit codes: 0 when it ran, 1 for a config or connection error, 3 for a partial export
  (without `--allow-partial`), 4 for an export with nothing to write. Exit 4 takes precedence
  over 3: when nothing was written, it exits 4 even if changes were also left out, and
  `--allow-partial` does not change 4.
- A request finishes within 25 seconds, and answers `503` if it does not. A function's own
  timeout still applies to each call. The run itself is not cancelled: it keeps the pipeline busy
  (new requests answer `409`) until its functions' timeouts end it.
- `503` is also the answer when the log cannot be read, when dry runs are at their stuck-call
  limit, or when the pipeline's functions failed to load in an API-only process (see below).

## Python and enrichment in a dry run

- **Stuck calls.** A Python call that passes its timeout is abandoned, and its thread may still be
  running (see [Failures and timeouts](/walle/concepts/python/#failures-and-timeouts)). Dry runs
  count their stuck calls on their own, up to `python.max_stuck_calls`. At the limit, a dry run
  answers `503` with "dry runs are busy (stuck calls)". This budget never affects the live
  pipeline: a dry run's stuck calls never count toward the live pipeline's own.
- **One interpreter lock.** In a process that also runs workers, a dry run and the workers share
  Python's interpreter lock. A slow function in a dry run can slow the live ones. To keep them
  apart, run the API in a process of its own.
- **Shared functions.** In a process that also runs workers, a dry run uses the workers' loaded
  functions. A change with a newer schema version in a dry run makes walle type check the
  function against it then, earlier than the worker would. If that check fails, the live pipeline
  shows the failure (its type check gauge, its degraded reason and the ERROR) before any live
  change of that version arrives.
- **API-only process: the functions.** A process that runs only the API loads its own copy of
  the functions when it starts, for its dry runs: it starts the Python interpreter, and reads the
  catalog of each source whose pipelines have functions (as a worker does). Its type check
  messages start with `dry run:`, and it records no `walle.transform.*` metrics, which stay the
  workers'. If a pipeline's functions fail to load, the process still starts: it logs one ERROR,
  and that pipeline's dry run and export answer `503` with "dry runs are unavailable: functions
  failed to load: <reason>". The other pipelines' dry runs work. If the system database cannot be reached when the process starts, the schema registry cannot be
  read, so every pipeline with functions has its dry run and export unavailable (the same `503`)
  until the next start. A worker still refuses to start with functions that fail to load.
- **Enrichment connections.** A dry run does not use the live enrichment connections. It opens its
  own, at most 2 per enrichment database, shared by the pipelines that use that database, and only
  when the first dry run needs them. A busy dry run therefore cannot starve live lookups.
- **API-only process: enrichment.** A process that runs only the API does not open dry-run enrichment connections at
  start. An enrichment query that is invalid shows up at the first dry run, as `failed` at the
  `enrich` stage. `walle check --connect` prepares those queries and finds it earlier.
- **Invalid enrichment query.** A dry run reports it as `failed`, not `would_retry`, because a
  worker would refuse to start with it.

A dry run uses the same code as delivery for each stage. Enrichment is read again when you run it,
so a lookup can return a newer row than delivery saw at the time.
