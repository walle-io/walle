---
title: Python functions
description: Transform changes with typed Python functions, per change or per batch with Polars, in the walle python image.
sidebar:
  order: 4.5
---

A pipeline can run Python functions on its changes, after the built-in [transforms](/walle/concepts/routing/#transforms)
and before the route. Each function is typed: walle generates a `TypedDict` per table from the
table's schema, and checks the function against it with [ty](https://github.com/astral-sh/ty) when
it loads. Python runs inside the walle process, in an embedded CPython 3.15 interpreter.

Functions need the `walle:<version>-python` image (see [The image](#the-image)). The default image
has no Python and refuses a config with `functions`:
`pipelines[0].functions needs the walle python image (walle:<version>-python)`.

```yaml
pipelines:
  - id: orders-to-stdout
    source: main
    sink: { kind: stdout }
    tables:
      include: [ public.orders ]
    functions: # run in list order; each receives the previous one's outputs
      - path: /etc/walle/functions/orders.py # absolute, or relative to the working directory
        function: tag_order
        timeout: 1s # 1ms to 60s; default 1s
        # undeclared: pass # or drop; see "Row ops"
        # specials: reject # or allow; batch functions only, see "Specials"
python:
  max_stuck_calls: 1 # per pipeline; see "Failures and timeouts"
```

The keys are in the configuration reference under
[`pipelines[].functions[]`](/walle/reference/configuration/#pipelinesfunctions) and
[`python`](/walle/reference/configuration/#python). `walle describe` lists each function as
`path:function`.

## The contract

A function file is a Python module. A function has exactly one parameter and an annotated return,
both with types from the walle SDK and the generated types, and one of two decorators:

- `@walle.transform`: a **per-change** function. It takes one change and returns a
  `list[walle.Out]`.
- `@walle.batch_transform`: a **batch** function. It takes a `walle.Batch[T]`, a typed wrapper of a
  Polars `LazyFrame`, and returns a `polars.LazyFrame`.

The parameter's type says which tables the function handles; a function never sees another table's
changes, which pass it untouched. Anything else (no decorator, two parameters, an unannotated
return, a type that is not from the SDK or the generated module) fails the load with
`pipelines[i].functions[j] (<function>): <reason>`.

Functions load at start, like the rest of `walle.yaml`: there is no hot reload. Each file is
imported once per process.

## The SDK and generated types

The SDK is the `walle-sdk` package on PyPI, imported as `walle`. It holds the change classes
(`Insert`, `Read`, `Update`, `Delete`), `Out`, the decorators, `Batch`, the value types and a pytest
harness, `walle.testing`. Install it where you write and test functions:

```bash
pip install walle-sdk # or: uv add walle-sdk
```

The per-table types are not in the package. `walle types generate` writes them from your
database's schema, with the same generator walle uses at load:

```bash
walle types generate --pipeline orders-to-stdout --out .
# wrote the types of 1 table(s) to ./walle_types/main.py (import them from walle_types.main)
```

Each source has its own module, `walle_types.<source>`: the source id with every character other
than a letter, digit or `_` written `_`. For each table it defines:

- `<Name>`: the row, as a `TypedDict`. `<Name>` is the PascalCase of the table name, with the
  schema in front unless it is `public` (`public.orders` is `Orders`, `sales.order_lines` is
  `SalesOrderLines`).
- `<Name>Key`: the key columns.
- `<Name>Update`: the row of an update, where a column Postgres may leave out (TOAST) is
  `T | walle.Unchanged`.
- `<Name>Change`: `Insert[...] | Read[...] | Update[...] | Delete[...]` of the table.

Nullable columns are `T | None`. Columns of types walle does not model (an enum, a domain,
`citext`, `hstore`) are `str`, as the source delivers them. Two tables of one source that would take
one Python name (`a_b.c` and `a.b_c` are both `ABC`) are refused, by `walle types generate` and at
load; nothing is renamed. The keywords `None`, `True` and `False` cannot be class names, so
`public.none` is `None_`. Names the module uses itself never clash with a table: `public.update`
is just `Update`.

`walle types generate` writes the types of every table that any pipeline of the source selects, so
one module serves all of them. Each table is typed as the functions receive it, after the
`columns` rules (see [Typing at load](#typing-at-load)): a table the `--pipeline` pipeline selects
takes that pipeline's rules. When two other pipelines shape one table differently, one module
cannot serve both, and the command refuses, naming the two pipelines and the table. Run it with
`--pipeline` set to the pipeline whose functions you are writing. At load, each pipeline's functions are checked against that
pipeline's own tables only: a function that annotates a table its pipeline does not select fails
to load. A function file imports its source's module, so one file serves pipelines of one source:
naming it in a pipeline of another source fails that load (`... already serves a pipeline of
another source ...; copy it`). Copy the file for the other source.

## Typing at load

When a pipeline starts, walle loads its functions in order:

1. An annotation pass reads the source: the decorator, the parameter and return types, the tables
   and, for a per-change function, the row ops it declares.
2. ty checks the source, in memory, against the generated types of the pipeline's tables, the SDK
   and the image's site-packages. Any diagnostic at warning level or above fails the load, and the
   error lists them with line and column. Suppression comments (`# type: ignore`, `# ty: ignore`)
   and `@typing.no_type_check` are refused.
3. The module is imported.
4. A batch function is run once on an empty frame of each of its tables, since ty cannot see
   column names inside Polars expressions. The returned frame's columns and types must be ones
   walle can deliver.

A load error stops the start. `walle check` runs the same load; with `--connect` it reads the
schemas like a start does, without it only the tables `tables.include` names exactly are known, so
the functions load unchecked (a warning).

The types describe the change as the function receives it: after the pipeline's `columns` rules
(see [`columns`](/walle/concepts/routing/#columns)). A renamed column has its new name, an
excluded one is absent, a cast or masked one has its new type, and computed columns are present.
A function typed against the source's column names instead fails to load. The batch dry run uses
the same columns.

A `columns` rule that cannot be applied to a table's latest schema (a `mask` naming a column the
table does not have, say) does not stop the start. That table's functions load unchecked, and the
pipeline is degraded with `pipeline <p>, function <f>: not type checked: the columns rules cannot
be applied to <table>: <reason>`, with the gauge `walle.transform.typecheck.failed` at 1 and an
ERROR log. `walle check` reports it as a warning. The table's changes fail at stage `columns`, under
`on_transform_error`, as they would without functions. When a schema version the rule applies to
arrives, walle checks the functions again, as for any [schema change](#schema-changes).

The types come from the schema registry's latest version of each table, else from a read-only
catalog query on the source. A table neither knows yet loads **unchecked**: no ty check and no dry
run. The function runs, and the pipeline reports it degraded until the table's first schema
arrives and the check runs.

ty is an aid that catches honest mistakes early. It is not the safety boundary: `Any`, `cast`,
`getattr`, `eval` and untyped imports can always escape it, and ty skips code it considers
unreachable (an `if not TYPE_CHECKING:` branch, say). What protects the sink is the runtime check:
walle checks every output before delivery (op, key columns, each column's type and nullability, the
route fields) and fails the change if it does not fit.

### Schema changes

A schema change never stops a pipeline. When a table a function handles shows a new schema version,
walle generates the types again and runs the check again. If it fails, the function keeps running,
and its runtime errors follow `on_transform_error`. The failure is visible:

- the gauge `walle.transform.typecheck.failed{pipeline,function}` is 1 (it is also 1 while a
  function is unchecked);
- the pipeline is degraded with the reason `function <name>: type check failed: <first diagnostic>`;
- an ERROR log lists the diagnostics, at most once a minute while it lasts.

A check that passes clears all three. An older schema version still in the log never moves the
verdict back.

## Per-change functions

```python
import walle
from walle_types.main import OrdersChange


@walle.transform
def tag_order(change: OrdersChange) -> list[walle.Out]:
    # A delete has no row to tag: it passes through as it came.
    if isinstance(change, walle.Delete):
        return [walle.Out.of(change)]
    row: dict[str, object] = dict(change.after)
    row["source_op"] = type(change).__name__.lower()
    return [walle.Out.of(change, after=row)]
```

A change has `table`, `namespace`, `key`, `commit_ts` (an aware UTC `datetime`, `None` outside a
transaction) and `output_index`. `Insert` and `Read` (a backfill or snapshot row) have `after`;
`Update` has `after` and `before`; `Delete` has `before`. `before` is the full row under
`REPLICA IDENTITY FULL` and the key columns otherwise, or `None` when the change has none.

The function returns what to deliver:

- `[walle.Out.of(change)]` delivers the change as it came.
- `walle.Out.of(change, after={...})` replaces the row: the dict's keys become the delivered
  columns, in insertion order.
- `route={...}` sets route fields of the sink (a text field to a `str`, a map field to a
  `dict[str, str]`), and wins over the pipeline's `route` expression for that field.
- `key="..."` sets the Kafka record key. This re-keys records, so walle logs a WARN at load, and
  `walle check` warns, for a function whose body passes `key=` to `Out` or `Out.of` (see
  [Re-keying](/walle/concepts/routing/#re-keying)).
  A function that changes the value of a key column in `after` re-keys the change as well: the
  delivered key is read from the key columns of its output. walle does not detect this, and gives
  no WARN for it.
- `[]` filters the change out (reason `python` in `walle.filtered`).
- Several outputs are a fan-out, with the same rules as `explode`: the outputs of one input are
  delivered together, in order, and succeed or fail as one unit (see
  [Fan-out](/walle/concepts/routing/#fan-out)).

### Values

| Postgres                                  | Python                                                                                                |
| ----------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| boolean                                   | `bool`                                                                                                |
| integers                                  | `int`                                                                                                 |
| real, double precision                    | `float`                                                                                               |
| numeric                                   | `decimal.Decimal`                                                                                     |
| text and the types walle delivers as text | `str`                                                                                                 |
| bytea                                     | `bytes`                                                                                               |
| json, jsonb                               | `dict`, `list`, `str`, `int`, `float`, `bool` or `None`; a top-level JSON `null` is `walle.JSON_NULL` |
| timestamp                                 | naive `datetime`; ±infinity is `walle.INFINITY` / `walle.NEG_INFINITY`                                |
| timestamptz                               | aware UTC `datetime`; ±infinity as above                                                              |
| date                                      | `date`; ±infinity as above                                                                            |
| time, timetz                              | `time` (aware for timetz); 24:00:00 is `walle.END_OF_DAY` (`walle.EndOfDay(offset)` for timetz)       |
| uuid                                      | `uuid.UUID`                                                                                           |
| arrays                                    | `list`                                                                                                |
| SQL NULL                                  | `None`                                                                                                |

An update's column that Postgres left out (an unchanged TOAST value) is present with the value
`walle.UNCHANGED`, never `None`. In an output it stays unchanged. The sentinels `UNCHANGED`,
`JSON_NULL`, `INFINITY`, `NEG_INFINITY` and `END_OF_DAY` have no truth value (`if v:` raises), and
the generated types include them where they can occur, so ty makes you test for them (`if v is not
walle.UNCHANGED:`) before using the value. Each maps back exactly. A value of another type in an
output fails the change: `cannot deliver <type> in column <name>`.

### Row ops

A per-change function must declare every row op of its tables (`Insert`, `Update`, `Delete`,
`Read`) in its parameter type, or set `undeclared` in its config:

- `undeclared: pass` delivers the ops it does not declare untouched;
- `undeclared: drop` filters them out (reason `python`).

Without either, the load fails: `pipelines[i].functions[j] (<function>) does not handle <ops> of
<tables>; declare them or set undeclared: pass | drop`. `Read` matters: backfill and snapshot rows
are `read` changes, and silently passing them untransformed is easy to miss. Truncate and message
changes carry no row and always pass through.

## Batch functions

```python
import polars as pl
import walle
from walle_types.main import Orders


@walle.batch_transform
def upper_note(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    return batch.frame.with_columns(pl.col("note").str.to_uppercase())
```

A batch function gets the changes of one table of a batch as a `LazyFrame`, with the table's
columns plus four meta columns, and returns a `LazyFrame`:

- `_walle_row`: the input's position in the batch. Every output row must keep it. Several output
  rows with one `_walle_row` are a fan-out of that input, in frame order; walle sorts the outputs
  by `_walle_row`, stably, so delivery order holds whatever the function does.
- `_walle_op`: `insert`, `read`, `update` or `delete`. A batch function receives every row op.
- `_walle_unchanged`: per row, the columns Postgres left out (a null cell that stays unchanged).
- `_walle_special`: per row, the cells holding a value a frame cannot carry (see
  [Specials](#specials)).

Each column's frame type comes from the table's schema alone, never from the data, so a row gets
the same frame type whatever else is in its batch. A numeric whose precision is at most 38 is a
`Decimal(38, scale)`; a wider or unconstrained one is a `String` holding the exact decimal text.

**A batch function must be row-independent**: each input row's outputs may depend only on that row.
Batches are arbitrary groups of changes (their size, the exactly-once cut and redeliveries decide
them), so logic across rows (a running total, a join between rows, a deduplication) gives results
that depend on how the changes happened to be grouped. This is unsupported.

### Specials

±infinity (date, timestamp, timestamptz, numeric), numeric NaN and time 24:00:00 have no frame cell
that is safe: Polars arithmetic on them gives wrong values. `specials` decides what happens to a
change holding one, in any column the function receives:

- `reject` (default): the change fails before the call, under `on_transform_error`, with
  `<function>: column <c> holds <±infinity|NaN|24:00>; use a per-change function or set specials:
  allow`. The rest of the batch runs.
- `allow`: the cell is a null, listed in the row's `_walle_special`. A cell that comes back null and
  still listed is restored exactly. To replace it, call `walle.batch.clear_special(frame, column)`
  first; a value written into a listed cell without it fails the change.

Known limit under `allow`: walle cannot follow Polars lineage, so a new column computed from a
special cell is null. Tables that hold such values are better served by a per-change function,
where the values are typed sentinels.

## Lineage

Every output of a function goes back to one input change: the per-change API by construction, the
batch API through `_walle_row`. That is what keeps per-key order, fan-out units and failure handling
per input change, whatever the function returns. Functions chain in list order: each receives the
previous function's outputs, which still form one unit per original input.

## Failures and timeouts

- A per-change function that raises fails that change under `on_transform_error`, stage `python`,
  with `last_error` `<function>: <ExceptionType>: <message>`. The traceback goes to the WARN log,
  never to `last_error`.
- A batch function that raises is called again on halves of the batch, recursively, until the
  failing changes are found; they fail as above and the rest are delivered. The halves are worked
  through left first, depth first, so the calls always resolve the batch from its start. After 64
  such calls for one failure, the changes not yet isolated fail retryably. Under `exactly_once` the
  write then stops at the first of them: the changes before it are written (failing ones parked
  dead), and the next write starts at it.
- A returned value walle cannot deliver fails its change at stage `python`.

Each call has the function's `timeout`. Python running inside walle cannot be stopped safely in the
middle of a call, so on a timeout walle stops waiting and never uses the late result. The call's
changes fail retryably: under `at_least_once` they are parked and retried behind their keys, under
`exactly_once` the write stops before the first of them (the changes before it are written, and
the next write starts at it), and under `at_most_once` they get a `transform_failed` tombstone.

A batch function's call times out as a whole: no change of it has a result. When it held more than
one change, walle charges none of them. It reads the batch again with half as many changes per
call, down to one change, and goes back to the full batch once a call completes. A timeout of a
call of one change is that change's, and fails it retryably as above. So a slow row does not fail
the rows batched with it.

The abandoned call keeps its thread until it returns, and walle counts it as stuck. While a
pipeline has `python.max_stuck_calls` stuck calls (default 1), it halts: it makes no Python call
and delivers nothing past the Python step, and it is degraded with
`python function <f> is stuck (call abandoned after <timeout>)`. It resumes by itself when the call
returns. The gauge `walle.python.stuck_calls{pipeline}`, the counter
`walle.python.timeouts{pipeline,function}` and an ERROR log, at most once a minute, show it.

### The interpreter lock and threads

There is one interpreter per walle process, shared by every pipeline and partition. It is the
standard CPython build, so only one thread runs Python at a time (the global interpreter lock).
walle calls functions on its blocking threads, never on the threads that read the log and deliver.

- A pure-Python loop gives the lock up every 5 ms, so other functions still run, but every
  function in the process gets slower while it loops.
- A C extension that holds the lock during a long call blocks the Python of every pipeline in the
  process until it returns. A timeout does not end it.
- Polars runs its expressions in Rust and gives the lock up while it does.

For code that might hang, crash or hold the lock, run it in a separate walle process (its own
container), or wait for a future process-pool runtime, which will run functions in child
processes that walle can stop.

## Testing functions

`walle.testing` runs a function the way walle does, on changes recorded as JSON Lines in walle's
payload format:

```python
from walle.testing import load_changes, run
from orders import tag_order


def test_tag_order() -> None:
    outs = run(tag_order, load_changes("changes.jsonl"))
    assert outs[0].after is not None and outs[0].after["source_op"] == "insert"
```

`run` passes a per-change function only the changes its parameter type names, and a batch function
one `Batch` of all of them. `run(fn, changes, specials="allow")` mirrors the `specials` setting.

To try functions on real changes, and to export those changes for your tests, see
[Developing transforms](/walle/guides/developing-transforms/).

## The image

`walle:<version>-python` is built from the Dockerfile's `python` target. It has the `walle` binary
built with Python support, Wolfi's Python 3.15 runtime, and a venv at `/opt/walle/venv` (the
`WALLE_PYTHON_VENV` variable) with the walle SDK and its dependencies (Polars 2.2) at the exact
versions and hashes of the SDK's lock file. It runs as user 65532, like the default image, and is
scanned and signed like it. It has no package manager. The interpreter ignores the user's site directory (`PYTHONNOUSERSITE=1`) and never
puts the working directory first on `sys.path` (`PYTHONSAFEPATH=1`); a function file's own
directory is on `sys.path`, so it can import its siblings.

To add packages, build an image `FROM` it that copies them into
`/opt/walle/venv/lib/python3.15/site-packages`, installed in a build stage with Python 3.15 (for
example `uv pip install --target`); ty sees them too, so they are type checked against their own
types. Nothing may run at interpreter start: the image's build refuses `sitecustomize`,
`usercustomize` and `.pth` files, so do not add any.

```bash
docker run --rm -v "$PWD:/etc/walle:ro" ghcr.io/walle-io/walle:<version>-python check
```

## Metrics

Each function records `walle.transform.duration` and `walle.transform.outputs` with
`function` = `py:<function>`. Errors count in `walle.transform.errors` with stage `python`, filtered
changes in `walle.filtered` with reason `python`. `walle.python.timeouts`,
`walle.python.stuck_calls` and `walle.transform.typecheck.failed` are described above; see
[Monitoring](/walle/operations/monitoring/#metrics).
