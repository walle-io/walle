"""`walle.testing.load_changes` reads what `walle dev export` writes.

The export is the Rust golden file `crates/bin/walle/tests/golden/devloop_export.jsonl`, which
`cargo test -p walle devloop_export_golden` keeps equal to what the real export path writes over a
fixture pipeline (its `secret` column masked, keeping the last four characters).
"""

from pathlib import Path

import walle
from walle import (
    END_OF_DAY,
    INFINITY,
    JSON_NULL,
    UNCHANGED,
    Change,
    Delete,
    Insert,
    Out,
    Read,
    Update,
)
from walle.testing import load_changes, run

GOLDEN = (
    Path(__file__).resolve().parent.parent.parent.parent
    / "crates"
    / "bin"
    / "walle"
    / "tests"
    / "golden"
    / "devloop_export.jsonl"
)


def test_load_changes_reads_a_devloop_export():
    insert, update, delete, read = load_changes(GOLDEN)

    assert isinstance(insert, Insert)
    assert (insert.namespace, insert.table, insert.key) == ("public", "t", {"id": 1})
    assert insert.after == {
        "id": 1,
        # The pipeline's mask, not the raw value, is what pytest sees.
        "secret": "****abcd",
        "body": "hello",
        "doc": JSON_NULL,
        "seen_at": INFINITY,
        "closes_at": END_OF_DAY,
    }
    assert insert.after["doc"] is JSON_NULL
    assert insert.after["seen_at"] is INFINITY

    assert isinstance(update, Update)
    assert update.key == {"id": 1}
    assert update.before is None
    assert update.after["secret"] == "****-new"
    assert update.after["body"] is UNCHANGED
    assert update.after["doc"] == {"n": 2}

    assert isinstance(delete, Delete)
    assert delete.key == {"id": 1}
    assert delete.before is not None
    assert delete.before["body"] == "hello"
    assert delete.before["secret"] == "****-new"

    assert isinstance(read, Read)
    assert read.key == {"id": 2}
    assert read.after["doc"] == [1, 2]
    assert read.after["secret"] == "****wxyz"


def test_the_raw_secret_never_reaches_pytest():
    changes = load_changes(GOLDEN)
    assert "tok-" not in repr(changes)


def test_identity_function_on_export():
    changes = load_changes(GOLDEN)

    @walle.transform
    def identity(change: Change) -> list[Out]:
        return [Out.of(change)]

    outputs = run(identity, changes)
    assert [o.change for o in outputs] == changes
    assert [o.after for o in outputs] == [
        None if isinstance(c, Delete) else c.after for c in changes
    ]
