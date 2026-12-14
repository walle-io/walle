import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# `just sdk-check` installs ty (a dev dependency), so a missing ty is a failure, never a skip.
TY = Path(sys.executable).parent / "ty"

STUBS = '''
from typing import TypedDict

from walle import Delete, Insert, Read, Unchanged, Update


class Order(TypedDict):
    id: int
    status: str
    bio: str | None


class OrderKey(TypedDict):
    id: int


class OrderUpdate(TypedDict):
    id: int
    status: str
    bio: str | Unchanged


type OrderChange = (
    Insert[Order, OrderKey]
    | Update[OrderUpdate, OrderKey, OrderKey]
    | Delete[OrderKey, OrderKey]
    | Read[Order, OrderKey]
)
'''

# Lines that end in `# ERROR` must be ty errors, and no other line may be.
USER = '''
from walle_types.shop import Order, OrderChange, OrderKey, OrderUpdate

from walle import UNCHANGED, Delete, Unchanged, Update


def toast_unnarrowed(u: OrderUpdate) -> str:
    return u["bio"].upper()  # ERROR


def toast_narrowed_by_identity(u: OrderUpdate) -> str:
    if u["bio"] is not UNCHANGED:
        return u["bio"].upper()
    return ""


def toast_narrowed_by_isinstance(u: OrderUpdate) -> str:
    value = u["bio"]
    if isinstance(value, Unchanged):
        return ""
    return value.upper()


def key_is_typed(change: OrderChange) -> int:
    return change.key["id"]


def key_is_not_a_str(change: OrderChange) -> str:
    return change.key["id"]  # ERROR


def key_only_before_has_no_other_column(change: Delete[OrderKey, OrderKey]) -> str:
    assert change.before is not None
    return change.before["status"]  # ERROR


def key_only_before_has_the_key(change: Delete[OrderKey, OrderKey]) -> int:
    assert change.before is not None
    return change.before["id"]


def full_before_has_every_column(change: Delete[OrderKey, Order]) -> str:
    assert change.before is not None
    return change.before["status"]
'''


def ty(*args: str, cwd: Path = ROOT) -> subprocess.CompletedProcess[str]:
    assert TY.exists(), f"ty is not installed at {TY}: run `uv sync`"
    return subprocess.run([str(TY), *args], cwd=cwd, capture_output=True, text=True)


def test_ty_check_passes():
    done = ty("check")
    assert done.returncode == 0, done.stdout + done.stderr


def check_user(tmp_path: Path, source: str) -> subprocess.CompletedProcess[str]:
    # One source's types, as walle lays them out (R30): `walle_types/<source>.py`.
    (tmp_path / "walle_types").mkdir()
    (tmp_path / "walle_types" / "__init__.py").write_text("")
    (tmp_path / "walle_types" / "shop.py").write_text(STUBS)
    (tmp_path / "user.py").write_text(source)
    return ty(
        "check",
        "--extra-search-path",
        str(ROOT / "src"),
        "--output-format",
        "concise",
        str(tmp_path / "user.py"),
        str(tmp_path / "walle_types"),
        cwd=tmp_path,
    )


def test_generated_style_stubs_give_precise_types(tmp_path):
    done = check_user(tmp_path, USER)
    errors = {
        int(m.group(1))
        for m in re.finditer(r"user\.py:(\d+):\d+: error", done.stdout)
    }
    assert "walle_types" not in done.stdout, done.stdout
    expected = {n for n, text in enumerate(USER.splitlines(), start=1) if text.endswith("# ERROR")}
    assert expected and errors == expected, done.stdout + done.stderr
