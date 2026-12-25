"""对照快照只读来源，不能整目录替换、覆盖并发改动或漏掉基线。"""

from contextlib import nullcontext
from unittest.mock import patch

import pytest

from .contract_gate import regression_pair as pair
from .contract_gate.snapshot import QA_PATHS, SnapshotContext, Source

UNIT = "tests/unit/test_example.py"
FAULT = "tests/fault_injection/test_fault.py"
BASE = Source("main", "1" * 40)
PR = Source("adapter", "2" * 40, ("src/adapters",))
QA = Source("qa", "3" * 40, QA_PATHS)
OLD = ("100644", "a" * 40)
NEW = ("100644", "b" * 40)


def test_pair_preserves_baseline_and_records_exact_test_origins(tmp_path):
    root = tmp_path / "joint"
    for name in (UNIT, "tests/unit/test_keep.py", "tests/scenarios/test_qa.py"):
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"original")
    context = SnapshotContext(root, "joint", (BASE, PR, QA))
    trees = {BASE.sha: {UNIT: OLD}, PR.sha: {UNIT: NEW, FAULT: NEW}}
    with (
        patch.object(pair, "prepare_snapshot", return_value=nullcontext(context)),
        patch.object(pair, "_tree", side_effect=lambda _, sha: trees[sha]),
        patch.object(pair, "git_info", return_value=BASE.sha),
        patch.object(pair, "_blob", return_value=b"paired"),
        pair.prepare_regression_pair(tmp_path, qa_ref=QA.sha) as (baseline, matched),
    ):
        assert baseline is context and baseline.root != matched.root
        assert (baseline.root / UNIT).read_bytes() == b"original"
        assert not (baseline.root / FAULT).exists()
        assert (
            (matched.root / UNIT).read_bytes() == (matched.root / FAULT).read_bytes() == b"paired"
        )
        for name in ("tests/unit/test_keep.py", "tests/scenarios/test_qa.py"):
            assert (matched.root / name).read_bytes() == b"original"
        assert matched.sources == (*context.sources, Source(PR.ref, PR.sha, (FAULT, UNIT)))
    assert not matched.root.exists()


@pytest.mark.parametrize(
    "name,change",
    [
        (UNIT, None),
        (UNIT, ("120000", NEW[1])),
        ("tests/unit/conftest.py", NEW),
        ("tests/unit/../test_escape.py", NEW),
        ("tests/scenarios/test_unowned.py", NEW),
        ("tests/unit/TEST_EXAMPLE.py", NEW),
    ],
)
def test_unreviewed_changes_are_blocked(name, change):
    ancestor = {name: OLD}
    with pytest.raises(ValueError):
        pair._changes(ancestor, ancestor, {} if change is None else {name: change})


def test_main_and_topic_both_changed_same_file():
    with pytest.raises(ValueError):
        pair._changes({UNIT: ("100644", "c" * 40)}, {UNIT: OLD}, {UNIT: NEW})
    assert not pair._changes({UNIT: NEW}, {UNIT: OLD}, {UNIT: NEW})


def test_two_prs_cannot_claim_same_test(tmp_path):
    other = Source("other", "4" * 40, ("src/orchestrator",))
    with (
        patch.object(pair, "git_info", return_value=BASE.sha),
        patch.object(
            pair, "_tree", side_effect=lambda _, sha: {} if sha == BASE.sha else {UNIT: NEW}
        ),
        pytest.raises(ValueError, match="冲突"),
    ):
        pair._plan(tmp_path, (BASE, PR, other, QA))
