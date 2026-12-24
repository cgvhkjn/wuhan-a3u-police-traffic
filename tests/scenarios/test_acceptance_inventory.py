"""固定清单的独立自测。合成收集差异不可作为专项执行证据。"""

from . import check_acceptance_inventory as ledger


def test_inventory_keeps_each_reviewed_batch():
    cases = ledger.inventory()
    assert len(cases) == 515
    assert [cases[n] for n in ledger.ALARM_ADDITIONS] == ["30b5dba增量"] * 2
    prefix = (
        "tests/scenarios/test_offline_admission.py::test_kb_without_local_review_blocks_hardware"
    )
    expected = {f"{prefix}[{k}]" for k in ("missing-date", "missing-reviewer", "other-site")}
    assert set(ledger.KB_ADDITIONS) == expected
    assert all(cases[n] == "cd688b4增量" for n in expected)
    for node in expected:
        actual = list(cases)
        actual.remove(node)
        actual.extend([node + "-unknown", actual[0]])
        assert ledger.difference(cases, actual) == {
            "missing": [node],
            "unexpected": [node + "-unknown"],
            "duplicates": [actual[0]],
        }
    assert ledger.inventory() == cases
