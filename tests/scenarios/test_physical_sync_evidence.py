"""合成标注仅检验验收算法，不是实测，绝不触发设备。"""

import hashlib
import json

import pytest

from tests.scenarios.physical_sync_evidence import main


@pytest.fixture
def capture(tmp_path, capsys):
    clip = tmp_path / "synthetic.bin"
    clip.write_bytes(b"SYNTHETIC DATA ONLY")
    path = tmp_path / "marks.json"
    context = {
        "run_id": "trial",
        "site_id": "lab",
        "device_id": "fixture",
        "timebase_id": "track-1",
    }
    batch = dict(
        **context,
        mode="hardware",
        source="physical_onsets",
        measurement_method="synthetic test",
        reviewer="fixture",
        recording_sha256=hashlib.sha256(clip.read_bytes()).hexdigest(),
        duration_us=150_000_000,
        error_bound_us=1000,
        samples=[],
    )
    for i in range(1, 21):
        start = i * 7_000_000
        batch["samples"].append(
            dict(
                **context,
                round_no=i,
                command_id=f"c{i}",
                trace_id=f"t{i}",
                event_id=f"e{i}",
                motion_start_us=start,
                audio_start_us=start + (-1) ** i * i * 10_000,
            )
        )

    def check(code, status, *, raw=None):
        path.write_text(json.dumps(batch) if raw is None else raw, encoding="utf-8")
        result = main(
            [
                str(path),
                "--recording",
                str(clip),
                "--site-id",
                "lab",
                "--device-id",
                "fixture",
                "--run-id",
                "trial",
            ]
        )
        payload = json.loads(capsys.readouterr().out)
        assert (result, payload["metric"]) == (code, status), payload
        if status == "BLOCKED":
            assert "p95_ms" not in payload
        else:
            assert payload["manual_review_required"] is True
        return payload

    return batch, clip, check


@pytest.mark.parametrize(
    "skew,code,status",
    [
        (499_000, 0, "WITHIN_LIMIT"),
        (499_001, 2, "INCONCLUSIVE"),
        (500_000, 2, "INCONCLUSIVE"),
        (500_001, 1, "FAIL"),
    ],
)
def test_p95_nearest_rank_absolute_difference_and_uncertainty(capture, skew, code, status):
    batch, _, check = capture
    # 故意将最大和次大样本放在前两轮。先出声与先动作均按绝对差计。
    first, second = batch["samples"][:2]
    first["audio_start_us"] = first["motion_start_us"] - 900_000
    second["audio_start_us"] = second["motion_start_us"] + skew
    result = check(code, status)
    assert result["sample_count"] == 20 and result["max_ms"] == 900
    assert result["p95_ms"] == skew / 1000
    assert result["p95_upper_ms"] == (skew + 1000) / 1000
    assert result["above_limit_rounds"] == ([1, 2] if skew > 500_000 else [1])
    assert result["absolute_skews_us"][:3] == [900_000, skew, 30_000]


def test_same_frame_is_allowed_but_missing_is_not_zero(capture):
    batch, _, check = capture
    for row in batch["samples"]:
        row["audio_start_us"] = row["motion_start_us"]
    assert check(0, "WITHIN_LIMIT")["p95_ms"] == 0
    del batch["samples"][0]["audio_start_us"]
    check(2, "BLOCKED")


@pytest.mark.parametrize(
    "field,bad",
    [
        ("mode", "simulation"),
        ("mode", "realtime"),
        ("source", "rpc_accepted"),
        ("source", "injected_jitter"),
        ("device_id", "other"),
        ("run_id", "other"),
        ("site_id", "other"),
        ("reviewer", "  "),
        ("measurement_method", ""),
        ("error_bound_us", -1),
        ("error_bound_us", 0),
        ("error_bound_us", True),
        ("duration_us", 140_200_000),
        ("recording_sha256", "0" * 64),
    ],
)
def test_nonphysical_unbound_or_incomplete_source_blocked(capture, field, bad):
    batch, _, check = capture
    batch[field] = bad
    check(2, "BLOCKED")


@pytest.mark.parametrize(
    "field,bad",
    [
        ("timebase_id", "other"),
        ("site_id", "other"),
        ("run_id", "other"),
        ("device_id", "other"),
        ("trace_id", " t1 "),
        ("event_id", "e1"),
        ("command_id", "c1"),
        ("command_id", ""),
        ("round_no", 1),
        ("round_no", 3),
        ("round_no", True),
        ("motion_start_us", -1),
        ("motion_start_us", 7_000_000),
        ("audio_start_us", True),
        ("audio_start_us", None),
        ("audio_start_us", 14_000_000.5),
        ("audio_start_us", "14000000"),
        ("rpc_start_us", 14_000_000),
    ],
)
def test_mixed_sample_or_invalid_timestamp_blocks_whole_batch(capture, field, bad):
    batch, _, check = capture
    batch["samples"][1][field] = bad
    check(2, "BLOCKED")


@pytest.mark.parametrize("size", [0, 19, 21])
def test_no_short_batch_or_best_twenty_selection(capture, size):
    batch, _, check = capture
    samples = batch["samples"]
    batch["samples"] = (samples + samples[:1])[:size]
    check(2, "BLOCKED")


@pytest.mark.parametrize("tamper", ["missing", "empty", "modified"])
def test_raw_artifact_is_required_and_bound_by_digest(capture, tamper):
    _, clip, check = capture
    if tamper == "missing":
        clip.unlink()
    else:
        clip.write_bytes(b"" if tamper == "empty" else b"changed")
    check(2, "BLOCKED")


def test_duplicate_keys_or_malformed_input_do_not_leak_contents(capture):
    batch, _, check = capture
    for raw in ("{", '{"mode":"simulation",' + json.dumps(batch)[1:]):
        check(2, "BLOCKED", raw=raw)
    batch["reviewer"] = {"label": "PRIVATE_FIXTURE"}
    assert "PRIVATE_FIXTURE" not in check(2, "BLOCKED")["reason"]
