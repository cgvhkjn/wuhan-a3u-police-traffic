"""核对同一段获准录像上的 20 轮物理起始标注。只读，不能代替实听和人工签核。"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError

LIMIT_US = 500_000
ROUNDS = 20
Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)]
Timestamp = Annotated[int, Field(ge=0, le=2**63 - 1)]


class Record(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    run_id: Identifier
    site_id: Identifier
    device_id: Identifier
    timebase_id: Identifier


class Sample(Record):
    round_no: int
    command_id: Identifier
    trace_id: Identifier
    event_id: Identifier
    motion_start_us: Timestamp
    audio_start_us: Timestamp


class Evidence(Record):
    mode: Literal["hardware"]
    source: Literal["physical_onsets"]
    measurement_method: Identifier
    reviewer: Identifier
    recording_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    duration_us: Timestamp
    # 对两路起点之差的合计最大误差，已包括标注、帧间隔和时钟对齐误差。
    error_bound_us: Timestamp
    samples: list[Sample] = Field(min_length=ROUNDS, max_length=ROUNDS)


def _unique_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("JSON 存在重复字段")
        obj[key] = value
    return obj


def _digest(path: Path) -> str:
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError("缺少非空原始录像")
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def evaluate(manifest: Path, recording: Path, *, run_id: str, site_id: str, device_id: str) -> dict:
    """返回测量结论与待复核证据。任何缺证均不得按部分样本推断 P95。"""
    raw = json.loads(manifest.read_text(encoding="utf-8-sig"), object_pairs_hook=_unique_keys)
    try:
        batch = Evidence.model_validate(raw)
    except ValidationError as exc:
        # 只输出字段位置，不回显原始载荷。
        error = exc.errors(include_input=False)[0]
        field = (
            "额外字段" if error["type"] == "extra_forbidden" else ".".join(map(str, error["loc"]))
        )
        raise ValueError(f"证据字段缺失或格式不符 {field}") from None
    if (batch.run_id, batch.site_id, batch.device_id) != (run_id, site_id, device_id):
        raise ValueError("批次、站点或设备与指定对象不符")
    if batch.error_bound_us <= 0:
        raise ValueError("须提供实际测量误差上界")
    if batch.recording_sha256 != _digest(recording):
        raise ValueError("录像 SHA-256 不一致")

    samples = batch.samples
    for field in ("command_id", "trace_id", "event_id"):
        if len({getattr(row, field) for row in samples}) != ROUNDS:
            raise ValueError(f"重复使用 {field}")
    previous_end = -1
    deltas = []
    for index, row in enumerate(samples, 1):
        if row.round_no != index:
            raise ValueError("轮号须按采集顺序连续覆盖 1 至 20")
        if any(getattr(row, k) != getattr(batch, k) for k in Record.model_fields):
            raise ValueError(f"第 {index} 轮混入其他批次、站点、设备或时基")
        first, last = sorted((row.motion_start_us, row.audio_start_us))
        if first <= previous_end or last >= batch.duration_us:
            raise ValueError(f"第 {index} 轮时间码交叉、回退或超出录像")
        previous_end = last
        deltas.append(abs(row.motion_start_us - row.audio_start_us))

    # 20 轮最近秩法。先对整数微秒判定，再换算成毫秒展示。
    p95 = sorted(deltas)[18]
    upper = p95 + batch.error_bound_us
    if p95 > LIMIT_US:
        status = "FAIL"
    elif upper > LIMIT_US:
        status = "INCONCLUSIVE"
    else:
        status = "WITHIN_LIMIT"
    return {
        "metric": status,
        "manual_review_required": True,
        "run_id": run_id,
        "site_id": site_id,
        "device_id": device_id,
        "recording_sha256": batch.recording_sha256,
        "sample_count": len(deltas),
        "p95_ms": p95 / 1000,
        "max_ms": max(deltas) / 1000,
        "p95_upper_ms": upper / 1000,
        "above_limit_rounds": [i for i, delta in enumerate(deltas, 1) if delta > LIMIT_US],
        "absolute_skews_us": deltas,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--recording", required=True, type=Path)
    for name in ("run-id", "site-id", "device-id"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args(argv)
    try:
        result = evaluate(**vars(args))
    except (OSError, ValueError) as exc:
        reason = str(exc) if type(exc) is ValueError else "证据不可读或 JSON 无效"
        print(json.dumps({"metric": "BLOCKED", "reason": reason}, ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return {"WITHIN_LIMIT": 0, "FAIL": 1, "INCONCLUSIVE": 2}[result["metric"]]


if __name__ == "__main__":
    raise SystemExit(main())
