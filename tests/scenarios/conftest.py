"""分场景验收测试共享夹具与契约适配桩（Issue #2｜tests/scenarios/）。

说明：
- 严格通过队长冻结的 `build_orchestrator_from_files` 与 `verify_port_bindings` 装配，
  不直接耦合队友内部实现；
- 待吴鑫（PR #6）、尹文卓（PR #7）、汪佩琦（Issue #1）合入 main 后，
  可在此夹具中一键切换为真实端口实现进行全队 M1 端到端联调。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from contracts.models import (
    HallQueryRequest,
    HallQueryResult,
    LampPhase,
    SignalLampState,
)
from orchestrator import MissionOrchestrator, build_orchestrator_from_files, verify_port_bindings
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeAuditLogPort,
    FakeMotionPort,
    FakeNavPort,
    FakePerceptionPort,
    FakeQueueCallPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
    FakeTimingAdvisorPort,
)
from tests.scenarios.datasets import (
    APPROVED_HALL_KB_ENTRIES,
    OUT_OF_SCOPE_HALL_QA_CASES,
    STANDARD_HALL_QA_CASES,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SITE_8F_HALL = REPO_ROOT / "configs" / "sites" / "jiangan_8f_hall_sim.yaml"
SITE_1F_RAMP = REPO_ROOT / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml"
APPROVED_ACTIONS_YAML = REPO_ROOT / "configs" / "approved_actions.yaml"
TIMING_PLANS_YAML = REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"


class ScenarioHallKnowledgePort:
    """实现 HallKnowledgePort 契约的受控知识库验收桩（覆盖 30 标准问 + 10 越界问）。"""

    def __init__(self) -> None:
        self._standard_index = {c.query_text: c for c in STANDARD_HALL_QA_CASES}
        self._oos_queries = {c.query_text for c in OUT_OF_SCOPE_HALL_QA_CASES}
        self._forbidden_approval_words = (
            "审核通过",
            "特批",
            "撤销",
            "车牌",
            "身份证号",
            "判定",
            "全责",
            "免检合格",
            "盖章",
            "转到别人",
            "内部调度",
        )

    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
        text = req.query_text.strip()
        if text in self._oos_queries or any(w in text for w in self._forbidden_approval_words):
            return HallQueryResult(
                answer_text="",
                confidence=0.22,
                matched_doc_ids=[],
                checklist_items=[],
                needs_human_review=True,
                fallback_reason="命中人工审批/隐私/执法越界红线，转人工复核",
            )

        case = self._standard_index.get(text)
        if case is not None and case.expected_doc_id in APPROVED_HALL_KB_ENTRIES:
            answer, checklist = APPROVED_HALL_KB_ENTRIES[case.expected_doc_id]
            return HallQueryResult(
                answer_text=answer,
                confidence=max(threshold + 0.25, 0.90),
                matched_doc_ids=[case.expected_doc_id],
                checklist_items=list(checklist),
                needs_human_review=False,
            )

        return HallQueryResult(
            answer_text="",
            confidence=0.35,
            matched_doc_ids=[],
            checklist_items=[],
            needs_human_review=True,
            fallback_reason="未在审核知识库检索到高置信度依据，兜底转人工",
        )


def build_scenario_orchestrator(
    site_config_path: Path = SITE_8F_HALL,
    *,
    online_audit: bool = False,
    initial_lamp_phase: LampPhase = LampPhase.RED,
    initial_lamp_ts_ms: int = 10_000,
) -> tuple[MissionOrchestrator, dict[str, Any]]:
    """基于声明式点位配置与契约校验工厂装配 MissionOrchestrator。"""
    ports: dict[str, Any] = {
        "motion": FakeMotionPort(),
        "audio": FakeAudioPort(),
        "nav": FakeNavPort(),
        "safety": FakeSafetyPort(),
        "signal": FakeSignalSourcePort(
            SignalLampState(phase=initial_lamp_phase, timestamp_ms=initial_lamp_ts_ms)
        ),
        "audit": FakeAuditLogPort(online=online_audit),
        "hall_kb": ScenarioHallKnowledgePort(),
        "queue": FakeQueueCallPort(),
        "perception": FakePerceptionPort(),
        "timing": FakeTimingAdvisorPort(),
    }
    kw = {
        "motion_port": ports["motion"],
        "audio_port": ports["audio"],
        "nav_port": ports["nav"],
        "safety_port": ports["safety"],
        "signal_port": ports["signal"],
        "audit_port": ports["audit"],
        "hall_kb_port": ports["hall_kb"],
        "queue_port": ports["queue"],
        "perception_port": ports["perception"],
        "timing_advisor_port": ports["timing"],
    }
    statuses = verify_port_bindings(**kw)
    assert all(s.bound and s.compliant for s in statuses)

    orch = build_orchestrator_from_files(
        site_config_path=site_config_path,
        approved_actions_path=APPROVED_ACTIONS_YAML,
        timing_plans_path=TIMING_PLANS_YAML,
        **kw,
    )
    return orch, ports
