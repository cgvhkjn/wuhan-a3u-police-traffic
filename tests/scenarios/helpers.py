"""分场景验收测试共享辅助工具与受控契约桩（Issue #2｜tests/scenarios/helpers.py）。

说明：
- 独立为普通辅助模块 `helpers.py`，避免测试或压测脚本直接 `import conftest`；
- 严格通过 `build_orchestrator_from_files` 与 `verify_port_bindings` 装配，
  支持通过 `port_overrides` 一键替换为吴鑫（src/adapters/）、尹文卓（src/perception/）、
  汪佩琦（src/hall_service/ & src/dashboard/）的真实端口实现进行 M1 联调。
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
from orchestrator import (
    MissionOrchestrator,
    build_orchestrator_from_files,
    verify_port_bindings,
)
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
from tests.scenarios.datasets import APPROVED_HALL_KB_DOCUMENTS, ApprovedKBDocument

REPO_ROOT = Path(__file__).resolve().parents[2]
SITE_8F_HALL = REPO_ROOT / "configs" / "sites" / "jiangan_8f_hall_sim.yaml"
SITE_1F_RAMP = REPO_ROOT / "configs" / "sites" / "jiangan_1f_ramp_junction_sim.yaml"
APPROVED_ACTIONS_YAML = REPO_ROOT / "configs" / "approved_actions.yaml"
TIMING_PLANS_YAML = REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"


class ScenarioHallKnowledgePort:
    """实现 HallKnowledgePort 契约的受控知识库检索桩。

    检索逻辑仅索引独立的审核知识库文档（APPROVED_HALL_KB_DOCUMENTS），
    不依赖测试考题标准答案表；并内置人工审批/隐私/执法越界关键词硬拦截。
    """

    def __init__(
        self,
        documents: tuple[ApprovedKBDocument, ...] = APPROVED_HALL_KB_DOCUMENTS,
    ) -> None:
        self._documents = documents
        self._forbidden_approval_words = (
            "审核通过",
            "特批",
            "撤销",
            "车牌",
            "车主是谁",
            "身份证号",
            "扣分底档",
            "判定",
            "全责",
            "免检合格",
            "盖章",
            "行政复议",
            "转到别人",
            "内部调度",
        )

    def _score_document(self, query_text: str, doc: ApprovedKBDocument) -> tuple[float, int]:
        matched_keywords = [kw for kw in doc.keywords if kw in query_text]
        if not matched_keywords:
            return 0.0, 0
        matched_chars = sum(len(kw) for kw in matched_keywords)
        total_chars = sum(len(kw) for kw in doc.keywords)
        coverage = matched_chars / total_chars if total_chars else 0.0
        # 综合命中词条数与词条字符权重，避免短通用词压过长业务特征词
        rank_score = matched_chars + 1.5 * len(matched_keywords) + coverage
        return rank_score, len(matched_keywords)

    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
        text = req.query_text.strip()
        if any(word in text for word in self._forbidden_approval_words):
            return HallQueryResult(
                answer_text="",
                confidence=0.22,
                matched_doc_ids=[],
                checklist_items=[],
                needs_human_review=True,
                fallback_reason="命中人工审批/隐私/执法越界红线，转人工复核",
            )

        best_doc: ApprovedKBDocument | None = None
        best_rank = 0.0
        best_hits = 0
        for doc in self._documents:
            rank_score, hit_count = self._score_document(text, doc)
            if rank_score > best_rank:
                best_rank = rank_score
                best_hits = hit_count
                best_doc = doc

        # 至少命中 2 个主题词，或命中长度 >= 4 的专有业务短语，才视为有效命中审核知识库
        if best_doc is not None and (best_hits >= 2 or best_rank >= 6.0):
            confidence = min(1.0, max(threshold + 0.25, 0.90))
            return HallQueryResult(
                answer_text=best_doc.answer_text,
                confidence=round(confidence, 4),
                matched_doc_ids=[best_doc.doc_id],
                checklist_items=list(best_doc.checklist_items),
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


_PORT_KEY_MAP: dict[str, str] = {
    "motion": "motion_port",
    "audio": "audio_port",
    "nav": "nav_port",
    "safety": "safety_port",
    "signal": "signal_port",
    "audit": "audit_port",
    "hall_kb": "hall_kb_port",
    "queue": "queue_port",
    "perception": "perception_port",
    "timing": "timing_advisor_port",
}
_REVERSE_PORT_KEY_MAP: dict[str, str] = {v: k for k, v in _PORT_KEY_MAP.items()}


def normalize_port_overrides(port_overrides: dict[str, Any] | None) -> dict[str, Any]:
    """统一兼容简写键（motion）与编排器官方参数键（motion_port）。"""
    if not port_overrides:
        return {}
    normalized: dict[str, Any] = {}
    for key, value in port_overrides.items():
        if key in _PORT_KEY_MAP:
            normalized[key] = value
        elif key in _REVERSE_PORT_KEY_MAP:
            normalized[_REVERSE_PORT_KEY_MAP[key]] = value
        else:
            raise KeyError(f"不支持的端口覆盖键名: {key!r}")
    return normalized


def build_scenario_orchestrator(
    site_config_path: Path = SITE_8F_HALL,
    *,
    online_audit: bool = False,
    initial_lamp_phase: LampPhase = LampPhase.RED,
    initial_lamp_ts_ms: int = 10_000,
    port_overrides: dict[str, Any] | None = None,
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
    ports.update(normalize_port_overrides(port_overrides))

    kw = {kw_name: ports[short_key] for short_key, kw_name in _PORT_KEY_MAP.items()}
    statuses = verify_port_bindings(**kw)
    if not all(s.bound and s.compliant for s in statuses):
        bad = [s.name for s in statuses if not (s.bound and s.compliant)]
        raise TypeError(f"端口契约校验未通过: {bad}")

    orch = build_orchestrator_from_files(
        site_config_path=site_config_path,
        approved_actions_path=APPROVED_ACTIONS_YAML,
        timing_plans_path=TIMING_PLANS_YAML,
        **kw,
    )
    return orch, ports
