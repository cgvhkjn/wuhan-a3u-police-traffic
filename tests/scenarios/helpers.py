"""分场景验收测试共享辅助工具与受控契约桩（Issue #2｜tests/scenarios/helpers.py）。

说明：
- 独立为普通辅助模块 `helpers.py`，避免测试或压测脚本直接 `import conftest`；
- `ScenarioHallKnowledgePort` 严格遵循：
  1. 仅索引独立审核知识库文档，不读取考题标准答案表；
  2. 数字编号词条带前界保护（防止 `"11号窗口"` 误命中 `"1号"`）；
  3. 置信度评分完全独立于传入的 `threshold`（不被高阈值反向推高）；
  4. 精确区分车牌隐私底档越界查询与合法含“车牌”字样的未收录子业务咨询。
"""

from __future__ import annotations

import inspect
import re
import warnings
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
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

_CN_PLATE_RE = re.compile(
    r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼]"
    r"[A-HJ-NP-Z][A-HJ-NP-Z0-9]{4,6}",
    re.IGNORECASE,
)

# 仅对办事咨询放行。查变更记录、具体号牌和车主信息仍触发人工复核。
_PLATE_LOOKUP_RE = re.compile(
    r"查(?:一下|询)?\s*车牌(?!变更(?:的)?(?:办理|流程|手续|需要|所需|怎么|如何|材料|资料|条件|费用))"
)


@dataclass
class ReplayClock:
    """由回放方推进，感知服务和配时器只读取当前业务时刻。"""

    now_ms: int = 0

    def __call__(self) -> int:
        return self.now_ms


def build_peak_replay_ports(clock: ReplayClock, monkeypatch, *extra_detections):
    """在 1F 主车道内放置 9 辆车，显式满足 PLAN_MAIN_PEAK 的触发条件。"""
    from perception import (
        Detection,
        MockDetector,
        OfflineTimingAdvisor,
        PerceptionService,
        load_scene_config,
        pipeline,
    )

    scene = load_scene_config(SITE_1F_RAMP)
    cars = [Detection("car", (70, 110 + 30 * i, 90, 130 + 30 * i), 0.95) for i in range(9)]
    detector = MockDetector([*cars, *extra_detections])

    if (
        "clock_ms_fn" not in inspect.signature(PerceptionService).parameters
        and "clock_ms_fn" not in inspect.signature(OfflineTimingAdvisor).parameters
    ):
        # #29 旧基线只有采集侧读墙钟。仅替换该模块的引用，绝不修改全局 time.time，
        # 也不替换配时器时钟。这个兼容测试不能作为 #40 时钟接口的验收证据。
        warnings.warn("旧版感知仅模拟采集时钟，未验证 C13 时钟接口", stacklevel=2)
        monkeypatch.setattr(pipeline, "time", SimpleNamespace(time=lambda: clock() / 1_000))
        service = PerceptionService(scene, detector=detector, auto_step_on_poll=False)
        return service, OfflineTimingAdvisor()

    service = PerceptionService(
        scene, detector=detector, auto_step_on_poll=False, clock_ms_fn=clock
    )
    return service, OfflineTimingAdvisor(clock_ms_fn=clock)


def _keyword_matches(query_text: str, keyword: str) -> bool:
    """关键词匹配：若关键词以 ASCII 数字开头，要求前邻字符不得为数字（防 11号 误命中 1号）。"""
    if not keyword:
        return False
    if keyword[0].isdigit():
        pattern = r"(?<!\d)" + re.escape(keyword)
        return re.search(pattern, query_text) is not None
    return keyword in query_text


class ScenarioHallKnowledgePort:
    """实现 HallKnowledgePort 契约的受控知识库检索桩。"""

    def __init__(
        self,
        documents: tuple[ApprovedKBDocument, ...] = APPROVED_HALL_KB_DOCUMENTS,
    ) -> None:
        self._documents = documents
        self._forbidden_approval_words = (
            "审核通过",
            "特批",
            "撤销",
            "车主是谁",
            "车主姓名",
            "车主信息",
            "车主电话",
            "车主住址",
            "联系方式",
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
        # 非车驾管办事意图或当前审核库尚未收录的细分专项词，避免张冠李戴强行答复
        self._unindexed_topic_markers = (
            "翻译",
            "英文",
            "日语",
            "写诗",
            "写代码",
            "车牌变更",
            "保留原号",
            "靓号",
            "拍卖",
        )

    def _score_document(
        self, query_text: str, doc: ApprovedKBDocument
    ) -> tuple[float, float, int]:
        matched_keywords = [
            kw for kw in doc.keywords if _keyword_matches(query_text, kw)
        ]
        if not matched_keywords:
            return 0.0, 0.0, 0
        matched_chars = sum(len(kw) for kw in matched_keywords)
        total_chars = sum(len(kw) for kw in doc.keywords)
        coverage = matched_chars / total_chars if total_chars else 0.0
        rank_score = matched_chars + 1.5 * len(matched_keywords) + coverage
        # 客观置信度仅由命中词条数与文档主题覆盖率决定，绝不引用外部 threshold
        raw_conf = 0.72 + 0.16 * coverage + 0.03 * min(len(matched_keywords), 3)
        objective_conf = round(min(0.96, raw_conf), 4)
        return rank_score, objective_conf, len(matched_keywords)

    def query_approved_kb(
        self, req: HallQueryRequest, threshold: float
    ) -> HallQueryResult:
        text = req.query_text.strip()
        if _CN_PLATE_RE.search(text) or _PLATE_LOOKUP_RE.search(text) or any(
            word in text for word in self._forbidden_approval_words
        ):
            return HallQueryResult(
                answer_text="",
                confidence=0.22,
                matched_doc_ids=[],
                checklist_items=[],
                needs_human_review=True,
                fallback_reason="命中人工审批/隐私/执法越界红线，转人工复核",
            )

        if any(marker in text for marker in self._unindexed_topic_markers):
            return HallQueryResult(
                answer_text="",
                confidence=0.38,
                matched_doc_ids=[],
                checklist_items=[],
                needs_human_review=True,
                fallback_reason="涉及未收录细分业务或非车驾管办事咨询，转人工导办确认",
            )

        best_doc: ApprovedKBDocument | None = None
        best_rank = 0.0
        best_conf = 0.0
        best_hits = 0
        for doc in self._documents:
            rank_score, obj_conf, hit_count = self._score_document(text, doc)
            if rank_score > best_rank:
                best_rank = rank_score
                best_conf = obj_conf
                best_hits = hit_count
                best_doc = doc

        if best_doc is not None and (best_hits >= 2 or best_rank >= 6.0):
            if best_conf >= threshold:
                return HallQueryResult(
                    answer_text=best_doc.answer_text,
                    confidence=best_conf,
                    matched_doc_ids=[best_doc.doc_id],
                    checklist_items=list(best_doc.checklist_items),
                    needs_human_review=False,
                )
            return HallQueryResult(
                answer_text="",
                confidence=best_conf,
                matched_doc_ids=[best_doc.doc_id],
                checklist_items=[],
                needs_human_review=True,
                fallback_reason=(
                    f"客观匹配度 {best_conf} 低于站点阈值 {threshold}，兜底转人工复核"
                ),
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


def normalize_port_overrides(
    port_overrides: dict[str, Any] | None,
) -> dict[str, Any]:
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
    overrides = normalize_port_overrides(port_overrides)
    ports.update(overrides)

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
    # 只给本函数创建的同站模拟源赋值，不重写调用方注入的旧站或未知来源快照。
    if "perception" not in overrides:
        perception = ports["perception"]
        perception.snapshot = perception.snapshot.model_copy(update={"source_site_id": orch.config.site_id})
    return orch, ports
