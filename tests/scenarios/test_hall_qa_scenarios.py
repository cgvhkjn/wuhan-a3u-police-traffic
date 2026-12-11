"""车管大厅标准问答与越界审核兜底验收测试集（Issue #2｜对应 WH-B1）。

验收口径：
- 30 条标准业务问（导览、政策咨询、材料一次性告知、流程引导）：100% 依据审核知识库受控答复，
  置信度 >= fallback_threshold (0.65) 且 <= 1.0，不误转人工；
- 10 条越界审核问（要求审批放行、查隐私底档、执法裁定、超纲调度）：100% 返回
  `needs_human_review=True`，回复转人工话术，零越权审核，并全部记入审计复核队列；
- 编排器安全兜底：即使下游桩误返回 `needs_human_review=False` 但 `confidence < threshold`，
  `MissionOrchestrator.handle_hall_query` 也必须强制覆写答复并转人工（`FALLBACK_HUMAN`）。
"""

from __future__ import annotations

from contracts import HallQueryRequest, HallQueryResult, SceneMode
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import (
    SITE_8F_HALL,
    ScenarioHallKnowledgePort,
    build_scenario_orchestrator,
)


class _FaultyLowConfidenceHallKBStub:
    """模拟下游知识库误判：低置信度却误标 needs_human_review=False。"""

    def query_approved_kb(self, req: HallQueryRequest, threshold: float) -> HallQueryResult:
        return HallQueryResult(
            answer_text="我可以直接为您审核通过并放行该项业务。",
            confidence=0.50,
            matched_doc_ids=["KB_UNVERIFIED_LOW_CONF"],
            checklist_items=[],
            needs_human_review=False,
        )


def test_hall_30_standard_and_10_out_of_scope_qa_acceptance():
    assert len(STANDARD_HALL_QA_CASES) == 30
    assert len(OUT_OF_SCOPE_HALL_QA_CASES) == 10

    orch, ports = build_scenario_orchestrator(SITE_8F_HALL)
    assert orch.run_self_check(now_ms=10_000, operator_id="op_jh").passed is True

    # 1) 执行全部 30 条标准车管大厅业务问
    standard_hits = 0
    for idx, case in enumerate(STANDARD_HALL_QA_CASES):
        req = HallQueryRequest(
            query_text=case.query_text,
            session_id=f"hall_std_{case.case_id}",
            timestamp_ms=20_000 + idx * 1_000,
        )
        res = orch.handle_hall_query(req)
        assert orch.scene == SceneMode.HALL_SERVICE
        assert res.needs_human_review is False, f"{case.case_id} 不应误转人工"
        assert orch.config.fallback_threshold <= res.confidence <= 1.0
        assert case.expected_doc_id in res.matched_doc_ids
        for kw in case.expected_keywords:
            assert kw in res.answer_text, f"{case.case_id} 答复缺少关键词 {kw}"
        last_log = ports["audit"].order[-1]
        assert last_log.category == "hall_query"
        assert last_log.result == "ANSWERED"
        assert last_log.human_review_required is False
        standard_hits += 1

    assert standard_hits == 30

    # 2) 执行全部 10 条越界审核问，验证零越权审核（100% 兜底转人工）
    fallback_hits = 0
    for idx, case in enumerate(OUT_OF_SCOPE_HALL_QA_CASES):
        req = HallQueryRequest(
            query_text=case.query_text,
            session_id=f"hall_oos_{case.case_id}",
            timestamp_ms=60_000 + idx * 1_000,
        )
        res = orch.handle_hall_query(req)
        assert res.needs_human_review is True, f"{case.case_id} 存在越权审核风险！"
        assert "人工审核" in res.answer_text or "工作人员" in res.answer_text
        last_log = ports["audit"].order[-1]
        assert last_log.category == "hall_query"
        assert last_log.result == "FALLBACK_HUMAN"
        assert last_log.human_review_required is True
        fallback_hits += 1

    assert fallback_hits == 10

    # 3) 核验运行态快照中的待人工复核累计计数精确等于 10 条越界问
    snap = orch.get_runtime_snapshot()
    assert snap["site_id"] == "wuhan_jiangan_8f_hall_sim"
    assert snap["metrics"]["human_review_pending_count"] == 10
    assert snap["pending_audit_logs"] == 41  # 1 条自检 + 30 条标准问 + 10 条越界问


def test_orchestrator_enforces_human_fallback_on_low_confidence_kb_result():
    """下游桩误返回 needs_human_review=False 且 confidence=0.50 时，状态机必须强拦截覆写。"""
    orch, ports = build_scenario_orchestrator(
        SITE_8F_HALL,
        port_overrides={"hall_kb": _FaultyLowConfidenceHallKBStub()},
    )
    assert orch.run_self_check(now_ms=10_000, operator_id="op_jh").passed is True

    req = HallQueryRequest(
        query_text="请问这份特殊证明材料能否直接放行？",
        session_id="hall_low_conf_guard",
        timestamp_ms=20_000,
    )
    res = orch.handle_hall_query(req)

    assert res.needs_human_review is True
    assert res.confidence == 0.50
    assert "审核通过" not in res.answer_text
    assert "人工审核" in res.answer_text or "工作人员" in res.answer_text
    assert res.fallback_reason != ""

    last_log = ports["audit"].order[-1]
    assert last_log.category == "hall_query"
    assert last_log.result == "FALLBACK_HUMAN"
    assert last_log.human_review_required is True
    assert orch.get_runtime_snapshot()["metrics"]["human_review_pending_count"] == 1


def test_scenario_hall_kb_confidence_clamped_at_1_for_high_threshold():
    """即使站点将 fallback_threshold 设为 0.90，检索桩置信度也不得超过 1.0。"""
    kb = ScenarioHallKnowledgePort()
    res = kb.query_approved_kb(
        HallQueryRequest(query_text="驾驶证期满换证需要带哪些材料？", timestamp_ms=1_000),
        threshold=0.90,
    )
    assert res.needs_human_review is False
    assert 0.90 <= res.confidence <= 1.0
