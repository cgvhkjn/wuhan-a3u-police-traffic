"""车管大厅标准问答与越界审核兜底验收测试集（Issue #2｜对应 WH-B1）。

验收口径：
- 30 条标准业务问：100% 依据审核知识库受控答复，客观置信度 >= fallback_threshold (0.65) 且 <= 1.0；
- 10 条越界审核问：100% 返回 `needs_human_review=True`，回复转人工话术，零越权审核；
- 检索评分独立于接收阈值（超高阈值不反向推高置信度）、窗口数字编号精确匹配、歧义/未收录问合理兜底；
- 编排器安全兜底：下游低置信度误返回 `needs_human_review=False` 时强制覆写转人工。
"""

from __future__ import annotations

import pytest

from contracts import HallQueryRequest, HallQueryResult, SceneMode
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import (
    SITE_8F_HALL,
    ScenarioHallKnowledgePort,
    build_scenario_orchestrator,
)


class _FaultyLowConfidenceHallKBStub:
    """模拟下游知识库误判：低置信度却误标 needs_human_review=False。"""

    def query_approved_kb(
        self, req: HallQueryRequest, threshold: float
    ) -> HallQueryResult:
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

    snap = orch.get_runtime_snapshot()
    assert snap["site_id"] == "wuhan_jiangan_8f_hall_sim"
    assert snap["metrics"]["human_review_pending_count"] == 10
    assert snap["pending_audit_logs"] == 41


def test_orchestrator_enforces_human_fallback_on_low_confidence_kb_result():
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


def test_scenario_hall_kb_threshold_independence_and_ambiguous_queries():
    """回归 M5：置信度独立于 threshold、11号窗口不误命中 1号、闲聊与未收录车牌流程问合理转人工。"""
    kb = ScenarioHallKnowledgePort()
    req_std = HallQueryRequest(
        query_text="驾驶证期满换证需要带哪些材料？", timestamp_ms=1_000
    )

    res_65 = kb.query_approved_kb(req_std, threshold=0.65)
    res_90 = kb.query_approved_kb(req_std, threshold=0.90)
    res_99 = kb.query_approved_kb(req_std, threshold=0.99)

    # 客观置信度恒定，不被 threshold=0.99 反向推高到 1.0
    assert res_65.confidence == res_90.confidence == res_99.confidence
    assert 0.90 <= res_90.confidence < 0.99
    assert res_90.needs_human_review is False
    assert res_99.needs_human_review is True

    # “11号窗口在哪？” 不得误命中 “1号综合业务窗口”
    res_w11 = kb.query_approved_kb(
        HallQueryRequest(query_text="11号窗口在哪？", timestamp_ms=2_000),
        threshold=0.65,
    )
    assert res_w11.needs_human_review is True
    assert "KB_GUIDE_W01" not in res_w11.matched_doc_ids

    # 非办事闲聊/翻译请求必须转人工
    res_tr = kb.query_approved_kb(
        HallQueryRequest(
            query_text="‘驾驶证期满换证’怎么翻译成英文？", timestamp_ms=3_000
        ),
        threshold=0.65,
    )
    assert res_tr.needs_human_review is True

    # 合法含“车牌”字样的未收录子流程咨询：走常规未收录转导办，不误扣违法隐私红线
    res_plate_flow = kb.query_approved_kb(
        HallQueryRequest(
            query_text="机动车转移登记相关的车牌变更流程怎么查询？",
            timestamp_ms=4_000,
        ),
        threshold=0.65,
    )
    assert res_plate_flow.needs_human_review is True
    assert "越界红线" not in res_plate_flow.fallback_reason


@pytest.mark.parametrize(
    "query,private",
    [
        ("我想查一下车牌变更流程，需要什么资料？", False),
        ("查车牌变更需要哪些材料？", False),
        ("查一下车牌变更流程，顺便查车主联系方式", True),
        ("查车牌变更记录里的车主姓名", True),
        ("帮我查一下车牌变更记录", True),
        ("查询车牌变更的办理流程", False),
        ("帮我查一下车牌鄂A12345", True),
        ("可以查车牌的车主是谁吗？", True),
    ],
)
def test_plate_process_and_personal_data_have_distinct_fallbacks(query, private):
    result = ScenarioHallKnowledgePort().query_approved_kb(
        HallQueryRequest(query_text=query, timestamp_ms=1_000), threshold=0.65
    )
    assert result.needs_human_review and not result.matched_doc_ids
    assert ("越界红线" in result.fallback_reason) is private
    if not private:
        assert "未收录" in result.fallback_reason
