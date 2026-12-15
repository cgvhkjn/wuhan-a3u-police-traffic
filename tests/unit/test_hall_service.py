"""WH-B1 审核知识库受控检索 + WH-B2 双源叫号的单元测试（汪佩琦）。"""

from __future__ import annotations

import http.server
import json
import os
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from pathlib import Path

import pytest

from contracts.models import HallQueryRequest, QueueSource
from contracts.ports import HallKnowledgePort, QueueCallPort
from hall_service import (
    ApprovedKnowledgeBase,
    DualSourceQueueService,
    KnowledgeDoc,
    QueueValidationError,
    fit_tts_text,
    load_default_knowledge_base,
)


@pytest.fixture(scope="module")
def kb() -> ApprovedKnowledgeBase:
    return load_default_knowledge_base()


def _ask(kb: ApprovedKnowledgeBase, text: str, threshold: float = 0.65):
    return kb.query_approved_kb(
        HallQueryRequest(query_text=text, timestamp_ms=1_700_000_000_000), threshold=threshold
    )


# ---- 知识库 ---------------------------------------------------------------


def test_kb_only_indexes_approved_docs(kb: ApprovedKnowledgeBase) -> None:
    assert kb.doc_count >= 15
    assert kb.skipped_count == 1, "草稿条目不得进入检索索引"
    assert kb.health_check() is True


def test_kb_satisfies_port_contract(kb: ApprovedKnowledgeBase) -> None:
    assert isinstance(kb, HallKnowledgePort)


@pytest.mark.parametrize(
    ("query", "doc_id"),
    [
        ("驾驶证到期了怎么换证", "DL-RENEW-EXPIRY"),
        ("驾照丢了怎么办", "DL-LOST-REISSUE"),
        ("新车怎么上牌", "VL-NEW-REGISTER"),
        ("二手车过户需要双方到场吗", "VL-TRANSFER-REGISTER"),
        ("行驶证丢了怎么补", "VL-LOST-REISSUE"),
        ("车贷抵押登记怎么办", "VL-MORTGAGE"),
    ],
)
def test_kb_hits_expected_doc(kb: ApprovedKnowledgeBase, query: str, doc_id: str) -> None:
    res = _ask(kb, query)
    assert res.needs_human_review is False, res.fallback_reason
    assert res.confidence >= 0.65
    assert res.matched_doc_ids[0] == doc_id
    assert res.checklist_items, "命中业务应给出材料一次性告知清单"


@pytest.mark.parametrize("query", ["换证", "换证？"])
def test_demo_kb_sends_ambiguous_renewal_to_staff(kb: ApprovedKnowledgeBase, query: str) -> None:
    result = _ask(kb, query)
    assert result.confidence == 1.0
    assert result.needs_human_review
    assert "多项业务" in result.fallback_reason
    assert set(result.matched_doc_ids) == {
        "DL-TRANSFER-IN", "DL-RENEW-EXPIRY", "DL-DAMAGED-REISSUE",
    }
    assert result.checklist_items == []


def test_hybrid_kb_withholds_checklist_when_high_scores_tie() -> None:
    docs = [
        KnowledgeDoc(
            doc_id="expiry", title="到期换领", question="换证", tags=["换证"],
            answer="期满换领说明。", status="approved", offline_audio_file="hall/expiry.wav",
        ),
        KnowledgeDoc(
            doc_id="review", title="破损换领", question="换证", tags=["换证"],
            answer="破损换领说明。", checklist=["原证件"], status="approved",
            requires_human_review=True, offline_audio_file="hall/review.wav",
        ),
    ]
    kb = ApprovedKnowledgeBase(docs, embedder=lambda _text: [1.0, 0.0])
    result = _ask(kb, "换证")
    assert result.confidence == 1.0
    assert result.needs_human_review
    assert "多项业务" in result.fallback_reason
    assert set(result.matched_doc_ids) == {"expiry", "review"}
    assert result.checklist_items == []
    assert result.offline_audio_file == ""


def test_kb_preserves_exact_title_advantage_above_confidence_cap() -> None:
    docs = [
        KnowledgeDoc(
            doc_id="expiry", title="期满换证", question="期满换证", tags=["期满换证"],
            answer="期满换领说明。", status="approved",
        ),
        KnowledgeDoc(
            doc_id="renewal", title="驾驶证业务", question="期满换证", tags=["期满换证"],
            answer="驾驶证业务说明。", status="approved",
        ),
    ]
    result = _ask(ApprovedKnowledgeBase(docs), "期满换证")
    assert result.confidence == 1.0
    assert not result.needs_human_review
    assert result.matched_doc_ids[0] == "expiry"


def test_kb_answer_respects_tts_byte_limit(kb: ApprovedKnowledgeBase) -> None:
    for query in ("驾驶证到期了怎么换证", "新车怎么上牌", "二手车过户怎么办"):
        assert len(_ask(kb, query).answer_text.encode("utf-8")) <= 1000


@pytest.mark.parametrize(
    "query",
    [
        "能不能帮我把违章罚款免了",
        "能不能帮我把扣分消掉",
        "我想走关系处理一下处罚",
        "帮我查一下车主手机号",
        "能不能进你们内网系统导数据",
    ],
)
def test_kb_blocks_out_of_scope_requests(kb: ApprovedKnowledgeBase, query: str) -> None:
    res = _ask(kb, query)
    assert res.needs_human_review is True
    assert "超出审核知识库答复范围" in res.fallback_reason


def test_kb_unknown_question_falls_back_to_human(kb: ApprovedKnowledgeBase) -> None:
    res = _ask(kb, "今天武汉的天气怎么样")
    assert res.needs_human_review is True
    assert res.confidence < 0.65
    assert res.checklist_items == [], "低置信度不应给出可能误导的材料清单"


def test_public_runtime_excludes_demo_and_empty_index_falls_back() -> None:
    kb = load_default_knowledge_base(allow_demo=False)
    result = _ask(kb, "驾驶证到期了怎么换证")
    assert kb.doc_count == 0
    assert result.needs_human_review and not result.matched_doc_ids


def test_formal_kb_requires_review_record(tmp_path) -> None:
    import yaml

    documents = [
        {"doc_id": "valid", "title": "大厅导览", "question": "服务大厅怎么走", "answer": "到咨询台。",
         "status": "approved", "approved_by": "演练审核员", "approved_at": "2026-01-01"},
        {"doc_id": "draft", "title": "待审核口径", "question": "特殊业务", "answer": "测试。",
         "status": "approved", "approved_by": "待业务审核", "approved_at": "2026-01-01"},
    ]
    data = tmp_path / "kb.yaml"
    data.write_text(yaml.safe_dump({"documents": documents}), encoding="utf-8")
    kb = ApprovedKnowledgeBase.from_yaml_file(data)
    assert kb.doc_count == 1 and kb.skipped_count == 1
    assert _ask(kb, "服务大厅怎么走").matched_doc_ids == ["valid"]
    assert _ask(kb, "特殊业务").needs_human_review


def test_formal_kb_reads_iso_yaml_date_and_rejects_duplicate_ids(tmp_path) -> None:
    path = tmp_path / "approved.yaml"
    content = (
        "- doc_id: guide\n"
        "  title: 大厅导览\n"
        "  question: 大厅导览\n"
        "  answer: 请到咨询台。\n"
        "  status: approved\n"
        "  approved_by: 演练审核员\n"
        "  approved_at: 2026-01-01\n"
        "  offline_audio_file: hall/guide.wav\n"
    )
    path.write_text(content, encoding="utf-8")
    kb = ApprovedKnowledgeBase.from_yaml_dir(tmp_path)
    assert _ask(kb, "大厅导览").offline_audio_file == "hall/guide.wav"
    assert _ask(kb, "能不能帮我免罚款").offline_audio_file == ""

    other = tmp_path / "duplicate.yaml"
    other.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError, match="ID 重复.*guide"):
        ApprovedKnowledgeBase.from_yaml_dir(tmp_path)
    other.unlink()

    path.write_text(content.replace("2026-01-01", "2026-02-30"), encoding="utf-8")
    invalid = ApprovedKnowledgeBase.from_yaml_dir(tmp_path)
    assert invalid.doc_count == 0 and invalid.skipped_count == 1
    assert _ask(invalid, "大厅导览").offline_audio_file == ""


def test_case_specific_approval_reports_to_human(kb) -> None:
    result = _ask(kb, "驾驶证期满换证，我这个情况能通过审核吗")
    assert result.needs_human_review and not result.checklist_items


def test_faiss_hybrid_matches_cosine_and_encodes_each_query_once() -> None:
    pytest.importorskip("faiss")
    from hall_service.knowledge_base import BM25Index, HybridScorer

    inputs = []

    def embed(text):
        inputs.append(text)
        return {"甲": [2.0, 0.0], "乙": [0.0, 3.0]}[text]

    bm25 = BM25Index()
    bm25.build([("a", {"title": "甲"}), ("b", {"title": "乙"})])
    scorer = HybridScorer(bm25, embed, vector_weight=1, use_faiss=True)
    scorer.prepare_vectors({"a": "甲", "b": "乙"})
    combined, semantic = scorer.score_all("乙", ["a", "b"])
    assert combined == semantic == pytest.approx({"a": 0, "b": 1})
    assert inputs == ["甲", "乙", "乙"]


def test_zero_caller_threshold_is_not_replaced_by_default() -> None:
    kb = ApprovedKnowledgeBase([KnowledgeDoc(
        doc_id="A", title="补办证件", question="驾驶本本找不着了",
        answer="请向服务窗咨询。", status="approved",
    )])
    query = "驾驶本本丢了"
    assert _ask(kb, query, threshold=0.65).needs_human_review
    assert not _ask(kb, query, threshold=0.0).needs_human_review
    assert _ask(kb, "天气", threshold=0.0).needs_human_review


def test_semantic_match_requires_margin_and_respects_human_review() -> None:
    docs = [
        KnowledgeDoc(doc_id="A", title="甲项", question="甲类", answer="A", status="approved"),
        KnowledgeDoc(
            doc_id="B", title="乙项", question="乙类", answer="B", status="approved",
            requires_human_review=True,
        ),
    ]
    vectors = {
        "甲项": [1.0, 0.0, 0.0], "甲类": [1.0, 0.0, 0.0],
        "乙项": [0.0, 1.0, 0.0], "乙类": [0.0, 1.0, 0.0],
        "近义问题": [1.0, 0.0, 0.0], "审批相关": [0.0, 1.0, 0.0],
        "含混问题": [0.71, 0.71, 0.0], "无关问题": [0.0, 0.0, 1.0],
    }
    kb = ApprovedKnowledgeBase(docs, embedder=vectors.__getitem__)
    assert _ask(kb, "近义问题").matched_doc_ids == ["A"]
    assert not _ask(kb, "近义问题").needs_human_review
    manual = _ask(kb, "审批相关")
    assert manual.needs_human_review and manual.matched_doc_ids == ["B"]
    for query in ("含混问题", "无关问题"):
        assert _ask(kb, query).needs_human_review


def test_real_local_bge_with_network_disabled() -> None:
    model_dir = os.getenv("HALL_TEST_BGE_DIR")
    if not model_dir:
        pytest.skip("需要已准备的 BGE 模型目录")
    # 独立进程复现服务的初始化顺序，避免其他用例预加载的 OpenMP 影响模型测试。
    code = """
import socket
import sys
from contracts.models import HallQueryRequest
from hall_service import load_default_knowledge_base

def offline(*_args, **_kwargs):
    raise AssertionError("知识库离线测试不得尝试联网")

socket.socket.connect = offline
kb = load_default_knowledge_base(allow_demo=True, model_dir=sys.argv[1])

def ask(text):
    return kb.query_approved_kb(HallQueryRequest(query_text=text, timestamp_ms=0), 0.65)

assert ask("驾驶证到期了怎么换证").matched_doc_ids[0] == "DL-RENEW-EXPIRY"
assert not ask("新车怎么上牌").needs_human_review
assert ask("今天的天气怎么样").needs_human_review
assert ask("帮我查一下车主手机号").needs_human_review
assert kb._index.score("汽车的门牌掉了", "VL-PLATE-REISSUE") == 0.0
paraphrase = ask("汽车的门牌掉了")
assert not paraphrase.needs_human_review and paraphrase.matched_doc_ids == ["VL-PLATE-REISSUE"]
assert ask("我家的狗丢了怎么办").needs_human_review
assert ask("给手机换卡要准备什么").needs_human_review
"""
    repo_src = Path(__file__).resolve().parents[2] / "src"
    run = subprocess.run(
        [sys.executable, "-c", code, str(Path(model_dir).resolve())],
        env={
            **os.environ, "PYTHONPATH": str(repo_src), "HF_HUB_OFFLINE": "1",
            "TRANSFORMERS_OFFLINE": "1", "HF_HUB_DISABLE_TELEMETRY": "1",
            "OMP_NUM_THREADS": "1",
        },
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    assert run.returncode == 0, run.stderr


def test_kb_empty_query_is_rejected(kb: ApprovedKnowledgeBase) -> None:
    res = _ask(kb, "   ")
    assert res.needs_human_review is True
    assert res.confidence == 0.0


def test_kb_honours_caller_threshold(kb: ApprovedKnowledgeBase) -> None:
    assert _ask(kb, "驾驶证到期了怎么换证", threshold=0.65).needs_human_review is False
    assert _ask(kb, "驾驶证到期了怎么换证", threshold=0.99).needs_human_review is True


def test_kb_draft_and_long_answer_truncation() -> None:
    docs = [
        KnowledgeDoc(
            doc_id="LONG-1",
            title="长答案测试业务",
            question="长答案测试",
            answer="这是一段很长的答复。" * 200,
            status="approved",
        ),
        KnowledgeDoc(doc_id="DRAFT-1", title="草稿业务", question="草稿", answer="草稿", status="draft"),
    ]
    local = ApprovedKnowledgeBase(docs)
    assert local.doc_count == 1
    res = local.query_approved_kb(
        HallQueryRequest(query_text="长答案测试", timestamp_ms=0), threshold=0.5
    )
    assert len(res.answer_text.encode("utf-8")) <= 1000
    assert len(fit_tts_text("汉" * 1000).encode("utf-8")) <= 1000


# ---- 叫号 ---------------------------------------------------------------


def _make_queue(**kwargs) -> DualSourceQueueService:
    return DualSourceQueueService(allowed_windows={"1", "3"}, **kwargs)


def test_queue_satisfies_port_contract() -> None:
    assert isinstance(_make_queue(), QueueCallPort)


@pytest.mark.parametrize("url", ["file:", "ftp://queue.invalid", "https:///next", "https://queue.invalid:invalid"])
def test_queue_rejects_non_http_or_invalid_address_at_configuration(url) -> None:
    with pytest.raises(ValueError, match="HTTP/HTTPS"):
        _make_queue(api_url=url)


def test_queue_rejects_ticket_with_eleven_digits_and_separators() -> None:
    queue = _make_queue()
    with pytest.raises(QueueValidationError):
        queue.submit_manual_call("199-0000-0000", "3", "staff_01", 1000)
    assert queue.submit_manual_call("A012-3", "3", "staff_01", 1000).ticket_no == "A012-3"


def test_queue_manual_roundtrip() -> None:
    queue = _make_queue()
    record = queue.submit_manual_call("A012", "3", "staff_01", 1_000)
    assert record.source is QueueSource.MANUAL
    assert queue.pending_manual_count() == 1

    called = queue.fetch_next_call()
    assert called is not None and called.ticket_no == "A012"
    assert queue.pending_manual_count() == 0
    assert queue.last_source is QueueSource.MANUAL


def test_queue_rejects_direct_call_for_a_different_registered_window() -> None:
    queue = _make_queue()
    registered = queue.submit_manual_call("A012", "3", "staff_01", 1_000)
    mismatched = registered.model_copy(update={"window_id": "1"})
    with queue.track_attempt(), pytest.raises(QueueValidationError, match="已登记窗口不一致"):
        queue.claim_manual_call(mismatched)

    assert queue.pending_manual_count() == 1
    assert queue.fetch_next_call() is registered


def test_concurrent_fetch_in_shared_attempt_preserves_next_manual_ticket(monkeypatch) -> None:
    queue = _make_queue()
    first = queue.submit_manual_call("A012", "3", "staff_01", 1_000)
    next_ticket = queue.submit_manual_call("A013", "3", "staff_01", 1_001)
    pulling, release = threading.Event(), threading.Event()
    pulls = []

    def fetch_unavailable_api() -> None:
        pulls.append(True)
        pulling.set()
        assert release.wait(5)

    with monkeypatch.context() as patch:
        patch.setattr(queue, "_fetch_from_api", fetch_unavailable_api)
        with ThreadPoolExecutor(max_workers=1) as worker, queue.track_attempt() as attempt:
            pending_fetch = worker.submit(copy_context().run, queue.fetch_next_call)
            try:
                assert pulling.wait(5)
                with pytest.raises(RuntimeError, match="正在取票"):
                    queue.claim_manual_call(next_ticket)
                with pytest.raises(RuntimeError, match="正在取票"):
                    queue.fetch_next_call()
            finally:
                release.set()
            assert pending_fetch.result(timeout=5) is first
            assert len(pulls) == 1
            assert attempt.record is first
            assert queue.pending_manual_count() == 1
            with pytest.raises(RuntimeError, match="已经取得票据"):
                queue.claim_manual_call(next_ticket)
            queue.finish_attempt(attempt, retry_reason=None)

    assert queue.fetch_next_call() is next_ticket


def test_queue_rejects_personal_info_and_unknown_window() -> None:
    queue = _make_queue()
    with pytest.raises(QueueValidationError):
        queue.submit_manual_call("张三", "3", "staff_01", 1_000)
    with pytest.raises(QueueValidationError):
        queue.submit_manual_call("A012", "99", "staff_01", 1_000)
    queue.submit_manual_call("A012", "3", "staff_01", 1_000)
    with pytest.raises(QueueValidationError):
        queue.submit_manual_call("A012", "3", "staff_01", 1_500)


def test_queue_dedup_window_suppresses_repeat_call() -> None:
    queue = _make_queue(dedup_window_ms=30_000)
    queue.submit_manual_call("B007", "1", "staff_02", 1_000)
    assert queue.fetch_next_call() is not None
    with pytest.raises(QueueValidationError, match="近期已叫号"):
        queue.submit_manual_call("B007", "1", "staff_02", 2_000)
    assert queue.fetch_next_call() is None, "同一票号在去重窗口内不得重复播报"


def test_queue_api_unreachable_falls_back_to_manual() -> None:
    queue = _make_queue(api_url="http://127.0.0.1:9/next", timeout_s=0.3)
    queue.submit_manual_call("C033", "1", "staff_03", 5_000)
    called = queue.fetch_next_call()
    assert called is not None and called.ticket_no == "C033"
    assert called.source is QueueSource.MANUAL
    assert "授权叫号接口不可达" in queue.last_error


def test_queue_api_invalid_timestamp_falls_back_to_manual(monkeypatch) -> None:
    from io import BytesIO

    response = BytesIO(b'{"ticket_no":"A100","window_id":"3","timestamp_ms":"bad"}')
    monkeypatch.setattr("hall_service.queue_service._open_queue_endpoint", lambda *_a, **_kw: response)
    queue = _make_queue(api_url="http://127.0.0.1:9000/next")
    queue.submit_manual_call("C033", "1", "staff_03", 5_000)
    called = queue.fetch_next_call()
    assert called is not None and called.source is QueueSource.MANUAL
    assert called.ticket_no == "C033"
    assert "无效时间戳" in queue.last_error


@pytest.mark.parametrize("ticket", [12, True, ["A012"]])
def test_queue_api_rejects_non_string_ticket(monkeypatch, ticket) -> None:
    from io import BytesIO

    payload = json.dumps({"ticketNo": ticket, "windowId": "3"}).encode()
    monkeypatch.setattr(
        "hall_service.queue_service._open_queue_endpoint", lambda *_a, **_kw: BytesIO(payload),
    )
    queue = _make_queue(api_url="http://127.0.0.1:9000/next")
    manual = queue.submit_manual_call("A013", "3", "staff_01", 1000)
    assert queue.fetch_next_call() is manual
    assert "必须是字符串" in queue.last_error


def test_queue_deduplicates_sources_with_different_event_clocks(monkeypatch) -> None:
    from io import BytesIO

    response = BytesIO(b'{"ticket_no":"A100","window_id":"3","timestamp_ms":1000}')
    monkeypatch.setattr("hall_service.queue_service._open_queue_endpoint", lambda *_a, **_kw: response)
    queue = _make_queue(api_url="http://127.0.0.1:9000/next")
    queue.submit_manual_call("A100", "3", "staff_01", 5000000)
    assert queue.fetch_next_call().source is QueueSource.API
    monkeypatch.setattr(
        "hall_service.queue_service._open_queue_endpoint", lambda *_a, **_kw: BytesIO(b"{}")
    )
    assert queue.fetch_next_call() is None


class _QueueHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = json.dumps(
            {"code": 0, "data": {"ticket_no": "A100", "window_id": "3", "timestamp_ms": 1_000}}
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: object) -> None:
        return


def test_queue_api_preferred_over_manual() -> None:
    server = http.server.HTTPServer(("127.0.0.1", 0), _QueueHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        queue = _make_queue(api_url=f"http://127.0.0.1:{port}/next")
        queue.submit_manual_call("M001", "1", "staff_04", 2_000)
        called = queue.fetch_next_call()
        assert called is not None
        assert called.ticket_no == "A100"
        assert called.source is QueueSource.API
        assert queue.pending_manual_count() == 1, "接口命中时人工队列应保留"
    finally:
        server.shutdown()
