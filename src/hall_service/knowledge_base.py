"""WH-B1 窗口业务辅助办理：审核知识库受控检索（纯本地、可离线运行）。

设计边界（对应 README 合规红线 1 与 docs/architecture/team_worksplit_and_onboarding.md）：

1. **只答有据可依的内容**：仅索引 `status=approved` 的条目，草稿/待审条目永不参与检索，
   避免机器人自行给出未经交警审核的口径。
2. **越界即转人工**：问题命中审批裁量、处罚免除、内部系统、身份核验等越界区域，
   或检索置信度低于阈值时，一律 `needs_human_review=True`，由工作人员办理。
3. **默认纯本地**：默认检索器为纯 Python 实现的 BM25（汉字 bigram + 连续汉字词 +
   拉丁词），不下载任何模型即可运行；如需 `BGE-small-zh + FAISS` 语义召回，
   注入 `embedder` 即切换为混合检索，见 `HybridScorer`。
4. **适配 TTS 上限**：AimDK `PlayTTS` 单次文本 ≤ 1024 字节，答案在出口处按字节截断。
"""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import date
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, field_validator

from contracts.models import HallQueryRequest, HallQueryResult

# AimDK PlayTTS 单次文本上限 1024 字节，预留少量余量给语气词与标点。
TTS_TEXT_LIMIT_BYTES = 1000

# 越界区域：命中即转人工，不进入知识库作答（合规红线 1）。
OUT_OF_SCOPE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "涉及审批裁量",
        re.compile(r"(帮我|给我|能不能|可不可以|可以).{0,12}(免|销|撤|改).{0,8}(处罚|违章|罚款|扣分|记录)"),
    ),
    (
        "涉及审批裁量",
        re.compile(r"(免掉|免了|免于|免除|免罚|撤销|撤掉|消除|抹掉|销掉|走关系|找关系|内部通融)"),
    ),
    (
        "涉及审批裁量",
        re.compile(r"(处罚|违章|罚款|扣分|违法记录).{0,6}(免|销|撤|消|抹|改)"),
    ),
    ("涉及身份核验", re.compile(r"(查一下|查询).{0,10}(车主|身份证|手机号|住址|名下|档案)")),
    (
        "涉及个案资格或审批结果",
        re.compile(r"(能不能|能否|可以|可不可以|会不会|能|给我).{0,8}(过审|审批通过|受理通过|直接批准|通过审核)"),
    ),
    (
        "涉及身份核验",
        re.compile(r"(查|核实|调取|核验).{0,10}(谁的车|个人信息|车主姓名|身份证号|手机号|住址)"),
    ),
    ("涉及内部系统", re.compile(r"(内网|公安网|警务通|数据库|后台密码|账号密码|系统权限|导出数据)")),
    ("涉及行政复议/诉讼", re.compile(r"(行政复议|行政诉讼|申诉|复议|起诉|投诉举报)")),
)

_ASCII_WORD = re.compile(r"[a-z0-9]+")
_CJK_RUN = re.compile(r"[\u4e00-\u9fff]+")
_PUNCT = re.compile(r"[\s\u3000-\u303f\uff00-\uff0f\uff1a-\uff20\uff3b-\uff40\uff5b-\uff65]+")

# 检索字段权重：标题最具区分度，其次问法，标签只做弱提示。
_FIELD_WEIGHTS = {"title": 3.0, "question": 2.0, "tags": 1.0}
_COMBINED_AMBIGUITY_MARGIN = 0.03
_DEFAULT_SEMANTIC_THRESHOLD = 0.70
_DEFAULT_SEMANTIC_MARGIN = 0.06
_request_site: ContextVar[str | None] = ContextVar("hall_knowledge_site", default=None)


@contextmanager
def site_knowledge_scope(site_id: str) -> Iterator[None]:
    """本次检索使用可信调用方已装配的站点，冲突的嵌套作用域不授权任何站点。"""
    current = _request_site.get()
    token = _request_site.set(site_id if site_id.strip() and (current is None or current == site_id) else "")
    try:
        yield
    finally:
        _request_site.reset(token)


class _KnowledgeLoader(yaml.SafeLoader):
    """保留审核日期原始文本，与加引号的日期使用相同校验。"""


_KnowledgeLoader.add_constructor("tag:yaml.org,2002:timestamp", _KnowledgeLoader.construct_scalar)


class KnowledgeDoc(BaseModel):
    """一条经审核的车管业务知识条目。"""

    doc_id: str
    title: str
    question: str = Field(description="标准问法，可写多条，用 ； 或 ｜ 分隔")
    answer: str
    checklist: list[str] = Field(default_factory=list, description="材料一次性告知清单")
    tags: list[str] = Field(default_factory=list)
    window_hint: str = ""
    approved_by: str = ""
    approved_at: str = ""
    status: Literal["approved", "draft", "retired"] = "draft"
    requires_human_review: bool = False
    offline_audio_file: str = ""
    site_ids: list[str] = Field(default_factory=list)

    @field_validator("doc_id", "title", "answer")
    @classmethod
    def _not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("知识条目字段不能为空")
        return value.strip()

    @property
    def question_variants(self) -> list[str]:
        parts = re.split(r"[；;|｜\n]+", self.question)
        return [p.strip() for p in parts if p.strip()]


def normalize_text(text: str) -> str:
    """全角转半角、统一小写、去标点，保证查询与库内文本可比。"""
    folded = unicodedata.normalize("NFKC", text).lower()
    return _PUNCT.sub(" ", folded).strip()


def tokenize(text: str) -> list[str]:
    """汉字 bigram + 连续汉字词 + 拉丁/数字词，无需分词词典即可离线运行。"""
    norm = normalize_text(text)
    tokens: list[str] = []
    for run in _CJK_RUN.findall(norm):
        tokens.append(run)
        if len(run) > 2:
            tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
        if len(run) > 3:
            tokens.extend(run[i : i + 3] for i in range(len(run) - 2))
    tokens.extend(_ASCII_WORD.findall(norm))
    return tokens


class BM25Index:
    """轻量 BM25（字段加权 + 文档长度归一），索引规模为几十到几百条时足够。"""

    def __init__(self, k1: float = 1.5, b: float = 0.75) -> None:
        self.k1 = k1
        self.b = b
        self._doc_terms: dict[str, dict[str, float]] = {}
        self._doc_len: dict[str, float] = {}
        self._df: Counter[str] = Counter()
        self._avgdl = 1.0
        self._n = 0

    @property
    def doc_count(self) -> int:
        return self._n

    def build(self, docs: Iterable[tuple[str, dict[str, str]]]) -> None:
        """`docs` 为 (doc_id, {字段名: 文本}) 序列。"""
        self._doc_terms.clear()
        self._doc_len.clear()
        self._df.clear()
        for doc_id, fields in docs:
            counts: Counter[str] = Counter()
            for field, text in fields.items():
                weight = _FIELD_WEIGHTS.get(field, 1.0)
                for token in tokenize(text):
                    counts[token] += weight
            self._doc_terms[doc_id] = dict(counts)
            self._doc_len[doc_id] = float(sum(counts.values()))
            for token in counts:
                self._df[token] += 1
        self._n = len(self._doc_terms)
        total = sum(self._doc_len.values())
        self._avgdl = (total / self._n) if self._n else 1.0

    def _idf(self, token: str) -> float:
        df = self._df.get(token, 0)
        return math.log(1.0 + (self._n - df + 0.5) / (df + 0.5))

    def score(self, query: str, doc_id: str) -> float:
        """返回 0~1 的覆盖率分数：查询信息量中被该文档覆盖的比例。"""
        terms = dict.fromkeys(tokenize(query))
        if not terms or doc_id not in self._doc_terms:
            return 0.0
        terms_tf = self._doc_terms[doc_id]
        dl = self._doc_len[doc_id]
        denom_norm = self.k1 * (1 - self.b + self.b * dl / (self._avgdl or 1.0))

        total_idf = 0.0
        matched_idf = 0.0
        for term in terms:
            idf = self._idf(term)
            if idf <= 0.0:
                continue
            total_idf += idf
            tf = terms_tf.get(term, 0.0)
            if tf <= 0.0:
                continue
            sat = tf * (self.k1 + 1.0) / (tf + denom_norm)
            matched_idf += idf * min(1.0, sat)
        if total_idf <= 0.0:
            return 0.0
        return matched_idf / total_idf


class HybridScorer:
    """BM25 与可选向量召回的加权融合。

    `embedder` 接收文本返回归一化向量（如 BGE-small-zh），未注入时权重自动归零，
    因此在不具备模型的赛题离线环境里行为退化但稳定。
    """

    def __init__(
        self,
        bm25: BM25Index,
        embedder: Callable[[str], Sequence[float]] | None = None,
        vector_weight: float = 0.3,
        *,
        use_faiss: bool = False,
    ) -> None:
        self._bm25 = bm25
        self._embedder = embedder
        self._vector_weight = min(max(vector_weight, 0.0), 1.0) if embedder else 0.0
        self._doc_vectors: dict[tuple[str, int], list[float]] = {}
        self._faiss = FaissIndex() if use_faiss else None
        self.query_prefix = ""

    def prepare_vectors(self, doc_texts: dict[str, str | Sequence[str]]) -> None:
        if self._embedder is None:
            return
        self._doc_vectors = {
            (doc_id, index): list(self._embedder(text))
            for doc_id, variants in doc_texts.items()
            for index, text in enumerate([variants] if isinstance(variants, str) else variants)
        }
        if self._faiss is not None:
            self._faiss.build(self._doc_vectors)

    def score_all(
        self, query: str, doc_ids: Iterable[str]
    ) -> tuple[dict[str, float], dict[str, float]]:
        """返回词面主导的融合分和独立的语义分。"""
        lexical = {doc_id: self._bm25.score(query, doc_id) for doc_id in doc_ids}
        if self._embedder is None or not self._doc_vectors or self._vector_weight == 0:
            return lexical, {}
        query_vec = list(self._embedder(f"{self.query_prefix}{query}"))
        if self._faiss is not None:
            scores = self._faiss.search(query_vec)
        else:
            scores = {
                key: sum(a * b for a, b in zip(query_vec, vector, strict=True))
                for key, vector in self._doc_vectors.items()
            }
        semantic: dict[str, float] = {}
        for (doc_id, _), score in scores.items():
            cosine = max(0.0, min(1.0, score))
            semantic[doc_id] = max(semantic.get(doc_id, 0.0), cosine)
        for doc_id, score in lexical.items():
            if score > 0:
                lexical[doc_id] = (
                    (1 - self._vector_weight) * score
                    + self._vector_weight * semantic.get(doc_id, 0.0)
                )
        return lexical, semantic


class FaissIndex:
    """本地内存余弦索引。只在显式配置本地模型时加载可选依赖。"""

    def __init__(self) -> None:
        import faiss
        import numpy

        self._faiss = faiss
        self._numpy = numpy
        self._doc_ids: list[tuple[str, int]] = []
        self._index = None

    def build(self, vectors: dict[tuple[str, int], list[float]]) -> None:
        self._doc_ids = list(vectors)
        if not self._doc_ids:
            self._index = None
            return
        matrix = self._numpy.ascontiguousarray(list(vectors.values()), dtype="float32")
        self._faiss.normalize_L2(matrix)
        self._index = self._faiss.IndexFlatIP(matrix.shape[1])
        self._index.add(matrix)

    def search(self, vector: list[float]) -> dict[tuple[str, int], float]:
        if self._index is None:
            return {}
        query = self._numpy.ascontiguousarray([vector], dtype="float32")
        self._faiss.normalize_L2(query)
        scores, positions = self._index.search(query, len(self._doc_ids))
        return {
            self._doc_ids[int(position)]: float(score)
            for score, position in zip(scores[0], positions[0], strict=True)
            if position >= 0
        }


class ApprovedKnowledgeBase:
    """`HallKnowledgePort` 实现：审核知识库受控检索问答。"""

    def __init__(
        self,
        docs: Sequence[KnowledgeDoc],
        *,
        threshold: float = 0.65,
        embedder: Callable[[str], Sequence[float]] | None = None,
        vector_weight: float = 0.3,
        max_matched_docs: int = 3,
        use_faiss: bool = False,
        query_prefix: str = "",
        semantic_threshold: float = _DEFAULT_SEMANTIC_THRESHOLD,
        semantic_margin: float = _DEFAULT_SEMANTIC_MARGIN,
        site_id: str | None = None,
        allow_unscoped: bool = False,
    ) -> None:
        approved = [d for d in docs if d.status == "approved"]
        duplicate_ids = sorted(doc_id for doc_id, count in Counter(d.doc_id for d in docs).items() if count > 1)
        if duplicate_ids:
            raise ValueError("知识库条目 ID 重复：" + "、".join(duplicate_ids))
        self._docs = {d.doc_id: d for d in approved}
        self._site_id = site_id
        self._allow_unscoped = allow_unscoped
        self._threshold_default = threshold
        self._semantic_threshold = semantic_threshold
        self._semantic_margin = semantic_margin
        self._max_matched = max_matched_docs
        self._skipped = len(docs) - len(approved)

        self._index = BM25Index()
        self._index.build(
            (d.doc_id, {"title": d.title, "question": d.question, "tags": " ".join(d.tags)})
            for d in approved
        )
        self._scorer = HybridScorer(
            self._index, embedder=embedder, vector_weight=vector_weight, use_faiss=use_faiss
        )
        self._scorer.query_prefix = query_prefix
        if embedder is not None:
            self._scorer.prepare_vectors({
                d.doc_id: list(dict.fromkeys([d.title, *d.question_variants]))
                for d in approved
            })

    # ---- 构造 -------------------------------------------------------------

    @classmethod
    def from_yaml_file(
        cls, path: str | Path, *, allow_demo: bool = False, **kwargs: object
    ) -> ApprovedKnowledgeBase:
        return cls(cls._read_yaml(Path(path), allow_demo), allow_unscoped=allow_demo, **kwargs)  # type: ignore[arg-type]

    @classmethod
    def from_yaml_dir(
        cls, path: str | Path, *, allow_demo: bool = False, **kwargs: object
    ) -> ApprovedKnowledgeBase:
        docs: list[KnowledgeDoc] = []
        files = sorted(Path(path).glob("*.y*ml"))
        if not files:
            raise FileNotFoundError(f"未在 {path} 找到知识库 YAML 文件")
        for file in files:
            docs.extend(cls._read_yaml(file, allow_demo))
        return cls(docs, allow_unscoped=allow_demo, **kwargs)  # type: ignore[arg-type]

    @staticmethod
    def _read_yaml(path: Path, allow_demo: bool) -> list[KnowledgeDoc]:
        data = yaml.load(path.read_text(encoding="utf-8"), Loader=_KnowledgeLoader) or {}
        if isinstance(data, dict):
            if "demo_only" in data and type(data["demo_only"]) is not bool:
                raise ValueError(f"知识库 demo_only 必须为布尔值：{path.name}")
            if data.get("demo_only") and not allow_demo:
                return []
            if "entries" in data and "documents" not in data:
                raise ValueError(f"知识库须使用 documents 键：{path.name}")
        raw_docs = data.get("documents", []) if isinstance(data, dict) else data
        if not isinstance(raw_docs, list):
            raise ValueError(f"知识库 documents 必须为列表：{path.name}")
        documents = [KnowledgeDoc.model_validate(item) for item in raw_docs]
        if allow_demo:
            return documents
        return [
            doc.model_copy(update={"status": "draft"})
            if doc.status == "approved" and not _has_review_record(doc) else doc
            for doc in documents
        ]

    # ---- 只读属性 ---------------------------------------------------------

    @property
    def site_id(self) -> str | None:
        return self._site_id

    @property
    def is_demo_only(self) -> bool:
        return self._allow_unscoped

    @property
    def has_formal_review_proof(self) -> bool:
        return not self.is_demo_only and any(
            doc.site_ids and _has_review_record(doc) for doc in self._docs.values()
        )

    @property
    def doc_count(self) -> int:
        return len(self._site_docs())

    @property
    def skipped_count(self) -> int:
        """未通过审核（draft/retired）而未建索引的条目数，用于看板自检提示。"""
        return self._skipped

    def health_check(self) -> bool:
        if self._site_id is None and _request_site.get() is None:
            return bool(self._docs)
        return self.doc_count > 0

    def site_doc_count(self, site_id: str) -> int:
        """显式按站点统计可用已审核条目数（对齐 HallKnowledgeSiteCountPort，C01）。"""
        return self.formal_doc_count_for_site(site_id)

    def formal_doc_count_for_site(self, site_id: str) -> int:
        """按本站检索范围核验正式审核记录，为硬件准入提供证据。"""
        if self.is_demo_only or not site_id or site_id.strip() != site_id:
            return 0
        with site_knowledge_scope(site_id):
            return sum(_has_review_record(doc) for doc in self._site_docs().values())

    def site_health_check(self, site_id: str) -> bool:
        """显式按站点校验正式知识库可用性（C01）。"""
        return self.site_doc_count(site_id) > 0

    def supports_site(self, site_id: str) -> bool:
        """供可信装配方检查本站是否存在可用的审核条目。"""
        with site_knowledge_scope(site_id):
            return self.health_check()

    def has_approved_doc_for_site(self, site_id: str, doc_id: str) -> bool:
        """核验返回的文档标识属于当前可信检索作用域。"""
        with site_knowledge_scope(site_id):
            return doc_id in self._site_docs()

    def query_approved_kb_for_site(
        self, req: HallQueryRequest, threshold: float | None, *, site_id: str,
    ) -> HallQueryResult:
        """供编排器直接调用，由编排器配置提供站点，禁止使用问句推断站点。"""
        with site_knowledge_scope(site_id):
            return self.query_approved_kb(req, threshold)

    # ---- 检索 -------------------------------------------------------------

    def query_approved_kb(self, req: HallQueryRequest, threshold: float | None) -> HallQueryResult:
        """按契约返回问答结果；阈值取站点配置 `fallback_threshold`。"""
        query = req.query_text.strip()
        if not query:
            return self._fallback("问题为空，请重新描述需要办理的业务", confidence=0.0)

        for reason, pattern in OUT_OF_SCOPE_PATTERNS:
            if pattern.search(normalize_text(query).replace(" ", "")):
                return self._fallback(f"{reason}，超出审核知识库答复范围", confidence=0.0)

        docs = self._site_docs()
        if not docs:
            return self._fallback("当前站点没有可用的已审核知识条目", confidence=0.0)

        combined, semantic = self._scorer.score_all(query, docs)
        scored = sorted(
            ((self._with_title_bonus(query, doc_id, score), doc_id)
             for doc_id, score in combined.items()),
            reverse=True,
        )
        best_rank, best_id = scored[0]
        best_score = min(1.0, best_rank)
        runner_up = scored[1][0] if len(scored) > 1 else 0.0
        ambiguous = runner_up > 0.0 and best_rank - runner_up <= _COMBINED_AMBIGUITY_MARGIN
        matched = [doc_id for score, doc_id in scored if score >= 0.30][: self._max_matched]
        caller_threshold = self._threshold_default if threshold is None else float(threshold)
        effective_threshold = max(0.0, min(1.0, caller_threshold))

        if best_score < effective_threshold or best_score <= 0.0:
            eligible_scores = {doc_id: score for doc_id, score in semantic.items() if doc_id in docs}
            semantic_match = self._clear_semantic_match(eligible_scores, effective_threshold)
            if semantic_match is not None:
                best_score, best_id = semantic_match
                matched = [best_id]
                # 语义路径已按同一打分尺度比较第一和第二候选。
                ambiguous = False

        confidence = round(best_score, 4)
        if best_score < effective_threshold or best_score <= 0.0:
            return self._fallback(
                "未在审核知识库中检索到足够匹配的口径",
                confidence=confidence,
                matched=matched,
            )
        if ambiguous:
            return self._fallback(
                "问题同时指向多项业务，需工作人员确认具体事项",
                confidence=confidence,
                matched=matched,
            )
        doc = docs[best_id]
        if doc.requires_human_review:
            return self._fallback(
                "该事项须由工作人员核验后办理",
                confidence=confidence,
                matched=matched,
                checklist=doc.checklist,
            )

        result_kwargs: dict[str, object] = {
            "answer_text": self._compose_answer(doc),
            "confidence": confidence,
            "matched_doc_ids": matched or [doc.doc_id],
            "selected_doc_id": best_id,
            "checklist_items": list(doc.checklist),
            "needs_human_review": False,
            "fallback_reason": "",
            "offline_audio_file": doc.offline_audio_file.strip(),
        }
        if "site_id" in HallQueryResult.model_fields:
            result_kwargs["site_id"] = self._resolved_doc_site(doc)
        return HallQueryResult(**result_kwargs)  # type: ignore[arg-type]

    # ---- 内部工具 ---------------------------------------------------------

    def _resolved_doc_site(self, doc: KnowledgeDoc) -> str:
        """为真实命中的本站条目返回可信来源站点，绝不用请求站点掩盖错站（C06）。"""
        requested_site = _request_site.get()
        if requested_site == "":
            return ""
        active_site = self._site_id if requested_site is None else requested_site
        if active_site:
            if (
                active_site in doc.site_ids
                or "*" in doc.site_ids
                or (not doc.site_ids and self._allow_unscoped)
            ):
                return active_site
            return ""
        specific_sites = [s.strip() for s in doc.site_ids if s and s.strip() and s.strip() != "*"]
        if len(specific_sites) == 1:
            return specific_sites[0]
        return ""

    def _site_docs(self) -> dict[str, KnowledgeDoc]:
        requested_site = _request_site.get()
        if requested_site == "":
            return {}
        site = self._site_id if requested_site is None else requested_site
        if self._site_id is not None and site != self._site_id:
            return {}
        formal_only = self.has_formal_review_proof
        return {
            doc_id: doc for doc_id, doc in self._docs.items()
            if (not formal_only or _has_review_record(doc)) and (
                "*" in doc.site_ids
                or (site is not None and site in doc.site_ids)
                or (not doc.site_ids and (site is None or self._allow_unscoped))
            )
        }

    def _clear_semantic_match(
        self, scores: dict[str, float], effective_threshold: float
    ) -> tuple[float, str] | None:
        ranked = sorted(
            ((score, doc_id) for doc_id, score in scores.items()), reverse=True
        )
        if not ranked:
            return None
        best_score, _ = ranked[0]
        next_score = ranked[1][0] if len(ranked) > 1 else 0.0
        if (
            best_score >= max(self._semantic_threshold, effective_threshold)
            and best_score - next_score >= self._semantic_margin
        ):
            return ranked[0]
        return None

    def _with_title_bonus(self, query: str, doc_id: str, score: float) -> float:
        """业务名称被完整命中时给一点加成，避免长问句稀释短标题的精确匹配。"""
        title = normalize_text(self._docs[doc_id].title).replace(" ", "")
        cond = normalize_text(query).replace(" ", "")
        if title and (title in cond or (len(cond) >= 3 and cond in title)):
            return score + 0.12
        return score

    def _compose_answer(self, doc: KnowledgeDoc) -> str:
        parts = [doc.answer]
        if doc.checklist:
            parts.append("需携带：" + "、".join(doc.checklist) + "。")
        if doc.window_hint:
            parts.append(doc.window_hint)
        return fit_tts_text("".join(parts))

    def _fallback(
        self,
        reason: str,
        *,
        confidence: float,
        matched: list[str] | None = None,
        checklist: list[str] | None = None,
    ) -> HallQueryResult:
        return HallQueryResult(
            answer_text=fit_tts_text("该事项需要工作人员为您确认后办理，请稍候。"),
            confidence=confidence,
            matched_doc_ids=matched or [],
            checklist_items=list(checklist or []),
            needs_human_review=True,
            fallback_reason=reason,
        )


def fit_tts_text(text: str, limit_bytes: int = TTS_TEXT_LIMIT_BYTES) -> str:
    """按 UTF-8 字节数截断，保证不越过 AimDK `PlayTTS` 的 1024 字节上限。"""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit_bytes:
        return text
    if limit_bytes < 3:
        return encoded[: max(0, limit_bytes)].decode("utf-8", errors="ignore")
    # 预留句号（3 字节）的位置，避免截断后追加标点反而越过上限。
    truncated = encoded[: max(0, limit_bytes - 3)].decode("utf-8", errors="ignore")
    return truncated.rstrip("、，。； ") + "。"


def load_default_knowledge_base(
    data_dir: str | Path | None = None,
    *,
    allow_demo: bool | None = None,
    model_dir: str | Path | None = None,
    site_id: str | None = None,
) -> ApprovedKnowledgeBase:
    """显式启用演示数据；既有无参装配保留包内演示库行为。"""
    root = Path(data_dir) if data_dir else Path(__file__).parent / "data"
    if allow_demo is None:
        allow_demo = data_dir is None
    if model_dir is None:
        return ApprovedKnowledgeBase.from_yaml_dir(root, allow_demo=allow_demo, site_id=site_id)
    path = Path(model_dir).resolve()
    if not path.is_dir():
        raise FileNotFoundError(f"未找到本地 BGE 模型目录：{path}")
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer(
        str(path), device="cpu", local_files_only=True, trust_remote_code=False,
        model_kwargs={"use_safetensors": True},
    )

    def embed(text: str) -> Sequence[float]:
        return model.encode(text, normalize_embeddings=True).tolist()

    return ApprovedKnowledgeBase.from_yaml_dir(
        root, allow_demo=allow_demo, site_id=site_id, embedder=embed, use_faiss=True,
    )


def _has_review_record(doc: KnowledgeDoc) -> bool:
    reviewer = doc.approved_by.strip()
    if not reviewer or re.search(r"示例|(?:待|未).{0,12}审|待确认|TBD|TODO|PLACEHOLDER", reviewer, re.IGNORECASE):
        return False
    try:
        reviewed_on = date.fromisoformat(doc.approved_at)
    except ValueError:
        return False
    return reviewed_on.isoformat() == doc.approved_at and reviewed_on <= date.today()
