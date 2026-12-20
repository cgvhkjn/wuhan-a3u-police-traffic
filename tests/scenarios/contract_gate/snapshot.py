"""只读快照提取器：支持本地工作树、单一 Git 引用、以及四方待合入 PR 内存沙箱合并。"""

from __future__ import annotations

import re
import shutil
import subprocess
import tarfile
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath

# 默认四方待合入 PR 覆盖映射（按 docs/architecture/team_worksplit_and_onboarding.md 目录所有权隔离）
DEFAULT_PR_OVERLAYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("origin/fix/perception-site-source-binding", ("src/perception",)),
    ("origin/codex/hall-dashboard-review", ("src/hall_service", "src/dashboard")),
    ("origin/feat/orchestrator-core", ("src/contracts", "src/orchestrator", "docs/architecture")),
    ("origin/fix/a3u-audio-safety-hardening", ("src/adapters",)),
)


QA_PATHS = ("configs/sites", "tests/scenarios", "tests/soak", "docs/acceptance")


@dataclass(frozen=True)
class Source:
    ref: str
    sha: str
    paths: tuple[str, ...] = ()


@dataclass(frozen=True)
class SnapshotContext:
    root: Path
    label: str
    sources: tuple[Source, ...] = ()


def git_info(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "--no-optional-locks", *args],
        cwd=repo,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=True,
    ).stdout.strip()


def _resolve(repo: Path, ref: str) -> str:
    if not ref or ref.startswith("-") or any(c.isspace() for c in ref):
        raise ValueError(f"无效 Git 引用 {ref!r}")
    return git_info(repo, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")


def _validate_path(rel: str) -> None:
    for part in rel.split("/"):
        if (
            not re.fullmatch(r"[\w.-]+", part)
            or part.endswith(".")
            or part.lower() == ".git"
            or PureWindowsPath(part).is_reserved()
        ):
            raise ValueError(f"不安全的覆盖目录 {rel!r}")


def _export(repo: Path, source: Source, dest: Path, omit: tuple[str, ...] = ()) -> None:
    """跳过待替换的基线目录，只创建普通文件，不删除或跟随链接。"""
    seen = set()
    with tempfile.TemporaryFile() as stream:
        subprocess.run(
            [
                "git",
                "--literal-pathspecs",
                "archive",
                "--format=tar",
                source.sha,
                "--",
                *source.paths,
            ],
            cwd=repo,
            stdout=stream,
            stderr=subprocess.PIPE,
            check=True,
        )
        stream.seek(0)
        with tarfile.open(fileobj=stream, mode="r:") as archive:
            for member in archive:
                if member.isdir():
                    continue
                name = member.name
                target = dest / name
                if (
                    not member.isfile()
                    or "\\" in name
                    or ":" in name
                    or ".." in name.split("/")
                    or not target.resolve().is_relative_to(dest)
                ):
                    raise ValueError(f"快照包含链接或非法文件 {name!r}")
                if any(name.startswith(p + "/") for p in omit):
                    continue
                if source.paths:
                    parent = next((p for p in source.paths if name.startswith(p + "/")), None)
                    if parent is None:
                        raise ValueError(f"覆盖项必须为指定目录内文件 {name!r}")
                    seen.add(parent)
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as data, target.open("xb") as out:
                    shutil.copyfileobj(data, out)
    if seen != set(source.paths):
        raise ValueError(f"覆盖目录为空或缺失 {set(source.paths) - seen}")


def parse_overlay_spec(spec: str) -> tuple[str, tuple[str, ...]]:
    ref, _, raw = spec.partition(":")
    paths = tuple(p.strip() for p in raw.split(","))
    if not ref.strip() or not raw:
        raise ValueError(f"无效的 --overlay 格式 {spec!r}")
    for path in paths:
        _validate_path(path)
    return ref.strip(), paths


@contextmanager
def prepare_snapshot(
    repo_dir: Path,
    *,
    mode: str = "worktree",
    base_ref: str = "origin/main",
    overlays: tuple[tuple[str, tuple[str, ...]], ...] = (),
    qa_ref: str | None = None,
) -> Iterator[SnapshotContext]:
    repo = repo_dir.resolve()
    if mode not in ("worktree", "git-ref", "joint-prs"):
        raise ValueError(f"未知模式 {mode}")
    if mode != "joint-prs" and (overlays or qa_ref is not None):
        raise ValueError("只有 --joint-prs 支持覆盖目录或 --qa-ref")
    if mode == "worktree":
        if not (repo / "src" / "contracts").is_dir():
            raise FileNotFoundError(f"未在 {repo} 下找到 src/contracts 目录")
        sources = ()
        if (repo / ".git").exists():
            dirty = bool(git_info(repo, "status", "--porcelain"))
            sources = (Source("HEAD+dirty" if dirty else "HEAD", _resolve(repo, "HEAD")),)
        yield SnapshotContext(repo, f"worktree:{repo}", sources)
        return
    if not (repo / ".git").exists():
        raise FileNotFoundError(f"{repo} 不是有效的 Git 仓库或工作树")

    active = (overlays or DEFAULT_PR_OVERLAYS) if mode == "joint-prs" else ()
    if qa_ref is not None:
        active += ((qa_ref, QA_PATHS),)
    paths = []
    for _, group in active:
        if not group:
            raise ValueError("空覆盖目录组")
        for path in group:
            _validate_path(path)
            for prev in paths:
                a, b = path.casefold() + "/", prev.casefold() + "/"
                if a.startswith(b) or b.startswith(a):
                    raise ValueError(f"覆盖目录冲突 {prev} 与 {path}")
            paths.append(path)

    # 在首次导出前固定所有引用。重复使用同一 ref 时也只解析一次。
    plan = ((base_ref, ()), *active)
    pinned = {ref: _resolve(repo, ref) for ref in dict.fromkeys(r for r, _ in plan)}
    sources = tuple(Source(ref, pinned[ref], group) for ref, group in plan)
    with tempfile.TemporaryDirectory(prefix="a3u_contract_gate_") as tmp:
        dest = Path(tmp).resolve()
        _export(repo, sources[0], dest, tuple(paths))
        for source in sources[1:]:
            _export(repo, source, dest)
        label = " + ".join(f"{s.ref}@{s.sha[:12]}" for s in sources)
        yield SnapshotContext(dest, label, sources)
