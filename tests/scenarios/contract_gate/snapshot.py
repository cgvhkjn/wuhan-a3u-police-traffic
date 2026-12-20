"""只读快照提取器：支持本地工作树、单一 Git 引用、以及四方待合入 PR 内存沙箱合并。"""

from __future__ import annotations

import shutil
import subprocess
import tarfile
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

# 默认四方待合入 PR 覆盖映射（按 docs/architecture/team_worksplit_and_onboarding.md 目录所有权隔离）
DEFAULT_PR_OVERLAYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("origin/fix/perception-site-source-binding", ("src/perception",)),
    ("origin/codex/hall-dashboard-review", ("src/hall_service", "src/dashboard")),
    ("origin/feat/orchestrator-core", ("src/contracts", "src/orchestrator", "docs/architecture")),
    ("origin/fix/a3u-audio-safety-hardening", ("src/adapters",)),
)


@dataclass(frozen=True)
class SnapshotContext:
    root: Path
    label: str


def _git_short_sha(repo_dir: Path, ref: str) -> str:
    res = subprocess.run(
        ["git", "rev-parse", "--short", ref],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def _export_git_paths(repo_dir: Path, ref: str, dest: Path, paths: tuple[str, ...] = ()) -> None:
    with tempfile.NamedTemporaryFile(suffix=".tar", delete=False) as tmp:
        tar_path = Path(tmp.name)
    try:
        for rel in paths:
            target = dest / rel
            if target.exists():
                if target.is_dir():
                    shutil.rmtree(target)
                else:
                    target.unlink()
        cmd = ["git", "archive", "--format=tar", "-o", str(tar_path), ref, *paths]
        subprocess.run(cmd, cwd=str(repo_dir), capture_output=True, text=True, check=True)
        with tarfile.open(tar_path, "r") as archive:
            archive.extractall(path=dest, filter="data")
    finally:
        tar_path.unlink(missing_ok=True)


def parse_overlay_spec(spec: str) -> tuple[str, tuple[str, ...]]:
    """解析形如 'origin/feat/orchestrator-core:src/contracts,src/orchestrator' 的覆盖规则。"""
    if ":" not in spec:
        raise ValueError(f"无效的 --overlay 格式: {spec!r}（期望 <git_ref>:<dir1>,<dir2>）")
    ref, raw_paths = spec.split(":", 1)
    paths = tuple(p.strip() for p in raw_paths.split(",") if p.strip())
    if not ref.strip() or not paths:
        raise ValueError(f"无效的 --overlay 格式: {spec!r}")
    return ref.strip(), paths


@contextmanager
def prepare_snapshot(
    repo_dir: Path,
    *,
    mode: str = "worktree",
    base_ref: str = "origin/main",
    overlays: tuple[tuple[str, tuple[str, ...]], ...] = (),
) -> Iterator[SnapshotContext]:
    """生成只读待检目录上下文；git-ref 与 joint-prs 模式在临时目录执行，绝不触碰本地工作区。"""
    resolved_repo = repo_dir.resolve()
    if mode == "worktree":
        if not (resolved_repo / "src" / "contracts").is_dir():
            raise FileNotFoundError(f"未在 {resolved_repo} 下找到 src/contracts 目录")
        yield SnapshotContext(root=resolved_repo, label=f"worktree:{resolved_repo}")
        return

    if not (resolved_repo / ".git").exists():
        raise FileNotFoundError(f"{resolved_repo} 不是有效的 Git 仓库或工作树")

    with tempfile.TemporaryDirectory(prefix="a3u_contract_gate_") as tmp_dir:
        dest = Path(tmp_dir)
        base_sha = _git_short_sha(resolved_repo, base_ref)
        _export_git_paths(resolved_repo, base_ref, dest)

        if mode == "git-ref":
            yield SnapshotContext(root=dest, label=f"{base_ref}@{base_sha}")
            return

        active_overlays = overlays or DEFAULT_PR_OVERLAYS
        parts = [f"{base_ref}@{base_sha}"]
        for ref, paths in active_overlays:
            sha = _git_short_sha(resolved_repo, ref)
            _export_git_paths(resolved_repo, ref, dest, paths)
            short_ref = ref.removeprefix("origin/")
            parts.append(f"{short_ref}@{sha}")

        yield SnapshotContext(root=dest, label=" + ".join(parts))
