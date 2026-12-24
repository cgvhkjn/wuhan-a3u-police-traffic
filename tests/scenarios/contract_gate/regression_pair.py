"""并列生成原联合快照和配套测试快照，不改变常规门禁的来源及判定。"""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from .snapshot import QA_PATHS, SnapshotContext, Source, _validate_path, git_info, prepare_snapshot

_TEST_DIRS = ("tests/unit", "tests/fault_injection")
Tree = dict[str, tuple[str, str]]


def _tree(repo: Path, sha: str) -> Tree:
    raw = subprocess.check_output(["git", "ls-tree", "-rz", sha, "--", *_TEST_DIRS], cwd=repo)
    tree = {}
    for entry in raw.decode("utf-8").split("\0"):
        if entry:
            meta, path = entry.split("\t", 1)
            mode, _, oid = meta.split()
            tree[path] = (mode, oid)
    return tree


def _blob(repo: Path, oid: str) -> bytes:
    return subprocess.check_output(["git", "cat-file", "blob", oid], cwd=repo)


def _changes(main: Tree, ancestor: Tree, topic: Tree) -> dict[str, str]:
    """只取该 PR 实际修改的测试。落后于 main 的目录不能反向覆盖新文件。"""
    changes = {}
    for path in sorted(ancestor.keys() | topic.keys()):
        current, old, new = main.get(path), ancestor.get(path), topic.get(path)
        if new == old:
            continue
        _validate_path(path)
        folder, _, name = path.rpartition("/")
        if folder not in _TEST_DIRS or not name.startswith("test_") or not name.endswith(".py"):
            raise ValueError(f"超出配套测试范围，须人工核对 {path}")
        if new is None or new[0] not in ("100644", "100755"):
            raise ValueError(f"禁止删除测试或引入非常规文件 {path}")
        if current == new:
            continue
        if current != old:
            raise ValueError(f"基线和 PR 共同修改了 {path}")
        changes[path] = new[1]
    return changes


def _plan(repo: Path, sources: tuple[Source, ...]) -> list[tuple[Source, dict[str, str]]]:
    base = sources[0].sha
    main = _tree(repo, base)
    seen = {p.casefold(): p for p in main}
    claimed = set()
    plan = []
    for source in sources[1:]:
        if source.paths == QA_PATHS:
            continue
        ancestor = git_info(repo, "merge-base", "--all", base, source.sha)
        if len(ancestor.splitlines()) != 1:
            raise ValueError(f"无法唯一确定共同基线 {source.ref}")
        old = main if ancestor == base else _tree(repo, ancestor)
        changes = _changes(main, old, _tree(repo, source.sha))
        for path in changes:
            key = path.casefold()
            if key in claimed or seen.get(key, path) != path:
                raise ValueError(f"配套测试路径冲突 {path}")
            claimed.add(key)
        if changes:
            plan.append((Source(source.ref, source.sha, tuple(changes)), changes))
    return plan


@contextmanager
def prepare_regression_pair(
    repo_dir: Path, *, qa_ref: str, base_ref: str = "origin/main"
) -> Iterator[tuple[SnapshotContext, SnapshotContext]]:
    """仅输出两个独立临时目录。调用方分别执行相同命令并保留两套结果。"""
    with (
        prepare_snapshot(repo_dir, mode="joint-prs", base_ref=base_ref, qa_ref=qa_ref) as baseline,
        tempfile.TemporaryDirectory(prefix="a3u_paired_") as tmp,
    ):
        plan = _plan(repo_dir, baseline.sources)
        dest = Path(tmp).resolve()
        shutil.copytree(baseline.root, dest, dirs_exist_ok=True)
        for _, changes in plan:
            for path, oid in changes.items():
                target = dest / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(_blob(repo_dir, oid))
        sources = baseline.sources + tuple(source for source, _ in plan)
        yield baseline, SnapshotContext(dest, baseline.label + " [配套测试]", sources)
