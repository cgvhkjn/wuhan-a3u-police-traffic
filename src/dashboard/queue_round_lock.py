"""跨进程的叫号轮次所有权。进程退出时操作系统自动释放文件锁。"""

from __future__ import annotations

import errno
import os
from pathlib import Path
from typing import BinaryIO


def try_lock_round(directory: Path, round_id: str) -> BinaryIO | None:
    directory.mkdir(parents=True, exist_ok=True)
    stream = (directory / round_id).open("a+b")
    try:
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        stream.close()
        if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
            return None
        raise
    return stream


def close_round_lock(stream: BinaryIO, *, completed: bool = False) -> None:
    path = Path(stream.name)
    stream.close()
    if completed:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            # 文件系统清理不影响已经提交的 SQLite 轮次状态。
            pass
