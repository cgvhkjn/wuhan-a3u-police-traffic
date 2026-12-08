"""隔离测试与模拟信号灯状态源适配器（实现 SignalSourcePort）。

合规红线：
- 仅允许对接本地模拟器或安全隔离区的模拟/测试信号灯服务，严禁接入真实道路信号控制系统；
- 当测试信号源不可达或返回未知/非法灯态时，返回 `is_valid=False` 与 `LampPhase.UNKNOWN`，
  由编排层立即中止引导并等待人工确认恢复，绝不臆测灯态。
"""

from __future__ import annotations

import ipaddress
import threading
import time
from typing import Callable
from urllib.parse import urlparse

from contracts.models import LampPhase, SignalLampState
from .rpc_client import AimDKRpcClient


def _default_now_ms() -> int:
    return int(time.time() * 1000)


class MockSignalSourceAdapter:
    """本地可编程模拟信号灯状态源（支持手动切换与自动相位轮转）。"""

    def __init__(
        self,
        initial_phase: LampPhase = LampPhase.RED,
        cycle_schedule: list[tuple[LampPhase, float]] | None = None,
        now_ms_fn: Callable[[], int] | None = None,
        source: str = "mock",
    ) -> None:
        """初始化模拟信号灯源。

        Args:
            initial_phase: 静态模式下的初始灯态。
            cycle_schedule: 可选自动轮转相位表，格式为 [(LampPhase, 持续秒数), ...]。
            now_ms_fn: 可选当前毫秒时间戳函数，便于测试精确控制 TTL 边界。
            source: 状态来源标识，默认 "mock"。
        """
        self._now_ms = now_ms_fn or _default_now_ms
        self._source = source
        self._lock = threading.Lock()
        self._phase = initial_phase
        self._is_valid = True
        self._manual_timestamp_ms: int | None = None
        self._cycle_schedule: list[tuple[LampPhase, int]] = []
        self._cycle_total_ms = 0
        self._cycle_start_ms = self._now_ms()

        if cycle_schedule:
            for phase, sec in cycle_schedule:
                dur_ms = int(round(sec * 1000))
                if dur_ms <= 0:
                    raise ValueError("模拟信号灯相位持续时间必须大于 0")
                self._cycle_schedule.append((phase, dur_ms))
            self._cycle_total_ms = sum(d for _, d in self._cycle_schedule)

    def set_phase(
        self,
        phase: LampPhase,
        timestamp_ms: int | None = None,
        is_valid: bool = True,
    ) -> None:
        """手动设置当前模拟灯态（支持传入历史 timestamp_ms 以测试过期故障注入）。"""
        with self._lock:
            self._phase = phase
            self._is_valid = bool(is_valid)
            self._manual_timestamp_ms = timestamp_ms

    def clear_manual_timestamp(self) -> None:
        """恢复每次查询实时生成当前时间戳。"""
        with self._lock:
            self._manual_timestamp_ms = None

    def get_latest_lamp_state(self) -> SignalLampState:
        """返回最新模拟信号灯状态。"""
        now_ms = self._now_ms()
        with self._lock:
            if self._cycle_schedule and self._manual_timestamp_ms is None:
                elapsed = max(0, now_ms - self._cycle_start_ms) % self._cycle_total_ms
                cursor = 0
                current_phase = self._cycle_schedule[0][0]
                for phase, dur_ms in self._cycle_schedule:
                    cursor += dur_ms
                    if elapsed < cursor:
                        current_phase = phase
                        break
                return SignalLampState(
                    phase=current_phase,
                    timestamp_ms=now_ms,
                    source=self._source,
                    is_valid=self._is_valid,
                )

            ts = self._manual_timestamp_ms if self._manual_timestamp_ms is not None else now_ms
            return SignalLampState(
                phase=self._phase,
                timestamp_ms=ts,
                source=self._source,
                is_valid=self._is_valid,
            )


class HttpTestSignalSourceAdapter:
    """局域网隔离测试信号灯 HTTP 状态源（严禁接入公网或真实交管信控系统）。"""

    def __init__(
        self,
        endpoint_url: str,
        rpc_client: AimDKRpcClient | None = None,
        now_ms_fn: Callable[[], int] | None = None,
        allow_non_private_host: bool = False,
        source: str = "test_api",
    ) -> None:
        """初始化测试信号灯 HTTP 适配器。

        Args:
            endpoint_url: 局域网测试信号灯 GET 接口地址（返回 JSON 含 phase / timestamp_ms）。
            rpc_client: 同步 HTTP 客户端。
            now_ms_fn: 当前毫秒时钟函数。
            allow_non_private_host: 默认仅允许本地回环或私有局域网主机，防止误接公网真实系统。
            source: 状态来源标识。
        """
        self._validate_test_endpoint(endpoint_url, allow_non_private_host)
        self._endpoint_url = endpoint_url
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.0)
        self._now_ms = now_ms_fn or _default_now_ms
        self._source = source

    def get_latest_lamp_state(self) -> SignalLampState:
        """从测试信号灯服务拉取最新灯态，异常时安全降级为 UNKNOWN / is_valid=False。"""
        now_ms = self._now_ms()
        resp = self._client.get_json(self._endpoint_url)
        if not resp.ok or not resp.data:
            return SignalLampState(
                phase=LampPhase.UNKNOWN,
                timestamp_ms=now_ms,
                source=f"{self._source}_unreachable",
                is_valid=False,
            )

        raw_phase = str(resp.data.get("phase", "UNKNOWN")).strip().upper()
        phase = self._parse_phase(raw_phase)
        raw_ts = resp.data.get("timestamp_ms", now_ms)
        try:
            timestamp_ms = int(raw_ts)
        except (TypeError, ValueError):
            timestamp_ms = now_ms

        is_valid = bool(resp.data.get("is_valid", True)) and phase != LampPhase.UNKNOWN
        return SignalLampState(
            phase=phase,
            timestamp_ms=timestamp_ms,
            source=str(resp.data.get("source") or self._source),
            is_valid=is_valid,
        )

    @staticmethod
    def _parse_phase(raw_phase: str) -> LampPhase:
        for member in LampPhase:
            if member.value == raw_phase:
                return member
        return LampPhase.UNKNOWN

    @staticmethod
    def _validate_test_endpoint(url: str, allow_non_private_host: bool) -> None:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"非法测试信号灯地址: {url!r}")
        if allow_non_private_host:
            return

        host = parsed.hostname.lower()
        if host in ("localhost", "127.0.0.1", "::1") or host.endswith(".local"):
            return
        try:
            ip = ipaddress.ip_address(host)
            if ip.is_private or ip.is_loopback or ip.is_link_local:
                return
        except ValueError:
            pass
        raise ValueError(
            f"合规红线拦截：测试信号灯地址必须位于本地或局域网私有网段，收到 {url!r}"
        )
