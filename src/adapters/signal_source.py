"""隔离测试与模拟信号灯状态源适配器（实现 SignalSourcePort）。

合规红线：
- 仅允许对接本地模拟器或安全隔离区的模拟/测试信号灯服务，严禁接入真实道路信号控制系统；
- 隔离网段校验为硬约束（无后门开关），仅允许 RFC1918 私有网段、回环地址及合法 .local 域名，
  显式拒绝公网地址、IPv4-mapped IPv6 公网地址、0.0.0.0 与 169.254.x.x 链路本地地址；
- 响应缺失/损坏 timestamp_ms、返回非严格布尔 is_valid 或 ANY 等非具体灯态时，
  一律返回 `LampPhase.UNKNOWN` 与 `is_valid=False`，绝不静默填充当前时间架空 TTL 熔断。
"""

from __future__ import annotations

import ipaddress
import re
import threading
import time
from typing import Callable
from urllib.parse import urlparse

from contracts.models import LampPhase, SignalLampState
from .rpc_client import AimDKRpcClient

_VALID_ACTIVE_PHASES = frozenset({LampPhase.RED, LampPhase.GREEN, LampPhase.YELLOW})
_RFC1918_NETWORKS = (
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.168.0.0/16"),
)
_STRICT_MDNS_LOCAL_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.local$"
)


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
        self._version: int = 0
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
            self._version += 1

    def clear_manual_timestamp(self) -> None:
        """恢复每次查询实时生成当前时间戳。"""
        with self._lock:
            self._manual_timestamp_ms = None
            self._version += 1

    def get_signal_state_version(self) -> int:
        """与手动灯态更新共用同一把锁，同毫秒内的重复写入也可识别。"""
        with self._lock:
            return self._version

    def get_latest_lamp_state(self) -> SignalLampState:
        """返回最新模拟信号灯状态。"""
        return self._local_lamp_state()

    def peek_cached_lamp_state(self) -> SignalLampState:
        """仅读本地状态和模拟时钟，自动轮转时也能复核当前相位。"""
        return self._local_lamp_state()

    def _local_lamp_state(self) -> SignalLampState:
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
        source: str = "test_api",
    ) -> None:
        """初始化测试信号灯 HTTP 适配器。

        Args:
            endpoint_url: 局域网测试信号灯 GET 接口地址（仅允许 RFC1918/回环/合法 .local）。
            rpc_client: 同步 HTTP 客户端（已禁用 3xx 重定向）。
            now_ms_fn: 保留的可选时钟参数（兼容旧调用签名，绝不用于静默填充缺失时间戳）。
            source: 状态来源标识。
        """
        self._validate_test_endpoint(endpoint_url)
        self._endpoint_url = endpoint_url
        self._client = rpc_client or AimDKRpcClient(timeout_sec=1.0)
        self._now_ms = now_ms_fn or _default_now_ms
        self._source = source

    def get_latest_lamp_state(self) -> SignalLampState:
        """从测试信号灯服务拉取最新灯态，缺失/非法字段一律降级为 UNKNOWN / is_valid=False。"""
        resp = self._client.get_json(self._endpoint_url)
        if not resp.ok or not resp.data:
            return SignalLampState(
                phase=LampPhase.UNKNOWN,
                timestamp_ms=0,
                source=f"{self._source}_unreachable",
                is_valid=False,
            )

        raw_source = resp.data.get("source")
        resolved_source = (
            raw_source.strip()
            if isinstance(raw_source, str) and raw_source.strip()
            else self._source
        )

        # 严格校验 timestamp_ms：必须为非布尔正整数，绝不静默填充 now_ms
        raw_ts = resp.data.get("timestamp_ms")
        if not isinstance(raw_ts, int) or isinstance(raw_ts, bool) or raw_ts <= 0:
            return SignalLampState(
                phase=LampPhase.UNKNOWN,
                timestamp_ms=0,
                source=f"{resolved_source}_invalid_timestamp",
                is_valid=False,
            )

        # 严格校验 is_valid：若存在必须为严格 bool，避免字符串 "false" 被 bool() 误判为 True
        if "is_valid" in resp.data:
            raw_valid = resp.data["is_valid"]
            if not isinstance(raw_valid, bool):
                return SignalLampState(
                    phase=LampPhase.UNKNOWN,
                    timestamp_ms=raw_ts,
                    source=f"{resolved_source}_invalid_flag",
                    is_valid=False,
                )
            is_valid_flag = raw_valid
        else:
            is_valid_flag = True

        # 仅放行 RED / GREEN / YELLOW，拒绝 ANY 与 UNKNOWN
        raw_phase = resp.data.get("phase")
        phase = self._parse_active_phase(raw_phase)
        if phase is None or not is_valid_flag:
            return SignalLampState(
                phase=LampPhase.UNKNOWN,
                timestamp_ms=raw_ts,
                source=resolved_source,
                is_valid=False,
            )

        return SignalLampState(
            phase=phase,
            timestamp_ms=raw_ts,
            source=resolved_source,
            is_valid=True,
        )

    @staticmethod
    def _parse_active_phase(raw_phase: object) -> LampPhase | None:
        if not isinstance(raw_phase, str):
            return None
        normalized = raw_phase.strip().upper()
        for member in _VALID_ACTIVE_PHASES:
            if member.value == normalized:
                return member
        return None

    @staticmethod
    def _validate_test_endpoint(url: str) -> None:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"非法测试信号灯地址: {url!r}")

        host = parsed.hostname.lower().strip()
        if not host:
            raise ValueError(f"非法测试信号灯主机名: {url!r}")

        # 优先按 IP 地址校验：先解包 IPv4-mapped IPv6，再仅允许 RFC1918 + 回环地址
        try:
            ip = ipaddress.ip_address(host)
        except ValueError:
            ip = None

        if ip is not None:
            if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
                ip = ip.ipv4_mapped

            if ip.is_loopback:
                return
            if ip.is_unspecified or ip.is_link_local or ip.is_multicast or ip.is_reserved:
                raise ValueError(
                    f"合规红线拦截：禁止使用未指定/链路本地/保留地址作为测试信号灯源，收到 {url!r}"
                )
            if isinstance(ip, ipaddress.IPv4Address) and any(
                ip in net for net in _RFC1918_NETWORKS
            ):
                return
            raise ValueError(
                f"合规红线拦截：测试信号灯 IP 仅允许 RFC1918 私有网段或回环地址，收到 {url!r}"
            )

        # 域名仅允许 localhost 或严格合法的 mDNS .local 主机名
        if host == "localhost":
            return
        if len(host) <= 253 and _STRICT_MDNS_LOCAL_RE.match(host):
            return

        raise ValueError(
            f"合规红线拦截：测试信号灯地址必须位于本地或局域网私有网段，收到 {url!r}"
        )
