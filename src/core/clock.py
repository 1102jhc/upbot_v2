"""
time.perf_counter_ns() 기반 초정밀 지연 시간 계측 및 레이턴시 트래커.

Ingress(네트워크 흡입), Processing(내부 연산), Egress(주문 집행) 3축을
나노초 단위로 분리 측정하며, TimedLock으로 데드락 방지를 보장합니다.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Awaitable, Callable


class LockTimeoutError(asyncio.TimeoutError):
    """asyncio.Lock 획득 타임아웃 — 200ms 초과 시 방출."""


class LatencyKind(str, Enum):
    """레이턴시 측정 종류."""

    INGRESS = "INGRESS"
    PROCESSING = "PROCESSING"
    EGRESS = "EGRESS"


@dataclass(slots=True)
class LatencySample:
    """단일 레이턴시 측정 샘플."""

    kind: LatencyKind
    market: str
    latency_ns: int
    timestamp_ns: int = field(default_factory=time.perf_counter_ns)


class TimedLock:
    """
    asyncio.Lock 래퍼 — 최대 획득 타임아웃(기본 200ms) 적용.

    async with TimedLock(lock) 형태로 사용하며,
    타임아웃 초과 시 LockTimeoutError를 방출합니다.
    """

    def __init__(
        self,
        lock: asyncio.Lock,
        timeout_sec: float = 0.2,
    ) -> None:
        self._lock = lock
        self._timeout = timeout_sec

    async def __aenter__(self) -> asyncio.Lock:
        try:
            await asyncio.wait_for(
                self._lock.acquire(),
                timeout=self._timeout,
            )
        except asyncio.TimeoutError as exc:
            raise LockTimeoutError(
                f"Lock 획득 타임아웃 ({self._timeout}s)"
            ) from exc
        return self._lock

    async def __aexit__(self, *args: object) -> None:
        self._lock.release()


class LatencyTracker:
    """
    3대 지연(Ingress / Processing / Egress) 나노초 추적기.

    연속 임계값 초과 시 guard 콜백을 호출합니다.
    """

    def __init__(
        self,
        ingress_threshold_ms: float = 100.0,
        egress_threshold_ms: float = 200.0,
        streak_limit: int = 3,
        on_breach: Callable[[LatencyKind, int], Awaitable[None]] | None = None,
        history_maxlen: int = 100,
    ) -> None:
        self._ingress_threshold_ns = int(ingress_threshold_ms * 1_000_000)
        self._egress_threshold_ns = int(egress_threshold_ms * 1_000_000)
        self._streak_limit = streak_limit
        self._on_breach = on_breach

        self._ingress_streak = 0
        self._egress_streak = 0

        # GC 방지: 고정 크기 deque에 in-place 기록
        self._samples: deque[LatencySample] = deque(maxlen=history_maxlen)

        # Processing 측정용 — tick 수신 시각 저장
        self._processing_start: dict[str, int] = {}

    @staticmethod
    def now_ns() -> int:
        """현재 perf_counter 나노초."""
        return time.perf_counter_ns()

    def mark_ingress(self, market: str, exchange_timestamp_ms: int) -> int:
        """
        WebSocket 패킷 수신 즉시 Ingress 지연을 계산합니다.

        Args:
            market: KRW-BTC
            exchange_timestamp_ms: 업비트 trade_timestamp (ms)

        Returns:
            계산된 ingress latency (ns)
        """
        arrival_ns = self.now_ns()
        exchange_ns = exchange_timestamp_ms * 1_000_000
        latency_ns = max(0, arrival_ns - exchange_ns)

        sample = LatencySample(
            kind=LatencyKind.INGRESS,
            market=market,
            latency_ns=latency_ns,
            timestamp_ns=arrival_ns,
        )
        self._samples.append(sample)
        self._processing_start[market] = arrival_ns

        if latency_ns > self._ingress_threshold_ns:
            self._ingress_streak += 1
        else:
            self._ingress_streak = 0

        return latency_ns

    def start_processing(self, market: str) -> None:
        """전략 연산 시작 시각을 기록합니다."""
        self._processing_start[market] = self.now_ns()

    def mark_processing(self, market: str) -> int:
        """
        전략 연산 완료 시 Processing 지연을 계산합니다.

        Returns:
            processing latency (ns)
        """
        start = self._processing_start.get(market, self.now_ns())
        latency_ns = self.now_ns() - start

        self._samples.append(
            LatencySample(
                kind=LatencyKind.PROCESSING,
                market=market,
                latency_ns=latency_ns,
            )
        )
        return latency_ns

    def mark_egress_start(self, market: str) -> None:
        """주문 전송 직전 시각 기록."""
        self._processing_start[f"egress:{market}"] = self.now_ns()

    def mark_egress(self, market: str) -> int:
        """
        주문 응답 수신 후 Egress 지연을 계산합니다.

        Returns:
            egress latency (ns)
        """
        key = f"egress:{market}"
        start = self._processing_start.get(key, self.now_ns())
        latency_ns = self.now_ns() - start

        self._samples.append(
            LatencySample(
                kind=LatencyKind.EGRESS,
                market=market,
                latency_ns=latency_ns,
            )
        )

        if latency_ns > self._egress_threshold_ns:
            self._egress_streak += 1
        else:
            self._egress_streak = 0

        return latency_ns

    async def check_and_notify_breach(self) -> None:
        """연속 임계값 초과 시 guard 콜백 호출."""
        if self._on_breach is None:
            return

        if self._ingress_streak >= self._streak_limit:
            await self._on_breach(LatencyKind.INGRESS, self._ingress_streak)
            self._ingress_streak = 0

        if self._egress_streak >= self._streak_limit:
            await self._on_breach(LatencyKind.EGRESS, self._egress_streak)
            self._egress_streak = 0

    def get_recent_samples(self) -> list[LatencySample]:
        """최근 샘플 목록 (분석·알림용)."""
        return list(self._samples)

    def avg_latency_ms(self, kind: LatencyKind) -> float:
        """특정 종류의 평균 레이턴시(ms)."""
        filtered = [s.latency_ns for s in self._samples if s.kind == kind]
        if not filtered:
            return 0.0
        return sum(filtered) / len(filtered) / 1_000_000
