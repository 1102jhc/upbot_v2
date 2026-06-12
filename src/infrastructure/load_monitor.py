"""
CPU·큐 지연 기반 과부하 감지 — 스캐너 effective max 조절용.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Awaitable, Callable

import psutil

from config.trading_params import get_param
from src.core.clock import LatencyKind, LatencyTracker

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class LoadSample:
    cpu_pct: float
    queue_latency_ms: float


class LoadMonitor:
    """1초 주기 CPU·Ingress 지연 샘플링 및 연속 임계 초과 판정."""

    def __init__(self, latency: LatencyTracker) -> None:
        self._latency = latency
        self._overload_streak = 0
        self._healthy_streak = 0

    async def sample(self) -> LoadSample:
        cpu = await asyncio.to_thread(psutil.cpu_percent, interval=None)
        queue_ms = self._latency.avg_latency_ms(LatencyKind.INGRESS)
        return LoadSample(cpu_pct=float(cpu), queue_latency_ms=queue_ms)

    def _is_overloaded(self, sample: LoadSample) -> bool:
        queue_limit = float(get_param("overload_queue_latency_ms", 200))
        cpu_limit = float(get_param("overload_cpu_pct", 85))
        return (
            sample.queue_latency_ms >= queue_limit
            or sample.cpu_pct >= cpu_limit
        )

    async def tick(
        self,
        effective_max: int,
        on_reduce: Callable[[int], Awaitable[None]],
        on_recover: Callable[[int], Awaitable[None]],
    ) -> None:
        """
        1회 샘플 후 effective max 감축/복구 콜백 호출.

        Returns:
            갱신된 effective_max (콜백에서 변경 반영)
        """
        sample = await self.sample()
        sustain = int(get_param("overload_sustain_sec", 3))
        recovery_sustain = int(get_param("overload_recovery_sustain_sec", 30))
        reduce_step = int(get_param("overload_reduce_step", 5))
        recovery_step = int(get_param("overload_recovery_step", 5))
        min_targets = int(get_param("overload_min_targets", 5))
        config_max = int(get_param("scanner_max_targets", 7))

        if self._is_overloaded(sample):
            self._overload_streak += 1
            self._healthy_streak = 0
            if self._overload_streak >= sustain:
                new_max = max(min_targets, effective_max - reduce_step)
                if new_max < effective_max:
                    logger.warning(
                        "[과부하 감축] CPU=%.1f%% queue=%.0fms → "
                        "scanner effective %d→%d",
                        sample.cpu_pct,
                        sample.queue_latency_ms,
                        effective_max,
                        new_max,
                    )
                    await on_reduce(new_max)
                    self._overload_streak = 0
        else:
            self._healthy_streak += 1
            self._overload_streak = 0
            if (
                self._healthy_streak >= recovery_sustain
                and effective_max < config_max
            ):
                new_max = min(config_max, effective_max + recovery_step)
                if new_max > effective_max:
                    logger.info(
                        "[과부하 복구] CPU=%.1f%% queue=%.0fms → "
                        "scanner effective %d→%d",
                        sample.cpu_pct,
                        sample.queue_latency_ms,
                        effective_max,
                        new_max,
                    )
                    await on_recover(new_max)
                    self._healthy_streak = 0
