"""
STRAT_WALL — 매도벽 돌파 + 볼륨/모멘텀 확인 진입.

청산은 exit_monitor 전담 (SELL 시그널 미발행).
"""

from __future__ import annotations

from collections import deque
from typing import Awaitable, Callable

import numpy as np

from src.core.clock import LatencyTracker
from src.core.event_bus import (
    CandleEvent,
    OrderbookSnapshot,
    SignalAction,
    SignalEvent,
)
from src.strategies.base import BaseStrategy
from src.strategies.ids import STRAT_WALL_ID

_VOLUME_SPIKE_MULT = 2.0


class StratWallStrategy(BaseStrategy):
    """호가 매도벽 돌파 진입 전략."""

    @property
    def strategy_id(self) -> str:
        return STRAT_WALL_ID

    def __init__(
        self,
        latency: LatencyTracker,
        orderbook_provider: Callable[[str], Awaitable[OrderbookSnapshot | None]],
        allowed_markets_provider: Callable[[], set[str]] | None = None,
    ) -> None:
        self._latency = latency
        self._orderbook_provider = orderbook_provider
        self._allowed_markets_provider = allowed_markets_provider
        self._closes: dict[str, deque[float]] = {}
        self._volumes: dict[str, deque[float]] = {}

    def _ensure_buffers(self, market: str) -> None:
        if market not in self._closes:
            self._closes[market] = deque(maxlen=100)
            self._volumes[market] = deque(maxlen=100)

    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and candle.market not in allowed:
                return None

        snap = await self._orderbook_provider(candle.market)
        if snap is None:
            return None
        if snap.best_ask_price <= 0 or snap.best_ask_size <= 0:
            return None
        if candle.close < snap.best_ask_price:
            return None

        self._latency.start_processing(candle.market)
        self._ensure_buffers(candle.market)
        closes = self._closes[candle.market]
        volumes = self._volumes[candle.market]
        closes.append(candle.close)
        volumes.append(candle.volume)

        if len(closes) < 3:
            self._latency.mark_processing(candle.market)
            return None

        close_arr = np.array(closes, dtype=np.float64)
        vol_arr = np.array(volumes, dtype=np.float64)

        if len(close_arr) >= 3:
            momentum = (close_arr[-1] - close_arr[-3]) / close_arr[-3]
        else:
            momentum = 0.0

        avg_vol = np.mean(vol_arr[:-1]) if len(vol_arr) > 1 else vol_arr[-1]
        vol_spike = (
            vol_arr[-1] > avg_vol * _VOLUME_SPIKE_MULT if avg_vol > 0 else False
        )

        if not (vol_spike or momentum > 0):
            self._latency.mark_processing(candle.market)
            return None

        proc_ns = self._latency.mark_processing(candle.market)
        return SignalEvent(
            market=candle.market,
            action=SignalAction.BUY,
            strength=min(1.0, abs(momentum) * 10 + 0.5),
            ai_score=0.5,
            generated_ns=proc_ns,
            strategy_id=self.strategy_id,
        )
