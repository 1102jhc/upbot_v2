"""
NumPy 기반 저지연 시그널 계산 및 AI_Score 결합 필터 (Consumer).

micro-EMA, tick momentum, volume spike를 1ms 이하로 계산하며,
MacroScoreEvent.ai_score 필터를 적용합니다.
"""

from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from collections import deque
from typing import Callable

import numpy as np

from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.core.event_bus import (
    EventBus,
    EventType,
    CandleEvent,
    MacroScoreEvent,
    SignalAction,
    SignalEvent,
)

logger = logging.getLogger(__name__)


class BaseStrategy(ABC):
    """전략 추상 클래스 — Open/Closed 원칙."""

    @abstractmethod
    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        """캔들 이벤트 처리 → 시그널 또는 None."""


class TickScalperStrategy(BaseStrategy):
    """
    초고속 틱 스캘핑 전략.

    NumPy pre-allocated 배열 + deque(maxlen=100) in-place 갱신.
    """

    def __init__(
        self,
        latency: LatencyTracker,
        allowed_markets_provider: Callable[[], set[str]] | None = None,
    ) -> None:
        self._latency = latency
        self._allowed_markets_provider = allowed_markets_provider
        self._closes: dict[str, deque[float]] = {}
        self._volumes: dict[str, deque[float]] = {}
        self._ai_scores: dict[str, float] = {}
        # NumPy EMA 상태
        self._ema_fast: dict[str, float] = {}
        self._ema_slow: dict[str, float] = {}

    def _ensure_buffers(self, market: str) -> None:
        if market not in self._closes:
            self._closes[market] = deque(maxlen=100)
            self._volumes[market] = deque(maxlen=100)

    def update_ai_score(self, event: MacroScoreEvent) -> None:
        """MacroAgent 스코어 in-place 갱신."""
        self._ai_scores[event.market] = event.ai_score

    @staticmethod
    def _ema_step(prev: float, value: float, period: int) -> float:
        alpha = 2.0 / (period + 1)
        return alpha * value + (1 - alpha) * prev

    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and candle.market not in allowed:
                return None
        self._latency.start_processing(candle.market)

        self._ensure_buffers(candle.market)
        closes = self._closes[candle.market]
        volumes = self._volumes[candle.market]

        # in-place append (deque maxlen 자동 evict)
        closes.append(candle.close)
        volumes.append(candle.volume)

        if len(closes) < 5:
            self._latency.mark_processing(candle.market)
            return None

        fast_period = int(get_param("ema_fast", 5))
        slow_period = int(get_param("ema_slow", 13))
        vol_mult = float(get_param("volume_spike_mult", 2.0))
        ai_threshold = float(get_param("macro_score_threshold", 0.3))

        close_arr = np.array(closes, dtype=np.float64)
        vol_arr = np.array(volumes, dtype=np.float64)

        # micro-EMA
        ema_f = self._ema_fast.get(candle.market, candle.close)
        ema_s = self._ema_slow.get(candle.market, candle.close)
        ema_f = self._ema_step(ema_f, candle.close, fast_period)
        ema_s = self._ema_step(ema_s, candle.close, slow_period)
        self._ema_fast[candle.market] = ema_f
        self._ema_slow[candle.market] = ema_s

        # tick momentum: 최근 3봉 수익률
        if len(close_arr) >= 3:
            momentum = (close_arr[-1] - close_arr[-3]) / close_arr[-3]
        else:
            momentum = 0.0

        # volume spike
        avg_vol = np.mean(vol_arr[:-1]) if len(vol_arr) > 1 else vol_arr[-1]
        vol_spike = vol_arr[-1] > avg_vol * vol_mult if avg_vol > 0 else False

        ai_score = self._ai_scores.get(candle.market, 0.5)

        action = SignalAction.HOLD
        strength = 0.0

        if ema_f > ema_s and momentum > 0 and vol_spike and ai_score >= ai_threshold:
            action = SignalAction.BUY
            strength = min(1.0, momentum * 10 + ai_score)
        elif ema_f < ema_s and momentum < 0:
            action = SignalAction.SELL
            strength = min(1.0, abs(momentum) * 10)

        proc_ns = self._latency.mark_processing(candle.market)

        if action == SignalAction.HOLD:
            return None

        return SignalEvent(
            market=candle.market,
            action=action,
            strength=strength,
            ai_score=ai_score,
            generated_ns=proc_ns,
        )


class StrategyRunner:
    """CandleEvent consumer — 전략 실행 및 SignalEvent 발행."""

    def __init__(
        self,
        bus: EventBus,
        strategy: BaseStrategy,
    ) -> None:
        self._bus = bus
        self._strategy = strategy

    async def run_candle_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, CandleEvent):
                    signal = await self._strategy.on_candle(event)
                    if signal:
                        await self._bus.publish(EventType.SIGNAL, signal)
                elif isinstance(event, MacroScoreEvent):
                    if isinstance(self._strategy, TickScalperStrategy):
                        self._strategy.update_ai_score(event)
            except Exception:
                logger.exception("StrategyRunner 예외")
            finally:
                queue.task_done()
