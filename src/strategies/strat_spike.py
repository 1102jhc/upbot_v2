"""
STRAT_SPIKE — EMA + momentum + volume spike 진입.

소형주(24h 거래대금 하위 70%) 전용. 청산은 exit_monitor 전담.
"""

from __future__ import annotations

import logging
from collections import deque
from typing import Awaitable, Callable

import numpy as np

from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.core.event_bus import (
    CandleEvent,
    MacroScoreEvent,
    OrderbookSnapshot,
    SignalAction,
    SignalEvent,
)
from src.exchange.price_feed import BtcTrendMonitor
from src.strategies.base import BaseStrategy
from src.strategies.btc_panic_guard import check_btc_panic_guard
from src.strategies.ids import STRAT_SPIKE_ID

logger = logging.getLogger(__name__)

_EMA_FAST = 5
_EMA_SLOW = 13


class StratSpikeStrategy(BaseStrategy):
    """소형주 볼륨 스파이크 모멘텀 진입 전략."""

    @property
    def strategy_id(self) -> str:
        return STRAT_SPIKE_ID

    def __init__(
        self,
        latency: LatencyTracker,
        orderbook_provider: Callable[[str], Awaitable[OrderbookSnapshot | None]],
        btc_monitor: BtcTrendMonitor,
        tier_provider: Callable[[str], bool],
        notional_provider: Callable[[str], float],
        min_notional_resolver: Callable[[str, float], float],
        allowed_markets_provider: Callable[[], set[str]] | None = None,
    ) -> None:
        self._latency = latency
        self._orderbook_provider = orderbook_provider
        self._btc_monitor = btc_monitor
        self._tier_provider = tier_provider
        self._notional_provider = notional_provider
        self._min_notional_resolver = min_notional_resolver
        self._allowed_markets_provider = allowed_markets_provider
        self._closes: dict[str, deque[float]] = {}
        self._volumes: dict[str, deque[float]] = {}
        self._ai_scores: dict[str, float] = {}
        self._ema_fast: dict[str, float] = {}
        self._ema_slow: dict[str, float] = {}

    def _ensure_buffers(self, market: str) -> None:
        if market not in self._closes:
            self._closes[market] = deque(maxlen=100)
            self._volumes[market] = deque(maxlen=100)

    def update_ai_score(self, event: MacroScoreEvent) -> None:
        self._ai_scores[event.market] = event.ai_score

    @staticmethod
    def _ema_step(prev: float, value: float, period: int) -> float:
        alpha = 2.0 / (period + 1)
        return alpha * value + (1 - alpha) * prev

    async def _passes_orderbook_guards(self, snap: OrderbookSnapshot) -> bool:
        bid = snap.best_bid_price
        ask = snap.best_ask_price
        if bid <= 0 or ask <= 0 or ask <= bid:
            return False

        mid = (ask + bid) / 2.0
        spread_pct = (ask - bid) / mid
        max_spread = float(get_param("strat_spike_max_spread_pct", 0.002))
        if spread_pct > max_spread:
            return False

        total_bid = snap.total_bid_size
        total_ask = snap.total_ask_size
        if total_bid <= 0 or total_ask <= 0:
            return False

        ratio_min = float(get_param("strat_spike_bid_ask_ratio_min", 1.5))
        if total_bid < total_ask * ratio_min:
            return False

        return True

    def _passes_recent_rise_guard(self, closes: deque[float], close: float) -> bool:
        lookback = int(get_param("strat_spike_rise_lookback_candles", 60))
        max_rise = float(get_param("strat_spike_max_recent_rise_pct", 0.18))
        if len(closes) < lookback:
            return True
        base = closes[-lookback]
        if base <= 0:
            return True
        recent_rise = (close - base) / base
        return recent_rise <= max_rise

    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and candle.market not in allowed:
                return None

        if not check_btc_panic_guard(candle.market, self._btc_monitor):
            return None

        if not self._tier_provider(candle.market):
            logger.debug(
                "[DEBUG] SPIKE 소형주 외 종목 진입 보류 [%s]",
                candle.market,
            )
            return None

        snap = await self._orderbook_provider(candle.market)
        if snap is None:
            return None
        if not await self._passes_orderbook_guards(snap):
            return None

        self._latency.start_processing(candle.market)

        self._ensure_buffers(candle.market)
        closes = self._closes[candle.market]
        volumes = self._volumes[candle.market]

        closes.append(candle.close)
        volumes.append(candle.volume)

        if len(closes) < 5:
            self._latency.mark_processing(candle.market)
            return None

        if not self._passes_recent_rise_guard(closes, candle.close):
            self._latency.mark_processing(candle.market)
            return None

        floor = float(get_param("strat_spike_min_notional_5s", 80_000_000))
        min_notional = self._min_notional_resolver(candle.market, floor)
        if self._notional_provider(candle.market) < min_notional:
            self._latency.mark_processing(candle.market)
            return None

        close_arr = np.array(closes, dtype=np.float64)
        vol_arr = np.array(volumes, dtype=np.float64)

        ema_f = self._ema_fast.get(candle.market, candle.close)
        ema_s = self._ema_slow.get(candle.market, candle.close)
        ema_f = self._ema_step(ema_f, candle.close, _EMA_FAST)
        ema_s = self._ema_step(ema_s, candle.close, _EMA_SLOW)
        self._ema_fast[candle.market] = ema_f
        self._ema_slow[candle.market] = ema_s

        if len(close_arr) >= 3:
            momentum = (close_arr[-1] - close_arr[-3]) / close_arr[-3]
        else:
            momentum = 0.0

        vol_mult = float(get_param("strat_spike_volume_spike_mult", 3.0))
        avg_vol = np.mean(vol_arr[:-1]) if len(vol_arr) > 1 else vol_arr[-1]
        vol_spike = (
            vol_arr[-1] > avg_vol * vol_mult if avg_vol > 0 else False
        )

        ai_score = self._ai_scores.get(candle.market, 0.5)
        proc_ns = self._latency.mark_processing(candle.market)

        if ema_f > ema_s and momentum > 0 and vol_spike:
            return SignalEvent(
                market=candle.market,
                action=SignalAction.BUY,
                strength=min(1.0, momentum * 10 + ai_score),
                ai_score=ai_score,
                generated_ns=proc_ns,
                strategy_id=self.strategy_id,
            )
        return None
