"""
STRAT_BREAKOUT — 초단기 변동성 돌파 + Orderbook Flow 확인 진입.

대형/중형주(상위 30% + 고정 5종) 전용. 청산은 exit_monitor 전담.
"""

from __future__ import annotations

import logging
from collections import deque
from typing import Awaitable, Callable

from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.core.event_bus import CandleEvent, OrderbookSnapshot, SignalAction, SignalEvent
from src.exchange.price_feed import BtcTrendMonitor
from src.infrastructure.orderbook_flow import passes_orderbook_flow
from src.strategies.base import BaseStrategy
from src.strategies.btc_panic_guard import check_btc_panic_guard
from src.strategies.ids import STRAT_BREAKOUT_ID

logger = logging.getLogger(__name__)


class StratBreakoutStrategy(BaseStrategy):
    """대형/중형주 변동성 돌파(K=0.5) + Orderbook Flow + 동적 거래대금 가드."""

    @property
    def strategy_id(self) -> str:
        return STRAT_BREAKOUT_ID

    def __init__(
        self,
        latency: LatencyTracker,
        btc_monitor: BtcTrendMonitor,
        notional_provider: Callable[[str], float],
        day_change_provider: Callable[[str], float],
        tier_provider: Callable[[str], bool],
        orderbook_provider: Callable[[str], Awaitable[OrderbookSnapshot | None]],
        flow_provider: Callable[[str], float],
        min_notional_resolver: Callable[[str, float], float],
        allowed_markets_provider: Callable[[], set[str]] | None = None,
    ) -> None:
        self._latency = latency
        self._btc_monitor = btc_monitor
        self._notional_provider = notional_provider
        self._day_change_provider = day_change_provider
        self._tier_provider = tier_provider
        self._orderbook_provider = orderbook_provider
        self._flow_provider = flow_provider
        self._min_notional_resolver = min_notional_resolver
        self._allowed_markets_provider = allowed_markets_provider
        self._closes: dict[str, deque[float]] = {}
        self._highs: dict[str, deque[float]] = {}
        self._lows: dict[str, deque[float]] = {}

    def reset_market(self, market: str) -> None:
        """감시망 재진입 시 과거 캔들 버퍼를 완전히 제거합니다."""
        self._closes.pop(market, None)
        self._highs.pop(market, None)
        self._lows.pop(market, None)

    def _ensure_buffers(self, market: str) -> None:
        window = int(get_param("strat_breakout_window_candles", 60))
        if market not in self._closes:
            self._closes[market] = deque(maxlen=window)
            self._highs[market] = deque(maxlen=window)
            self._lows[market] = deque(maxlen=window)

    def _breakout_target(self, market: str) -> float | None:
        closes = self._closes.get(market)
        highs = self._highs.get(market)
        lows = self._lows.get(market)
        if not closes or len(closes) < 2:
            return None
        k = float(get_param("strat_breakout_k_factor", 0.5))
        session_open = closes[0]
        hi = max(highs)
        lo = min(lows)
        if hi <= lo or session_open <= 0:
            return None
        return session_open + (hi - lo) * k

    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        if self._allowed_markets_provider is not None:
            allowed = self._allowed_markets_provider()
            if allowed and candle.market not in allowed:
                return None

        if not check_btc_panic_guard(candle.market, self._btc_monitor):
            return None

        self._latency.start_processing(candle.market)
        self._ensure_buffers(candle.market)
        self._closes[candle.market].append(candle.close)
        self._highs[candle.market].append(candle.high)
        self._lows[candle.market].append(candle.low)

        min_warmup = int(get_param("strat_breakout_min_warmup_candles", 15))
        if len(self._closes[candle.market]) < min_warmup:
            self._latency.mark_processing(candle.market)
            return None

        target = self._breakout_target(candle.market)
        if target is None or candle.close <= target:
            self._latency.mark_processing(candle.market)
            return None

        if not self._tier_provider(candle.market):
            logger.debug(
                "[DEBUG] BREAKOUT 대형/중형 외 종목 진입 보류 [%s]",
                candle.market,
            )
            self._latency.mark_processing(candle.market)
            return None

        snap = await self._orderbook_provider(candle.market)
        if snap is None:
            self._latency.mark_processing(candle.market)
            return None

        min_ratio = float(get_param("strat_breakout_flow_min_ratio", 0.15))
        buy_flow = self._flow_provider(candle.market)
        ok, ratio = passes_orderbook_flow(
            buy_flow, snap, min_ratio=min_ratio
        )
        if not ok:
            logger.debug(
                "[DEBUG] Orderbook Flow 미달로 진입 보류 (flow=%.0f ratio=%.3f)",
                buy_flow,
                ratio,
            )
            self._latency.mark_processing(candle.market)
            return None
        logger.debug(
            "[DEBUG] Orderbook Flow 충족 (flow=%.0f ratio=%.3f)",
            buy_flow,
            ratio,
        )

        base_floor = float(get_param("strat_breakout_min_notional_5s", 50_000_000))
        min_notional = self._min_notional_resolver(candle.market, base_floor)
        if self._notional_provider(candle.market) < min_notional:
            self._latency.mark_processing(candle.market)
            return None

        max_daily_rise = float(get_param("strat_breakout_max_daily_rise_pct", 0.20))
        daily_change = self._day_change_provider(candle.market)
        if daily_change >= max_daily_rise:
            self._latency.mark_processing(candle.market)
            return None

        proc_ns = self._latency.mark_processing(candle.market)
        strength = min(1.0, (candle.close - target) / target * 50 + 0.5)
        return SignalEvent(
            market=candle.market,
            action=SignalAction.BUY,
            strength=strength,
            ai_score=0.5,
            generated_ns=proc_ns,
            strategy_id=self.strategy_id,
        )
