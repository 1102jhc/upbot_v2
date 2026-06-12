"""
멀티 트랙 전략 러너 — 캔들 1건당 등록 전략 순회 후 SignalEvent 발행.
동일 캔들·동일 종목 BUY 충돌 시 유동성 티어 기준 중재: 소형주→SPIKE, 대형/중형→BREAKOUT.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Awaitable, Callable

from src.core.event_bus import (
    EventBus,
    EventType,
    CandleEvent,
    MacroScoreEvent,
    SignalAction,
    SignalEvent,
)
from src.strategies.strat_breakout import StratBreakoutStrategy
from src.strategies.strat_spike import StratSpikeStrategy
from src.strategies.base import BaseStrategy
from src.strategies.ids import STRAT_BREAKOUT_ID, STRAT_SPIKE_ID

logger = logging.getLogger(__name__)

SlotAvailableFn = Callable[[str], Awaitable[bool]]
TierIsSmallCapFn = Callable[[str], bool]


class MultiTrackStrategyRunner:
    """CandleEvent consumer — 복수 전략 실행 및 SignalEvent 발행."""

    def __init__(
        self,
        bus: EventBus,
        strategies: list[BaseStrategy],
        slot_available: SlotAvailableFn | None = None,
        tier_is_small_cap: TierIsSmallCapFn | None = None,
    ) -> None:
        self._bus = bus
        self._strategies = strategies
        self._slot_available = slot_available
        self._tier_is_small_cap = tier_is_small_cap
        self._breakout: StratBreakoutStrategy | None = None
        for strategy in strategies:
            if isinstance(strategy, StratBreakoutStrategy):
                self._breakout = strategy
                break

    def reset_breakout_buffers(self, market: str) -> None:
        """BREAKOUT 캔들 버퍼 초기화 (감시망 재진입·퇴출 시)."""
        if self._breakout is not None:
            self._breakout.reset_market(market)

    async def _pick_buy_signal(
        self,
        market: str,
        breakout_sig: SignalEvent | None,
        spike_sig: SignalEvent | None,
    ) -> SignalEvent | None:
        is_small = (
            self._tier_is_small_cap(market)
            if self._tier_is_small_cap is not None
            else False
        )

        if is_small and spike_sig is not None:
            if self._slot_available is None or await self._slot_available(
                STRAT_SPIKE_ID
            ):
                return spike_sig

        if not is_small and breakout_sig is not None:
            if self._slot_available is None or await self._slot_available(
                STRAT_BREAKOUT_ID
            ):
                return breakout_sig

        if spike_sig is not None and (
            self._slot_available is None
            or await self._slot_available(STRAT_SPIKE_ID)
        ):
            return spike_sig

        if breakout_sig is not None and (
            self._slot_available is None
            or await self._slot_available(STRAT_BREAKOUT_ID)
        ):
            return breakout_sig

        return breakout_sig or spike_sig

    async def _resolve_candle_signals(
        self, signals: list[SignalEvent]
    ) -> list[SignalEvent]:
        if not signals:
            return []

        buys_by_market: dict[str, list[SignalEvent]] = defaultdict(list)
        others: list[SignalEvent] = []
        for signal in signals:
            if signal.action == SignalAction.BUY:
                buys_by_market[signal.market].append(signal)
            else:
                others.append(signal)

        resolved: list[SignalEvent] = list(others)
        for market, buy_signals in buys_by_market.items():
            if len(buy_signals) == 1:
                resolved.append(buy_signals[0])
                continue

            breakout_sig = next(
                (s for s in buy_signals if s.strategy_id == STRAT_BREAKOUT_ID),
                None,
            )
            spike_sig = next(
                (s for s in buy_signals if s.strategy_id == STRAT_SPIKE_ID),
                None,
            )

            chosen = await self._pick_buy_signal(
                market, breakout_sig, spike_sig
            )

            if chosen is not None:
                if len(buy_signals) > 1:
                    tier = (
                        "small_cap→SPIKE"
                        if self._tier_is_small_cap
                        and self._tier_is_small_cap(market)
                        else "large_cap→BREAKOUT"
                    )
                    logger.debug(
                        "동캔들 BUY 중재 [%s] %s → %s (후보 %d)",
                        market,
                        tier,
                        chosen.strategy_id,
                        len(buy_signals),
                    )
                resolved.append(chosen)

        return resolved

    async def run_candle_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, CandleEvent):
                    raw_signals: list[SignalEvent] = []
                    for strategy in self._strategies:
                        signal = await strategy.on_candle(event)
                        if signal is not None:
                            if not signal.strategy_id:
                                signal = SignalEvent(
                                    market=signal.market,
                                    action=signal.action,
                                    strength=signal.strength,
                                    ai_score=signal.ai_score,
                                    generated_ns=signal.generated_ns,
                                    strategy_id=strategy.strategy_id,
                                )
                            raw_signals.append(signal)

                    for signal in await self._resolve_candle_signals(raw_signals):
                        await self._bus.publish(EventType.SIGNAL, signal)
                elif isinstance(event, MacroScoreEvent):
                    for strategy in self._strategies:
                        if isinstance(strategy, StratSpikeStrategy):
                            strategy.update_ai_score(event)
            except Exception:
                logger.exception("MultiTrackStrategyRunner 예외")
            finally:
                queue.task_done()
