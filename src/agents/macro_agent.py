"""
비동기 백그라운드 AI 에이전트 — 거시 스코어를 EventBus로 발행.

현재는 REST 24h ticker 기반 heuristic score를 계산하며,
향후 LLM/ML 모델로 확장 가능한 뼈대 구조입니다.
"""

from __future__ import annotations

import asyncio
import logging
import time

from config.trading_params import get_param
from src.core.clock import LatencyTracker
from src.core.event_bus import EventBus, EventType, MacroScoreEvent

logger = logging.getLogger(__name__)


class MacroAgent:
    """
    거시 AI 에이전트 (30초 주기).

    change_rate, acc_trade_price_24h 등을 종합하여 ai_score [0, 1] 발행.
    """

    def __init__(self, bus: EventBus, latency: LatencyTracker) -> None:
        self._bus = bus
        self._latency = latency
        self._markets: list[str] = list(get_param("markets", ["KRW-BTC"]))
        self._interval = 30.0

    def _compute_score_sync(self, market: str) -> float:
        """동기 REST 조회 + heuristic score (to_thread에서 호출)."""
        try:
            import urllib.request
            import json as _json

            url = f"https://api.upbit.com/v1/ticker?markets={market}"
            with urllib.request.urlopen(url, timeout=5) as resp:
                data = _json.loads(resp.read().decode())
            if not data:
                return 0.5

            change_rate = float(data[0].get("signed_change_rate", 0) or 0)
            # -5% ~ +5% → 0 ~ 1 정규화
            normalized = max(0.0, min(1.0, (change_rate + 0.05) / 0.10))
            return normalized
        except Exception as exc:
            logger.warning("MacroAgent score 실패 [%s]: %s", market, exc)
            return 0.5

    async def _publish_score(self, market: str) -> None:
        score = await asyncio.to_thread(self._compute_score_sync, market)
        event = MacroScoreEvent(
            market=market,
            ai_score=score,
            timestamp_ns=time.perf_counter_ns(),
        )
        await self._bus.publish(EventType.MACRO_SCORE, event)
        logger.debug("MacroScore [%s] ai_score=%.3f", market, score)

    async def run_loop(self) -> None:
        """백그라운드 주기 실행."""
        while True:
            for market in self._markets:
                try:
                    await self._publish_score(market)
                except Exception:
                    logger.exception("MacroAgent 루프 예외 [%s]", market)
            await asyncio.sleep(self._interval)
