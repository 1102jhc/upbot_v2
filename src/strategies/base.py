"""
멀티 트랙 전략 공통 추상 베이스.
"""

from __future__ import annotations

from abc import ABC, abstractmethod

from src.core.event_bus import CandleEvent, SignalEvent


class BaseStrategy(ABC):
    """전략 추상 클래스 — Open/Closed 원칙."""

    @property
    @abstractmethod
    def strategy_id(self) -> str:
        """멀티 트랙 식별자 (예: STRAT_SPIKE)."""

    @abstractmethod
    async def on_candle(self, candle: CandleEvent) -> SignalEvent | None:
        """캔들 이벤트 처리 → 시그널 또는 None."""
