"""포지션 종료 분류 — 전략적 매도 vs 긴급 청산."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class ExitType(str, Enum):
    TAKE_PROFIT = "TAKE_PROFIT"
    STOP_LOSS = "STOP_LOSS"
    TRAILING_STOP = "TRAILING_STOP"
    TIMEOUT = "TIMEOUT"
    PANIC_GUARD = "PANIC_GUARD"
    FEED_ERROR = "FEED_ERROR"


@dataclass(slots=True)
class ExitContext:
    strategy_id: str
    exit_type: ExitType
    exit_reason: str
    pnl_pct: float
    elapsed_sec: float
    is_strategic: bool
