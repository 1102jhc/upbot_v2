"""
연속 주문 실패 및 인프라 지연 과다 시 작동하는 시스템 회로 차단기 (Circuit Breaker).

주문 에러 3연속, 당일 손실 2% 초과, 레이턴시 cool-down 시
메인 루프를 차단하고 포지션을 동결합니다.
"""

from __future__ import annotations

import asyncio
import logging
import time

from config.environment import SystemStatus, set_system_status
from config.trading_params import get_param
from src.core.clock import LatencyKind, TimedLock, LockTimeoutError
from src.risk.position import PositionTracker

logger = logging.getLogger(__name__)


class CircuitBreaker:
    """
    시스템 회로 차단기.

    can_trade()로 주문 허용 여부를 확인하고,
    record_* 메서드로 위반 이벤트를 기록합니다.
    """

    def __init__(self, position: PositionTracker) -> None:
        self._position = position
        self._lock = asyncio.Lock()

        self._order_error_streak = 0
        self._cool_down_until: float = 0.0
        self._halted = False
        self._halt_reason = ""

    def _timeout(self) -> float:
        return float(get_param("lock_timeout_sec", 0.2))

    async def can_trade(self) -> bool:
        """현재 주문 집행 가능 여부."""
        if self._halted:
            return False
        if time.monotonic() < self._cool_down_until:
            return False
        return True

    async def record_order_success(self) -> None:
        """주문 성공 시 에러 streak 리셋."""
        async with TimedLock(self._lock, self._timeout()):
            self._order_error_streak = 0

    async def record_order_deferred(self) -> None:
        """호가 지연 등 주문 미전송 — consecutive_errors 변경 없음."""
        return

    async def record_order_error(self) -> None:
        """주문 에러 3연속 시 HALT (데드락 방지 적용)."""
        needs_halt = False
        async with TimedLock(self._lock, self._timeout()):
            self._order_error_streak += 1
            if self._order_error_streak >= 3:
                needs_halt = True
        if needs_halt:
            await self._halt("주문 에러 3회 연속")

    async def record_latency_breach(
        self,
        kind: LatencyKind,
        streak: int,
    ) -> None:
        """레이턴시 연속 초과 시 cool-down."""
        cool_sec = int(get_param("cool_down_seconds", 60))
        logger.warning(
            "레이턴시 breach [%s] streak=%d — cool-down %ds",
            kind.value,
            streak,
            cool_sec,
        )
        await self.trigger_cool_down(cool_sec)

    async def trigger_cool_down(self, seconds: int) -> None:
        """일시 제한(Cool-down) 활성화."""
        async with TimedLock(self._lock, self._timeout()):
            self._cool_down_until = time.monotonic() + seconds
            set_system_status(SystemStatus.COOL_DOWN)
            logger.warning("CircuitBreaker COOL_DOWN %ds", seconds)

        # cool-down 종료 후 RUNNING 복귀는 별도 태스크
        asyncio.create_task(self._restore_after_cool_down(seconds))

    async def _restore_after_cool_down(self, seconds: int) -> None:
        await asyncio.sleep(seconds)
        if not self._halted:
            set_system_status(SystemStatus.RUNNING)
            logger.info("CircuitBreaker COOL_DOWN 해제 → RUNNING")

    async def check_daily_loss(self, prices: dict[str, float] | None = None) -> None:
        """당일 누적 손실이 daily_loss_limit_pct(기본 5%) 초과 시 HALT."""
        limit = float(get_param("daily_loss_limit_pct", 0.02))
        pnl = await self._position.daily_pnl_pct(prices)
        if pnl < -limit:
            await self._halt(f"당일 손실 {pnl:.2%} > 한도 {-limit:.2%}")

    async def _halt(self, reason: str) -> None:
        """메인 루프 차단 및 포지션 동결."""
        async with TimedLock(self._lock, self._timeout()):
            if self._halted:
                return
            self._halted = True
            self._halt_reason = reason
            set_system_status(SystemStatus.HALTED)
            logger.critical("CircuitBreaker HALT: %s", reason)

    @property
    def is_halted(self) -> bool:
        return self._halted

    @property
    def halt_reason(self) -> str:
        return self._halt_reason
