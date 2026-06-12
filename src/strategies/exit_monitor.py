"""
전략별 포지션 종료 모니터.

SPIKE(초단타) / BREAKOUT(추세·관망) 청산 룰을 strategy_id 기준으로 이원화합니다.
매도 실패 시 쿨타임·유령 포지션 강제 제거로 무한 루프를 차단합니다.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from config.trading_params import get_param
from src.strategies.exit_types import ExitContext, ExitType
from src.strategies.ids import STRAT_BREAKOUT_ID, STRAT_SPIKE_ID

if TYPE_CHECKING:
    from src.data.minute_range import MinuteRangeTracker
    from src.exchange.executor import OrderExecutor
    from src.exchange.price_feed import BtcTrendMonitor
    from src.risk.position import PositionTracker

logger = logging.getLogger(__name__)


@dataclass
class _BreakoutExitState:
    """BREAKOUT 트레일링 — +2.5% 초과 시에만 max_pnl 추적."""

    max_pnl: float = 0.0
    trail_armed: bool = False


class PositionExitMonitor:
    """보유 포지션 주기 검사 — 전략 매도 / 긴급 청산 분기."""

    def __init__(
        self,
        position: PositionTracker,
        executor: OrderExecutor,
        price_feed: dict[str, float],
        btc_monitor: BtcTrendMonitor | None = None,
        shutdown_event: asyncio.Event | None = None,
        minute_range: MinuteRangeTracker | None = None,
    ) -> None:
        self._position = position
        self._executor = executor
        self._price_feed = price_feed
        self._btc_monitor = btc_monitor
        self._shutdown = shutdown_event
        self._minute_range = minute_range
        self._trail_state: dict[str, float] = {}
        self._be_armed: dict[str, bool] = {}
        self._breakout_state: dict[str, _BreakoutExitState] = {}
        self._pending_exit: set[str] = set()
        self._cooldown_until: dict[str, float] = {}
        self._fail_count: dict[str, int] = {}
        self._fail_since: dict[str, float] = {}
        self._last_warn_at: dict[str, float] = {}
        self._last_exit_ctx: dict[str, ExitContext] = {}
        self._last_valid_pnl: dict[str, float] = {}
        self._feed_warn_at: dict[str, float] = {}

    @staticmethod
    def _safe_pnl_pct(mark: float, avg_price: float) -> float | None:
        if mark <= 0 or avg_price <= 0:
            return None
        return mark / avg_price - 1.0

    @staticmethod
    def _safe_elapsed_sec(now_ms: int, entry_ts_ms: int) -> float:
        if entry_ts_ms <= 0:
            return 0.0
        return max(0.0, (now_ms - entry_ts_ms) / 1000.0)

    def _clear_symbol_state(self, symbol: str) -> None:
        self._trail_state.pop(symbol, None)
        self._be_armed.pop(symbol, None)
        self._breakout_state.pop(symbol, None)
        self._pending_exit.discard(symbol)
        self._cooldown_until.pop(symbol, None)
        self._fail_count.pop(symbol, None)
        self._fail_since.pop(symbol, None)
        self._last_warn_at.pop(symbol, None)
        self._last_exit_ctx.pop(symbol, None)
        self._last_valid_pnl.pop(symbol, None)
        self._feed_warn_at.pop(symbol, None)

    def _log_feed_calc_error(self, symbol: str, now: float) -> None:
        cooldown = float(get_param("exit_sell_cooldown_sec", 2.0))
        if now - self._feed_warn_at.get(symbol, 0.0) < cooldown:
            return
        self._feed_warn_at[symbol] = now
        last = self._last_valid_pnl.get(symbol)
        if last is not None:
            logger.warning(
                "[%s] PnL=[CALC_ERROR] price_feed 없음 — 동결 pnl=%.2f%%",
                symbol,
                last * 100.0,
            )
        else:
            logger.warning(
                "[%s] PnL=[CALC_ERROR] price_feed 없음 (유효 시세 없음)",
                symbol,
            )

    def _clear_stale_state(self, open_symbols: set[str]) -> None:
        for sym in list(self._trail_state):
            if sym not in open_symbols:
                self._trail_state.pop(sym, None)
        for sym in list(self._be_armed):
            if sym not in open_symbols:
                self._be_armed.pop(sym, None)
        for sym in list(self._breakout_state):
            if sym not in open_symbols:
                self._breakout_state.pop(sym, None)
        for sym in list(self._pending_exit):
            if sym not in open_symbols:
                self._pending_exit.discard(sym)
        for sym in list(self._cooldown_until):
            if sym not in open_symbols:
                self._cooldown_until.pop(sym, None)
        for sym in list(self._fail_count):
            if sym not in open_symbols:
                self._fail_count.pop(sym, None)
        for sym in list(self._fail_since):
            if sym not in open_symbols:
                self._fail_since.pop(sym, None)
        for sym in list(self._last_warn_at):
            if sym not in open_symbols:
                self._last_warn_at.pop(sym, None)
        for sym in list(self._last_exit_ctx):
            if sym not in open_symbols:
                self._last_exit_ctx.pop(sym, None)
        for sym in list(self._last_valid_pnl):
            if sym not in open_symbols:
                self._last_valid_pnl.pop(sym, None)
        for sym in list(self._feed_warn_at):
            if sym not in open_symbols:
                self._feed_warn_at.pop(sym, None)

    def _in_cooldown(self, symbol: str, now: float) -> bool:
        return now < self._cooldown_until.get(symbol, 0.0)

    def _log_exit_decision(self, ctx: ExitContext) -> None:
        if ctx.exit_reason == "vol_accel_tp":
            logger.info(
                "⚡ [변동성 칼익절] %s pnl=%.2f%% elapsed=%.1fs",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
                ctx.elapsed_sec,
            )
            return
        if ctx.exit_type == ExitType.TRAILING_STOP:
            logger.info(
                "📈 [전략 익절] %s 트레일링 스톱 pnl=%.2f%% elapsed=%.1fs",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
                ctx.elapsed_sec,
            )
            return
        if ctx.is_strategic:
            if ctx.exit_type == ExitType.TAKE_PROFIT:
                logger.info(
                    "🎉 [전략 매도] %s 익절 달성 pnl=%.2f%% elapsed=%.1fs",
                    ctx.strategy_id,
                    ctx.pnl_pct * 100.0,
                    ctx.elapsed_sec,
                )
            else:
                logger.info(
                    "🚨 [전략 손절] %s 손절 컷 pnl=%.2f%% elapsed=%.1fs",
                    ctx.strategy_id,
                    ctx.pnl_pct * 100.0,
                    ctx.elapsed_sec,
                )
        elif ctx.exit_type == ExitType.PANIC_GUARD:
            logger.info(
                "⚡ [🚨 긴급 청산] %s BTC 패닉 가드 발동 pnl=%.2f%%",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
            )
        elif ctx.exit_reason == "safety_timeout":
            logger.info(
                "⏱️ [🚨 긴급 청산] %s 안전망 타임아웃 pnl=%.2f%% elapsed=%.0fs",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
                ctx.elapsed_sec,
            )
        elif ctx.exit_reason == "stale_no_momentum":
            logger.info(
                "⏱️ [🚨 긴급 청산] %s 모멘텀 부재 조기청산 pnl=%.2f%% elapsed=%.0fs",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
                ctx.elapsed_sec,
            )
        elif ctx.exit_reason == "spike_be":
            logger.info(
                "🛡️ [🚨 긴급 청산] %s 본전 가드 pnl=%.2f%% elapsed=%.1fs",
                ctx.strategy_id,
                ctx.pnl_pct * 100.0,
                ctx.elapsed_sec,
            )
        else:
            logger.info(
                "⏱️ [🚨 긴급 청산] %s %.0f초 경과 타임아웃 pnl=%.2f%%",
                ctx.strategy_id,
                ctx.elapsed_sec,
                ctx.pnl_pct * 100.0,
            )

    async def _attempt_exit(
        self,
        market: str,
        symbol: str,
        ctx: ExitContext,
    ) -> None:
        now = time.monotonic()
        self._last_exit_ctx[symbol] = ctx
        if self._in_cooldown(symbol, now):
            return

        if symbol not in self._pending_exit:
            self._pending_exit.add(symbol)
            self._log_exit_decision(ctx)

        ok = await self._executor.close_position(market, ctx)
        if ok:
            self._clear_symbol_state(symbol)
            return

        cooldown = float(get_param("exit_sell_cooldown_sec", 2.0))
        max_fails = int(get_param("exit_feed_error_max_fails", 5))
        max_sec = float(get_param("exit_feed_error_max_sec", 5.0))

        self._cooldown_until[symbol] = now + cooldown
        self._fail_count[symbol] = self._fail_count.get(symbol, 0) + 1
        if symbol not in self._fail_since:
            self._fail_since[symbol] = now

        fail_n = self._fail_count[symbol]
        fail_elapsed = now - self._fail_since[symbol]

        if now - self._last_warn_at.get(symbol, 0.0) >= cooldown:
            self._last_warn_at[symbol] = now
            logger.warning(
                "매도 보류 [%s] 호가 없음 — %.1fs 후 재시도 (fail=%d)",
                symbol,
                cooldown,
                fail_n,
            )

        if fail_n >= max_fails or fail_elapsed >= max_sec:
            feed_ctx = ExitContext(
                strategy_id=ctx.strategy_id,
                exit_type=ExitType.FEED_ERROR,
                exit_reason="no_quote",
                pnl_pct=0.0,
                elapsed_sec=ctx.elapsed_sec,
                is_strategic=False,
            )
            evicted = await self._executor.force_evict_ghost_position(
                market, feed_ctx
            )
            if evicted:
                self._clear_symbol_state(symbol)

    def _evaluate_spike(
        self,
        symbol: str,
        pnl_pct: float,
        elapsed_sec: float,
        entry_ts_ms: int,
    ) -> ExitContext | None:
        spike_trail_activate = float(
            get_param("strat_spike_trail_activate_pct", 0.008)
        )
        spike_trail_drawdown = float(
            get_param("strat_spike_trail_drawdown_pct", 0.006)
        )
        spike_sl = float(get_param("strat_spike_sl_pct", 0.005))
        spike_be_arm = float(get_param("strat_spike_be_arm_pct", 0.008))
        spike_be_exit = float(get_param("strat_spike_be_exit_pct", 0.0))
        spike_timeout = int(get_param("strat_spike_timeout_sec", 60))

        if pnl_pct <= -spike_sl:
            return ExitContext(
                strategy_id=STRAT_SPIKE_ID,
                exit_type=ExitType.STOP_LOSS,
                exit_reason="fixed_sl",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=True,
            )

        if entry_ts_ms <= 0:
            return None

        if elapsed_sec >= spike_timeout:
            return ExitContext(
                strategy_id=STRAT_SPIKE_ID,
                exit_type=ExitType.TIMEOUT,
                exit_reason="spike_timeout",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=False,
            )

        if pnl_pct >= spike_be_arm:
            self._be_armed[symbol] = True
        if self._be_armed.get(symbol) and pnl_pct <= spike_be_exit:
            return ExitContext(
                strategy_id=STRAT_SPIKE_ID,
                exit_type=ExitType.TIMEOUT,
                exit_reason="spike_be",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=False,
            )

        if pnl_pct >= spike_trail_activate:
            peak = self._trail_state.get(symbol, pnl_pct)
            peak = max(peak, pnl_pct)
            self._trail_state[symbol] = peak
            if pnl_pct <= peak - spike_trail_drawdown:
                return ExitContext(
                    strategy_id=STRAT_SPIKE_ID,
                    exit_type=ExitType.TAKE_PROFIT,
                    exit_reason="trail_tp",
                    pnl_pct=pnl_pct,
                    elapsed_sec=elapsed_sec,
                    is_strategic=True,
                )

        return None

    def _evaluate_breakout(
        self,
        symbol: str,
        market: str,
        pnl_pct: float,
        elapsed_sec: float,
        entry_ts_ms: int,
    ) -> ExitContext | None:
        if entry_ts_ms <= 0:
            return None

        safety_timeout = int(
            get_param("strat_breakout_safety_timeout_sec", 900)
        )
        stale_exit_sec = int(get_param("strat_breakout_stale_exit_sec", 600))
        stale_min_pnl = float(
            get_param("strat_breakout_stale_min_pnl_pct", 0.005)
        )
        sl_pct = float(get_param("strat_breakout_sl_pct", 0.025))
        trail_activate = float(
            get_param("strat_breakout_trail_activate_pct", 0.018)
        )
        trail_pullback = float(
            get_param("strat_breakout_trail_pullback_pct", 0.006)
        )
        vol_accel_mult = float(get_param("strat_breakout_vol_accel_mult", 2.5))
        vol_accel_tp = float(get_param("strat_breakout_vol_accel_tp_pct", 0.035))

        if pnl_pct <= -sl_pct:
            return ExitContext(
                strategy_id=STRAT_BREAKOUT_ID,
                exit_type=ExitType.STOP_LOSS,
                exit_reason="fixed_sl",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=True,
            )

        if self._minute_range is not None and pnl_pct >= vol_accel_tp:
            accel = self._minute_range.range_accel_ratio(market)
            if accel is not None and accel >= vol_accel_mult:
                return ExitContext(
                    strategy_id=STRAT_BREAKOUT_ID,
                    exit_type=ExitType.TAKE_PROFIT,
                    exit_reason="vol_accel_tp",
                    pnl_pct=pnl_pct,
                    elapsed_sec=elapsed_sec,
                    is_strategic=True,
                )

        st = self._breakout_state.setdefault(symbol, _BreakoutExitState())

        if pnl_pct > trail_activate:
            st.trail_armed = True
            st.max_pnl = max(st.max_pnl, pnl_pct)

        if st.trail_armed and st.max_pnl > trail_activate:
            if pnl_pct <= st.max_pnl - trail_pullback:
                return ExitContext(
                    strategy_id=STRAT_BREAKOUT_ID,
                    exit_type=ExitType.TRAILING_STOP,
                    exit_reason="trail_pullback",
                    pnl_pct=pnl_pct,
                    elapsed_sec=elapsed_sec,
                    is_strategic=True,
                )

        if (
            elapsed_sec >= stale_exit_sec
            and not st.trail_armed
            and st.max_pnl < stale_min_pnl
        ):
            return ExitContext(
                strategy_id=STRAT_BREAKOUT_ID,
                exit_type=ExitType.TIMEOUT,
                exit_reason="stale_no_momentum",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=False,
            )

        if elapsed_sec >= safety_timeout:
            return ExitContext(
                strategy_id=STRAT_BREAKOUT_ID,
                exit_type=ExitType.TIMEOUT,
                exit_reason="safety_timeout",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=False,
            )

        return None

    async def _dispatch_exit(
        self,
        market: str,
        symbol: str,
        ctx: ExitContext,
    ) -> None:
        now = time.monotonic()
        if self._in_cooldown(symbol, now):
            return
        if ctx.strategy_id == STRAT_SPIKE_ID:
            self._trail_state.pop(symbol, None)
            self._be_armed.pop(symbol, None)
        await self._attempt_exit(market, symbol, ctx)

    async def run(self) -> None:
        """메인 폴링 루프."""
        while True:
            if self._shutdown is not None and self._shutdown.is_set():
                return

            poll = float(get_param("position_exit_poll_sec", 0.3))
            await asyncio.sleep(poll)

            try:
                positions = await self._position.get_all_positions()
                now_ms = int(time.time() * 1000)
                now_mono = time.monotonic()
                open_symbols = {
                    sym for sym, pos in positions.items() if pos.volume > 0
                }
                self._clear_stale_state(open_symbols)

                panic = (
                    self._btc_monitor is not None
                    and self._btc_monitor.is_panic()
                )

                for symbol, pos in positions.items():
                    try:
                        await self._process_position(
                            symbol,
                            pos,
                            now_ms,
                            now_mono,
                            panic_mode=panic,
                        )
                    except Exception:
                        logger.exception(
                            "position_exit_monitor [%s] 예외", symbol
                        )

            except Exception:
                logger.exception("position_exit_monitor 예외")

    async def _process_position(
        self,
        symbol: str,
        pos: object,
        now_ms: int,
        now_mono: float,
        *,
        panic_mode: bool = False,
    ) -> None:
        from src.risk.position import Position

        if not isinstance(pos, Position):
            return
        if pos.volume <= 0 or pos.avg_price <= 0:
            return
        strat = pos.strategy_id
        if strat not in (STRAT_SPIKE_ID, STRAT_BREAKOUT_ID):
            return
        if self._in_cooldown(symbol, now_mono):
            return

        market = f"KRW-{symbol}"
        mark = float(self._price_feed.get(market, 0.0) or 0.0)
        elapsed_sec = self._safe_elapsed_sec(now_ms, pos.entry_ts_ms)

        if mark <= 0:
            self._log_feed_calc_error(symbol, now_mono)
            if panic_mode:
                panic_ctx = ExitContext(
                    strategy_id=strat,
                    exit_type=ExitType.PANIC_GUARD,
                    exit_reason="btc_panic",
                    pnl_pct=0.0,
                    elapsed_sec=elapsed_sec,
                    is_strategic=False,
                )
                await self._attempt_exit(market, symbol, panic_ctx)
                return
            if symbol in self._pending_exit or symbol in self._fail_since:
                last_ctx = self._last_exit_ctx.get(symbol)
                if last_ctx is not None:
                    await self._attempt_exit(market, symbol, last_ctx)
                return
            max_hold = max(
                int(get_param("strat_spike_timeout_sec", 60)),
                int(get_param("strat_breakout_safety_timeout_sec", 900)),
            )
            if elapsed_sec >= max_hold and pos.entry_ts_ms > 0:
                feed_ctx = ExitContext(
                    strategy_id=strat,
                    exit_type=ExitType.FEED_ERROR,
                    exit_reason="no_price_feed",
                    pnl_pct=0.0,
                    elapsed_sec=elapsed_sec,
                    is_strategic=False,
                )
                evicted = await self._executor.force_evict_ghost_position(
                    market, feed_ctx
                )
                if evicted:
                    self._clear_symbol_state(symbol)
            return

        pnl_pct = self._safe_pnl_pct(mark, pos.avg_price)
        if pnl_pct is None:
            return

        self._last_valid_pnl[symbol] = pnl_pct

        if panic_mode:
            ctx = ExitContext(
                strategy_id=strat,
                exit_type=ExitType.PANIC_GUARD,
                exit_reason="btc_panic",
                pnl_pct=pnl_pct,
                elapsed_sec=elapsed_sec,
                is_strategic=False,
            )
            await self._dispatch_exit(market, symbol, ctx)
            return

        ctx: ExitContext | None = None
        if strat == STRAT_SPIKE_ID:
            ctx = self._evaluate_spike(
                symbol, pnl_pct, elapsed_sec, pos.entry_ts_ms
            )
        elif strat == STRAT_BREAKOUT_ID:
            ctx = self._evaluate_breakout(
                symbol, market, pnl_pct, elapsed_sec, pos.entry_ts_ms
            )

        if ctx is not None:
            await self._dispatch_exit(market, symbol, ctx)


async def run_position_exit_monitor(
    position: PositionTracker,
    executor: OrderExecutor,
    price_feed: dict[str, float],
    shutdown_event: asyncio.Event | None = None,
    btc_monitor: BtcTrendMonitor | None = None,
    minute_range: MinuteRangeTracker | None = None,
) -> None:
    """PositionExitMonitor thin wrapper."""
    monitor = PositionExitMonitor(
        position,
        executor,
        price_feed,
        btc_monitor=btc_monitor,
        shutdown_event=shutdown_event,
        minute_range=minute_range,
    )
    await monitor.run()
