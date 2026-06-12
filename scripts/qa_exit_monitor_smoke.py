"""QA smoke test for exit_monitor dual-engine paths."""

from __future__ import annotations

import asyncio
import sys
import time
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.data.minute_range import MinuteRangeTracker
from src.exchange.executor import CALC_ERROR_PNL, OrderExecutor
from src.risk.position import PositionTracker
from src.strategies.exit_monitor import PositionExitMonitor
from src.strategies.exit_types import ExitContext, ExitType
from src.strategies.ids import STRAT_BREAKOUT_ID, STRAT_SPIKE_ID


class FakeExecutor:
    def __init__(self) -> None:
        self.close_calls = 0
        self.evict_calls = 0
        self.close_ok_after = 999

    async def close_position(self, market: str, ctx: ExitContext) -> bool:
        self.close_calls += 1
        return self.close_calls >= self.close_ok_after

    async def force_evict_ghost_position(
        self, market: str, ctx: ExitContext
    ) -> bool:
        self.evict_calls += 1
        return True


def _monitor(
    price_feed: dict[str, float],
    minute_range: MinuteRangeTracker | None = None,
) -> tuple[PositionExitMonitor, FakeExecutor]:
    tracker = PositionTracker()
    executor = FakeExecutor()
    mon = PositionExitMonitor(
        tracker,
        executor,  # type: ignore[arg-type]
        price_feed,
        minute_range=minute_range,
    )
    return mon, executor


async def test_mark_missing_retry() -> None:
    tracker = PositionTracker()
    await tracker.apply_fill(
        "TEST",
        "BID",
        100.0,
        1.0,
        strategy_id=STRAT_SPIKE_ID,
        entry_ts_ms=int(time.time() * 1000),
    )
    price_feed: dict[str, float] = {"KRW-TEST": 100.0}
    executor = FakeExecutor()
    executor.close_ok_after = 999

    mon = PositionExitMonitor(tracker, executor, price_feed)  # type: ignore[arg-type]
    ctx = ExitContext(
        strategy_id=STRAT_SPIKE_ID,
        exit_type=ExitType.TIMEOUT,
        exit_reason="spike_timeout",
        pnl_pct=0.0,
        elapsed_sec=61.0,
        is_strategic=False,
    )

    await mon._attempt_exit("KRW-TEST", "TEST", ctx)
    assert mon._fail_count.get("TEST", 0) == 1

    price_feed["KRW-TEST"] = 0.0
    mon._cooldown_until["TEST"] = 0.0
    pos = (await tracker.get_all_positions())["TEST"]
    await mon._process_position("TEST", pos, int(time.time() * 1000), time.monotonic())
    assert executor.close_calls >= 2
    print("PASS test_mark_missing_retry")


async def test_ghost_evict_only_clears_on_success() -> None:
    tracker = PositionTracker()
    await tracker.apply_fill(
        "GHOST",
        "BID",
        50.0,
        2.0,
        strategy_id=STRAT_SPIKE_ID,
        entry_ts_ms=int(time.time() * 1000),
    )

    class FailEvict(FakeExecutor):
        async def force_evict_ghost_position(
            self, market: str, ctx: ExitContext
        ) -> bool:
            return False

    executor = FailEvict()
    mon = PositionExitMonitor(tracker, executor, {"KRW-GHOST": 50.0})  # type: ignore[arg-type]
    ctx = ExitContext(
        strategy_id=STRAT_SPIKE_ID,
        exit_type=ExitType.STOP_LOSS,
        exit_reason="fixed_sl",
        pnl_pct=-0.05,
        elapsed_sec=5.0,
        is_strategic=True,
    )
    mon._fail_count["GHOST"] = 5
    mon._fail_since["GHOST"] = time.monotonic() - 10
    mon._pending_exit.add("GHOST")
    mon._last_exit_ctx["GHOST"] = ctx
    await mon._attempt_exit("KRW-GHOST", "GHOST", ctx)
    assert "GHOST" in mon._pending_exit
    print("PASS test_ghost_evict_only_clears_on_success")


async def test_safe_pnl_none() -> None:
    assert PositionExitMonitor._safe_pnl_pct(0.0, 100.0) is None
    assert PositionExitMonitor._safe_pnl_pct(100.0, 0.0) is None
    pnl = PositionExitMonitor._safe_pnl_pct(110.0, 100.0)
    assert pnl is not None and abs(pnl - 0.1) < 1e-9
    print("PASS test_safe_pnl_none")


async def test_spike_sl_half_pct() -> None:
    mon, _ = _monitor({})
    ctx = mon._evaluate_spike("X", -0.006, 10.0, int(time.time() * 1000))
    assert ctx is not None
    assert ctx.exit_type == ExitType.STOP_LOSS
    assert ctx.exit_reason == "fixed_sl"
    print("PASS test_spike_sl_half_pct")


async def test_breakout_sl_2pct() -> None:
    mon, _ = _monitor({})
    ctx = mon._evaluate_breakout(
        "X", "KRW-X", -0.031, 100.0, int(time.time() * 1000)
    )
    assert ctx is not None
    assert ctx.exit_type == ExitType.STOP_LOSS
    assert ctx.exit_reason == "fixed_sl"
    print("PASS test_breakout_sl_2pct")


async def test_breakout_trail_only_above_18() -> None:
    mon, _ = _monitor({})
    entry = int(time.time() * 1000)

    ctx_low = mon._evaluate_breakout("X", "KRW-X", 0.015, 30.0, entry)
    assert ctx_low is None
    assert not mon._breakout_state["X"].trail_armed

    ctx_arm = mon._evaluate_breakout("X", "KRW-X", 0.020, 30.0, entry)
    assert ctx_arm is None
    assert mon._breakout_state["X"].trail_armed
    assert mon._breakout_state["X"].max_pnl == 0.020

    ctx_pullback = mon._evaluate_breakout("X", "KRW-X", 0.013, 35.0, entry)
    assert ctx_pullback is not None
    assert ctx_pullback.exit_type == ExitType.TRAILING_STOP
    assert ctx_pullback.exit_reason == "trail_pullback"
    print("PASS test_breakout_trail_only_above_18")


async def test_breakout_stale_no_momentum() -> None:
    mon, _ = _monitor({})
    entry = int(time.time() * 1000)
    ctx = mon._evaluate_breakout(
        "X", "KRW-X", 0.003, 601.0, entry
    )
    assert ctx is not None
    assert ctx.exit_type == ExitType.TIMEOUT
    assert ctx.exit_reason == "stale_no_momentum"
    print("PASS test_breakout_stale_no_momentum")


async def test_breakout_safety_timeout() -> None:
    from src.strategies.exit_monitor import _BreakoutExitState

    mon, _ = _monitor({})
    mon._breakout_state["X"] = _BreakoutExitState(
        trail_armed=True, max_pnl=0.01
    )
    ctx = mon._evaluate_breakout(
        "X", "KRW-X", 0.01, 901.0, int(time.time() * 1000)
    )
    assert ctx is not None
    assert ctx.exit_type == ExitType.TIMEOUT
    assert ctx.exit_reason == "safety_timeout"
    print("PASS test_breakout_safety_timeout")


async def test_last_valid_pnl_freeze() -> None:
    tracker = PositionTracker()
    await tracker.apply_fill(
        "FREEZE",
        "BID",
        100.0,
        1.0,
        strategy_id=STRAT_SPIKE_ID,
        entry_ts_ms=int(time.time() * 1000),
    )
    price_feed: dict[str, float] = {"KRW-FREEZE": 110.0}
    mon, _ = _monitor(price_feed)
    pos = (await tracker.get_all_positions())["FREEZE"]
    now_ms = int(time.time() * 1000)
    now_mono = time.monotonic()

    await mon._process_position("FREEZE", pos, now_ms, now_mono)
    assert abs(mon._last_valid_pnl["FREEZE"] - 0.1) < 1e-9

    price_feed["KRW-FREEZE"] = 0.0
    mon._feed_warn_at["FREEZE"] = 0.0
    await mon._process_position("FREEZE", pos, now_ms, now_mono)
    assert abs(mon._last_valid_pnl["FREEZE"] - 0.1) < 1e-9
    print("PASS test_last_valid_pnl_freeze")


class _MockNotifier:
    def __init__(self) -> None:
        self.immediate: list[str] = []
        self.fills: list[tuple] = []

    async def send_immediate(self, text: str) -> None:
        self.immediate.append(text)

    async def send_trade_fill(self, *args, **kwargs) -> None:
        self.fills.append((args, kwargs))


def _minimal_executor(
    tracker: PositionTracker, price_feed: dict[str, float], notifier: _MockNotifier
) -> OrderExecutor:
    return OrderExecutor(
        bus=MagicMock(),
        exchange=MagicMock(),
        position=tracker,
        guard=MagicMock(),
        latency=MagicMock(),
        async_logger=AsyncMock(),
        price_feed=price_feed,
        notifier=notifier,
    )


async def test_force_evict_rest_settlement() -> None:
    tracker = PositionTracker()
    krw_before = await tracker.get_krw()
    await tracker.apply_fill(
        "EVICT",
        "BID",
        100.0,
        10.0,
        strategy_id=STRAT_SPIKE_ID,
        entry_ts_ms=int(time.time() * 1000),
    )
    krw_after_buy = await tracker.get_krw()

    price_feed: dict[str, float] = {"KRW-EVICT": 100.0}
    notifier = _MockNotifier()
    executor = _minimal_executor(tracker, price_feed, notifier)
    ctx = ExitContext(
        strategy_id=STRAT_SPIKE_ID,
        exit_type=ExitType.FEED_ERROR,
        exit_reason="no_quote",
        pnl_pct=0.0,
        elapsed_sec=6.0,
        is_strategic=False,
    )

    with patch.object(
        executor, "_fetch_rest_trade_price", new=AsyncMock(return_value=110.0)
    ):
        ok = await executor.force_evict_ghost_position("KRW-EVICT", ctx)

    assert ok
    pos = await tracker.get_position("EVICT")
    assert pos.volume == 0
    krw_after = await tracker.get_krw()
    assert krw_after > krw_after_buy
    assert krw_after > krw_before
    assert len(notifier.fills) == 1
    assert len(notifier.immediate) == 0
    print("PASS test_force_evict_rest_settlement")


async def test_force_evict_rest_fail_calc_error() -> None:
    tracker = PositionTracker()
    await tracker.apply_fill(
        "FAIL",
        "BID",
        50.0,
        2.0,
        strategy_id=STRAT_SPIKE_ID,
        entry_ts_ms=int(time.time() * 1000),
    )
    krw_after_buy = await tracker.get_krw()

    price_feed: dict[str, float] = {"KRW-FAIL": 50.0}
    notifier = _MockNotifier()
    executor = _minimal_executor(tracker, price_feed, notifier)
    ctx = ExitContext(
        strategy_id=STRAT_SPIKE_ID,
        exit_type=ExitType.FEED_ERROR,
        exit_reason="no_quote",
        pnl_pct=0.0,
        elapsed_sec=6.0,
        is_strategic=False,
    )

    with patch(
        "src.exchange.executor._fetch_rest_trade_price_sync",
        return_value=None,
    ):
        ok = await executor.force_evict_ghost_position("KRW-FAIL", ctx)

    assert ok
    pos = await tracker.get_position("FAIL")
    assert pos.volume == 0
    assert await tracker.get_krw() == krw_after_buy
    assert len(notifier.immediate) == 1
    assert CALC_ERROR_PNL in notifier.immediate[0]
    assert len(notifier.fills) == 0
    print("PASS test_force_evict_rest_fail_calc_error")


async def test_breakout_vol_accel_tp() -> None:
    tracker = MinuteRangeTracker(lookback_bars=5)
    market = "KRW-PUMP"
    base_ts = 1_700_000_000_000
    for i in range(5):
        minute_ts = base_ts + i * 60_000
        tracker.on_candle(market, 100.0, 99.0, minute_ts)
        tracker.on_candle(market, 100.0, 99.0, minute_ts + 30_000)
    pump_ts = base_ts + 5 * 60_000
    tracker.on_candle(market, 110.0, 100.0, pump_ts)

    mon, _ = _monitor({}, minute_range=tracker)
    ratio = tracker.range_accel_ratio(market)
    assert ratio is not None and ratio >= 2.5

    ctx = mon._evaluate_breakout(
        "PUMP", market, 0.046, 120.0, int(time.time() * 1000)
    )
    assert ctx is not None
    assert ctx.exit_type == ExitType.TAKE_PROFIT
    assert ctx.exit_reason == "vol_accel_tp"
    print("PASS test_breakout_vol_accel_tp")


async def main() -> None:
    await test_safe_pnl_none()
    await test_last_valid_pnl_freeze()
    await test_force_evict_rest_settlement()
    await test_force_evict_rest_fail_calc_error()
    await test_mark_missing_retry()
    await test_ghost_evict_only_clears_on_success()
    await test_spike_sl_half_pct()
    await test_breakout_sl_2pct()
    await test_breakout_trail_only_above_18()
    await test_breakout_stale_no_momentum()
    await test_breakout_safety_timeout()
    await test_breakout_vol_accel_tp()
    print("ALL QA SMOKE TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
