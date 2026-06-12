"""
upbot_hft 최상위 오케스트레이터.

코루틴 조립·구동 및 SIGINT/SIGTERM 우아한 종료(Graceful Shutdown) 담당.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import signal
import sys
import time
from typing import Any

import pyupbit

from config.environment import (
    FORCE_BUY_TEST,
    TRADING_MODE,
    TradingMode,
    SystemStatus,
    set_system_status,
    validate_config,
)
from config.trading_params import (
    PARAMS_FILE,
    SCANNER_PARAM_KEYS,
    get_param,
    get_scanner_params_snapshot,
    reload_params,
)
from src.infrastructure.scanner_feedback import (
    FeedbackReason,
    ScannerFeedbackContext,
    emit as emit_scanner_feedback,
)
from src.agents.macro_agent import MacroAgent
from src.core.clock import LatencyKind, LatencyTracker
from src.core.event_bus import (
    EventBus,
    EventType,
    CandleEvent,
    OrderEvent,
    ResyncEvent,
    SignalAction,
    SignalEvent,
    TickerEvent,
    TradeEvent,
)
from src.data.candle_builder import CandleBuilder
from src.data.minute_range import MinuteRangeTracker
from src.data.orderbook import OrderbookManager
from src.exchange.connection import SubscriptionSpec, WebSocketConnection
from src.exchange.executor import (
    DryRunExchange,
    MockExchange,
    OrderExecutor,
    create_exchange,
    _STRATEGY_SLOT_LIMITS,
)
from src.exchange.price_feed import BTC_MARKET, BtcTrendMonitor, MarketTickerCache
from src.exchange.listener import WebSocketListener
from src.infrastructure.async_logger import AsyncLogger
from src.infrastructure.logging_setup import install_async_logging, stop_async_logging
from src.infrastructure.load_monitor import LoadMonitor
from src.infrastructure.throttled_notifier import ThrottledNotifier
from src.infrastructure.liquidity_tier import LiquidityTierRegistry
from src.infrastructure.orderbook_flow import OrderbookFlowTracker
from src.infrastructure.volume_scanner import VolumeScanner
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker
from src.strategies.exit_monitor import run_position_exit_monitor
from src.strategies.multi_track_runner import MultiTrackStrategyRunner
from src.strategies.strat_breakout import StratBreakoutStrategy
from src.strategies.strat_spike import StratSpikeStrategy

install_async_logging(level=logging.INFO)
logger = logging.getLogger("main_hft")


class HftOrchestrator:
    """
    HFT 프레임워크 오케스트레이터.

    DI로 모든 컴포넌트를 조립하고 백그라운드 태스크를 관리합니다.
    """

    def __init__(self) -> None:
        validate_config()

        self._bus = EventBus()
        self._price_feed: dict[str, float] = {}
        self._tasks: list[asyncio.Task[Any]] = []
        self._shutdown_event = asyncio.Event()
        self._active_targets: list[str] = []
        self._active_lock = asyncio.Lock()
        self._target_timers: dict[str, float] = {}
        self._holding_markets: set[str] = set()
        self._all_markets: list[str] = []
        self._scanner_baseline_notional: dict[str, float] = {}
        self._scanner_bursts_since_feedback = 0
        self._scanner_targets_added_since_feedback = 0
        self._scanner_slots_denied = 0
        self._volume_scanner: VolumeScanner | None = None
        self._sub_queue: asyncio.Queue[SubscriptionSpec] = asyncio.Queue()
        self._ws_subscribed_targets: set[str] = set()
        self._force_buy_test_markets: set[str] = set()
        self._effective_scanner_max = int(get_param("scanner_max_targets", 20))
        self._btc_monitor = BtcTrendMonitor()
        self._ticker_cache = MarketTickerCache()
        self._liquidity_tier = LiquidityTierRegistry()
        self._orderbook_flow = OrderbookFlowTracker()

        self._guard: CircuitBreaker | None = None

        async def on_latency_breach(kind: LatencyKind, streak: int) -> None:
            if self._guard:
                await self._guard.record_latency_breach(kind, streak)

        self._latency = LatencyTracker(
            ingress_threshold_ms=float(get_param("ingress_ms", 100)),
            egress_threshold_ms=float(get_param("egress_ms", 200)),
            streak_limit=int(get_param("latency_streak", 3)),
            on_breach=on_latency_breach,
        )
        self._load_monitor = LoadMonitor(self._latency)

        self._position = PositionTracker()
        self._guard = CircuitBreaker(self._position)
        self._async_logger = AsyncLogger()

        self._exchange = create_exchange(
            self._position,
            self._price_feed,
            {},
        )
        self._mock_exchange = (
            self._exchange if isinstance(self._exchange, MockExchange) else None
        )

        self._orderbook_mgr = OrderbookManager(
            self._bus,
            mock_exchange=self._mock_exchange,
            price_feed=self._price_feed,
        )
        if isinstance(self._exchange, DryRunExchange):
            self._exchange.set_orderbook_manager(self._orderbook_mgr)
        self._candle_builder = CandleBuilder(self._bus, self._latency)
        self._minute_range = MinuteRangeTracker(
            lookback_bars=int(get_param("strat_breakout_minute_range_bars", 5)),
        )
        async def _ob_snap(market: str):
            return await self._orderbook_mgr.get_snapshot(market)

        self._strategy_runner = MultiTrackStrategyRunner(
            self._bus,
            [
                StratSpikeStrategy(
                    self._latency,
                    orderbook_provider=_ob_snap,
                    btc_monitor=self._btc_monitor,
                    tier_provider=self._liquidity_tier.is_small_cap,
                    notional_provider=self._rolling_notional,
                    min_notional_resolver=self._liquidity_tier.effective_min_notional,
                    allowed_markets_provider=self._allowed_markets_sync,
                ),
                StratBreakoutStrategy(
                    self._latency,
                    btc_monitor=self._btc_monitor,
                    notional_provider=self._rolling_notional,
                    day_change_provider=self._ticker_cache.get_daily_change,
                    tier_provider=self._liquidity_tier.is_large_or_medium,
                    orderbook_provider=_ob_snap,
                    flow_provider=self._orderbook_flow.get_buy_flow_krw,
                    min_notional_resolver=self._liquidity_tier.effective_min_notional,
                    allowed_markets_provider=self._allowed_markets_sync,
                ),
            ],
            slot_available=self._strategy_slot_available,
            tier_is_small_cap=self._liquidity_tier.is_small_cap,
        )
        self._macro_agent = MacroAgent(self._bus, self._latency)
        self._notifier = ThrottledNotifier(
            self._position, self._latency, self._price_feed
        )

        self._listener = WebSocketListener(
            self._bus,
            self._latency,
            on_resync=self._on_resync,
        )
        self._ws = WebSocketConnection(
            markets=[],
            on_message=self._listener.handle_raw_message,
            on_reconnect=self._on_ws_reconnect,
        )

        self._executor = OrderExecutor(
            bus=self._bus,
            exchange=self._exchange,
            position=self._position,
            guard=self._guard,
            latency=self._latency,
            async_logger=self._async_logger,
            price_feed=self._price_feed,
            allowed_markets_provider=self._allowed_markets_sync,
            on_market_flattened=self._on_market_flattened,
            notifier=self._notifier,
        )

    async def _on_resync(self, event: ResyncEvent) -> None:
        """sequential_id 불일치 — 로컬 스냅샷만 무효화 (기본: 소켓 재연결 없음)."""
        await self._orderbook_mgr.on_resync(event)
        self._listener.reset_sequence(event.market)
        if bool(get_param("resync_full_socket", False)) and not self._ws.is_mock:
            await self._ws.resubscribe()

    async def _on_ws_reconnect(self) -> None:
        logger.info("WebSocket 재연결 완료")

    def _sync_effective_scanner_max(self) -> None:
        """config scanner_max_targets 상승 시 effective cap 동기화."""
        config_max = int(get_param("scanner_max_targets", 20))
        if config_max > self._effective_scanner_max:
            logger.info(
                "scanner effective max %d → %d (config)",
                self._effective_scanner_max,
                config_max,
            )
            self._effective_scanner_max = config_max

    def _get_effective_max_targets(self) -> int:
        config_max = int(get_param("scanner_max_targets", 20))
        return min(self._effective_scanner_max, config_max)

    async def _strategy_slot_available(self, strategy_id: str) -> bool:
        param_key = _STRATEGY_SLOT_LIMITS.get(strategy_id)
        if not param_key:
            return True
        limit = int(get_param(param_key, 0))
        if limit <= 0:
            return False
        open_count = await self._position.count_open_by_strategy(strategy_id)
        return open_count < limit

    def _allowed_markets_sync(self) -> set[str]:
        """전략/주문 허용 종목: active_targets + 보유 종목."""
        return set(self._active_targets) | set(self._holding_markets)

    def _rolling_notional(self, market: str) -> float:
        if self._volume_scanner is None:
            return 0.0
        return self._volume_scanner.get_rolling_notional(market)

    def _subscription_spec_for_targets(self) -> SubscriptionSpec:
        targets = sorted(set(self._active_targets) | set(self._holding_markets))
        targets_set = set(targets)
        targets_set.add(BTC_MARKET)
        merged = sorted(targets_set)
        return SubscriptionSpec(
            trade_codes=merged,
            ticker_codes=merged,
            orderbook_codes=merged,
        ).normalized()

    async def _enqueue_subscription_refresh(self) -> None:
        """구독 갱신 요청을 큐에 넣고 coalesce (최신 스펙만 유지)."""
        spec = self._subscription_spec_for_targets()
        while not self._sub_queue.empty():
            try:
                self._sub_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        await self._sub_queue.put(spec)

    async def _subscription_worker_loop(self) -> None:
        """구독 변경을 단일 writer로 직렬 처리."""
        while not self._shutdown_event.is_set():
            spec = await self._sub_queue.get()
            while not self._sub_queue.empty():
                try:
                    spec = self._sub_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

            targets = set(spec.trade_codes)
            removed = self._ws_subscribed_targets - targets
            added = targets - self._ws_subscribed_targets
            for market in removed:
                self._listener.reset_sequence(market)
            for market in added:
                self._listener.mark_subscription_transition(market)

            await self._ws.update_subscriptions(
                trade_codes=spec.trade_codes,
                ticker_codes=spec.ticker_codes,
                orderbook_codes=spec.orderbook_codes,
            )
            self._ws_subscribed_targets = targets
            self._sub_queue.task_done()

    async def _btc_feed_consumer(self, queue: asyncio.Queue) -> None:
        """KRW-BTC 시세 기록 + 전 종목 티커 캐시 갱신."""
        while True:
            event = await queue.get()
            try:
                if isinstance(event, TradeEvent):
                    self._price_feed[event.market] = event.trade_price
                    if event.market == BTC_MARKET:
                        self._btc_monitor.record(
                            event.trade_timestamp_ms, event.trade_price
                        )
                elif isinstance(event, TickerEvent):
                    self._price_feed[event.market] = event.trade_price
                    self._ticker_cache.update(event)
                    if event.market == BTC_MARKET:
                        self._btc_monitor.record(
                            event.timestamp_ms, event.trade_price
                        )
            except Exception:
                logger.exception("btc_feed_consumer 예외")
            finally:
                queue.task_done()

    async def _on_market_flattened(self, market: str) -> None:
        """보유수량 0 종목을 타겟에서 제거하고 구독 축소."""
        await self._remove_active_target(market)
        await self._enqueue_subscription_refresh()

    def _track_task(self, coro: Any, name: str) -> asyncio.Task[Any]:
        """태스크 생성 + done_callback으로 예외 감지."""
        task = asyncio.create_task(coro, name=name)
        task.add_done_callback(lambda t: self._task_done(t, name))
        self._tasks.append(task)
        return task

    def _task_done(self, task: asyncio.Task[Any], name: str) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logger.critical("태스크 [%s] 치명적 예외: %s", name, exc)
            asyncio.create_task(self.graceful_shutdown())

    async def _mock_feed_loop(self) -> None:
        """
        MOCK 모드 가상 tick/trade/ticker 생성.

        호가창·체결량 시뮬레이션으로 MockExchange 매칭 테스트.
        """
        markets = list(get_param("markets", ["KRW-BTC"]))
        price = 100_000_000.0
        seq = int(time.time() * 1000) * 10000

        while not self._shutdown_event.is_set():
            for market in markets:
                ts = int(time.time() * 1000)
                drift = random.uniform(-500_000, 500_000)
                price = max(1_000_000, price + drift)
                self._price_feed[market] = price

                seq += 1
                trade_msg = json.dumps({
                    "type": "trade",
                    "code": market,
                    "trade_price": price,
                    "trade_volume": random.uniform(0.0001, 0.01),
                    "ask_bid": random.choice(["BID", "ASK"]),
                    "trade_timestamp": ts,
                    "timestamp": ts,
                    "sequential_id": seq,
                    "best_ask_price": price + 1000,
                    "best_ask_size": random.uniform(0.1, 2.0),
                    "best_bid_price": price - 1000,
                    "best_bid_size": random.uniform(0.1, 2.0),
                    "stream_type": "REALTIME",
                })
                ticker_msg = json.dumps({
                    "type": "ticker",
                    "code": market,
                    "trade_price": price,
                    "best_ask_price": price + 1000,
                    "best_ask_size": random.uniform(0.1, 2.0),
                    "best_bid_price": price - 1000,
                    "best_bid_size": random.uniform(0.1, 2.0),
                    "timestamp": ts,
                })
                orderbook_msg = json.dumps({
                    "type": "orderbook",
                    "code": market,
                    "timestamp": ts,
                    "total_ask_size": random.uniform(10, 200),
                    "total_bid_size": random.uniform(10, 200),
                    "orderbook_units": [
                        {
                            "ask_price": price + 1000,
                            "ask_size": random.uniform(0.1, 2.0),
                            "bid_price": price - 1000,
                            "bid_size": random.uniform(0.1, 2.0),
                        }
                    ],
                })
                await self._ws.inject_mock_message(trade_msg)
                await self._ws.inject_mock_message(ticker_msg)
                await self._ws.inject_mock_message(orderbook_msg)

            await asyncio.sleep(0.05)

    async def _minute_range_candle_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, CandleEvent):
                    self._minute_range.on_candle(
                        event.market,
                        event.high,
                        event.low,
                        event.bucket_end_ms,
                    )
            except Exception:
                logger.exception("minute_range_candle_consumer 예외")
            finally:
                queue.task_done()

    async def _order_event_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, OrderEvent):
                    self._notifier.record_trade()
                    await self._refresh_holding_markets()
                    if event.side.value == "BID":
                        await self._enqueue_subscription_refresh()
                    elif event.side.value == "ASK":
                        await self._on_market_flattened(event.market)
            except Exception:
                logger.exception("order_event_consumer 예외")
            queue.task_done()

    async def _refresh_holding_markets(self) -> None:
        """현재 보유 종목 캐시를 갱신."""
        positions = await self._position.get_all_positions()
        self._holding_markets = {f"KRW-{sym}" for sym in positions.keys()}

    async def _load_all_krw_markets(self) -> list[str]:
        """KRW 전 종목 로드."""
        def _fetch() -> list[str]:
            try:
                return pyupbit.get_tickers(fiat="KRW") or []
            except Exception:
                return []

        markets = await asyncio.to_thread(_fetch)
        if not markets:
            markets = list(get_param("markets", ["KRW-BTC"]))
        return sorted(set(markets))

    async def _initialize_scanner_baseline(self) -> None:
        """
        Warm-up: 종목별 평균 거래대금 기준치 준비.

        REST ticker 1회 조회로 베이스라인을 채웁니다.
        """
        window_ms = int(float(get_param("scanner_window_sec", 5.0)) * 1000)

        def _baseline_from_row(row: dict) -> float:
            acc_price = float(row.get("acc_trade_price_24h", 0) or 0)
            return max(acc_price / 86400 * window_ms / 1000, 1_000_000.0)

        def _fetch_batch(markets: list[str]) -> list[dict]:
            from src.infrastructure.volume_scanner import _fetch_ticker_batch_sync

            return _fetch_ticker_batch_sync(markets)

        for i in range(0, len(self._all_markets), 100):
            batch = self._all_markets[i : i + 100]
            rows = await asyncio.to_thread(_fetch_batch, batch)
            for row in rows:
                market = str(row.get("market", ""))
                if market:
                    self._scanner_baseline_notional[market] = _baseline_from_row(row)

        for market in self._all_markets:
            self._scanner_baseline_notional.setdefault(market, 10_000_000.0)

    async def _refresh_liquidity_tier(self) -> None:
        """전 종목 REST ticker로 유동성 티어를 갱신합니다."""
        from src.infrastructure.volume_scanner import _fetch_ticker_batch_sync

        rows: list[dict] = []
        for i in range(0, len(self._all_markets), 100):
            batch = self._all_markets[i : i + 100]
            chunk = await asyncio.to_thread(_fetch_ticker_batch_sync, batch)
            rows.extend(chunk)
        if rows:
            self._liquidity_tier.update_from_ticker_rows(rows)

    async def _liquidity_tier_refresh_loop(self) -> None:
        """유동성 티어 주기 갱신."""
        while not self._shutdown_event.is_set():
            interval = float(get_param("liquidity_tier_refresh_sec", 300))
            try:
                await self._refresh_liquidity_tier()
            except Exception:
                logger.exception("liquidity_tier_refresh 예외")
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                pass

    async def _trim_active_targets_to_limit(self, limit: int) -> None:
        removed_any = False
        async with self._active_lock:
            while len(self._active_targets) > limit:
                candidates = [
                    m
                    for m in self._active_targets
                    if m not in self._holding_markets
                ]
                if not candidates:
                    break
                oldest = min(
                    candidates,
                    key=lambda m: self._target_timers.get(m, 0.0),
                )
                self._active_targets.remove(oldest)
                self._target_timers.pop(oldest, None)
                self._strategy_runner.reset_breakout_buffers(oldest)
                logger.info(
                    "[과부하 트림] active_targets 제거: %s (limit=%d)",
                    oldest,
                    limit,
                )
                removed_any = True
        if removed_any:
            await self._enqueue_subscription_refresh()

    async def _overload_monitor_loop(self) -> None:
        interval = float(get_param("overload_check_interval_sec", 1.0))
        while not self._shutdown_event.is_set():
            await asyncio.sleep(interval)
            try:
                async def on_reduce(new_max: int) -> None:
                    self._effective_scanner_max = new_max
                    await self._trim_active_targets_to_limit(new_max)

                async def on_recover(new_max: int) -> None:
                    self._effective_scanner_max = new_max

                await self._load_monitor.tick(
                    self._effective_scanner_max,
                    on_reduce,
                    on_recover,
                )
            except Exception:
                logger.exception("overload_monitor_loop 예외")

    async def _add_active_target(self, market: str) -> bool:
        async with self._active_lock:
            max_targets = self._get_effective_max_targets()
            if market in self._active_targets:
                return False
            if market in self._holding_markets:
                return False
            if len(self._active_targets) >= max_targets:
                logger.debug(
                    "슬롯 만석 기각 [%s] (%d/%d)",
                    market,
                    len(self._active_targets),
                    max_targets,
                )
                self._scanner_slots_denied += 1
                return False
            self._active_targets.append(market)

            self._target_timers[market] = time.monotonic()
            self._strategy_runner.reset_breakout_buffers(market)

            logger.info(
                "active_targets 추가: %s (%d/%d)",
                market,
                len(self._active_targets),
                max_targets,
            )
            return True

    async def _remove_active_target(self, market: str) -> None:
        async with self._active_lock:
            if market in self._active_targets:
                self._active_targets.remove(market)
                self._target_timers.pop(market, None)
                self._strategy_runner.reset_breakout_buffers(market)
                logger.info(
                    "active_targets 제거: %s (현재 %d개)",
                    market,
                    len(self._active_targets),
                )

    async def _force_buy_test_loop(self) -> None:
        """
        DRY_RUN + FORCE_BUY_TEST: active_targets 종목에 호가 준비 후 1회 매수 시그널.

        전략/차트와 무관하게 OrderExecutor → DryRunExchange 체결 파이프라인 검증용.
        """
        if TRADING_MODE != TradingMode.DRY_RUN or not FORCE_BUY_TEST:
            return

        logger.info("FORCE_BUY_TEST 활성 — active_targets 호가 준비 후 1회 매수 시그널")
        poll_sec = 2.0
        max_stale_ms = int(float(get_param("force_buy_test_max_stale_ms", 30_000)))

        while not self._shutdown_event.is_set():
            max_targets = self._get_effective_max_targets()
            for market in list(self._active_targets)[:max_targets]:
                if market in self._force_buy_test_markets:
                    continue
                if market in self._holding_markets:
                    continue

                snap = await self._orderbook_mgr.get_snapshot(market)
                if snap is None:
                    continue
                if snap.best_ask_price <= 0 or snap.best_ask_size <= 0:
                    continue
                if max_stale_ms > 0 and snap.timestamp_ms > 0:
                    age_ms = int(time.time() * 1000) - snap.timestamp_ms
                    if age_ms > max_stale_ms:
                        continue

                self._force_buy_test_markets.add(market)
                await self._bus.publish(
                    EventType.SIGNAL,
                    SignalEvent(
                        market=market,
                        action=SignalAction.BUY,
                        strength=1.0,
                        ai_score=1.0,
                        generated_ns=time.perf_counter_ns(),
                    ),
                )
                logger.info(
                    "FORCE_BUY_TEST 매수 시그널 발행 [%s] ask=%.0f",
                    market,
                    snap.best_ask_price,
                )

            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=poll_sec,
                )
                break
            except asyncio.TimeoutError:
                pass

    def _is_scanner_slots_full(self) -> bool:
        """active_targets 슬롯이 가득 찼는지 동기 확인 (VolumeScanner 콜백용)."""
        max_t = self._get_effective_max_targets()
        return len(self._active_targets) >= max_t

    async def _on_volume_burst(self, market: str) -> None:
        """REST 스캐너 버스트 콜백."""
        self._scanner_bursts_since_feedback += 1
        added = await self._add_active_target(market)
        if added:
            self._scanner_targets_added_since_feedback += 1
            await self._enqueue_subscription_refresh()

    def _build_scanner_feedback_context(
        self,
        reason: FeedbackReason,
        param_diff: dict[str, tuple[Any, Any]] | None = None,
    ) -> ScannerFeedbackContext:
        """스캐너 튜닝 피드백용 런타임 스냅샷."""
        return ScannerFeedbackContext(
            reason=reason,
            params=get_scanner_params_snapshot(),
            active_targets=list(self._active_targets),
            holding_markets=set(self._holding_markets),
            all_markets_count=len(self._all_markets),
            bursts_since_last=self._scanner_bursts_since_feedback,
            targets_added_since_last=self._scanner_targets_added_since_feedback,
            feedback_interval_sec=float(
                get_param("scanner_feedback_interval_sec", 60)
            ),
            param_diff=param_diff or {},
        )

    async def _emit_scanner_feedback(
        self,
        reason: FeedbackReason,
        param_diff: dict[str, tuple[Any, Any]] | None = None,
    ) -> None:
        """로그 + 텔레그램 스캐너 튜닝 피드백."""
        ctx = self._build_scanner_feedback_context(reason, param_diff)
        await emit_scanner_feedback(ctx, self._notifier)

    async def _params_watch_loop(self, poll_interval: float = 1.0) -> None:
        """mtime 폴링 Hot-Reload + 변경 시 스캐너 피드백."""
        await reload_params()
        await self._emit_scanner_feedback("startup")
        last_mtime: float = PARAMS_FILE.stat().st_mtime

        while True:
            await asyncio.sleep(poll_interval)
            try:
                current_mtime = PARAMS_FILE.stat().st_mtime
                if current_mtime != last_mtime:
                    last_mtime = current_mtime
                    old = get_scanner_params_snapshot()
                    if await reload_params():
                        self._sync_effective_scanner_max()
                        new = get_scanner_params_snapshot()
                        diff = {
                            k: (old[k], new[k])
                            for k in SCANNER_PARAM_KEYS
                            if old.get(k) != new.get(k)
                        }
                        if get_param("scanner_feedback_on_change", True):
                            await self._emit_scanner_feedback("hot_reload", diff)
            except OSError as exc:
                logger.warning("파라미터 파일 mtime 확인 실패: %s", exc)

    async def _scanner_feedback_loop(self) -> None:
        """주기적 스캐너 상태 heartbeat."""
        while not self._shutdown_event.is_set():
            interval = float(get_param("scanner_feedback_interval_sec", 60))
            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=interval,
                )
                break
            except asyncio.TimeoutError:
                pass
            try:
                await self._emit_scanner_feedback("periodic")
            except Exception:
                logger.exception("scanner_feedback_loop emit 예외")
            if self._scanner_slots_denied > 0:
                max_t = self._get_effective_max_targets()
                logger.info(
                    "현재 슬롯 만석 (%d/%d) — 신규 진입 대기 중 (기각 %d건)",
                    max_t,
                    max_t,
                    self._scanner_slots_denied,
                )
                self._scanner_slots_denied = 0
            self._scanner_bursts_since_feedback = 0
            self._scanner_targets_added_since_feedback = 0

    async def _daily_loss_check_loop(self) -> None:
        while not self._shutdown_event.is_set():
            await asyncio.sleep(10)
            
            # [1] 기존 로직: 리스크 가드 일일 손실 체크
            if self._guard:
                await self._guard.check_daily_loss(self._price_feed)
                
            # ================== [2] ◀ 여기를 새로 추가합니다 ==================
            # 10초마다 감시망(active_targets)을 돌면서 찌꺼기 종목을 청소합니다.
            now = time.monotonic()
            breakout_slots = int(get_param("strat_breakout_max_slots", 0))
            if breakout_slots > 0:
                timeout_sec = float(
                    get_param("target_stale_timeout_breakout_sec", 600.0)
                )
            else:
                timeout_sec = float(get_param("target_stale_timeout_sec", 300.0))

            for market in list(self._active_targets):
                if market not in self._holding_markets:
                    entry_time = self._target_timers.get(market, now)

                    if now - entry_time > timeout_sec:
                        logger.info(
                            "[종목 교체] %s — %.0f초간 매수 타점 안 나와서 "
                            "감시망 자동 퇴출 (슬롯 확보)",
                            market,
                            timeout_sec,
                        )
                        await self._remove_active_target(market)
                        self._target_timers.pop(market, None)
                        # 명단이 바뀌었으니 웹소켓 구독 갱신 요청을 날립니다.
                        await self._enqueue_subscription_refresh()

    async def graceful_shutdown(self) -> None:
        """
        Graceful Shutdown 시퀀스:
        1. STATUS_SHUTTING_DOWN
        2. 미체결 전량 취소
        3. 보유 포지션 전량 시장가 매도
        4. KRW 스냅샷 저장
        5. 태스크 cancel + WS close
        """
        if self._shutdown_event.is_set():
            return
        self._shutdown_event.set()
        set_system_status(SystemStatus.STATUS_SHUTTING_DOWN)
        logger.info("=== Graceful Shutdown 시작 ===")

        try:
            await self._executor.cancel_all_open_orders()
            await self._executor.liquidate_all_positions()
            snap = await self._position.snapshot_dict()
            await self._async_logger.log_balance_snapshot(
                krw=snap["krw"],
                positions={
                    k: v["volume"] for k, v in snap["positions"].items()
                },
                reason="graceful_shutdown",
            )
            logger.info("최종 KRW 스냅샷: %.0f", snap["krw"])
        except Exception:
            logger.exception("Shutdown 청산 중 예외")

        await self._ws.close()
        for task in self._tasks:
            if not task.done():
                task.cancel()
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._tasks, return_exceptions=True),
                timeout=5.0,
            )
        except asyncio.TimeoutError:
            logger.warning("Graceful Shutdown — 일부 태스크 5s 타임아웃")
        await self._async_logger.stop()
        stop_async_logging()
        logger.info("=== Graceful Shutdown 완료 ===")

    async def run(self) -> None:
        """메인 실행."""
        await self._async_logger.start()
        await reload_params()
        self._sync_effective_scanner_max()
        await self._position.initialize()
        await self._refresh_holding_markets()

        self._all_markets = await self._load_all_krw_markets()
        await self._initialize_scanner_baseline()
        await self._refresh_liquidity_tier()

        self._volume_scanner = VolumeScanner(
            all_markets=self._all_markets,
            baseline_notional=self._scanner_baseline_notional,
            on_burst=self._on_volume_burst,
            shutdown_event=self._shutdown_event,
            slots_full_provider=self._is_scanner_slots_full,
            tier_is_small_cap=self._liquidity_tier.is_small_cap,
        )

        await self._executor.load_tick_sizes(self._all_markets)
        await self._enqueue_subscription_refresh()

        trade_q = self._bus.subscribe(EventType.TRADE)
        ticker_q = self._bus.subscribe(EventType.TICKER)
        orderbook_q = self._bus.subscribe(EventType.ORDERBOOK)
        candle_q = self._bus.subscribe(EventType.CANDLE)
        macro_q = self._bus.subscribe(EventType.MACRO_SCORE)
        signal_q = self._bus.subscribe(EventType.SIGNAL)
        order_q = self._bus.subscribe(EventType.ORDER)

        self._track_task(
            self._btc_feed_consumer(self._bus.subscribe(EventType.TRADE)),
            "btc_feed_trade",
        )
        self._track_task(
            self._btc_feed_consumer(self._bus.subscribe(EventType.TICKER)),
            "btc_feed_ticker",
        )
        self._track_task(
            self._orderbook_flow.run_trade_consumer(
                self._bus.subscribe(EventType.TRADE)
            ),
            "orderbook_flow_trade",
        )
        self._track_task(
            self._orderbook_mgr.run_trade_consumer(trade_q),
            "orderbook_trade",
        )
        self._track_task(
            self._orderbook_mgr.run_ticker_consumer(ticker_q),
            "orderbook_ticker",
        )
        self._track_task(
            self._orderbook_mgr.run_orderbook_consumer(orderbook_q),
            "orderbook_orderbook",
        )
        self._track_task(
            self._candle_builder.run_trade_consumer(
                self._bus.subscribe(EventType.TRADE)
            ),
            "candle_trade",
        )
        self._track_task(
            self._candle_builder.run_ticker_consumer(
                self._bus.subscribe(EventType.TICKER)
            ),
            "candle_ticker",
        )
        self._track_task(self._candle_builder.flush_loop(), "candle_flush")
        self._track_task(
            self._strategy_runner.run_candle_consumer(candle_q),
            "strategy",
        )
        self._track_task(
            self._strategy_runner.run_candle_consumer(macro_q),
            "strategy_macro",
        )
        self._track_task(
            self._minute_range_candle_consumer(
                self._bus.subscribe(EventType.CANDLE)
            ),
            "minute_range",
        )
        self._track_task(
            self._executor.run_consumer(signal_q),
            "executor",
        )
        self._track_task(
            self._order_event_consumer(order_q),
            "order_events",
        )
        self._track_task(self._subscription_worker_loop(), "subscription_worker")
        self._track_task(self._position.reconcile_loop(), "reconcile")
        self._track_task(self._params_watch_loop(), "params_watch")
        self._track_task(self._scanner_feedback_loop(), "scanner_feedback")
        self._track_task(self._macro_agent.run_loop(), "macro_agent")
        self._track_task(self._notifier.run_loop(), "notifier")
        self._track_task(
            run_position_exit_monitor(
                self._position,
                self._executor,
                self._price_feed,
                self._shutdown_event,
                self._btc_monitor,
                self._minute_range,
            ),
            "position_exit",
        )
        self._track_task(self._daily_loss_check_loop(), "daily_loss")
        self._track_task(self._overload_monitor_loop(), "overload_monitor")
        self._track_task(self._liquidity_tier_refresh_loop(), "liquidity_tier")

        if TRADING_MODE == TradingMode.MOCK:
            self._track_task(self._mock_feed_loop(), "mock_feed")
        else:
            self._track_task(
                self._volume_scanner.run_poll_loop(),
                "volume_scanner_rest",
            )
            self._track_task(self._ws.run_forever(), "websocket")
            if FORCE_BUY_TEST and TRADING_MODE == TradingMode.DRY_RUN:
                self._track_task(self._force_buy_test_loop(), "force_buy_test")

        set_system_status(SystemStatus.RUNNING)
        logger.info(
            "upbot_hft 시작 — mode=%s all_markets=%d ws_trade=%d",
            TRADING_MODE.value,
            len(self._all_markets),
            len(self._ws.subscription.trade_codes),
        )

        await self._shutdown_event.wait()


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, orchestrator: HftOrchestrator) -> None:
    """SIGINT/SIGTERM 핸들러 설치."""

    def _handler(sig: signal.Signals) -> None:
        logger.info("시그널 수신: %s", sig.name)
        loop.create_task(orchestrator.graceful_shutdown())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handler, sig)
        except NotImplementedError:
            signal.signal(sig, lambda s, f: loop.call_soon_threadsafe(
                lambda: loop.create_task(orchestrator.graceful_shutdown())
            ))


async def main() -> None:
    orchestrator = HftOrchestrator()
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop, orchestrator)

    try:
        await orchestrator.run()
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt — Graceful Shutdown")
        await orchestrator.graceful_shutdown()
    except Exception:
        logger.exception("메인 루프 예외")
        await orchestrator.graceful_shutdown()
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
