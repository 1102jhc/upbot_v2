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
from collections import deque
from dataclasses import dataclass
from typing import Any

import pyupbit

from config.environment import (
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
    OrderEvent,
    OrderbookEvent,
    ResyncEvent,
    TradeEvent,
)
from src.data.candle_builder import CandleBuilder
from src.data.orderbook import OrderbookManager
from src.exchange.connection import WebSocketConnection
from src.exchange.executor import (
    MockExchange,
    OrderExecutor,
    create_exchange,
)
from src.exchange.listener import WebSocketListener
from src.infrastructure.async_logger import AsyncLogger
from src.infrastructure.throttled_notifier import ThrottledNotifier
from src.risk.guard import CircuitBreaker
from src.risk.position import PositionTracker
from src.strategies.tick_scalper import StrategyRunner, TickScalperStrategy

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("main_hft")


@dataclass(slots=True)
class ScannerWindow:
    """종목별 최근 체결대금 윈도우."""

    records: deque[tuple[int, float]]
    rolling_sum: float = 0.0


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
        self._holding_markets: set[str] = set()
        self._all_markets: list[str] = []
        self._scanner_state: dict[str, ScannerWindow] = {}
        self._scanner_baseline_notional: dict[str, float] = {}
        self._scanner_bursts_since_feedback = 0
        self._scanner_targets_added_since_feedback = 0

        # Guard 콜백용 CircuitBreaker (latency tracker보다 먼저 placeholder)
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
        self._candle_builder = CandleBuilder(self._bus, self._latency)
        self._strategy = TickScalperStrategy(
            self._latency,
            allowed_markets_provider=self._allowed_markets_sync,
        )
        self._strategy_runner = StrategyRunner(self._bus, self._strategy)
        self._macro_agent = MacroAgent(self._bus, self._latency)
        self._notifier = ThrottledNotifier(
            self._position, self._latency, self._price_feed
        )

        self._listener = WebSocketListener(
            self._bus,
            self._latency,
            on_resync=self._on_resync,
        )
        markets = list(get_param("markets", ["KRW-BTC"]))
        self._ws = WebSocketConnection(
            markets=markets,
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
        )

    async def _on_resync(self, event: ResyncEvent) -> None:
        """sequential_id 불일치 — WS 재구독."""
        await self._orderbook_mgr.on_resync(event)
        self._listener.reset_sequence(event.market)
        if not self._ws.is_mock:
            await self._ws.resubscribe()

    async def _on_ws_reconnect(self) -> None:
        logger.info("WebSocket 재연결 완료")

    def _allowed_markets_sync(self) -> set[str]:
        """전략/주문 허용 종목: active_targets + 보유 종목."""
        return set(self._active_targets) | set(self._holding_markets)

    async def _on_market_flattened(self, market: str) -> None:
        """보유수량 0 종목을 타겟에서 제거하고 구독 축소."""
        await self._remove_active_target(market)
        await self._refresh_subscriptions()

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

    async def _order_event_consumer(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                if isinstance(event, OrderEvent):
                    self._notifier.record_trade()
                    await self._notifier.send_trade_fill(
                        TRADING_MODE.value,
                        event.market,
                        event.side.value,
                    )
                    await self._refresh_holding_markets()
                    if event.side.value == "ASK":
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

        호출량 폭증을 막기 위해 최근 ticker 기반으로 1차 베이스라인을 채웁니다.
        """
        for market in self._all_markets:
            self._scanner_state[market] = ScannerWindow(records=deque(maxlen=300))

        window_ms = int(float(get_param("scanner_window_sec", 5.0)) * 1000)

        def _fetch_ticker(market: str) -> float:
            try:
                data = pyupbit.get_ticker(market)
                if not data:
                    return 10_000_000.0
                acc_price = float(data.get("acc_trade_price_24h", 0) or 0)
                return max(acc_price / 86400 * window_ms / 1000, 1_000_000.0)
            except Exception:
                return 10_000_000.0

        for market in self._all_markets:
            self._scanner_baseline_notional[market] = await asyncio.to_thread(
                _fetch_ticker, market
            )

    async def _add_active_target(self, market: str) -> bool:
        async with self._active_lock:
            max_targets = int(get_param("scanner_max_targets", 7))
            if market in self._active_targets:
                return False
            if market in self._holding_markets:
                return False
            if len(self._active_targets) >= max_targets:
                return False
            self._active_targets.append(market)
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
                logger.info(
                    "active_targets 제거: %s (현재 %d개)",
                    market,
                    len(self._active_targets),
                )

    async def _refresh_subscriptions(self) -> None:
        """trade-all + active/holding ticker/orderbook 동적 구독 갱신."""
        targets = sorted(set(self._active_targets) | set(self._holding_markets))
        await self._ws.update_subscriptions(
            trade_codes=self._all_markets,
            ticker_codes=targets,
            orderbook_codes=targets,
        )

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
            self._scanner_bursts_since_feedback = 0
            self._scanner_targets_added_since_feedback = 0

    async def _scanner_trade_consumer(self, queue: asyncio.Queue[Any]) -> None:
        """전 종목 실시간 체결 기반 거래량 돌파 스캐너."""
        while True:
            event = await queue.get()
            try:
                if not isinstance(event, TradeEvent):
                    continue
                market = event.market
                if market not in self._scanner_state:
                    self._scanner_state[market] = ScannerWindow(records=deque(maxlen=300))

                window = self._scanner_state[market]
                now_ms = event.trade_timestamp_ms or int(time.time() * 1000)
                notional = event.trade_price * event.trade_volume
                window.records.append((now_ms, notional))
                window.rolling_sum += notional

                window_ms = int(float(get_param("scanner_window_sec", 5.0)) * 1000)
                burst_multiplier = float(get_param("scanner_burst_multiplier", 5.0))
                abs_notional = float(get_param("scanner_abs_notional_krw", 50_000_000.0))

                while window.records and now_ms - window.records[0][0] > window_ms:
                    _, dropped = window.records.popleft()
                    window.rolling_sum -= dropped

                baseline = self._scanner_baseline_notional.get(market, 1_000_000.0)
                burst = (
                    window.rolling_sum >= baseline * burst_multiplier
                    or window.rolling_sum >= abs_notional
                )
                if burst:
                    self._scanner_bursts_since_feedback += 1
                    added = await self._add_active_target(market)
                    if added:
                        self._scanner_targets_added_since_feedback += 1
                        await self._refresh_subscriptions()
            except Exception:
                logger.exception("scanner_trade_consumer 예외")
            finally:
                queue.task_done()

    async def _daily_loss_check_loop(self) -> None:
        while not self._shutdown_event.is_set():
            await asyncio.sleep(10)
            if self._guard:
                await self._guard.check_daily_loss(self._price_feed)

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
        logger.info("=== Graceful Shutdown 완료 ===")

    async def run(self) -> None:
        """메인 실행."""
        await self._async_logger.start()
        await self._position.initialize()
        await self._refresh_holding_markets()

        self._all_markets = await self._load_all_krw_markets()
        await self._initialize_scanner_baseline()

        await self._executor.load_tick_sizes(self._all_markets)
        await self._refresh_subscriptions()

        # EventBus 구독 Queue
        trade_q = self._bus.subscribe(EventType.TRADE)
        ticker_q = self._bus.subscribe(EventType.TICKER)
        orderbook_q = self._bus.subscribe(EventType.ORDERBOOK)
        candle_q = self._bus.subscribe(EventType.CANDLE)
        macro_q = self._bus.subscribe(EventType.MACRO_SCORE)
        signal_q = self._bus.subscribe(EventType.SIGNAL)
        order_q = self._bus.subscribe(EventType.ORDER)
        scanner_trade_q = self._bus.subscribe(EventType.TRADE)

        # Consumer 태스크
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
        # macro score를 strategy에도 전달
        self._track_task(
            self._strategy_runner.run_candle_consumer(macro_q),
            "strategy_macro",
        )
        self._track_task(
            self._executor.run_consumer(signal_q),
            "executor",
        )
        self._track_task(
            self._order_event_consumer(order_q),
            "order_events",
        )
        self._track_task(
            self._scanner_trade_consumer(scanner_trade_q),
            "volume_scanner",
        )
        self._track_task(self._position.reconcile_loop(), "reconcile")
        self._track_task(self._params_watch_loop(), "params_watch")
        self._track_task(self._scanner_feedback_loop(), "scanner_feedback")
        self._track_task(self._macro_agent.run_loop(), "macro_agent")
        self._track_task(self._notifier.run_loop(), "notifier")
        self._track_task(self._daily_loss_check_loop(), "daily_loss")

        if TRADING_MODE == TradingMode.MOCK:
            self._track_task(self._mock_feed_loop(), "mock_feed")
        else:
            self._track_task(self._ws.run_forever(), "websocket")

        set_system_status(SystemStatus.RUNNING)
        logger.info(
            "upbot_hft 시작 — mode=%s all_markets=%d",
            TRADING_MODE.value,
            len(self._all_markets),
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
            # Windows: add_signal_handler 미지원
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
