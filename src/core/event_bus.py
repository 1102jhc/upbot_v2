"""
asyncio.Queue 기반 초고속 비동기 이벤트 분배 시스템 (Pub-Sub).

모든 도메인 이벤트는 @dataclass(slots=True)로 정의하며,
GC 최소화를 위해 고정 필드 구조를 사용합니다.
"""

from __future__ import annotations

import asyncio
import enum
import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


class EventType(str, enum.Enum):
    """이벤트 버스 토픽 타입."""

    TRADE = "TRADE"
    TICKER = "TICKER"
    ORDERBOOK = "ORDERBOOK"
    CANDLE = "CANDLE"
    SIGNAL = "SIGNAL"
    ORDER = "ORDER"
    MACRO_SCORE = "MACRO_SCORE"
    RESYNC = "RESYNC"


class SignalAction(str, enum.Enum):
    """전략 시그널 방향."""

    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"


class OrderSide(str, enum.Enum):
    """주문 방향."""

    BID = "BID"
    ASK = "ASK"


class OrderState(str, enum.Enum):
    """주문 FSM 상태."""

    PENDING_SUBMIT = "PENDING_SUBMIT"
    OPEN = "OPEN"
    FILLED = "FILLED"
    CANCELED = "CANCELED"


@dataclass(slots=True)
class TradeEvent:
    """WebSocket trade 채널 체결 이벤트."""

    market: str
    trade_price: float
    trade_volume: float
    ask_bid: str
    trade_timestamp_ms: int
    sequential_id: int
    best_ask_price: float
    best_ask_size: float
    best_bid_price: float
    best_bid_size: float
    received_ns: int


@dataclass(slots=True)
class TickerEvent:
    """WebSocket ticker 채널 이벤트."""

    market: str
    trade_price: float
    best_ask_price: float
    best_ask_size: float
    best_bid_price: float
    best_bid_size: float
    timestamp_ms: int
    received_ns: int
    opening_price: float = 0.0
    signed_change_rate: float = 0.0


@dataclass(slots=True)
class OrderbookEvent:
    """WebSocket orderbook 채널 이벤트."""

    market: str
    timestamp_ms: int
    best_ask_price: float
    best_ask_size: float
    best_bid_price: float
    best_bid_size: float
    total_ask_size: float
    total_bid_size: float
    received_ns: int
    ask_levels: tuple[tuple[float, float], ...] = ()
    bid_levels: tuple[tuple[float, float], ...] = ()


@dataclass(slots=True)
class OrderbookSnapshot:
    """단일 마켓 호가 스냅샷 (전략·매니저 공통 DTO)."""

    market: str
    best_ask_price: float
    best_ask_size: float
    best_bid_price: float
    best_bid_size: float
    last_trade_price: float
    timestamp_ms: int
    ask_levels: tuple[tuple[float, float], ...] = ()
    bid_levels: tuple[tuple[float, float], ...] = ()
    total_ask_size: float = 0.0
    total_bid_size: float = 0.0


@dataclass(slots=True)
class CandleEvent:
    """로컬 조립 완료 초봉 이벤트."""

    market: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    bucket_start_ms: int
    bucket_end_ms: int


@dataclass(slots=True)
class SignalEvent:
    """전략 엔진 시그널."""

    market: str
    action: SignalAction
    strength: float
    ai_score: float
    generated_ns: int
    strategy_id: str = ""


@dataclass(slots=True)
class OrderEvent:
    """주문 생명주기 이벤트."""

    market: str
    side: OrderSide
    state: OrderState
    price: float
    volume: float
    amount_krw: float
    order_uuid: str
    message: str


@dataclass(slots=True)
class MacroScoreEvent:
    """거시 AI 스코어 이벤트."""

    market: str
    ai_score: float
    timestamp_ns: int


@dataclass(slots=True)
class ResyncEvent:
    """sequential_id 불일치 시 재동기화 요청."""

    market: str
    expected_id: int
    received_id: int
    reason: str


class EventBus:
    """
    Pub-Sub 이벤트 버스.

    subscribe()로 asyncio.Queue를 등록하고,
    publish()로 해당 타입의 모든 구독자에게 fan-out합니다.
    """

    def __init__(self, queue_maxsize: int = 10_000) -> None:
        self._queue_maxsize = queue_maxsize
        self._subscribers: dict[EventType, list[asyncio.Queue[Any]]] = {
            et: [] for et in EventType
        }
        self._lock = asyncio.Lock()

    def subscribe(self, event_type: EventType) -> asyncio.Queue[Any]:
        """
        특정 이벤트 타입 구독 Queue를 생성·등록합니다.

        Returns:
            이벤트를 수신할 asyncio.Queue
        """
        queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=self._queue_maxsize)
        self._subscribers[event_type].append(queue)
        return queue

    async def publish(self, event_type: EventType, event: Any) -> None:
        """
        이벤트를 해당 타입의 모든 구독자 Queue에 비동기 fan-out.

        Queue가 가득 차면 drop하고 경고 로그를 남깁니다 (HFT: 블로킹 금지).
        """
        for queue in self._subscribers[event_type]:
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                logger.warning(
                    "EventBus QueueFull — 이벤트 drop [%s]", event_type.value
                )

    async def drain_loop(
        self,
        queue: asyncio.Queue[Any],
        handler: Any,
        name: str = "consumer",
    ) -> None:
        """
        구독 Queue를 무한 drain하며 handler(event)를 호출하는 코루틴.

        Args:
            queue: subscribe()로 받은 Queue
            handler: async def handler(event) 또는 sync callable
            name: 로깅용 consumer 이름
        """
        while True:
            event = await queue.get()
            try:
                result = handler(event)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                logger.exception("[%s] 이벤트 처리 예외", name)
            finally:
                queue.task_done()
