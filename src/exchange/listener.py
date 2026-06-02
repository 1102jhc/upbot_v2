"""
orjson 기반 WebSocket 데이터 파싱 및 sequential_id 무결성 검증 (Producer).

패킷 유실/순서 뒤바뀜 감지 시 ResyncEvent를 발행하고
Ingress 레이턴시를 LatencyTracker에 기록합니다.
"""

from __future__ import annotations

import logging
from typing import Any

import orjson

from src.core.clock import LatencyTracker
from src.core.event_bus import (
    EventBus,
    EventType,
    OrderbookEvent,
    ResyncEvent,
    TickerEvent,
    TradeEvent,
)
from src.core.clock import LatencyTracker as LT

logger = logging.getLogger(__name__)

# SIMPLE 포맷 키 → DEFAULT 키 매핑
_SIMPLE_TRADE_MAP = {
    "ty": "type",
    "cd": "code",
    "tp": "trade_price",
    "tv": "trade_volume",
    "ab": "ask_bid",
    "ttms": "trade_timestamp",
    "tms": "timestamp",
    "sid": "sequential_id",
    "bap": "best_ask_price",
    "bas": "best_ask_size",
    "bbp": "best_bid_price",
    "bbs": "best_bid_size",
    "st": "stream_type",
}

_SIMPLE_TICKER_MAP = {
    "ty": "type",
    "cd": "code",
    "tp": "trade_price",
    "bap": "best_ask_price",
    "bas": "best_ask_size",
    "bbp": "best_bid_price",
    "bbs": "best_bid_size",
    "tms": "timestamp",
}

_SIMPLE_ORDERBOOK_MAP = {
    "ty": "type",
    "cd": "code",
    "tms": "timestamp",
    "tas": "total_ask_size",
    "tbs": "total_bid_size",
    "obu": "orderbook_units",
}


class WebSocketListener:
    """
    WebSocket 메시지 Producer.

    orjson으로 파싱 후 EventBus에 TradeEvent / TickerEvent / OrderbookEvent 발행.
    """

    def __init__(
        self,
        bus: EventBus,
        latency: LatencyTracker,
        on_resync: Any | None = None,
    ) -> None:
        self._bus = bus
        self._latency = latency
        self._on_resync = on_resync
        # market -> last sequential_id
        self._last_seq: dict[str, int] = {}

    @staticmethod
    def _normalize_keys(data: dict[str, Any], mapping: dict[str, str]) -> dict[str, Any]:
        """SIMPLE 축약 키를 DEFAULT 키로 변환."""
        if "type" in data or "code" in data:
            return data
        out: dict[str, Any] = {}
        for k, v in data.items():
            out[mapping.get(k, k)] = v
        return out

    async def handle_raw_message(self, raw: bytes | str) -> None:
        """WebSocket raw 메시지 처리 진입점."""
        if isinstance(raw, str):
            raw_bytes = raw.encode("utf-8")
        else:
            raw_bytes = raw

        try:
            parsed = orjson.loads(raw_bytes)
        except orjson.JSONDecodeError as exc:
            logger.warning("orjson 파싱 실패: %s", exc)
            return

        # JSON_LIST / 배치 수신
        if isinstance(parsed, list):
            for item in parsed:
                if isinstance(item, dict):
                    await self._dispatch(item)
            return

        if isinstance(parsed, dict):
            await self._dispatch(parsed)

    async def _dispatch(self, data: dict[str, Any]) -> None:
        """type 필드에 따라 trade / ticker 분기."""
        msg_type = data.get("type") or data.get("ty")
        if msg_type == "trade":
            normalized = self._normalize_keys(data, _SIMPLE_TRADE_MAP)
            await self._handle_trade(normalized)
        elif msg_type == "ticker":
            normalized = self._normalize_keys(data, _SIMPLE_TICKER_MAP)
            await self._handle_ticker(normalized)
        elif msg_type == "orderbook":
            normalized = self._normalize_keys(data, _SIMPLE_ORDERBOOK_MAP)
            await self._handle_orderbook(normalized)

    async def _handle_trade(self, data: dict[str, Any]) -> None:
        """Trade 채널 — sequential_id 검증 + TradeEvent 발행."""
        market = str(data.get("code", ""))
        seq = int(data.get("sequential_id", 0))
        trade_ts = int(data.get("trade_timestamp", data.get("timestamp", 0)))

        # sequential_id 무결성 검증
        last = self._last_seq.get(market)
        if last is not None:
            if seq <= last:
                await self._emit_resync(
                    market, last + 1, seq, "sequential_id 역순 또는 중복"
                )
                return

        self._last_seq[market] = seq

        received_ns = LT.now_ns()
        ingress_ns = self._latency.mark_ingress(market, trade_ts)

        event = TradeEvent(
            market=market,
            trade_price=float(data.get("trade_price", 0)),
            trade_volume=float(data.get("trade_volume", 0)),
            ask_bid=str(data.get("ask_bid", "")),
            trade_timestamp_ms=trade_ts,
            sequential_id=seq,
            best_ask_price=float(data.get("best_ask_price", 0)),
            best_ask_size=float(data.get("best_ask_size", 0)),
            best_bid_price=float(data.get("best_bid_price", 0)),
            best_bid_size=float(data.get("best_bid_size", 0)),
            received_ns=received_ns,
        )
        await self._bus.publish(EventType.TRADE, event)
        await self._latency.check_and_notify_breach()

    async def _handle_ticker(self, data: dict[str, Any]) -> None:
        """Ticker 채널 — TickerEvent 발행."""
        market = str(data.get("code", ""))
        ts = int(data.get("timestamp", 0))

        event = TickerEvent(
            market=market,
            trade_price=float(data.get("trade_price", 0)),
            best_ask_price=float(data.get("best_ask_price", 0)),
            best_ask_size=float(data.get("best_ask_size", 0)),
            best_bid_price=float(data.get("best_bid_price", 0)),
            best_bid_size=float(data.get("best_bid_size", 0)),
            timestamp_ms=ts,
            received_ns=LT.now_ns(),
        )
        await self._bus.publish(EventType.TICKER, event)

    async def _handle_orderbook(self, data: dict[str, Any]) -> None:
        """Orderbook 채널 — OrderbookEvent 발행."""
        market = str(data.get("code", ""))
        ts = int(data.get("timestamp", 0))
        units = data.get("orderbook_units") or []
        first_unit = units[0] if units else {}
        event = OrderbookEvent(
            market=market,
            timestamp_ms=ts,
            best_ask_price=float(first_unit.get("ask_price", 0) or 0),
            best_ask_size=float(first_unit.get("ask_size", 0) or 0),
            best_bid_price=float(first_unit.get("bid_price", 0) or 0),
            best_bid_size=float(first_unit.get("bid_size", 0) or 0),
            total_ask_size=float(data.get("total_ask_size", 0) or 0),
            total_bid_size=float(data.get("total_bid_size", 0) or 0),
            received_ns=LT.now_ns(),
        )
        await self._bus.publish(EventType.ORDERBOOK, event)

    async def _emit_resync(
        self,
        market: str,
        expected: int,
        received: int,
        reason: str,
    ) -> None:
        """ResyncEvent 발행 및 재동기화 콜백."""
        logger.warning(
            "Resync 필요 [%s] expected=%d received=%d: %s",
            market,
            expected,
            received,
            reason,
        )
        event = ResyncEvent(
            market=market,
            expected_id=expected,
            received_id=received,
            reason=reason,
        )
        await self._bus.publish(EventType.RESYNC, event)
        if self._on_resync:
            await self._on_resync(event)

    def reset_sequence(self, market: str) -> None:
        """재동기화 후 sequential_id 추적 리셋."""
        self._last_seq.pop(market, None)
