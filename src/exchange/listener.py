"""

orjson 기반 WebSocket 데이터 파싱 및 sequential_id 무결성 검증 (Producer).



패킷 유실/순서 뒤바뀜 시 timestamp 우선 수용으로 피드 유지,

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
from src.exchange.packet_freshness import is_backlog_stale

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

        self._last_seq: dict[str, int] = {}

        self._last_trade_ts: dict[str, int] = {}

        self._last_stream_ts: dict[str, int] = {}

        self._subscription_baseline_pending: set[str] = set()

        self._backlog_drops = 0

    def _reject_backlog(self, market: str, ts_ms: int, stream: str) -> bool:
        if ts_ms <= 0:
            return False
        if not is_backlog_stale(ts_ms):
            return False
        self._backlog_drops += 1
        if self._backlog_drops == 1 or self._backlog_drops % 500 == 0:
            logger.info(
                "Ingress backlog drop 누적=%d [%s] %s ts=%d",
                self._backlog_drops,
                market,
                stream,
                ts_ms,
            )
        return True



    @staticmethod

    def _normalize_keys(data: dict[str, Any], mapping: dict[str, str]) -> dict[str, Any]:

        """SIMPLE 축약 키를 DEFAULT 키로 변환."""

        if "type" in data or "code" in data:

            return data

        out: dict[str, Any] = {}

        for k, v in data.items():

            out[mapping.get(k, k)] = v

        return out



    def _should_accept_trade(self, market: str, seq: int, trade_ts: int) -> bool:

        """seq 갭·역전 허용 — timestamp가 최신이면 수용."""

        last_seq = self._last_seq.get(market)

        last_ts = self._last_trade_ts.get(market, 0)



        if last_seq is None:

            return True



        if seq == 0:

            return trade_ts >= last_ts



        if seq > last_seq:

            if seq > last_seq + 1 and market in self._subscription_baseline_pending:

                logger.info(

                    "구독 전환 시점 기준점 재설정 [%s] last=%d seq=%d",

                    market,

                    last_seq,

                    seq,

                )

                self._subscription_baseline_pending.discard(market)

            return True



        if seq == last_seq:

            logger.debug("[%s] sequential_id 중복 skip seq=%d", market, seq)

            return False



        # seq < last_seq — timestamp가 최신이면 역전 패킷 수용

        if trade_ts >= last_ts:

            logger.debug(

                "[%s] seq 역전 수용 (ts 최신) last_seq=%d seq=%d ts=%d",

                market,

                last_seq,

                seq,

                trade_ts,

            )

            return True



        logger.debug(

            "[%s] stale 패킷 drop last_seq=%d seq=%d last_ts=%d ts=%d",

            market,

            last_seq,

            seq,

            last_ts,

            trade_ts,

        )

        return False



    def _should_accept_stream_ts(self, market: str, ts: int) -> bool:

        """ticker/orderbook — timestamp 역전만 drop."""

        last = self._last_stream_ts.get(market, 0)

        if ts > 0 and ts < last:

            logger.debug(

                "[%s] stream stale drop last_ts=%d ts=%d", market, last, ts

            )

            return False

        return True



    async def handle_raw_message(self, raw: bytes | str) -> None:

        """WebSocket raw 메시지 처리 진입점."""

        try:

            if isinstance(raw, str):

                raw_bytes = raw.encode("utf-8")

            else:

                raw_bytes = raw



            try:

                parsed = orjson.loads(raw_bytes)

            except orjson.JSONDecodeError as exc:

                logger.warning("orjson 파싱 실패: %s", exc)

                return



            if isinstance(parsed, list):

                for item in parsed:

                    if isinstance(item, dict):

                        try:

                            await self._dispatch(item)

                        except Exception:

                            logger.exception(

                                "WebSocket 배치 항목 처리 예외 — resume"

                            )

                return



            if isinstance(parsed, dict):

                await self._dispatch(parsed)

        except Exception:

            logger.exception("handle_raw_message 예외 — resume")



    async def _dispatch(self, data: dict[str, Any]) -> None:

        """type 필드에 따라 trade / ticker / orderbook 분기."""

        try:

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

        except Exception:

            logger.exception("_dispatch 예외 — resume")



    async def _handle_trade(self, data: dict[str, Any]) -> None:

        """Trade 채널 — 유연 seq 검증 + TradeEvent 발행."""

        try:

            market = str(data.get("code", ""))

            if not market:

                return



            seq = int(data.get("sequential_id", 0))

            trade_ts = int(data.get("trade_timestamp", data.get("timestamp", 0)))

            if self._reject_backlog(market, trade_ts, "trade"):
                return

            if not self._should_accept_trade(market, seq, trade_ts):

                return



            if seq > 0:
                self._last_seq[market] = seq

            if trade_ts > 0:

                self._last_trade_ts[market] = trade_ts

                self._last_stream_ts[market] = max(

                    self._last_stream_ts.get(market, 0), trade_ts

                )



            received_ns = LT.now_ns()

            self._latency.mark_ingress(market, trade_ts)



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

        except Exception:

            logger.exception("_handle_trade 예외 — resume [%s]", data.get("code"))



    async def _handle_ticker(self, data: dict[str, Any]) -> None:

        """Ticker 채널 — TickerEvent 발행."""

        try:

            market = str(data.get("code", ""))

            if not market:

                return

            ts = int(data.get("timestamp", 0))

            if self._reject_backlog(market, ts, "ticker"):
                return

            if not self._should_accept_stream_ts(market, ts):

                return

            if ts > 0:

                self._last_stream_ts[market] = ts



            event = TickerEvent(

                market=market,

                trade_price=float(data.get("trade_price", 0)),

                best_ask_price=float(data.get("best_ask_price", 0)),

                best_ask_size=float(data.get("best_ask_size", 0)),

                best_bid_price=float(data.get("best_bid_price", 0)),

                best_bid_size=float(data.get("best_bid_size", 0)),

                timestamp_ms=ts,

                received_ns=LT.now_ns(),

                opening_price=float(data.get("opening_price", 0) or 0),

                signed_change_rate=float(data.get("signed_change_rate", 0) or 0),

            )

            await self._bus.publish(EventType.TICKER, event)

        except Exception:

            logger.exception("_handle_ticker 예외 — resume [%s]", data.get("code"))



    async def _handle_orderbook(self, data: dict[str, Any]) -> None:

        """Orderbook 채널 — OrderbookEvent 발행."""

        try:

            market = str(data.get("code", ""))

            if not market:

                return

            ts = int(data.get("timestamp", 0))

            if self._reject_backlog(market, ts, "orderbook"):
                return

            if not self._should_accept_stream_ts(market, ts):

                return

            if ts > 0:

                self._last_stream_ts[market] = ts



            units = data.get("orderbook_units") or []

            first_unit = units[0] if units else {}

            ask_levels = tuple(
                (float(u.get("ask_price", 0) or 0), float(u.get("ask_size", 0) or 0))
                for u in units
                if float(u.get("ask_price", 0) or 0) > 0
                and float(u.get("ask_size", 0) or 0) > 0
            )
            bid_levels = tuple(
                (float(u.get("bid_price", 0) or 0), float(u.get("bid_size", 0) or 0))
                for u in units
                if float(u.get("bid_price", 0) or 0) > 0
                and float(u.get("bid_size", 0) or 0) > 0
            )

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

                ask_levels=ask_levels,

                bid_levels=bid_levels,

            )

            await self._bus.publish(EventType.ORDERBOOK, event)

        except Exception:

            logger.exception("_handle_orderbook 예외 — resume [%s]", data.get("code"))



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



    def mark_subscription_transition(self, market: str) -> None:

        """구독 추가/갱신 직후 — 다음 큰 갭을 기준점 재설정으로 처리."""

        self._subscription_baseline_pending.add(market)



    def reset_sequence(self, market: str) -> None:

        """재동기화 후 sequential_id·timestamp 추적 리셋."""

        self._last_seq.pop(market, None)

        self._last_trade_ts.pop(market, None)

        self._last_stream_ts.pop(market, None)

        self._subscription_baseline_pending.discard(market)


