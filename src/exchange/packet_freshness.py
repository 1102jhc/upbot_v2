"""WebSocket 패킷 백로그(지연) 판별 — 거래소 타임스탬프 vs 로컬 수신 시각."""

from __future__ import annotations

import time
from typing import Any

import orjson

from config.trading_params import get_param


def max_packet_lag_ms() -> int:
    return int(get_param("ws_max_packet_lag_ms", 500))


def extract_packet_ts_ms(data: dict[str, Any]) -> int:
    msg_type = data.get("type") or data.get("ty")
    if msg_type == "trade":
        return int(
            data.get("trade_timestamp")
            or data.get("ttms")
            or data.get("timestamp")
            or data.get("tms")
            or 0
        )
    return int(data.get("timestamp") or data.get("tms") or 0)


def extract_batch_ts_ms(parsed: Any) -> int:
    if isinstance(parsed, dict):
        return extract_packet_ts_ms(parsed)
    if isinstance(parsed, list):
        ts = 0
        for item in parsed:
            if isinstance(item, dict):
                ts = max(ts, extract_packet_ts_ms(item))
        return ts
    return 0


def is_backlog_stale(ts_ms: int, *, now_ms: int | None = None) -> bool:
    if ts_ms <= 0:
        return False
    now = now_ms if now_ms is not None else int(time.time() * 1000)
    return now - ts_ms >= max_packet_lag_ms()


def is_stale_raw_message(raw: bytes | str) -> bool:
    try:
        raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else raw
        parsed = orjson.loads(raw_bytes)
    except Exception:
        return False
    ts = extract_batch_ts_ms(parsed)
    return is_backlog_stale(ts)
