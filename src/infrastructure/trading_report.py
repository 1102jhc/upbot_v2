"""data/trading_report.csv — 포지션 종료 exit_type 기록."""

from __future__ import annotations

import csv
import time
from pathlib import Path

from config.environment import DATA_DIR

_REPORT_PATH = Path(DATA_DIR) / "trading_report.csv"
_HEADER = (
    "ts",
    "market",
    "strategy_id",
    "side",
    "price",
    "volume",
    "amount_krw",
    "pnl_pct",
    "exit_type",
    "exit_reason",
    "mode",
)


def append_exit_row_sync(row: dict[str, object]) -> None:
    """ASK 체결 + exit 메타를 CSV에 append (to_thread용)."""
    _REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    write_header = not _REPORT_PATH.exists() or _REPORT_PATH.stat().st_size == 0
    with _REPORT_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=_HEADER, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in _HEADER})


def build_exit_row(
    *,
    market: str,
    strategy_id: str,
    price: float,
    volume: float,
    pnl_pct: float,
    exit_type: str,
    exit_reason: str,
    mode: str,
) -> dict[str, object]:
    return {
        "ts": time.time(),
        "market": market,
        "strategy_id": strategy_id,
        "side": "ASK",
        "price": price,
        "volume": volume,
        "amount_krw": price * volume,
        "pnl_pct": pnl_pct,
        "exit_type": exit_type,
        "exit_reason": exit_reason,
        "mode": mode,
    }
