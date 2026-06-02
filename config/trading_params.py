"""
초봉 타임프레임 및 동적 리스크 파라미터 관리.

data/trading_params.json 파일의 mtime을 1초 주기로 폴링하여
Hot-Reload를 지원합니다. 변경 시 in-memory dict를 atomic swap합니다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any

from config.environment import DATA_DIR
from src.core.clock import TimedLock, LockTimeoutError

logger = logging.getLogger(__name__)

# --- 기본 파라미터 (Hot-Reload 대상) ---
DEFAULT_PARAMS: dict[str, Any] = {
    "markets": ["KRW-BTC"],
    "candle_seconds": 1,
    "min_order_krw": 5000,
    "order_krw": 100_000,
    "daily_loss_limit_pct": 0.02,
    "slippage_pct": 0.0005,
    "fee_rate": 0.0005,
    "ingress_ms": 100,
    "egress_ms": 200,
    "latency_streak": 3,
    "cool_down_seconds": 60,
    "reconcile_interval_sec": 60,
    "macro_score_threshold": 0.3,
    "ema_fast": 5,
    "ema_slow": 13,
    "volume_spike_mult": 2.0,
    "timestamp_skew_ms": 50,
    "lock_timeout_sec": 0.2,
    # --- 동적 스캐너 엔진 파라미터 ---
    # 아래 항목은 data/trading_params.json 수정으로 런타임 Hot-Reload 됩니다.
    # 환경변수도 초기 기본값으로만 반영됩니다(우선순위: json > env 기본값).
    "scanner_window_sec": float(os.getenv("SCANNER_WINDOW_SEC", "5")),
    "scanner_burst_multiplier": float(os.getenv("SCANNER_BURST_MULTIPLIER", "5.0")),
    "scanner_abs_notional_krw": float(
        os.getenv("SCANNER_ABS_NOTIONAL_KRW", "50000000")
    ),
    "scanner_max_targets": int(os.getenv("SCANNER_MAX_TARGETS", "7")),
    "scanner_feedback_interval_sec": float(
        os.getenv("SCANNER_FEEDBACK_INTERVAL_SEC", "60")
    ),
    "scanner_feedback_on_change": True,
}

SCANNER_PARAM_KEYS: tuple[str, ...] = (
    "scanner_window_sec",
    "scanner_burst_multiplier",
    "scanner_abs_notional_krw",
    "scanner_max_targets",
)

SCANNER_FEEDBACK_KEYS: tuple[str, ...] = SCANNER_PARAM_KEYS + (
    "scanner_feedback_interval_sec",
    "scanner_feedback_on_change",
)

PARAMS_FILE = Path(DATA_DIR) / "trading_params.json"

# 런타임 파라미터 (Hot-Reload로 갱신)
_params: dict[str, Any] = dict(DEFAULT_PARAMS)
_params_lock = asyncio.Lock()


def _ensure_params_file() -> None:
    """파라미터 파일이 없으면 기본값으로 생성합니다."""
    PARAMS_FILE.parent.mkdir(parents=True, exist_ok=True)
    if not PARAMS_FILE.exists():
        PARAMS_FILE.write_text(
            json.dumps(DEFAULT_PARAMS, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )


def get_param(key: str, default: Any = None) -> Any:
    """현재 파라미터 값을 동기적으로 조회합니다."""
    return _params.get(key, default if default is not None else DEFAULT_PARAMS.get(key))


def get_params_snapshot() -> dict[str, Any]:
    """현재 파라미터 전체 스냅샷 (읽기 전용 복사)."""
    return dict(_params)


def get_scanner_params_snapshot() -> dict[str, Any]:
    """스캐너·피드백 관련 파라미터 스냅샷."""
    return {key: get_param(key) for key in SCANNER_FEEDBACK_KEYS}


async def reload_params() -> bool:
    """
    trading_params.json을 읽어 in-memory dict를 교체합니다.

    Returns:
        변경이 있었으면 True
    """
    _ensure_params_file()
    try:
        raw = await asyncio.to_thread(
            PARAMS_FILE.read_text, encoding="utf-8"
        )
        loaded = json.loads(raw)
        merged = {**DEFAULT_PARAMS, **loaded}
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("파라미터 Hot-Reload 실패: %s", exc)
        return False

    global _params
    timed = TimedLock(_params_lock, timeout_sec=get_param("lock_timeout_sec", 0.2))
    try:
        async with timed:
            changed = merged != _params
            _params = merged
            if changed:
                logger.info("trading_params Hot-Reload 완료")
            return changed
    except LockTimeoutError:
        logger.error("파라미터 reload 락 타임아웃")
        return False


async def watch_params(poll_interval: float = 1.0) -> None:
    """
    mtime 폴�olling 기반 Hot-Reload 백그라운드 코루틴.

    Args:
        poll_interval: 파일 변경 감지 주기(초)
    """
    _ensure_params_file()
    await reload_params()
    last_mtime: float = PARAMS_FILE.stat().st_mtime

    while True:
        await asyncio.sleep(poll_interval)
        try:
            current_mtime = PARAMS_FILE.stat().st_mtime
            if current_mtime != last_mtime:
                last_mtime = current_mtime
                await reload_params()
        except OSError as exc:
            logger.warning("파라미터 파일 mtime 확인 실패: %s", exc)
