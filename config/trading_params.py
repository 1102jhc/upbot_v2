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
    "daily_loss_limit_pct": 0.05,
    "slippage_pct": 0.0005,
    "fee_rate": 0.0005,
    "ingress_ms": 100,
    "egress_ms": 200,
    "latency_streak": 3,
    "cool_down_seconds": 60,
    "reconcile_interval_sec": 60,
    "timestamp_skew_ms": 50,
    "ws_max_packet_lag_ms": 500,
    "lock_timeout_sec": 0.2,
    # --- 동적 스캐너 엔진 파라미터 ---
    # 아래 항목은 data/trading_params.json 수정으로 런타임 Hot-Reload 됩니다.
    # 환경변수도 초기 기본값으로만 반영됩니다(우선순위: json > env 기본값).
    "scanner_window_sec": float(os.getenv("SCANNER_WINDOW_SEC", "5")),
    "scanner_burst_multiplier": float(os.getenv("SCANNER_BURST_MULTIPLIER", "10")),
    # BREAKOUT(대형/중형): 5초 누적 >= 2억 / SPIKE(소형): scanner_spike_abs_notional_krw
    "scanner_abs_notional_krw": float(
        os.getenv("SCANNER_ABS_NOTIONAL_KRW", "200000000")
    ),
    "scanner_spike_abs_notional_krw": float(
        os.getenv("SCANNER_SPIKE_ABS_NOTIONAL_KRW", "80000000")
    ),
    "scanner_max_targets": int(os.getenv("SCANNER_MAX_TARGETS", "15")),
    "scanner_feedback_interval_sec": float(
        os.getenv("SCANNER_FEEDBACK_INTERVAL_SEC", "60")
    ),
    "scanner_feedback_on_change": True,
    "scanner_feedback_telegram": False,
    "telegram_portfolio_interval_sec": 300.0,
    "scanner_rest_poll_interval_sec": float(
        os.getenv("SCANNER_REST_POLL_INTERVAL_SEC", "2.0")
    ),
    "sequential_id_tolerance": int(os.getenv("SEQUENTIAL_ID_TOLERANCE", "1")),
    "resync_full_socket": False,
    # --- BTC Panic Sell Guard ---
    "btc_panic_window_sec": 180,
    "btc_panic_drop_pct": 0.005,
    # --- 멀티 트랙 전략 · 동적 베팅 ---
    # SPIKE 12 + BREAKOUT 6 = 최대 동시 포지션 18 (감시망 scanner_max_targets 15)
    "min_cash_buffer_krw": 500_000,
    "strat_wall_max_slots": 0,
    "strat_spike_max_slots": 12,
    "strat_breakout_max_slots": 6,
    "strat_reentry_cooldown_sec": 1800,
    # 스캐너 감시망 퇴출 (초) — BREAKOUT 활성 시 연장
    "target_stale_timeout_sec": 300.0,
    "target_stale_timeout_breakout_sec": 600.0,
    # STRAT_SPIKE 진입 가드
    "strat_spike_bid_ask_ratio_min": 1.3,
    "strat_spike_max_spread_pct": 0.003,
    "strat_spike_volume_spike_mult": 2.5,
    "strat_spike_min_notional_5s": 80_000_000,
    "strat_spike_max_recent_rise_pct": 0.18,
    "strat_spike_rise_lookback_candles": 60,
    # STRAT_SPIKE 청산 (exit_monitor) — 초단타
    "strat_spike_trail_activate_pct": 0.008,
    "strat_spike_trail_drawdown_pct": 0.006,
    "strat_spike_sl_pct": 0.005,
    "strat_spike_be_arm_pct": 0.008,
    "strat_spike_be_exit_pct": 0.0,
    "strat_spike_timeout_sec": 60,
    # STRAT_BREAKOUT 진입
    "strat_breakout_k_factor": 0.6,
    "strat_breakout_min_warmup_candles": 20,
    "strat_breakout_window_candles": 60,
    "strat_breakout_min_notional_5s": 70_000_000,
    "strat_breakout_volume_accel_mult": 2.5,
    "strat_breakout_volume_accel_lookback": 3,
    "strat_breakout_flow_window_sec": 5.0,
    "strat_breakout_flow_min_ratio": 0.20,
    "strat_breakout_max_daily_rise_pct": 0.15,
    # --- 유동성 티어 (24h 거래대금 proxy) ---
    "liquidity_tier_top_pct": 0.30,
    "liquidity_tier_refresh_sec": 300,
    "liquidity_mcap_proxy_pct": 0.0001,
    # STRAT_BREAKOUT 청산 (exit_monitor) — 디렉터 맞춤형
    "strat_breakout_sl_pct": 0.025,
    "strat_breakout_trail_activate_pct": 0.018,
    "strat_breakout_trail_pullback_pct": 0.006,
    "strat_breakout_vol_accel_mult": 2.5,
    "strat_breakout_vol_accel_tp_pct": 0.035,
    "strat_breakout_minute_range_bars": 5,
    "strat_breakout_safety_timeout_sec": 900,
    "strat_breakout_stale_exit_sec": 600,
    "strat_breakout_stale_min_pnl_pct": 0.005,
    "position_exit_poll_sec": 0.02,
    "exit_sell_cooldown_sec": 2.0,
    "exit_feed_error_max_fails": 5,
    "exit_feed_error_max_sec": 5.0,
    # --- 동적 과부하 방지 ---
    "overload_check_interval_sec": 1.0,
    "overload_queue_latency_ms": 200,
    "overload_cpu_pct": 85,
    "overload_sustain_sec": 3,
    "overload_reduce_step": 5,
    "overload_min_targets": 5,
    "overload_recovery_sustain_sec": 30,
    "overload_recovery_step": 5,
}

PARAM_PIN_KEYS: frozenset[str] = frozenset({
    "strat_breakout_min_warmup_candles",
    "strat_breakout_window_candles",
})

SCANNER_PARAM_KEYS: tuple[str, ...] = (
    "scanner_window_sec",
    "scanner_burst_multiplier",
    "scanner_abs_notional_krw",
    "scanner_spike_abs_notional_krw",
    "scanner_max_targets",
    "scanner_rest_poll_interval_sec",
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
    if key in PARAM_PIN_KEYS:
        return DEFAULT_PARAMS[key]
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
            PARAMS_FILE.read_text, encoding="utf-8-sig"
        )
        loaded = json.loads(raw)
        merged = {**DEFAULT_PARAMS, **loaded}
        for pin_key in PARAM_PIN_KEYS:
            merged[pin_key] = DEFAULT_PARAMS[pin_key]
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
