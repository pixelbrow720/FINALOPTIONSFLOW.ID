"""Compute pipeline: load the latest snapshot, run all metrics, persist results."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from time import perf_counter

import pandas as pd
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.logging import get_logger
from app.db.models import ComputedMetric
from app.db.session import get_session_factory
from app.processing.gex import GexSummary, compute_gex
from app.processing.iv import IVSummary, compute_iv_summary, fill_missing_iv
from app.processing.loader import load_latest_snapshot
from app.processing.max_pain import MaxPainSummary, compute_max_pain
from app.processing.regime import RegimeSummary, compute_regime
from app.processing.walls import WallsSummary, compute_walls

logger = get_logger(__name__)


@dataclass
class PipelineResult:
    symbol: str
    ts: datetime
    duration_ms: float
    rows: int
    gex: GexSummary
    gex_volume: GexSummary
    max_pain: MaxPainSummary
    walls: WallsSummary
    iv: IVSummary
    regime: RegimeSummary


async def _persist_metrics(
    session: AsyncSession, *, symbol: str, ts: datetime, result: PipelineResult
) -> int:
    """Upsert all metrics into ``computed_metrics``. Returns rows inserted."""
    rows: list[dict] = []
    sentinel_expiry = pd.Timestamp("1970-01-01").date()

    # GEX rows — both OI-weighted and Volume-weighted variants are persisted
    # under distinct metric_type discriminators so the API can expose both
    # in /v1/{symbol}/snapshot.
    for gex_summary, total_type, level_type in (
        (result.gex,        "GEX_NET_TOTAL",     "GEX_LEVEL"),
        (result.gex_volume, "GEX_NET_TOTAL_VOL", "GEX_LEVEL_VOL"),
    ):
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": total_type,
                "strike": 0,
                "expiration": sentinel_expiry,
                "computed_at": ts,
                "value": gex_summary.net_total,
                "extra_json": {
                    "underlying_price": gex_summary.underlying_price,
                    "curve": gex_summary.curve,
                    "top_positive": gex_summary.top_positive,
                    "top_negative": gex_summary.top_negative,
                    "weight_col": gex_summary.weight_col,
                },
            }
        )
        for level in gex_summary.curve:
            rows.append(
                {
                    "ts": ts,
                    "symbol": symbol,
                    "metric_type": level_type,
                    "strike": level["strike"],
                    "expiration": sentinel_expiry,
                    "computed_at": ts,
                    "value": level.get("net_gex", 0.0),
                    "extra_json": level,
                }
            )

    # Max pain
    for entry in result.max_pain.per_expiry:
        if entry["strike"] is None:
            continue
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": "MAX_PAIN",
                "strike": entry["strike"],
                "expiration": pd.Timestamp(entry["expiration"]).date(),
                "computed_at": ts,
                "value": entry.get("pain"),
                "extra_json": {"curve": entry.get("curve", [])},
            }
        )
    if result.max_pain.aggregate_strike is not None:
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": "MAX_PAIN_AGG",
                "strike": result.max_pain.aggregate_strike,
                "expiration": sentinel_expiry,
                "computed_at": ts,
                "value": result.max_pain.aggregate_value,
                "extra_json": {"window_expiries": 5},
            }
        )

    # Walls
    for kind, payload in (("OI", result.walls.by_oi), ("VOL", result.walls.by_volume)):
        for side, arr in (("CALL_WALL", payload.get("call_wall", [])),
                          ("PUT_WALL", payload.get("put_wall", []))):
            metric_type = f"{side}_{kind}"
            for rank, entry in enumerate(arr, start=1):
                rows.append(
                    {
                        "ts": ts,
                        "symbol": symbol,
                        "metric_type": metric_type,
                        "strike": entry["strike"],
                        "expiration": sentinel_expiry,
                        "computed_at": ts,
                        "value": entry["value"],
                        "extra_json": {"rank": rank},
                    }
                )

    # IV
    if result.iv.atm_iv is not None:
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": "ATM_IV",
                "strike": 0,
                "expiration": sentinel_expiry,
                "computed_at": ts,
                "value": result.iv.atm_iv,
                "extra_json": None,
            }
        )
    for expiry, skew_value in result.iv.skew_per_expiry.items():
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": "IV_SKEW",
                "strike": 0,
                "expiration": pd.Timestamp(expiry).date(),
                "computed_at": ts,
                "value": skew_value,
                "extra_json": None,
            }
        )
    if result.iv.surface:
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": "IV_SURFACE",
                "strike": 0,
                "expiration": sentinel_expiry,
                "computed_at": ts,
                "value": None,
                "extra_json": {"surface": result.iv.surface},
            }
        )

    # Regime (one row per mode, score in [-1, +1] in `value`).
    for mode_name, mode_payload in (("REGIME_OI", result.regime.oi),
                                    ("REGIME_VOL", result.regime.vol)):
        rows.append(
            {
                "ts": ts,
                "symbol": symbol,
                "metric_type": mode_name,
                "strike": 0,
                "expiration": sentinel_expiry,
                "computed_at": ts,
                "value": mode_payload.score,
                "extra_json": {
                    "label": mode_payload.label,
                    "call_wall_total": mode_payload.call_wall_total,
                    "put_wall_total": mode_payload.put_wall_total,
                    "net_gex": mode_payload.net_gex,
                },
            }
        )

    if not rows:
        return 0

    stmt = insert(ComputedMetric).values(rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=["ts", "symbol", "metric_type", "strike", "expiration"],
        set_={
            "computed_at": stmt.excluded.computed_at,
            "value": stmt.excluded.value,
            "extra_json": stmt.excluded.extra_json,
        },
    )
    await session.execute(stmt)
    await session.commit()
    return len(rows)


async def run_pipeline_for_symbol(symbol: str) -> PipelineResult | None:
    settings = get_settings()
    factory = get_session_factory()
    started = perf_counter()
    ts = datetime.now(UTC).replace(microsecond=0)

    async with factory() as session:
        df = await load_latest_snapshot(session, symbol)

    if df.empty:
        logger.info("pipeline_no_data", symbol=symbol)
        return None

    df = fill_missing_iv(df, risk_free_rate=settings.risk_free_rate)

    gex = compute_gex(df, weight_col="oi")
    gex_vol = compute_gex(df, weight_col="volume")
    mp = compute_max_pain(df)
    walls = compute_walls(df)
    iv = compute_iv_summary(df)
    regime = compute_regime(walls, gex, gex_vol)

    result = PipelineResult(
        symbol=symbol,
        ts=ts,
        duration_ms=0.0,
        rows=int(len(df)),
        gex=gex,
        gex_volume=gex_vol,
        max_pain=mp,
        walls=walls,
        iv=iv,
        regime=regime,
    )

    async with factory() as session:
        inserted = await _persist_metrics(session, symbol=symbol, ts=ts, result=result)

    duration_ms = (perf_counter() - started) * 1000
    result.duration_ms = duration_ms
    logger.info(
        "pipeline_complete",
        symbol=symbol,
        duration_ms=duration_ms,
        snapshot_rows=int(len(df)),
        metric_rows=inserted,
    )
    return result
