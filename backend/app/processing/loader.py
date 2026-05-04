"""Load the latest options-chain snapshot per (expiration, strike, option_type) for a symbol.

When live OI is missing/zero (common for OPRA Pillar definition-only feeds),
we fall back to the most recently ingested end-of-day Open Interest snapshot
from ``eod_open_interest`` so downstream metrics (GEX-by-OI, walls-by-OI) still
have meaningful weights to use.

When ``underlying_price`` is missing (OPRA Pillar does not publish the SPX/NDX
cash index), we synthesize it via put-call parity from the freshest
near-the-money quotes — see :mod:`app.processing.spot`.
"""

from __future__ import annotations

import pandas as pd
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.processing.spot import synthesize_underlying_price

SNAPSHOT_QUERY = text(
    """
    SELECT DISTINCT ON (expiration, strike, option_type)
        ts, symbol, expiration, strike, option_type,
        oi, volume, iv, delta, gamma, last_price, bid, ask, underlying_price
    FROM options_chain
    WHERE symbol = :symbol
      AND ts > NOW() - INTERVAL '2 days'
    ORDER BY expiration, strike, option_type, ts DESC
    """
)


EOD_OI_QUERY = text(
    """
    SELECT expiration, strike, option_type, open_interest
    FROM eod_open_interest
    WHERE symbol = :symbol
    """
)


async def load_latest_snapshot(session: AsyncSession, symbol: str) -> pd.DataFrame:
    result = await session.execute(SNAPSHOT_QUERY, {"symbol": symbol})
    rows = result.mappings().all()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame.from_records([dict(r) for r in rows])
    # Coerce numeric columns to floats for downstream math.
    for col in ("strike", "iv", "delta", "gamma", "last_price", "bid", "ask", "underlying_price"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in ("oi", "volume"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    # Fold in EOD OI fallback for any rows where live OI is null/zero.
    df = await _apply_eod_oi_fallback(session, symbol, df)

    # Synthesize underlying spot via put-call parity if the feed didn't
    # provide one. OPRA.PILLAR live records carry option quotes only — the
    # cash index (SPX, NDX) is not exchange-traded and therefore not in the
    # stream. Without a spot we cannot compute GEX/IV at all.
    df = _apply_underlying_synthesis(df)
    return df


def _apply_underlying_synthesis(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "underlying_price" not in df.columns:
        return df
    have_spot = df["underlying_price"].dropna()
    if not have_spot.empty and float(have_spot.iloc[-1] or 0) > 0:
        return df
    settings = get_settings()
    spot = synthesize_underlying_price(df, risk_free_rate=settings.risk_free_rate)
    if spot is None:
        return df
    df = df.copy()
    df["underlying_price"] = spot
    return df


async def _apply_eod_oi_fallback(
    session: AsyncSession, symbol: str, df: pd.DataFrame
) -> pd.DataFrame:
    """Fill rows where ``oi`` is null or zero from ``eod_open_interest``."""
    if df.empty or "oi" not in df.columns:
        return df

    needs_fill = df["oi"].isna() | (df["oi"].fillna(0) == 0)
    if not needs_fill.any():
        return df

    result = await session.execute(EOD_OI_QUERY, {"symbol": symbol})
    rows = result.mappings().all()
    if not rows:
        return df

    eod = pd.DataFrame.from_records([dict(r) for r in rows])
    if eod.empty:
        return df
    eod["strike"] = pd.to_numeric(eod["strike"], errors="coerce")
    eod["open_interest"] = pd.to_numeric(eod["open_interest"], errors="coerce").fillna(0)
    eod["option_type"] = eod["option_type"].astype(str).str.upper()
    df["option_type"] = df["option_type"].astype(str).str.upper()

    merged = df.merge(
        eod[["expiration", "strike", "option_type", "open_interest"]],
        on=["expiration", "strike", "option_type"],
        how="left",
    )
    fallback = merged["open_interest"].fillna(0)
    df.loc[needs_fill, "oi"] = fallback[needs_fill].values
    return df
