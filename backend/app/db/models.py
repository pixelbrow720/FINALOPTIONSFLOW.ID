"""SQLAlchemy ORM models for the options analytics platform."""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    ARRAY,
    CHAR,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.session import Base


class OptionsChain(Base):
    """Time-series options chain snapshots from the OPRA feed.

    Promoted to a TimescaleDB hypertable in the initial migration.
    """

    __tablename__ = "options_chain"

    ts: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True, nullable=False
    )
    symbol: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    expiration: Mapped[datetime] = mapped_column(Date, primary_key=True, nullable=False)
    strike: Mapped[float] = mapped_column(Numeric(20, 6), primary_key=True, nullable=False)
    option_type: Mapped[str] = mapped_column(CHAR(1), primary_key=True, nullable=False)

    oi: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    volume: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    iv: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    delta: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    gamma: Mapped[float | None] = mapped_column(Numeric(20, 8), nullable=True)
    last_price: Mapped[float | None] = mapped_column(Numeric(20, 6), nullable=True)
    bid: Mapped[float | None] = mapped_column(Numeric(20, 6), nullable=True)
    ask: Mapped[float | None] = mapped_column(Numeric(20, 6), nullable=True)
    underlying_price: Mapped[float | None] = mapped_column(Numeric(20, 6), nullable=True)

    __table_args__ = (
        Index("ix_options_chain_symbol_ts", "symbol", "ts"),
        Index("ix_options_chain_symbol_expiry", "symbol", "expiration"),
    )


class ComputedMetric(Base):
    """Time-series storage for computed metrics (GEX, max pain, walls, IV, etc.).

    Promoted to a TimescaleDB hypertable in the initial migration.
    """

    __tablename__ = "computed_metrics"

    ts: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), primary_key=True, nullable=False
    )
    symbol: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    metric_type: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    strike: Mapped[float | None] = mapped_column(
        Numeric(20, 6), primary_key=True, nullable=False, default=0
    )
    expiration: Mapped[datetime | None] = mapped_column(
        Date, primary_key=True, nullable=False
    )

    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    value: Mapped[float | None] = mapped_column(Numeric(30, 8), nullable=True)
    extra_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)

    __table_args__ = (
        Index("ix_computed_metrics_symbol_type_ts", "symbol", "metric_type", "ts"),
    )


class EodOpenInterest(Base):
    """End-of-day Open Interest snapshots.

    OPRA Pillar's ``definition`` schema doesn't include open interest, so
    intraday OI is frequently missing on a fresh deployment. This table is
    populated by a daily ingestion job that pulls the most recent OI per
    contract (best-effort — falls back to "no rows" if the data source isn't
    available). The compute pipeline merges these snapshots back into the
    options chain whenever live OI is null/zero.
    """

    __tablename__ = "eod_open_interest"

    symbol: Mapped[str] = mapped_column(Text, primary_key=True, nullable=False)
    expiration: Mapped[datetime] = mapped_column(Date, primary_key=True, nullable=False)
    strike: Mapped[float] = mapped_column(Numeric(20, 6), primary_key=True, nullable=False)
    option_type: Mapped[str] = mapped_column(CHAR(1), primary_key=True, nullable=False)

    oi_date: Mapped[datetime] = mapped_column(Date, nullable=False)
    open_interest: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )

    __table_args__ = (
        Index("ix_eod_oi_symbol_expiry", "symbol", "expiration"),
    )


class ApiKey(Base):
    __tablename__ = "api_keys"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    key_hash: Mapped[str] = mapped_column(Text, nullable=False)
    key_prefix: Mapped[str] = mapped_column(String(32), nullable=False)
    label: Mapped[str] = mapped_column(Text, nullable=False)
    allowed_symbols: Mapped[list[str]] = mapped_column(ARRAY(Text), nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    usage_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)

    __table_args__ = (
        UniqueConstraint("key_hash", name="uq_api_keys_key_hash"),
        Index("ix_api_keys_key_prefix", "key_prefix"),
    )


class AdminUser(Base):
    __tablename__ = "admin_users"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    username: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=datetime.utcnow
    )
