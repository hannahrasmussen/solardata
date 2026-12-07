"""SQLModel classes for the local SQLite database built by pvdaq_download.py.

Layout (long / "tidy" format, shared across all systems):

    system       one row per PV system
    metric       one row per sensor channel (PVDAQ metric), with units
    measurement  one row per reading: (system_id, metric_id, measured_on) -> value
    load_log     bookkeeping: which (system, year) slices have been loaded

Values are stored exactly as PVDAQ publishes them, including the -1000000 sentinel PVDAQ
uses for missing/bad readings; filter it in queries or use the measurement_valid view.

Timestamps: `measured_on` is the site's local time, so it is a NaiveDatetime (no timezone);
`utc_measured_on` is a plain `datetime`, which SQLModel stores as UTC and returns
timezone-aware (UTC). Query local-time columns with naive datetimes and UTC columns with
aware ones, e.g. datetime(2018, 6, 1, tzinfo=timezone.utc).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import NaiveDatetime
from sqlmodel import Field, SQLModel


class System(SQLModel, table=True):
    system_id: int = Field(primary_key=True, description="PVDAQ system id")
    name: str
    state: str = Field(description="US state (2-letter)")
    location: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    elevation_m: float | None = None
    utc_offset_hours: int = Field(description="Offset of local standard time from UTC")
    dst_tz: str | None = Field(default=None, description="Set when measured_on follows DST (IANA zone), else NULL")
    dc_capacity_kw: float | None = None
    tracking: str | None = Field(default=None, description="fixed | single-axis tracker")
    mount_type: str | None = Field(default=None, description="ground | roof | single-axis tracker ...")
    azimuth_deg: float | None = None
    tilt_deg: float | None = None
    source: str = Field(description="parquet (standard PVDAQ) or prize_csv (2023 Solar Data Prize)")


class Metric(SQLModel, table=True):
    metric_id: int = Field(primary_key=True, description="PVDAQ metric id (unique across PVDAQ)")
    system_id: int = Field(foreign_key="system.system_id", index=True)
    sensor_name: str | None = Field(default=None, description="Name of the channel at the source")
    common_name: str | None = Field(default=None, description="PVDAQ category, e.g. 'Irradiance POA'")
    standard_name: str | None = Field(default=None, description="PVDAQ column-style name, e.g. poa_irradiance__421")
    units: str | None = Field(default=None, description="Units as reported by PVDAQ (not always correct; see README)")
    raw_units: str | None = None
    aggregation_type: str | None = None
    source_type: str | None = None


class Measurement(SQLModel, table=True):
    # WITHOUT ROWID stores rows inside the primary-key index instead of keeping a separate copy,
    # roughly halving the size of this (hundreds of millions of rows) table.
    __table_args__ = {"sqlite_with_rowid": False}

    system_id: int = Field(primary_key=True, foreign_key="system.system_id")
    metric_id: int = Field(primary_key=True, foreign_key="metric.metric_id")
    measured_on: NaiveDatetime = Field(
        primary_key=True,
        description="Timestamp as published: local standard time, except SR_CO (9068), which is local clock time with DST",
    )
    utc_measured_on: datetime | None = Field(default=None, description="UTC timestamp (timezone-aware when read)")
    value: float | None = Field(default=None, description="Raw value; -1000000 = PVDAQ missing/bad marker")


class LoadLog(SQLModel, table=True):
    __tablename__ = "load_log"

    system_id: int = Field(primary_key=True)
    year: int = Field(primary_key=True)
    rows_loaded: int
    loaded_at: datetime = Field(description="When the slice was loaded (UTC)")
