"""Shared configuration: which PVDAQ systems and years to pull, and where files live."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

PKG_DIR = Path(__file__).resolve().parent
REPO_DIR = PKG_DIR.parent
RAW_DIR = PKG_DIR / "raw"  # local download cache (gitignored)
SQLITE_PATH = PKG_DIR / "pvdaq.sqlite"  # full raw database (gitignored)
EXTRACT_DIR = REPO_DIR / "data"  # curated 15-minute Parquet extract (committed)
SCHEMA_SQL = PKG_DIR / "schema.sql"

# Regional endpoint: the bucket lives in us-west-2, and this was much faster than the global one in testing.
S3_BUCKET_URL = "https://oedi-data-lake.s3.us-west-2.amazonaws.com"
SYSTEMS_CSV_KEY = "pvdaq/csv/systems_20250729.csv"
SENTINEL = -1_000_000  # PVDAQ's marker for missing/bad readings (stored raw, filtered downstream)


@dataclass(frozen=True)
class SystemConfig:
    system_id: int
    name: str
    state: str
    source: str  # "parquet" = standard PVDAQ layout, "prize_csv" = 2023 Solar Data Prize CSVs
    years: tuple[int, ...]
    utc_offset_hours: int  # offset of local *standard* time from UTC
    # IANA zone if the raw timestamps are local clock time WITH daylight saving time. Most PVDAQ
    # systems use standard time year-round (None); SR_CO's prize data follows DST.
    dst_tz: str | None = None


SYSTEMS: tuple[SystemConfig, ...] = (
    SystemConfig(10, "NREL CIS-1", "CO", "parquet", (2014, 2015, 2016, 2017, 2018), -7),
    SystemConfig(1283, "NREL Research Support Facility II", "CO", "parquet", (2014, 2015, 2016, 2017, 2018), -7),
    SystemConfig(4903, "NIST_Roof_1", "MD", "parquet", (2014, 2015, 2016, 2017, 2018), -5),
    SystemConfig(1278, "Andre Agassi Preparatory Academy (Bldg C)", "NV", "parquet", (2014, 2015, 2016, 2017, 2018), -8),
    SystemConfig(9068, "SR_CO", "CO", "prize_csv", (2017, 2018), -7, dst_tz="America/Denver"),
)
SYSTEMS_BY_ID = {s.system_id: s for s in SYSTEMS}

# Solar Data Prize files for SR_CO. Each CSV spans 2017-08 .. 2023-11 in one time-sorted file,
# so only the leading byte range holding rows through the last configured year is downloaded.
PRIZE_PREFIX = "pvdaq/2023-solar-data-prize/9068_OEDI"
PRIZE_CSV_FILES = (
    "ac_power",
    "acvolt_curr",
    "dc_combiner",
    "environment",
    "irradiance",
    "meter_pf",
    "tracker",
)


def prize_csv_key(stem: str) -> str:
    return f"{PRIZE_PREFIX}/data/9068_{stem}_data.csv"


def prize_csv_local(stem: str, last_year: int) -> Path:
    """Cache path for the trimmed SR_CO CSV holding rows up to the end of `last_year`."""
    return RAW_DIR / PRIZE_PREFIX / "data" / f"9068_{stem}_data_through_{last_year}.csv"


def prize_metadata_key() -> str:
    return f"{PRIZE_PREFIX}/metadata/9068_system_metadata.json"


def metrics_key(system_id: int) -> str:
    return f"pvdaq/parquet/metrics/metrics__system_{system_id}__part000.parquet"


def pvdata_year_prefix(system_id: int, year: int) -> str:
    return f"pvdaq/parquet/pvdata/system_id={system_id}/year={year}/"


def local_path(key: str) -> Path:
    """Cache location for an S3 key: raw/ mirrors the bucket layout."""
    return RAW_DIR / key
