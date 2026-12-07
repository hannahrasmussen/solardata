"""Download raw PVDAQ data for the 5 project systems and load it into a local SQLite database.

Stages (both on by default):

  1. download: mirror the needed S3 objects into pvdaq_elt/raw/ (resumable; cached files are skipped)
       - PVDAQ Parquet systems (10, 1283, 4903, 1278): daily Parquet files for 2014-2018 + metric catalogs
       - SR_CO (9068): the 2023 Solar Data Prize CSVs + metadata JSON. Each CSV covers 2017-2023
         in one time-sorted file, so only the leading bytes holding 2017-2018 rows are downloaded.
     Raw files are mirrored from the bucket's us-west-2 endpoint with 16 parallel streams.
  2. load: create the SQLite schema from models.py (SQLModel) and bulk-load each (system, year)
     slice in its own transaction. Slices already recorded in load_log are skipped, so the
     command can be re-run after an interruption.

Usage:
  uv run pvdaq-download                       # download + load everything
  uv run pvdaq-download --download-only       # just fill the raw cache (needed by build-extract)
  uv run pvdaq-download --load-only --systems 10 1278
"""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from sqlmodel import Session, SQLModel, create_engine

from .config import (
    PRIZE_CSV_FILES,
    RAW_DIR,
    SQLITE_PATH,
    SYSTEMS,
    SYSTEMS_BY_ID,
    SYSTEMS_CSV_KEY,
    SystemConfig,
    local_path,
    metrics_key,
    prize_csv_key,
    prize_csv_local,
    prize_metadata_key,
    pvdata_year_prefix,
)
from .models import Metric, System
from .s3 import S3Object, csv_prefix_until, download_many, list_objects

# SQLAlchemy's SQLite DateTime storage format. Using it exactly (with microseconds) keeps
# SQLModel equality and range filters correct, since SQLite compares these as text.
TS_FMT = "%Y-%m-%d %H:%M:%S.%f"


# --------------------------------------------------------------------------- download


def download_raw(systems: list[SystemConfig]) -> None:
    print("Download stage", flush=True)
    to_fetch: list[S3Object] = list_objects(SYSTEMS_CSV_KEY)
    for s in systems:
        if s.source == "parquet":
            to_fetch += list_objects(metrics_key(s.system_id))
            for year in s.years:
                to_fetch += list_objects(pvdata_year_prefix(s.system_id, year))
        else:
            to_fetch += list_objects(prize_metadata_key())
            cutoff = datetime(max(s.years) + 1, 1, 1)
            for stem in PRIZE_CSV_FILES:
                dest = prize_csv_local(stem, max(s.years))
                if dest.exists():
                    continue  # complete files are only ever written by an atomic rename
                (full,) = list_objects(prize_csv_key(stem))
                prefix = csv_prefix_until(full, cutoff, dest)
                print(f"  SR_CO {stem}: {prefix.size / 1e6:.0f} of {full.size / 1e6:.0f} MB hold rows before {cutoff:%Y-%m-%d}")
                to_fetch.append(prefix)
    print(f"  {len(to_fetch)} objects, {sum(o.size for o in to_fetch) / 1e9:.2f} GB in total")
    download_many(to_fetch, label="raw cache")


def parquet_files(system_id: int, year: int) -> list[str]:
    root = local_path(pvdata_year_prefix(system_id, year))
    return sorted(str(p) for p in root.rglob("*.parquet"))


# --------------------------------------------------------------------------- load


def _float(x: str) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def system_rows(systems: list[SystemConfig]) -> list[System]:
    with open(local_path(SYSTEMS_CSV_KEY), encoding="utf-8-sig") as fh:
        meta = {int(r["system_id"]): r for r in csv.DictReader(fh)}
    rows = []
    for s in systems:
        m = meta[s.system_id]
        rows.append(
            System(
                system_id=s.system_id,
                name=s.name,
                state=s.state,
                location=m["site_location"] or None,
                latitude=_float(m["latitude"]),
                longitude=_float(m["longitude"]),
                elevation_m=_float(m["elevation_m"]),
                utc_offset_hours=s.utc_offset_hours,
                dst_tz=s.dst_tz,
                dc_capacity_kw=_float(m["dc_capacity_kW"]),
                tracking=m["tracking"] or None,
                mount_type=m["type"] or None,
                azimuth_deg=_float(m["azimuth"]),
                tilt_deg=_float(m["tilt"]),
                source=s.source,
            )
        )
    return rows


def metric_rows(s: SystemConfig) -> list[Metric]:
    if s.source == "parquet":
        con = duckdb.connect()
        recs = con.execute(f"SELECT * FROM read_parquet('{local_path(metrics_key(s.system_id))}')").df()
        return [
            Metric(
                metric_id=int(r.metric_id),
                system_id=s.system_id,
                sensor_name=r.sensor_name,
                common_name=r.common_name,
                standard_name=r.standard_name,
                units=r.units,
                raw_units=r.raw_units,
                aggregation_type=r.aggregation_type,
                source_type=r.source_type,
            )
            for r in recs.itertuples()
        ]
    meta = json.loads(local_path(prize_metadata_key()).read_text())
    return [
        Metric(
            metric_id=int(m["metric_id"]),
            system_id=s.system_id,
            sensor_name=m.get("sensor_name"),
            common_name=m.get("common_name"),
            standard_name=column,  # the CSV column name, which ends in _<metric_id>
            units=m.get("units"),
            raw_units=m.get("raw_units"),
            aggregation_type=m.get("aggregation_type"),
            source_type=m.get("source_type"),
        )
        for column, m in meta["Metrics"].items()
    ]


def _insert_select(s: SystemConfig, year: int) -> str:
    """DuckDB SELECT producing (system_id, metric_id, measured_on, utc_measured_on, value) rows."""
    if s.dst_tz:  # local clock time with DST -> UTC (fall-back hour is ambiguous; DuckDB picks one)
        utc_fallback = f"timezone('UTC', timezone('{s.dst_tz}', measured_on))"
    else:
        utc_fallback = f"measured_on - INTERVAL ({s.utc_offset_hours}) HOUR"
    if s.source == "parquet":
        files = parquet_files(s.system_id, year)
        if not files:
            return ""
        source = f"""
            SELECT metric_id, measured_on, coalesce(utc_measured_on, {utc_fallback}) AS utc_measured_on, value
            FROM read_parquet({files!r})
        """
    else:
        parts = []
        for stem in PRIZE_CSV_FILES:
            path = prize_csv_local(stem, max(s.years))
            parts.append(f"""
                SELECT CAST(regexp_extract(col, '_(\\d+)$', 1) AS INTEGER) AS metric_id,
                       measured_on, {utc_fallback} AS utc_measured_on, TRY_CAST(v AS DOUBLE) AS value
                FROM (UNPIVOT (SELECT * FROM read_csv('{path}', header = true, all_varchar = true,
                                                      types = {{'measured_on': 'TIMESTAMP'}})
                               WHERE year(measured_on) = {year})
                      ON COLUMNS(* EXCLUDE measured_on) INTO NAME col VALUE v)
            """)
        source = " UNION ALL ".join(parts)
    # PVDAQ occasionally repeats a (metric, timestamp); keep one row per key.
    return f"""
        SELECT {s.system_id} AS system_id, metric_id,
               strftime(measured_on, '{TS_FMT}') AS measured_on,
               strftime(utc_measured_on, '{TS_FMT}') AS utc_measured_on,
               value
        FROM ({source})
        WHERE metric_id IS NOT NULL AND measured_on IS NOT NULL AND year(measured_on) = {year}
        QUALIFY row_number() OVER (PARTITION BY metric_id, measured_on) = 1
        ORDER BY metric_id, measured_on
    """


VIEWS_SQL = """
CREATE VIEW IF NOT EXISTS measurement_valid AS
    SELECT * FROM measurement WHERE value IS NOT NULL AND value > -999999;
CREATE VIEW IF NOT EXISTS measurement_named AS
    SELECT m.system_id, s.name AS system_name, m.metric_id, x.sensor_name, x.common_name, x.units,
           m.measured_on, m.utc_measured_on, m.value
    FROM measurement_valid m
    JOIN metric x USING (metric_id)
    JOIN system s ON s.system_id = m.system_id;
"""


def load_sqlite(systems: list[SystemConfig], db_path: Path) -> None:
    print(f"Load stage -> {db_path}")
    engine = create_engine(f"sqlite:///{db_path}")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        for row in system_rows(systems):
            session.merge(row)
        for s in systems:
            for row in metric_rows(s):
                session.merge(row)
        session.commit()
    engine.dispose()

    lite = sqlite3.connect(db_path)
    lite.executescript(VIEWS_SQL)
    lite.execute("PRAGMA journal_mode = WAL")
    lite.execute("PRAGMA synchronous = NORMAL")
    lite.execute("PRAGMA cache_size = -1000000")  # ~1 GB page cache
    done = {tuple(r) for r in lite.execute("SELECT system_id, year FROM load_log")}

    duck = duckdb.connect()
    duck.execute("SET preserve_insertion_order = true")
    for s in systems:
        for year in s.years:
            if (s.system_id, year) in done:
                print(f"  system {s.system_id} {year}: already loaded, skipping")
                continue
            query = _insert_select(s, year)
            if not query:
                print(f"  system {s.system_id} {year}: no files in raw cache, skipping")
                continue
            started = time.time()
            cur = lite.cursor()
            cur.execute("BEGIN")
            n = 0
            reader = duck.sql(query).to_arrow_reader(200_000)
            for batch in reader:
                cols = batch.to_pydict()
                cur.executemany(
                    "INSERT INTO measurement (system_id, metric_id, measured_on, utc_measured_on, value) "
                    "VALUES (?, ?, ?, ?, ?)",
                    zip(cols["system_id"], cols["metric_id"], cols["measured_on"], cols["utc_measured_on"], cols["value"]),
                )
                n += batch.num_rows
            cur.execute(
                "INSERT INTO load_log (system_id, year, rows_loaded, loaded_at) VALUES (?, ?, ?, ?)",
                (s.system_id, year, n, datetime.now(UTC).strftime(TS_FMT)),
            )
            lite.commit()
            print(f"  system {s.system_id} {year}: {n:,} rows in {time.time() - started:.0f}s", flush=True)
    lite.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    lite.execute("ANALYZE")
    lite.close()


# --------------------------------------------------------------------------- CLI


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    stage = parser.add_mutually_exclusive_group()
    stage.add_argument("--download-only", action="store_true", help="fill the raw cache, skip SQLite")
    stage.add_argument("--load-only", action="store_true", help="load SQLite from the existing raw cache")
    parser.add_argument("--systems", type=int, nargs="+", choices=sorted(SYSTEMS_BY_ID), help="subset of system ids")
    parser.add_argument("--db", type=Path, default=SQLITE_PATH, help=f"SQLite path (default: {SQLITE_PATH})")
    args = parser.parse_args(argv)

    systems = [SYSTEMS_BY_ID[i] for i in args.systems] if args.systems else list(SYSTEMS)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    if not args.load_only:
        download_raw(systems)
    if not args.download_only:
        load_sqlite(systems, args.db)


if __name__ == "__main__":
    main()
