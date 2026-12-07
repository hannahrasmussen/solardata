"""Build the curated 15-minute extract (data/*.parquet) from the raw cache.

Reads the files cached by `pvdaq-download --download-only`, keeps only the channels needed
for the standard columns (irradiance, temperatures, power, wind, tracker angles), drops
PVDAQ's -1000000 missing-data marker and physically implausible samples, converts units,
averages to 15-minute intervals and writes the tables declared in schema.sql.

Usage:
  uv run pvdaq-download --download-only   # once, ~4 GB into pvdaq_elt/raw/
  uv run build-extract
"""

from __future__ import annotations

import csv
import json
import time
from dataclasses import dataclass

import duckdb

from .config import (
    EXTRACT_DIR,
    REPO_DIR,
    SCHEMA_SQL,
    SENTINEL,
    SYSTEMS,
    SYSTEMS_BY_ID,
    SYSTEMS_CSV_KEY,
    local_path,
    metrics_key,
    prize_csv_local,
    prize_metadata_key,
)
from .pvdaq_download import parquet_files

TABLES = ("system", "reading_15min", "inverter_15min", "tracker_15min", "signal_source")

# --------------------------------------------------------------------------- channel mapping
#
# Each Input says: raw metric `key` (a PVDAQ metric id, or a derived key) feeds `column` of
# `table` (for `entity` = inverter/tracker label), after converting each raw sample with
# value * scale + offset. Inputs sharing (table, entity, column) are combined with `agg`.
# `units` records the raw channel's actual units (PVDAQ's labels are wrong in places).

W_TO_KW = 0.001
F_TO_C = (5 / 9, -32 * 5 / 9)
MPH_TO_MS = 0.44704


@dataclass(frozen=True)
class Input:
    table: str
    column: str
    key: str
    units: str
    agg: str = "single"
    entity: str | None = None
    scale: float = 1.0
    offset: float = 0.0
    zero_is_missing: bool = False  # raw exact 0 means "no reading" (stuck sensor / telemetry gap)
    valid_range: tuple[float, float] | None = None  # overrides RANGES (converted units) for this channel


def R(column, key, units, agg="single", scale=1.0, offset=0.0, zero_is_missing=False, valid_range=None):
    """System-level reading input."""
    return Input("reading_15min", column, str(key), units, agg, None, scale, offset, zero_is_missing, valid_range)


def I(entity, column, key, units, scale=1.0, offset=0.0, zero_is_missing=False):  # per-inverter reading
    return Input("inverter_15min", column, str(key), units, "single", entity, scale, offset, zero_is_missing)


MAPPING: dict[int, list[Input]] = {
    10: [  # NREL CIS-1: 1-minute, one micro/string inverter
        R("poa_irradiance_wm2", 421, "W/m^2"),
        R("ambient_temp_c", 428, "C"),
        *[R("module_temp_c", k, "C", "mean") for k in (429, 430, 431)],
        R("inverter_temp_c", 432, "C", "max"),
        R("ac_power_kw", 423, "W", scale=W_TO_KW),
        R("dc_power_kw", 422, "W", scale=W_TO_KW),
        I("inv1", "ac_power_kw", 423, "W", W_TO_KW),
        I("inv1", "dc_power_kw", 422, "W", W_TO_KW),
        I("inv1", "temp_c", 432, "C"),
    ],
    1283: [  # NREL RSF II: 15-second, two central inverters
        R("poa_irradiance_wm2", 1055, "W/m^2"),
        R("ambient_temp_c", 1053, "C"),
        R("module_temp_c", 1056, "C"),
        *[R("inverter_temp_c", k, "C", "max", zero_is_missing=True) for k in (1046, 1050)],
        R("ac_power_kw", 1137, "W", scale=W_TO_KW),
        R("dc_power_kw", 1136, "W", scale=W_TO_KW),
        R("wind_speed_ms", 1051, "m/s"),
        I("inv1", "ac_power_kw", 1043, "kW"),
        I("inv1", "dc_power_kw", 1134, "W", W_TO_KW),
        I("inv1", "temp_c", 1046, "C", zero_is_missing=True),
        I("inv2", "ac_power_kw", 1047, "kW"),
        I("inv2", "dc_power_kw", 1135, "W", W_TO_KW),
        I("inv2", "temp_c", 1050, "C", zero_is_missing=True),
    ],
    4903: [  # NIST Roof 1: 1-minute, one inverter, 7 backsheet RTDs
        R("poa_irradiance_wm2", 82699, "W/m^2"),
        R("ambient_temp_c", 82702, "C"),
        *[R("module_temp_c", k, "C", "mean") for k in range(82791, 82798)],
        R("inverter_temp_c", 82740, "C", "max"),
        R("ac_power_kw", 82728, "kW"),
        R("dc_power_kw", 82727, "kW"),
        R("wind_speed_ms", 82777, "m/s"),
        I("inv1", "ac_power_kw", 82728, "kW"),
        I("inv1", "dc_power_kw", 82727, "kW"),
        I("inv1", "temp_c", 82740, "C"),
    ],
    1278: [  # Andre Agassi Prep: 15-minute, two inverters; several channels in F / mph / hW
        R("poa_irradiance_wm2", 3056, "W/m^2"),
        # The ambient sensor fails low from 2015 on; keep only values within Las Vegas's climate record.
        R("ambient_temp_c", 3058, "F", scale=F_TO_C[0], offset=F_TO_C[1], zero_is_missing=True, valid_range=(-15, 50)),
        R("module_temp_c", 3059, "F", scale=F_TO_C[0], offset=F_TO_C[1], zero_is_missing=True),
        *[R("inverter_temp_c", k, "C", "max") for k in (3067, 3076)],
        R("ac_power_kw", 3081, "W", scale=W_TO_KW),
        R("dc_power_kw", 3080, "W", scale=W_TO_KW),
        R("wind_speed_ms", 3060, "mph", scale=MPH_TO_MS),
        I("inv1", "ac_power_kw", 3070, "hW", 0.1),
        I("inv1", "dc_power_kw", 3069, "hW", 0.1),
        I("inv1", "temp_c", 3067, "C"),
        I("inv2", "ac_power_kw", 3079, "hW", 0.1),
        I("inv2", "dc_power_kw", 3078, "hW", 0.1),
        I("inv2", "temp_c", 3076, "C"),
    ],
    9068: [  # SR_CO: 5-minute, 2 inverters, 224 trackers (tracker inputs are added from metadata)
        *[R("poa_irradiance_wm2", k, "W/m^2", "mean") for k in (149723, 149725)],
        R("ambient_temp_c", 149727, "C"),
        *[R("module_temp_c", k, "C", "mean") for k in (149728, 149729, 149730, 149731)],
        *[R("inverter_temp_c", k, "C", "max") for k in (149819, 149823)],
        R("ac_power_kw", 150150, "kW"),
        *[R("dc_power_kw", k, "kW", "sum") for k in ("dc_inv1", "dc_inv2")],
        R("wind_speed_ms", 149736, "m/s"),
        I("inv1", "ac_power_kw", 150143, "kW"),
        I("inv1", "dc_power_kw", "dc_inv1", "kW"),
        I("inv1", "temp_c", 149819, "C"),
        I("inv2", "ac_power_kw", 150144, "kW"),
        I("inv2", "dc_power_kw", "dc_inv2", "kW"),
        I("inv2", "temp_c", 149823, "C"),
    ],
}

NATIVE_RESOLUTION = {10: "1 min", 1283: "15 s", 4903: "1 min", 1278: "15 min", 9068: "5 min"}
MOUNTING = {10: "fixed_ground", 1283: "fixed_roof", 4903: "fixed_roof", 1278: "fixed_roof", 9068: "single_axis_tracker"}
NOTES = {
    10: "Small CIS thin-film test array at NREL. Three module temperature sensors are averaged.",
    1283: "Inverter 1 channels read 0 for long periods while system AC power stays normal: a telemetry gap, not an outage. System DC power therefore often reflects inverter 2 only; use AC power for system output. Data ends 2018-12-14.",
    4903: "Raw data starts Jul 2014 and ends Mar 2018. The inverter produces no power after 2018-02-20 while weather sensors keep reporting. Module temperature averages 7 backsheet RTDs; one RTD intermittently reads -242 C and is filtered out.",
    1278: "PVDAQ labels the module and ambient temperatures as C, but they are in F (converted here); readings of exactly 0 F are stuck-sensor values and are dropped. The ambient sensor drops out often from late 2015. Inverter power is in hectowatts (converted). The system went offline on 2018-08-04, where the extract ends.",
    9068: "2023 Solar Data Prize site. Extract covers commissioning (2017-08-29) through 2018. Raw timestamps follow daylight saving time and are converted to standard time here. DC power is derived from combiner currents and voltages.",
}

# Data before a system's commissioning date is excluded from the extract (it is kept in SQLite).
EXTRACT_START = {9068: "2017-08-29"}  # PVDAQ metadata started_on; earlier rows include bogus DC power
# ...and data after a system stops reporting reliably (exclusive end).
EXTRACT_END = {1278: "2018-08-04"}  # system offline from 2018-08-04; later sensor values are garbage

# Plausible ranges for converted values, by column unit suffix; samples outside are dropped.
# Checked in order; the first matching suffix wins. -40 (F or C) is a common sensor fault value.
RANGES = {
    "ambient_temp_c": (-35, 55),
    "module_temp_c": (-35, 95),
    "_c": (-35, 110),  # inverter temperatures
    "_wm2": (-20, 1800),
    "_ms": (0, 60),
    "_deg": (-90, 90),
}


def plausible_range(column: str, capacity_kw: float) -> tuple[float, float]:
    for suffix, rng in RANGES.items():
        if column.endswith(suffix):
            return rng
    if column.endswith("_kw"):
        return (-0.1 * capacity_kw - 1, 1.5 * capacity_kw + 1)
    raise ValueError(column)


def conversion_text(i: Input) -> str:
    text = _conversion(i)
    return text + "; raw 0 treated as missing" if i.zero_is_missing else text


def _conversion(i: Input) -> str:
    if i.key.startswith("dc_inv"):
        return "sum over combiners of current x voltage / 1000"
    if (i.scale, i.offset) == (1.0, 0.0):
        return "none"
    if (i.scale, i.offset) == F_TO_C:
        return "(x - 32) * 5/9"
    if i.scale == W_TO_KW:
        return "x / 1000"
    return f"x * {i.scale:g}" + (f" + {i.offset:g}" if i.offset else "")


# --------------------------------------------------------------------------- build steps


def tracker_inputs() -> list[Input]:
    meta = json.loads(local_path(prize_metadata_key()).read_text())
    out = []
    for column, m in meta["Metrics"].items():
        if "_tracker_angle_" in column:
            tracker = column.removeprefix("tracker_").split("_tracker_angle")[0]
            out.append(Input("tracker_15min", "angle_deg", str(m["metric_id"]), "deg", "single", tracker))
            out.append(Input("reading_15min", "tracker_angle_deg", str(m["metric_id"]), "deg", "median"))
    return out


def sensor_names() -> dict[str, str]:
    names = {}
    con = duckdb.connect()
    for s in SYSTEMS:
        if s.source == "parquet":
            for mid, name in con.execute(
                f"SELECT metric_id, sensor_name FROM read_parquet('{local_path(metrics_key(s.system_id))}')"
            ).fetchall():
                names[str(mid)] = name
    meta = json.loads(local_path(prize_metadata_key()).read_text())
    for m in meta["Metrics"].values():
        names[str(m["metric_id"])] = m["sensor_name"]
    names["dc_inv1"] = "Combiner DC Output 1.xx current x voltage (derived)"
    names["dc_inv2"] = "Combiner DC Output 2.xx current x voltage (derived)"
    return names


def load_metric_map(con: duckdb.DuckDBPyConnection, mapping: dict[int, list[Input]]) -> None:
    """metric_map: per (system, raw key) conversion + plausible range, applied to raw samples."""
    with open(local_path(SYSTEMS_CSV_KEY), encoding="utf-8-sig") as fh:
        capacity = {int(r["system_id"]): float(r["dc_capacity_kW"] or 0) for r in csv.DictReader(fh)}
    rows = {}
    for sid, inputs in mapping.items():
        for i in inputs:
            lo, hi = i.valid_range or plausible_range(i.column, capacity[sid])
            prev = rows.get((sid, i.key))
            if prev and prev[2:] != (i.scale, i.offset, lo, hi, i.zero_is_missing):
                raise ValueError(f"conflicting conversions for metric {i.key}")
            rows[(sid, i.key)] = (sid, i.key, i.scale, i.offset, lo, hi, i.zero_is_missing)
    con.execute(
        "CREATE TEMP TABLE metric_map (system_id INT, key VARCHAR, scale DOUBLE, ofs DOUBLE, lo DOUBLE, hi DOUBLE, zero_is_missing BOOLEAN)"
    )
    con.executemany("INSERT INTO metric_map VALUES (?, ?, ?, ?, ?, ?, ?)", list(rows.values()))


def raw_samples_sql(system_id: int) -> str:
    """SQL yielding (key, measured_on, value) raw samples for one system's configured years."""
    s = SYSTEMS_BY_ID[system_id]
    years = ", ".join(map(str, s.years))
    if s.source == "parquet":
        files = [f for y in s.years for f in parquet_files(system_id, y)]
        keys = ", ".join({i.key for i in MAPPING[system_id]})
        return f"""
            SELECT CAST(metric_id AS VARCHAR) AS key, measured_on, value
            FROM read_parquet({files!r})
            WHERE metric_id IN ({keys}) AND year(measured_on) IN ({years})
        """

    # Convert DST clock time to local standard time so every system shares one convention.
    to_std = (
        f"timezone('UTC', timezone('{s.dst_tz}', measured_on)) + INTERVAL ({s.utc_offset_hours}) HOUR"
        if s.dst_tz else "measured_on"
    )

    def csv_long(stem: str) -> str:
        return f"""
            SELECT regexp_extract(col, '_(\\d+)$', 1) AS key, {to_std} AS measured_on, TRY_CAST(v AS DOUBLE) AS value, col
            FROM (UNPIVOT (SELECT * FROM read_csv('{prize_csv_local(stem, max(s.years))}', header = true,
                                                  all_varchar = true, types = {{'measured_on': 'TIMESTAMP'}})
                           WHERE year(measured_on) IN ({years}))
                  ON COLUMNS(* EXCLUDE measured_on) INTO NAME col VALUE v)
        """

    # DC power per inverter: pair each combiner's current and voltage at the same timestamp.
    dc = f"""
        WITH c AS ({csv_long("dc_combiner")}),
        p AS (
            SELECT measured_on,
                   regexp_extract(col, 'combiner_dc_output_(\\d+\\.\\d+)_', 1) AS combiner,
                   max(value) FILTER (WHERE col LIKE '%dc_current%') AS amps,
                   max(value) FILTER (WHERE col LIKE '%dc_voltage%') AS volts
            FROM c WHERE value > {SENTINEL + 1} GROUP BY ALL
        )
        SELECT 'dc_inv' || split_part(combiner, '.', 1) AS key, measured_on, sum(amps * volts) / 1000 AS value
        FROM p WHERE amps IS NOT NULL AND volts IS NOT NULL GROUP BY ALL
    """
    parts = [f"SELECT key, measured_on, value FROM ({csv_long(stem)})" for stem in ("ac_power", "environment", "irradiance", "tracker")]
    return " UNION ALL ".join(parts + [f"SELECT * FROM ({dc})"])


def build(con: duckdb.DuckDBPyConnection) -> None:
    mapping = {sid: list(inputs) for sid, inputs in MAPPING.items()}
    mapping[9068] += tracker_inputs()
    con.execute(SCHEMA_SQL.read_text())
    load_metric_map(con, mapping)

    # 1. Raw samples -> converted, filtered, 15-minute mean per raw key.
    con.execute("CREATE TEMP TABLE key_15 (system_id INT, key VARCHAR, ts_local TIMESTAMP, value DOUBLE)")
    for s in SYSTEMS:
        started = time.time()
        con.execute(f"""
            INSERT INTO key_15
            SELECT {s.system_id}, r.key, time_bucket(INTERVAL 15 MINUTE, r.measured_on), avg(r.value * m.scale + m.ofs)
            FROM ({raw_samples_sql(s.system_id)}) r
            JOIN metric_map m ON m.system_id = {s.system_id} AND m.key = r.key
            WHERE r.value IS NOT NULL AND r.value > {SENTINEL + 1}
              AND NOT (m.zero_is_missing AND r.value = 0)
              AND r.measured_on >= '{EXTRACT_START.get(s.system_id, "1900-01-01")}'
              AND r.measured_on < '{EXTRACT_END.get(s.system_id, "2100-01-01")}'
              AND r.value * m.scale + m.ofs BETWEEN m.lo AND m.hi
            GROUP BY ALL
        """)
        print(f"  system {s.system_id}: raw -> 15-min in {time.time() - started:.0f}s", flush=True)

    # 2. Combine raw keys into curated columns.
    con.execute("CREATE TEMP TABLE inputs (system_id INT, table_name VARCHAR, entity VARCHAR, column_name VARCHAR, key VARCHAR, agg VARCHAR)")
    con.executemany(
        "INSERT INTO inputs VALUES (?, ?, ?, ?, ?, ?)",
        [(sid, i.table, i.entity, i.column, i.key, i.agg) for sid, ins in mapping.items() for i in ins],
    )
    con.execute("""
        CREATE TEMP TABLE signal_15 AS
        SELECT i.system_id, i.table_name, i.entity, i.column_name, k.ts_local,
               round(CASE any_value(i.agg)
                    WHEN 'max' THEN max(k.value) WHEN 'sum' THEN sum(k.value)
                    WHEN 'median' THEN median(k.value) ELSE avg(k.value) END, 3) AS value
        FROM inputs i JOIN key_15 k USING (system_id, key)
        GROUP BY ALL
    """)
    # 3. System metadata (inserted before the readings that reference it).
    with open(local_path(SYSTEMS_CSV_KEY), encoding="utf-8-sig") as fh:
        meta = {int(r["system_id"]): r for r in csv.DictReader(fh)}
    span = dict(
        (sid, (lo, hi))
        for sid, lo, hi in con.execute("SELECT system_id, min(ts_local), max(ts_local) FROM signal_15 WHERE table_name = 'reading_15min' GROUP BY 1").fetchall()
    )
    num = lambda x: float(x) if x not in ("", None) else None  # noqa: E731
    for s in SYSTEMS:
        m = meta[s.system_id]
        location = m["site_location"] or None
        con.execute(
            "INSERT INTO system VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                s.system_id, s.name, s.state, location, num(m["latitude"]), num(m["longitude"]),
                num(m["elevation_m"]), s.utc_offset_hours, num(m["dc_capacity_kW"]), MOUNTING[s.system_id],
                num(m["azimuth"]), num(m["tilt"]), NATIVE_RESOLUTION[s.system_id],
                *span.get(s.system_id, (None, None)), NOTES[s.system_id],
            ],
        )
    offset = "CASE system_id " + " ".join(f"WHEN {s.system_id} THEN {s.utc_offset_hours}" for s in SYSTEMS) + " END"
    con.execute(f"""
        INSERT INTO reading_15min BY NAME
        SELECT *, ts_local - INTERVAL ({offset}) HOUR AS ts_utc FROM (
            PIVOT (SELECT system_id, ts_local, column_name, value FROM signal_15 WHERE table_name = 'reading_15min')
            ON column_name USING first(value) GROUP BY system_id, ts_local)
        ORDER BY system_id, ts_local
    """)
    con.execute(f"""
        INSERT INTO inverter_15min BY NAME
        SELECT *, ts_local - INTERVAL ({offset}) HOUR AS ts_utc FROM (
            PIVOT (SELECT system_id, entity AS inverter, ts_local, column_name, value FROM signal_15
                   WHERE table_name = 'inverter_15min')
            ON column_name USING first(value) GROUP BY system_id, inverter, ts_local)
        ORDER BY system_id, inverter, ts_local
    """)
    con.execute(f"""
        INSERT INTO tracker_15min
        SELECT system_id, entity, ts_local, ts_local - INTERVAL ({offset}) HOUR, round(value, 2)
        FROM signal_15 WHERE table_name = 'tracker_15min'
        ORDER BY system_id, entity, ts_local
    """)

    # 4. Lineage.
    names = sensor_names()
    con.executemany(
        "INSERT INTO signal_source VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (sid, i.table, i.column, i.entity, int(i.key) if i.key.isdigit() else None, names.get(i.key),
             i.units, conversion_text(i), i.agg)
            for sid, ins in mapping.items()
            for i in ins
        ],
    )


def write_data_dictionary(con: duckdb.DuckDBPyConnection) -> None:
    lines = [
        "# Data dictionary",
        "",
        "Generated by `uv run build-extract` from the comments in `pvdaq_elt/schema.sql`. Do not edit by hand.",
        "",
    ]
    for table in TABLES:
        (comment,) = con.execute(f"SELECT comment FROM duckdb_tables() WHERE table_name = '{table}'").fetchone()
        n = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        lines += [f"## `{table}`", "", f"{comment} ({n:,} rows)", "", "| Column | Type | Description |", "|---|---|---|"]
        for col, typ, desc in con.execute(
            f"SELECT column_name, data_type, comment FROM duckdb_columns() WHERE table_name = '{table}' ORDER BY column_index"
        ).fetchall():
            desc = (desc or "").replace("|", "\\|")  # keep the Markdown table intact
            lines.append(f"| `{col}` | {typ} | {desc} |")
        lines.append("")
    path = REPO_DIR / "docs" / "data_dictionary.md"
    path.parent.mkdir(exist_ok=True)
    path.write_text("\n".join(lines))
    print(f"  wrote {path.relative_to(REPO_DIR)}")


def main() -> None:
    started = time.time()
    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = true")
    print("Building curated 15-minute extract")
    build(con)
    EXTRACT_DIR.mkdir(exist_ok=True)
    for table in TABLES:
        path = EXTRACT_DIR / f"{table}.parquet"
        con.execute(f"COPY {table} TO '{path}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 200000)")
        n = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        print(f"  {path.relative_to(REPO_DIR)}: {n:,} rows, {path.stat().st_size / 1e6:.1f} MB")
    write_data_dictionary(con)
    print(f"Done in {time.time() - started:.0f}s")


if __name__ == "__main__":
    main()
