-- Schema for the curated 15-minute PVDAQ extract (DuckDB).
--
-- This file is the single source of truth for the deliverable's tables:
--   * build_extract.py runs it to create the tables before filling them, so types are enforced;
--   * app/app.py runs it before loading data/*.parquet, so the app sees the same schema;
--   * docs/data_dictionary.md is generated from the COMMENTs below (duckdb_columns()).
--
-- Conventions
--   * Units are in column names: _wm2 = W/m^2, _c = degrees C, _kw = kW, _ms = m/s, _deg = degrees.
--   * ts_local is the site's local STANDARD time (PVDAQ never applies daylight saving time);
--     ts_utc is the same instant in UTC. Both mark the START of the 15-minute interval.
--   * Each 15-minute value is the mean of the valid raw samples in that interval. Raw samples
--     equal to PVDAQ's -1000000 missing-data marker, or outside physically plausible ranges,
--     are dropped before averaging. NULL means no valid samples in the interval.

CREATE TABLE system (
    system_id          INTEGER PRIMARY KEY,
    name               VARCHAR NOT NULL,
    state              VARCHAR NOT NULL,
    location           VARCHAR,
    latitude           DOUBLE,
    longitude          DOUBLE,
    elevation_m        DOUBLE,
    utc_offset_hours   INTEGER NOT NULL,
    dc_capacity_kw     DOUBLE,
    mounting           VARCHAR NOT NULL,
    azimuth_deg        DOUBLE,
    tilt_deg           DOUBLE,
    native_resolution  VARCHAR NOT NULL,
    extract_start      TIMESTAMP,
    extract_end        TIMESTAMP,
    notes              VARCHAR
);
COMMENT ON TABLE system IS 'One row per PV system in the extract (5 systems, 2014-2018).';
COMMENT ON COLUMN system.system_id IS 'PVDAQ system id.';
COMMENT ON COLUMN system.name IS 'PVDAQ public name.';
COMMENT ON COLUMN system.state IS 'US state, 2-letter code.';
COMMENT ON COLUMN system.location IS 'City as listed by PVDAQ.';
COMMENT ON COLUMN system.latitude IS 'Site latitude, decimal degrees.';
COMMENT ON COLUMN system.longitude IS 'Site longitude, decimal degrees (negative = west).';
COMMENT ON COLUMN system.elevation_m IS 'Site elevation, meters.';
COMMENT ON COLUMN system.utc_offset_hours IS 'Offset of local standard time from UTC (ts_utc = ts_local - offset).';
COMMENT ON COLUMN system.dc_capacity_kw IS 'Nameplate DC capacity from PVDAQ metadata, kW.';
COMMENT ON COLUMN system.mounting IS 'fixed_ground | fixed_roof | single_axis_tracker.';
COMMENT ON COLUMN system.azimuth_deg IS 'Array azimuth, degrees clockwise from north (180 = south). Tracker axis azimuth for trackers.';
COMMENT ON COLUMN system.tilt_deg IS 'Array tilt from horizontal, degrees (0 for horizontal-axis trackers).';
COMMENT ON COLUMN system.native_resolution IS 'Sampling interval of the raw PVDAQ data before 15-minute averaging.';
COMMENT ON COLUMN system.extract_start IS 'First 15-minute interval (local standard time) with data in the extract.';
COMMENT ON COLUMN system.extract_end IS 'Last 15-minute interval (local standard time) with data in the extract.';
COMMENT ON COLUMN system.notes IS 'Known data-quality caveats for this system.';

CREATE TABLE reading_15min (
    system_id           INTEGER NOT NULL REFERENCES system (system_id),
    ts_local            TIMESTAMP NOT NULL,
    ts_utc              TIMESTAMP NOT NULL,
    poa_irradiance_wm2  DOUBLE,
    ambient_temp_c      DOUBLE,
    module_temp_c       DOUBLE,
    inverter_temp_c     DOUBLE,
    ac_power_kw         DOUBLE,
    dc_power_kw         DOUBLE,
    wind_speed_ms       DOUBLE,
    tracker_angle_deg   DOUBLE,
    PRIMARY KEY (system_id, ts_local)
);
COMMENT ON TABLE reading_15min IS 'System-level 15-minute readings: one row per system per interval. Start here for most questions.';
COMMENT ON COLUMN reading_15min.system_id IS 'PVDAQ system id (see system).';
COMMENT ON COLUMN reading_15min.ts_local IS 'Interval start, local standard time (no DST).';
COMMENT ON COLUMN reading_15min.ts_utc IS 'Interval start, UTC.';
COMMENT ON COLUMN reading_15min.poa_irradiance_wm2 IS 'Plane-of-array irradiance, W/m^2 (mean of POA sensors where there are several).';
COMMENT ON COLUMN reading_15min.ambient_temp_c IS 'Ambient air temperature, deg C.';
COMMENT ON COLUMN reading_15min.module_temp_c IS 'Back-of-module temperature, deg C (mean of module sensors where there are several).';
COMMENT ON COLUMN reading_15min.inverter_temp_c IS 'Hottest inverter temperature sensor, deg C (max across inverters/sensors; sensor type varies by system, see signal_source).';
COMMENT ON COLUMN reading_15min.ac_power_kw IS 'System AC output power, kW (system/meter-level channel).';
COMMENT ON COLUMN reading_15min.dc_power_kw IS 'System DC power, kW. For SR_CO, derived as sum(I x V) over DC combiner outputs.';
COMMENT ON COLUMN reading_15min.wind_speed_ms IS 'Wind speed, m/s.';
COMMENT ON COLUMN reading_15min.tracker_angle_deg IS 'Median tracker rotation across all trackers, degrees (0 = flat, positive = facing west). NULL for fixed systems.';

CREATE TABLE inverter_15min (
    system_id     INTEGER NOT NULL REFERENCES system (system_id),
    inverter      VARCHAR NOT NULL,
    ts_local      TIMESTAMP NOT NULL,
    ts_utc        TIMESTAMP NOT NULL,
    ac_power_kw   DOUBLE,
    dc_power_kw   DOUBLE,
    temp_c        DOUBLE,
    PRIMARY KEY (system_id, inverter, ts_local)
);
COMMENT ON TABLE inverter_15min IS 'Per-inverter 15-minute readings. Compare inverters within a system to spot outages, clipping and thermal derating.';
COMMENT ON COLUMN inverter_15min.system_id IS 'PVDAQ system id (see system).';
COMMENT ON COLUMN inverter_15min.inverter IS 'Inverter label within the system (inv1, inv2, ...).';
COMMENT ON COLUMN inverter_15min.ts_local IS 'Interval start, local standard time (no DST).';
COMMENT ON COLUMN inverter_15min.ts_utc IS 'Interval start, UTC.';
COMMENT ON COLUMN inverter_15min.ac_power_kw IS 'Inverter AC output power, kW.';
COMMENT ON COLUMN inverter_15min.dc_power_kw IS 'Inverter DC input power, kW. For SR_CO, sum(I x V) over the combiners feeding the inverter.';
COMMENT ON COLUMN inverter_15min.temp_c IS 'Inverter temperature, deg C (heatsink/IGBT/internal depending on system; see signal_source).';

CREATE TABLE tracker_15min (
    system_id   INTEGER NOT NULL REFERENCES system (system_id),
    tracker     VARCHAR NOT NULL,
    ts_local    TIMESTAMP NOT NULL,
    ts_utc      TIMESTAMP NOT NULL,
    angle_deg   REAL,
    PRIMARY KEY (system_id, tracker, ts_local)
);
COMMENT ON TABLE tracker_15min IS 'Per-tracker rotation angle, 15-minute mean. Only SR_CO (9068) reports tracker angles.';
COMMENT ON COLUMN tracker_15min.system_id IS 'PVDAQ system id (see system).';
COMMENT ON COLUMN tracker_15min.tracker IS 'Tracker row label from the source, e.g. 1.1-101.';
COMMENT ON COLUMN tracker_15min.ts_local IS 'Interval start, local standard time (no DST).';
COMMENT ON COLUMN tracker_15min.ts_utc IS 'Interval start, UTC.';
COMMENT ON COLUMN tracker_15min.angle_deg IS 'Tracker rotation angle, degrees (0 = flat, positive = facing west).';

CREATE TABLE signal_source (
    system_id      INTEGER NOT NULL REFERENCES system (system_id),
    table_name     VARCHAR NOT NULL,
    column_name    VARCHAR NOT NULL,
    entity         VARCHAR,
    metric_id      INTEGER,
    sensor_name    VARCHAR,
    source_units   VARCHAR,
    conversion     VARCHAR,
    aggregation    VARCHAR NOT NULL
);
COMMENT ON TABLE signal_source IS 'Lineage: which raw PVDAQ metric(s) feed each curated column, and how they are converted and combined.';
COMMENT ON COLUMN signal_source.system_id IS 'PVDAQ system id.';
COMMENT ON COLUMN signal_source.table_name IS 'Curated table the column belongs to.';
COMMENT ON COLUMN signal_source.column_name IS 'Curated column fed by this metric.';
COMMENT ON COLUMN signal_source.entity IS 'Inverter or tracker label for per-device tables, else NULL.';
COMMENT ON COLUMN signal_source.metric_id IS 'Raw PVDAQ metric id (NULL for derived inputs such as SR_CO DC power).';
COMMENT ON COLUMN signal_source.sensor_name IS 'Raw channel name in PVDAQ.';
COMMENT ON COLUMN signal_source.source_units IS 'Actual units of the raw channel (PVDAQ labels are sometimes wrong; this column is corrected).';
COMMENT ON COLUMN signal_source.conversion IS 'Conversion applied to each raw sample, e.g. "x / 1000" or "(x - 32) * 5/9".';
COMMENT ON COLUMN signal_source.aggregation IS 'How multiple metrics are combined per interval: single | mean | max | sum | median.';
