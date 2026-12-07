# solardata

Query and visualize SCADA-style data from five PV systems in NREL's public
[PVDAQ](https://data.openei.org/submissions/4568) archive: irradiance, module and inverter
temperatures, AC/DC power and single-axis tracker angles, 2014–2018, at 15-minute resolution.

## Quick start (1–2 minutes)

Requires [uv](https://docs.astral.sh/uv/getting-started/installation/) (`brew install uv` or `curl -LsSf https://astral.sh/uv/install.sh | sh`).

```bash
git clone <this repo> && cd solardata
uv run streamlit run app/app.py
```

On first run uv installs Python 3.13 and the dependencies (about 1–2 minutes), then the app opens in your browser.
The data ships with the repo in `data/` (Parquet), so nothing is downloaded from AWS.

## What's inside

| System | State | Type | Size | Years in extract |
|---|---|---|---|---|
| NREL CIS-1 (10) | CO | Fixed ground, thin-film test array | 1.1 kW | 2014–2018 |
| NREL Research Support Facility II (1283) | CO | Fixed roof | 408 kW | 2014 – Dec 2018 |
| NIST_Roof_1 (4903) | MD | Fixed roof | 74 kW | Jul 2014 – Mar 2018 |
| Andre Agassi Preparatory Academy (1278) | NV | Fixed roof | 171 kW | 2014 – Aug 2018 |
| SR_CO (9068) | CO | Single-axis tracker, 224 trackers | 4.7 MW | Aug 2017 – Dec 2018 |

App tabs: system overview and data coverage, time series, power and module temperature vs.
irradiance, per-inverter comparison, measured vs. ideal (pvlib) tracker angles with a
stuck-tracker finder, and a SQL console.

To query the data without the app, use DuckDB on the Parquet files:

```bash
uv run python -c "import duckdb; print(duckdb.sql(\"SELECT * FROM 'data/reading_15min.parquet' LIMIT 5\"))"
```

Every table and column is described in [docs/data_dictionary.md](docs/data_dictionary.md);
`data/signal_source.parquet` records which raw PVDAQ channels feed each column.

## Data notes

- Timestamps are local **standard** time (PVDAQ does not use daylight saving time) and mark the
  start of each 15-minute interval. `ts_utc` is also provided.
- PVDAQ marks missing readings with `-1000000`. The curated extract drops those samples and
  physically implausible ones before averaging, and converts units (some raw channels are in °F,
  mph or hectowatts despite their labels).

## Rebuilding the data from source

The pipeline in `pvdaq_elt/` rebuilds everything from the public S3 bucket (no AWS account needed):

```bash
uv run pvdaq-download --download-only   # cache raw files in pvdaq_elt/raw/ (~2.1 GB, resumable)
uv run build-extract                    # raw -> data/*.parquet + docs/data_dictionary.md (~10 s)
uv run pvdaq-download                   # optional: load every raw reading into pvdaq_elt/pvdaq.sqlite
```

The optional SQLite database holds every raw reading in long format (`system`, `metric`,
`measurement` tables, defined in `pvdaq_elt/models.py`): about 480 million rows, 40 GB, ~10 minutes to load.
