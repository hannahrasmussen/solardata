# solardata

Curated PVDAQ (NREL) solar data for 5 PV systems, 2014–2018, plus a Streamlit + DuckDB app to explore it.
The repo is shared with external reviewers: they only run `uv run streamlit run app/app.py`, so the app
must work from the committed `data/*.parquet` files alone, with no network access or raw cache.

## Layout

- `pvdaq_elt/config.py`: systems, years, UTC offsets, S3 keys and local paths. Change scope here.
- `pvdaq_elt/s3.py`: anonymous S3 listing and resumable downloads (stdlib only).
- `pvdaq_elt/pvdaq_download.py`: `uv run pvdaq-download` downloads raw files to `pvdaq_elt/raw/` and loads the full
  long-format SQLite DB (`pvdaq_elt/pvdaq.sqlite`, schema in `models.py` via SQLModel). Local use only.
- `pvdaq_elt/build_extract.py`: `uv run build-extract` turns the raw cache into the curated 15-minute extract
  (`data/*.parquet`) and regenerates `docs/data_dictionary.md`. `MAPPING` there decides which raw metric feeds each column.
- `pvdaq_elt/schema.sql`: DuckDB schema for the extract. The single source of truth for curated tables and column
  docs (`COMMENT ON`), and both the builder and the app run it.
- `app/app.py`: Streamlit app.

## Commands

- `uv sync`: install dependencies (Python 3.13, see `.python-version`)
- `uv run streamlit run app/app.py`: run the app
- `uv run pvdaq-download --download-only [--systems ...]`, then `uv run build-extract`: rebuild the extract
- `uv run pvdaq-download --load-only`: (re)load SQLite from the cache; already-loaded (system, year) slices are skipped

## Conventions

- Units go in column names: `_wm2`, `_c`, `_kw`, `_ms`, `_deg`.
- Timestamps are local standard time (no DST) at interval start; also keep a UTC column.
- Raw values are stored as-is (including PVDAQ's `-1000000` missing marker) in SQLite. Filtering, unit
  conversion and plausibility ranges happen only in `build_extract.py`.
- Any new curated column needs a `COMMENT ON` in `schema.sql`. Re-run `build-extract` so the data dictionary stays in sync.
- Never commit `pvdaq_elt/raw/` or `*.sqlite` (gitignored). Keep each file in `data/` well under GitHub's 100 MB limit.
- PVDAQ metadata units are sometimes wrong (e.g. system 1278 temperatures are °F, inverter power is hW).
  Check value ranges before trusting a label, and record the real units in `MAPPING`.
