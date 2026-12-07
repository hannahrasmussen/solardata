"""Explore the curated PVDAQ extract: uv run streamlit run app/app.py"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pvlib
import streamlit as st
from plotly.subplots import make_subplots

REPO = Path(__file__).resolve().parents[1]
DATA = REPO / "data"
SCHEMA = REPO / "pvdaq_elt" / "schema.sql"
TABLES = ("system", "reading_15min", "inverter_15min", "tracker_15min", "signal_source")

st.set_page_config(page_title="PVDAQ solar data explorer", layout="wide")


@st.cache_resource
def connect() -> duckdb.DuckDBPyConnection:
    """In-memory DuckDB with the schema from schema.sql, filled from data/*.parquet (~1 s)."""
    con = duckdb.connect()
    con.execute(SCHEMA.read_text())
    for t in TABLES:
        con.execute(f"INSERT INTO {t} SELECT * FROM read_parquet('{DATA / f'{t}.parquet'}')")
    return con


def q(sql: str, params: list | None = None) -> pd.DataFrame:
    return connect().cursor().execute(sql, params or []).df()


systems = q("SELECT * FROM system ORDER BY system_id")
label = {r.system_id: f"{r.name} ({r.state}, {r.system_id})" for r in systems.itertuples()}

st.title("PVDAQ solar data explorer")
st.caption(
    "Five PV systems from NREL's public PVDAQ archive, 2014-2018, averaged to 15 minutes. "
    "Timestamps are local standard time (no daylight saving)."
)

with st.sidebar:
    st.header("Filters")
    sid = st.selectbox("System", systems.system_id, format_func=label.get, index=4)
    sysrow = systems.set_index("system_id").loc[sid]
    lo, hi = sysrow.extract_start.date(), sysrow.extract_end.date()
    # Default to a summer week in the last year that has one (some systems end mid-winter).
    year = hi.year if hi >= date(hi.year, 6, 17) else hi.year - 1
    default_start = max(lo, date(year, 6, 10))
    start, end = st.date_input("Date range", (default_start, default_start + timedelta(days=6)), min_value=lo, max_value=hi)
    st.caption(f"Data for this system: {lo} to {hi}, native resolution {sysrow.native_resolution}.")

params = [int(sid), pd.Timestamp(start), pd.Timestamp(end) + pd.Timedelta(days=1)]
window = "system_id = ? AND ts_local >= ? AND ts_local < ?"

tabs = st.tabs(["Overview", "Time series", "Performance", "Inverters", "Trackers", "SQL"])

# --------------------------------------------------------------------------- overview
with tabs[0]:
    st.subheader("Systems")
    st.dataframe(
        systems[["system_id", "name", "state", "location", "mounting", "dc_capacity_kw", "native_resolution",
                 "extract_start", "extract_end", "notes"]],
        hide_index=True,
        width="stretch",
    )
    left, right = st.columns([2, 3])
    with left:
        st.map(systems.rename(columns={"latitude": "lat", "longitude": "lon"})[["lat", "lon"]], zoom=3)
    with right:
        cov = q("""
            SELECT system_id, date_trunc('month', ts_local) AS month,
                   100.0 * count(ac_power_kw) / (date_diff('day', date_trunc('month', min(ts_local)),
                       date_trunc('month', min(ts_local)) + INTERVAL 1 MONTH) * 96) AS pct
            FROM reading_15min GROUP BY ALL ORDER BY ALL
        """)
        cov["system"] = cov.system_id.map(label)
        fig = px.density_heatmap(
            cov, x="month", y="system", z="pct", histfunc="avg", nbinsx=60, range_color=(0, 100),
            color_continuous_scale="Blues", labels={"pct": "% of intervals"},
            title="AC power data coverage by month",
        )
        fig.update_layout(height=320, yaxis_title=None, xaxis_title=None)
        st.plotly_chart(fig, width="stretch")

# --------------------------------------------------------------------------- time series
with tabs[1]:
    df = q(f"SELECT * FROM reading_15min WHERE {window} ORDER BY ts_local", params)
    if df.empty:
        st.info("No data in this window.")
    else:
        fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06,
                            specs=[[{"secondary_y": True}], [{}]])
        fig.add_trace(go.Scatter(x=df.ts_local, y=df.ac_power_kw, name="AC power (kW)"), 1, 1)
        fig.add_trace(go.Scatter(x=df.ts_local, y=df.dc_power_kw, name="DC power (kW)", line={"dash": "dot"}), 1, 1)
        fig.add_trace(go.Scatter(x=df.ts_local, y=df.poa_irradiance_wm2, name="POA irradiance (W/m²)",
                                 line={"color": "#f2a900"}), 1, 1, secondary_y=True)
        for col, name in [("module_temp_c", "Module"), ("inverter_temp_c", "Inverter (max)"), ("ambient_temp_c", "Ambient")]:
            fig.add_trace(go.Scatter(x=df.ts_local, y=df[col], name=f"{name} temp (°C)"), 2, 1)
        fig.update_yaxes(title_text="kW", row=1, col=1)
        fig.update_yaxes(title_text="W/m²", row=1, col=1, secondary_y=True)
        fig.update_yaxes(title_text="°C", row=2, col=1)
        fig.update_layout(height=650, hovermode="x unified", legend={"orientation": "h"})
        st.plotly_chart(fig, width="stretch")
        st.download_button("Download this window as CSV", df.to_csv(index=False), f"system_{sid}_{start}_{end}.csv")

# --------------------------------------------------------------------------- performance
with tabs[2]:
    st.markdown(
        "Each point is one 15-minute interval. AC power should rise roughly linearly with irradiance; "
        "a flat ceiling is inverter clipping, and points well below the main band are outages, "
        "shading, snow or soiling. Module temperature rises above ambient as irradiance increases."
    )
    perf = q(f"""
        SELECT *, module_temp_c - ambient_temp_c AS module_rise_c FROM reading_15min
        WHERE {window} AND poa_irradiance_wm2 > 20
    """, params)
    if perf.empty:
        st.info("No daytime data in this window. Try widening the date range.")
    else:
        a, b = st.columns(2)
        a.plotly_chart(px.scatter(perf, x="poa_irradiance_wm2", y="ac_power_kw", color="module_temp_c",
                                  color_continuous_scale="Turbo", opacity=0.6,
                                  labels={"poa_irradiance_wm2": "POA irradiance (W/m²)", "ac_power_kw": "AC power (kW)",
                                          "module_temp_c": "Module °C"},
                                  title="AC power vs. irradiance"), width="stretch")
        b.plotly_chart(px.scatter(perf, x="poa_irradiance_wm2", y="module_rise_c", color="wind_speed_ms",
                                  opacity=0.6,
                                  labels={"poa_irradiance_wm2": "POA irradiance (W/m²)",
                                          "module_rise_c": "Module minus ambient (°C)", "wind_speed_ms": "Wind m/s"},
                                  title="Module temperature rise vs. irradiance"), width="stretch")

# --------------------------------------------------------------------------- inverters
with tabs[3]:
    inv = q(f"SELECT * FROM inverter_15min WHERE {window} ORDER BY inverter, ts_local", params)
    if inv.empty:
        st.info("No inverter data in this window.")
    else:
        fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.06,
                            subplot_titles=("AC power by inverter (kW)", "Inverter temperature (°C)"))
        for name, g in inv.groupby("inverter"):
            fig.add_trace(go.Scatter(x=g.ts_local, y=g.ac_power_kw, name=f"{name} AC kW", legendgroup=name), 1, 1)
            fig.add_trace(go.Scatter(x=g.ts_local, y=g.temp_c, name=f"{name} °C", legendgroup=name,
                                     line={"dash": "dot"}), 2, 1)
        fig.update_layout(height=600, hovermode="x unified", legend={"orientation": "h"})
        st.plotly_chart(fig, width="stretch")
        daytime = inv[inv.dc_power_kw > 1]
        if not daytime.empty:
            daytime = daytime.assign(efficiency_pct=100 * daytime.ac_power_kw / daytime.dc_power_kw)
            st.plotly_chart(px.scatter(daytime, x="dc_power_kw", y="efficiency_pct", color="inverter", opacity=0.5,
                                       range_y=(80, 102), labels={"dc_power_kw": "DC power (kW)",
                                                                  "efficiency_pct": "AC/DC (%)"},
                                       title="Inverter conversion efficiency vs. load"), width="stretch")

# --------------------------------------------------------------------------- trackers
with tabs[4]:
    trk_sys = systems[systems.mounting == "single_axis_tracker"].iloc[0]
    st.markdown(
        f"Only **{trk_sys['name']}** reports tracker angles ({trk_sys.extract_start:%b %Y} to "
        f"{trk_sys.extract_end:%b %Y}). The ideal angle comes from pvlib's single-axis tracking model. "
        "Ground coverage ratio (GCR), maximum angle and the backtracking strategy are not in the metadata. "
        "The measured angles fit plain true-tracking much better than backtracking: near sunrise and sunset "
        "the trackers stay at their limit instead of rotating back toward flat. Toggle backtracking to compare."
    )
    c1, c2, c3, c4 = st.columns(4)
    t_lo, t_hi = trk_sys.extract_start.date(), trk_sys.extract_end.date()
    day = c1.date_input("Day", min(max(date(2018, 3, 20), t_lo), t_hi), min_value=t_lo, max_value=t_hi)
    gcr = c2.slider("Ground coverage ratio", 0.2, 0.6, 0.35, 0.01)
    max_angle = c3.slider("Max rotation (deg)", 45, 65, 60)
    backtrack = c4.toggle("Backtracking", value=False)
    tid = int(trk_sys.system_id)
    tparams = [tid, pd.Timestamp(day), pd.Timestamp(day) + pd.Timedelta(days=1)]
    trk = q("SELECT * FROM tracker_15min WHERE system_id = ? AND ts_local >= ? AND ts_local < ?", tparams)
    if trk.empty:
        st.info("No tracker data on this day.")
    else:
        med = trk.groupby(["ts_utc", "ts_local"], as_index=False).angle_deg.median()
        mid = pd.DatetimeIndex(med.ts_utc).tz_localize("UTC") + pd.Timedelta(minutes=7.5)
        sp = pvlib.solarposition.get_solarposition(mid, trk_sys.latitude, trk_sys.longitude, trk_sys.elevation_m)
        ideal = pvlib.tracking.singleaxis(sp.apparent_zenith, sp.azimuth, axis_tilt=0, axis_azimuth=180,
                                          max_angle=max_angle, backtrack=backtrack, gcr=gcr)
        med["ideal_deg"] = ideal.tracker_theta.to_numpy()
        trk["deviation_deg"] = trk.angle_deg - trk.ts_utc.map(med.set_index("ts_utc").angle_deg)

        fig = go.Figure()
        fig.add_trace(go.Scatter(x=med.ts_local, y=med.angle_deg, name="Measured (median of trackers)"))
        fig.add_trace(go.Scatter(x=med.ts_local, y=med.ideal_deg, name=f"pvlib ideal ({'backtracking' if backtrack else 'true tracking'})",
                                 line={"dash": "dash"}))
        fig.update_layout(height=380, yaxis_title="Rotation (deg, + = west)", hovermode="x unified",
                          title="Measured vs. ideal tracker angle")
        st.plotly_chart(fig, width="stretch")

        heat = trk.pivot_table(index="tracker", columns="ts_local", values="deviation_deg")
        fig = px.imshow(heat, color_continuous_scale="RdBu_r", zmin=-15, zmax=15, aspect="auto",
                        labels={"color": "deg from median"}, title="Each tracker's deviation from the fleet median")
        fig.update_layout(height=600)
        st.plotly_chart(fig, width="stretch")

        threshold = st.slider("Flag trackers whose mean absolute deviation exceeds (deg)", 1, 20, 5)
        outliers = (trk.assign(abs_dev=trk.deviation_deg.abs()).groupby("tracker", as_index=False)
                    .agg(mean_abs_dev_deg=("abs_dev", "mean"), min_angle=("angle_deg", "min"),
                         max_angle=("angle_deg", "max")))
        outliers = outliers[outliers.mean_abs_dev_deg > threshold].sort_values("mean_abs_dev_deg", ascending=False)
        st.markdown(f"**{len(outliers)} trackers** deviate by more than {threshold}° on average on {day}.")
        st.dataframe(outliers.round(1), hide_index=True, width="stretch")

# --------------------------------------------------------------------------- SQL
with tabs[5]:
    st.markdown(
        "Query any table with DuckDB SQL. Tables: " + ", ".join(f"`{t}`" for t in TABLES)
        + ". See `docs/data_dictionary.md` for every column."
    )
    sql = st.text_area("SQL", height=160, value=(
        "-- Daily energy (kWh) and peak module temperature per system\n"
        "SELECT s.name, date_trunc('day', r.ts_local) AS day,\n"
        "       round(sum(r.ac_power_kw) * 0.25, 1) AS energy_kwh,\n"
        "       round(max(r.module_temp_c), 1) AS max_module_temp_c\n"
        "FROM reading_15min r JOIN system s USING (system_id)\n"
        "WHERE r.ts_local >= '2017-06-01' AND r.ts_local < '2017-06-08'\n"
        "GROUP BY ALL ORDER BY s.name, day"
    ))
    if st.button("Run", type="primary"):
        try:
            st.dataframe(q(sql), hide_index=True, width="stretch")
        except duckdb.Error as exc:
            st.error(str(exc))
    with st.expander("Schema"):
        st.dataframe(q("SELECT table_name, column_name, data_type, comment FROM duckdb_columns() "
                       "WHERE table_name IN ('system','reading_15min','inverter_15min','tracker_15min','signal_source') "
                       "ORDER BY table_name, column_index"), hide_index=True, width="stretch")
