"""Streamlit dashboard reading the Delta tables directly (no Spark needed)."""
import os
from pathlib import Path

import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from streamlit_autorefresh import st_autorefresh

LAKE = Path(os.getenv("LAKE_PATH", "/data"))
MAX_ROWS = 20_000

st.set_page_config(page_title="Flight Analytics", layout="wide")
st_autorefresh(interval=5000, key="auto-refresh")  # real 5-second refresh


@st.cache_data(ttl=4)
def load_table(name: str) -> pd.DataFrame:
    path = LAKE / "tables" / name
    if not (path / "_delta_log").exists():
        return pd.DataFrame()
    try:
        df = DeltaTable(str(path)).to_pandas()
    except Exception as exc:  # table may be mid-commit on first start
        st.warning(f"Could not read '{name}': {exc}")
        return pd.DataFrame()
    return df.sort_values("ingest_ts", ascending=False).head(MAX_ROWS)


st.title("Flight Analytics (simulated stream)")
silver = load_table("silver")
quarantine = load_table("quarantine")
bronze_count = len(load_table("bronze"))

if silver.empty:
    st.info("Waiting for data. Check that the producer and spark-streaming containers are running.")
    st.stop()

silver = silver.copy()
silver["route"] = silver["origin"] + " → " + silver["destination"]

total = len(silver)
rejected = len(quarantine)
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Valid flights", f"{total:,}")
c2.metric("Avg delay (min)", f"{silver['delay_minutes'].mean():.1f}")
c3.metric("Delayed share", f"{silver['is_delayed'].mean():.0%}")
c4.metric("Rejected records", f"{rejected:,}")
c5.metric("Reject rate", f"{rejected / max(bronze_count, 1):.1%}")

left, right = st.columns(2)
with left:
    st.subheader("Average delay by airline (min)")
    st.bar_chart(silver.groupby("airline")["delay_minutes"].mean().sort_values())
with right:
    st.subheader("Flights by status")
    st.bar_chart(silver["status"].value_counts())

st.subheader("Most delayed routes (min 3 flights)")
routes = (
    silver.groupby("route")["delay_minutes"].agg(avg_delay="mean", flights="count")
    .query("flights >= 3")
    .sort_values("avg_delay", ascending=False)
    .head(10)
    .round(1)
)
st.dataframe(routes, use_container_width=True)

st.subheader("Latest 20 flights")
cols = ["flight_id", "airline", "route", "status", "delay_minutes", "gate", "ingest_ts"]
st.dataframe(silver[cols].head(20), use_container_width=True)

with st.expander("Quarantined records (failed data-quality rules)"):
    if quarantine.empty:
        st.write("None yet.")
    else:
        st.dataframe(quarantine.head(20), use_container_width=True)

st.caption("Data is simulated by src/producer.py. Bronze → silver → quarantine tables live in Delta Lake.")
