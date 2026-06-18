from __future__ import annotations

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh

from storage import (
    init_db,
    read_filter_values,
    read_latest_metrics,
    read_batch_history,
    read_recent_states,
)


CATEGORY_LABELS = {
    0: "Sin información",
    1: "Sin información de categoría ADS-B",
    2: "Liviana (< 15500 lbs)",
    3: "Pequeña (15500 a 75000 lbs)",
    4: "Grande (75000 a 300000 lbs)",
    5: "Alta turbulencia de estela (ej. B-757)",
    6: "Pesada (> 300000 lbs)",
    7: "Alto rendimiento (> 5g y 400 kts)",
    8: "Rotorcraft (helicóptero)",
    9: "Planeador / vela",
    10: "Más ligera que el aire",
}
ON_GROUND_LABELS = {0: "En vuelo", 1: "En tierra"}


st.set_page_config(page_title="OpenSky Dashboard", page_icon="✈️", layout="wide")
init_db()
st_autorefresh(interval=5000, key="flight_dashboard_refresh")


def _load_data() -> tuple[pd.DataFrame, pd.DataFrame, dict[str, list[str]], dict[str, object]]:
    states = pd.DataFrame(read_recent_states(limit=1500))
    history = pd.DataFrame(read_batch_history(limit=400))
    filters = read_filter_values()
    metrics = read_latest_metrics()
    return states, history, filters, metrics


st.title("Panel en vivo de OpenSky")
st.caption("Estados de aeronaves en vivo con histórico ligero, persistencia local y refresco automático.")

states_df, history_df, filter_options, metrics = _load_data()

with st.sidebar:
    st.header("Filtros")
    country_filter = st.multiselect(
        "País de origen",
        options=filter_options.get("origin_country", []),
        default=[],
    )
    category_options = filter_options.get("category", [])
    category_selected_labels = st.multiselect(
        "Categoría",
        options=[CATEGORY_LABELS.get(value, f"Desconocida ({value})") for value in category_options],
        default=[],
    )
    category_filter = [
        value for value in category_options
        if CATEGORY_LABELS.get(value, f"Desconocida ({value})") in category_selected_labels
    ]
    on_ground_options = filter_options.get("on_ground", [])
    on_ground_selected_labels = st.multiselect(
        "Estado de vuelo",
        options=[ON_GROUND_LABELS.get(value, f"Desconocido ({value})") for value in on_ground_options],
        default=[],
    )
    on_ground_filter = [
        value for value in on_ground_options
        if ON_GROUND_LABELS.get(value, f"Desconocido ({value})") in on_ground_selected_labels
    ]
    aircraft_filter = st.multiselect(
        "ICAO24",
        options=filter_options.get("icao24", []),
        default=[],
    )
    callsign_search = st.text_input("Callsign contiene", value="")
    aircraft_search = st.text_input("ICAO24 contiene", value="")
    only_coords = st.checkbox("Solo con coordenadas", value=False)
    only_airborne = st.checkbox("Solo en vuelo", value=False)
    max_rows = st.slider("Máximo de filas", min_value=50, max_value=1000, value=200, step=50)


if states_df.empty:
    st.info("Todavía no hay datos guardados. Arranca el productor y Spark para empezar a ver estados OpenSky.")
    st.stop()


filtered_df = states_df.copy()
if country_filter:
    filtered_df = filtered_df[filtered_df["origin_country"].isin(country_filter)]
if category_filter:
    filtered_df = filtered_df[filtered_df["category"].isin(category_filter)]
if on_ground_filter:
    filtered_df = filtered_df[filtered_df["on_ground"].isin(on_ground_filter)]
if aircraft_filter:
    filtered_df = filtered_df[filtered_df["icao24"].isin(aircraft_filter)]
if callsign_search:
    filtered_df = filtered_df[filtered_df["callsign"].fillna("").str.contains(callsign_search, case=False, na=False)]
if aircraft_search:
    filtered_df = filtered_df[filtered_df["icao24"].fillna("").str.contains(aircraft_search, case=False, na=False)]
if only_coords:
    filtered_df = filtered_df[filtered_df["latitude"].notna() & filtered_df["longitude"].notna()]
if only_airborne and "on_ground" in filtered_df.columns:
    filtered_df = filtered_df[filtered_df["on_ground"].fillna(1) == 0]

filtered_df = filtered_df.head(max_rows).copy()
filtered_df["ingested_at"] = pd.to_datetime(filtered_df["ingested_at"], errors="coerce")
if "batch_ts" in filtered_df.columns:
    filtered_df["batch_ts"] = pd.to_datetime(filtered_df["batch_ts"], errors="coerce")

metric_cols = st.columns(4)
metric_cols[0].metric("Estados mostrados", f"{len(filtered_df):,}")
metric_cols[1].metric("En vuelo", f"{int((filtered_df['on_ground'].fillna(1) == 0).sum()):,}")
metric_cols[2].metric("En tierra", f"{int((filtered_df['on_ground'].fillna(0) == 1).sum()):,}")
metric_cols[3].metric("Último lote", metrics.get("batch_ts") or "Sin datos")

status_counts = (
    filtered_df["on_ground"].map(ON_GROUND_LABELS).fillna("Desconocido").value_counts().rename_axis("estado").reset_index(name="count")
    if "on_ground" in filtered_df.columns
    else pd.DataFrame(columns=["flight_status", "count"])
)

top_countries = (
    filtered_df["origin_country"].fillna("UNKNOWN").value_counts().head(10).rename_axis("origin_country").reset_index(name="count")
    if "origin_country" in filtered_df.columns
    else pd.DataFrame(columns=["airline_name", "count"])
)

category_counts = (
    filtered_df["category"].map(CATEGORY_LABELS).fillna("Desconocida").value_counts().head(10).rename_axis("categoría").reset_index(name="count")
    if "category" in filtered_df.columns
    else pd.DataFrame(columns=["categoría", "count"])
)

tab_overview, tab_map, tab_table = st.tabs(["Resumen", "Mapa", "Detalle"])

with tab_overview:
    overview_left, overview_right = st.columns([1, 1])
    with overview_left:
        st.subheader("Distribución por estado de vuelo")
        if not status_counts.empty:
            st.bar_chart(status_counts.set_index("estado"))
        else:
            st.write("Sin datos para el filtro actual.")
    with overview_right:
        st.subheader("Top países de origen")
        if not top_countries.empty:
            st.bar_chart(top_countries.set_index("origin_country"))
        else:
            st.write("Sin datos para el filtro actual.")

    st.subheader("Categorías de aeronaves")
    if not category_counts.empty:
        st.bar_chart(category_counts.set_index("categoría"))
    else:
        st.write("Aún no hay categorías persistidas.")

    st.subheader("Histórico de batches")
    if not history_df.empty:
        history_df["batch_ts"] = pd.to_datetime(history_df["batch_ts"], errors="coerce")
        st.line_chart(history_df.set_index("batch_ts")[["airborne_states", "grounded_states"]].sort_index())
    else:
        st.write("Aún no hay histórico persistido.")

with tab_map:
    coords_df = filtered_df[filtered_df["latitude"].notna() & filtered_df["longitude"].notna()].copy()
    if coords_df.empty:
        st.info("No hay vuelos con coordenadas para el filtro actual.")
    else:
        map_df = coords_df[["latitude", "longitude", "icao24", "callsign", "origin_country"]].rename(columns={"latitude": "lat", "longitude": "lon"})
        st.map(map_df)

with tab_table:
    display_columns = [
        "ingested_at",
        "batch_ts",
        "icao24",
        "callsign",
        "origin_country",
        "category",
        "on_ground",
        "latitude",
        "longitude",
        "velocity",
        "true_track",
        "geo_altitude",
        "baro_altitude",
        "squawk",
    ]
    existing_columns = [column for column in display_columns if column in filtered_df.columns]
    table_df = filtered_df[existing_columns].sort_values("ingested_at", ascending=False).copy()
    if "category" in table_df.columns:
        table_df["category"] = table_df["category"].map(CATEGORY_LABELS).fillna("Desconocida")
    if "on_ground" in table_df.columns:
        table_df["on_ground"] = table_df["on_ground"].map(ON_GROUND_LABELS).fillna("Desconocido")
    st.dataframe(
        table_df,
        use_container_width=True,
        hide_index=True,
    )