from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "opensky.db"

STATE_FIELDS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
]


def _connect() -> sqlite3.Connection:
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL;")
    connection.execute("PRAGMA foreign_keys=ON;")
    return connection


def init_db() -> None:
    with _connect() as connection:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS state_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_ts TEXT NOT NULL,
                ingested_at TEXT NOT NULL,
                icao24 TEXT,
                callsign TEXT,
                origin_country TEXT,
                time_position INTEGER,
                last_contact INTEGER,
                latitude REAL,
                longitude REAL,
                baro_altitude REAL,
                on_ground INTEGER,
                velocity REAL,
                true_track REAL,
                vertical_rate REAL,
                sensors TEXT,
                geo_altitude REAL,
                squawk TEXT,
                spi INTEGER,
                position_source INTEGER,
                category INTEGER,
                raw_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS batch_summaries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_ts TEXT NOT NULL,
                total_states INTEGER NOT NULL,
                airborne_states INTEGER NOT NULL,
                grounded_states INTEGER NOT NULL,
                with_coords INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_state_snapshots_batch_ts ON state_snapshots(batch_ts);
            CREATE INDEX IF NOT EXISTS idx_state_snapshots_icao24 ON state_snapshots(icao24);
            CREATE INDEX IF NOT EXISTS idx_state_snapshots_callsign ON state_snapshots(callsign);
            CREATE INDEX IF NOT EXISTS idx_state_snapshots_country ON state_snapshots(origin_country);
            CREATE INDEX IF NOT EXISTS idx_batch_summaries_batch_ts ON batch_summaries(batch_ts);
            """
        )


def _safe_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def batch_time_to_iso(batch_time: Any) -> str:
    milliseconds = getattr(batch_time, "milliseconds", None)
    if milliseconds is None:
        return datetime.now(timezone.utc).isoformat()
    return datetime.fromtimestamp(milliseconds / 1000, tz=timezone.utc).isoformat()


def normalize_state(state: dict[str, Any], batch_ts: str) -> dict[str, Any]:
    return {
        "batch_ts": batch_ts,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "icao24": _safe_text(state.get("icao24")),
        "callsign": _safe_text(state.get("callsign")),
        "origin_country": _safe_text(state.get("origin_country")),
        "time_position": state.get("time_position"),
        "last_contact": state.get("last_contact"),
        "latitude": state.get("latitude"),
        "longitude": state.get("longitude"),
        "baro_altitude": state.get("baro_altitude"),
        "on_ground": int(bool(state.get("on_ground"))) if state.get("on_ground") is not None else None,
        "velocity": state.get("velocity"),
        "true_track": state.get("true_track"),
        "vertical_rate": state.get("vertical_rate"),
        "sensors": json.dumps(state.get("sensors"), ensure_ascii=False) if state.get("sensors") is not None else None,
        "geo_altitude": state.get("geo_altitude"),
        "squawk": _safe_text(state.get("squawk")),
        "spi": int(bool(state.get("spi"))) if state.get("spi") is not None else None,
        "position_source": state.get("position_source"),
        "category": state.get("category"),
        "raw_json": json.dumps(state, ensure_ascii=False),
    }


def write_states(batch_ts: str, states: Iterable[dict[str, Any]]) -> None:
    rows = [normalize_state(state, batch_ts) for state in states]
    if not rows:
        return

    columns = list(rows[0].keys())
    placeholders = ", ".join(["?"] * len(columns))
    sql = f"INSERT INTO state_snapshots ({', '.join(columns)}) VALUES ({placeholders})"

    with _connect() as connection:
        connection.executemany(sql, ([row[column] for column in columns] for row in rows))
        connection.commit()


def write_batch_summary(batch_ts: str, states: Iterable[dict[str, Any]]) -> None:
    normalized_states = list(states)
    total_states = len(normalized_states)
    grounded_states = sum(1 for state in normalized_states if bool(state.get("on_ground")))
    airborne_states = total_states - grounded_states
    with_coords = sum(1 for state in normalized_states if state.get("latitude") is not None and state.get("longitude") is not None)

    with _connect() as connection:
        connection.execute(
            "INSERT INTO batch_summaries (batch_ts, total_states, airborne_states, grounded_states, with_coords) VALUES (?, ?, ?, ?, ?)",
            (batch_ts, total_states, airborne_states, grounded_states, with_coords),
        )
        connection.commit()


def read_recent_states(limit: int = 500) -> list[dict[str, Any]]:
    with _connect() as connection:
        rows = connection.execute(
            """
            SELECT *
            FROM state_snapshots
            ORDER BY ingested_at DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    return [dict(row) for row in rows]


def read_batch_history(limit: int = 300) -> list[dict[str, Any]]:
    with _connect() as connection:
        rows = connection.execute(
            """
            SELECT batch_ts, total_states, airborne_states, grounded_states, with_coords
            FROM batch_summaries
            ORDER BY batch_ts DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    return [dict(row) for row in rows]


def read_latest_snapshot_ts() -> str | None:
    with _connect() as connection:
        row = connection.execute(
            "SELECT batch_ts FROM state_snapshots ORDER BY id DESC LIMIT 1"
        ).fetchone()
    return row[0] if row else None


def read_filter_values() -> dict[str, list[str]]:
    with _connect() as connection:
        rows = connection.execute(
            """
            SELECT DISTINCT origin_country, callsign, category, on_ground, icao24
            FROM state_snapshots
            ORDER BY origin_country, callsign, category, on_ground, icao24
            LIMIT 1000
            """
        ).fetchall()

    countries = sorted({row[0] for row in rows if row[0]})
    callsigns = sorted({row[1] for row in rows if row[1]})
    categories = sorted({row[2] for row in rows if row[2] is not None})
    on_ground_values = sorted({row[3] for row in rows if row[3] is not None})
    aircraft = sorted({row[4] for row in rows if row[4]})

    return {
        "origin_country": countries,
        "callsign": callsigns,
        "category": categories,
        "on_ground": on_ground_values,
        "icao24": aircraft,
    }


def read_latest_metrics() -> dict[str, Any]:
    with _connect() as connection:
        latest_batch = connection.execute(
            "SELECT batch_ts FROM batch_summaries ORDER BY id DESC LIMIT 1"
        ).fetchone()

        if not latest_batch:
            return {"batch_ts": None, "total": 0, "airborne": 0, "grounded": 0, "with_coords": 0, "countries": 0, "categories": 0}

        batch_ts = latest_batch[0]
        row = connection.execute(
            """
            SELECT total_states, airborne_states, grounded_states, with_coords
            FROM batch_summaries
            WHERE batch_ts = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (batch_ts,),
        ).fetchone()

        total = row[0]
        airborne = row[1]
        grounded = row[2]
        with_coords = row[3]
        countries = connection.execute(
            "SELECT COUNT(DISTINCT origin_country) FROM state_snapshots WHERE batch_ts = ? AND origin_country IS NOT NULL",
            (batch_ts,),
        ).fetchone()[0]
        categories = connection.execute(
            "SELECT COUNT(DISTINCT category) FROM state_snapshots WHERE batch_ts = ? AND category IS NOT NULL",
            (batch_ts,),
        ).fetchone()[0]

    return {
        "batch_ts": batch_ts,
        "total": total,
        "airborne": airborne,
        "grounded": grounded,
        "with_coords": with_coords,
        "countries": countries,
        "categories": categories,
    }