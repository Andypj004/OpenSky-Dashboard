from __future__ import annotations

import json
import os
import socket
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests


BASE_DIR = Path(__file__).resolve().parent
HOST = "localhost"
PORT = 9090
TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
STATE_URL = "https://opensky-network.org/api/states/all"
POLL_SECONDS = int(os.getenv("OPEN_SKY_POLL_SECONDS", "15"))
TOKEN_REFRESH_MARGIN = 30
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


def _load_credentials() -> tuple[str, str]:
    client_id = os.getenv("OPEN_SKY_CLIENT_ID")
    client_secret = os.getenv("OPEN_SKY_CLIENT_SECRET")
    if client_id and client_secret:
        return client_id, client_secret

    credentials_file = Path(os.getenv("OPEN_SKY_CREDENTIALS_FILE", BASE_DIR / "credentials.json"))
    if credentials_file.exists():
        data = json.loads(credentials_file.read_text(encoding="utf-8"))
        client_id = data.get("clientId") or data.get("client_id")
        client_secret = data.get("clientSecret") or data.get("client_secret")
        if client_id and client_secret:
            return client_id, client_secret

    raise RuntimeError(
        "OpenSky credentials not found. Set OPEN_SKY_CLIENT_ID and OPEN_SKY_CLIENT_SECRET or place credentials.json next to producer.py."
    )


DEFAULT_BOUNDING_BOX = {
    "OPEN_SKY_LAMIN": -56.0,
    "OPEN_SKY_LOMIN": -82.0,
    "OPEN_SKY_LAMAX": 13.0,
    "OPEN_SKY_LOMAX": -34.0,
}


def _optional_float(name: str, default: float | None = None) -> float | None:
    value = os.getenv(name)
    return float(value) if value not in (None, "") else default


class TokenManager:
    def __init__(self) -> None:
        self.client_id, self.client_secret = _load_credentials()
        self.token: str | None = None
        self.expires_at: datetime | None = None

    def get_token(self) -> str:
        if self.token and self.expires_at and datetime.now(timezone.utc) < self.expires_at:
            return self.token
        return self.refresh()

    def refresh(self) -> str:
        response = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=30,
        )
        response.raise_for_status()

        payload = response.json()
        self.token = payload["access_token"]
        expires_in = int(payload.get("expires_in", 1800))
        margin = min(TOKEN_REFRESH_MARGIN, max(expires_in - 5, 0))
        self.expires_at = datetime.now(timezone.utc) + timedelta(seconds=expires_in - margin)
        return self.token

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.get_token()}"}

    def invalidate(self) -> None:
        self.token = None
        self.expires_at = None


def _safe_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _vector_to_record(vector: list[Any] | tuple[Any, ...] | dict[str, Any], batch_ts: str) -> dict[str, Any]:
    if isinstance(vector, dict):
        record = dict(vector)
    else:
        record = {field: vector[index] if index < len(vector) else None for index, field in enumerate(STATE_FIELDS)}

    record["callsign"] = _safe_text(record.get("callsign"))
    record["batch_ts"] = batch_ts
    record["ingested_at"] = datetime.now(timezone.utc).isoformat()
    record["raw_json"] = json.dumps(vector, ensure_ascii=False)
    return record


def _request_state_payload(tokens: TokenManager) -> dict[str, Any]:
    params: dict[str, Any] = {"extended": 1}
    bounding_box = {
        "lamin": _optional_float("OPEN_SKY_LAMIN", DEFAULT_BOUNDING_BOX["OPEN_SKY_LAMIN"]),
        "lomin": _optional_float("OPEN_SKY_LOMIN", DEFAULT_BOUNDING_BOX["OPEN_SKY_LOMIN"]),
        "lamax": _optional_float("OPEN_SKY_LAMAX", DEFAULT_BOUNDING_BOX["OPEN_SKY_LAMAX"]),
        "lomax": _optional_float("OPEN_SKY_LOMAX", DEFAULT_BOUNDING_BOX["OPEN_SKY_LOMAX"]),
    }
    if all(value is not None for value in bounding_box.values()):
        params.update({key: value for key, value in bounding_box.items() if value is not None})

    response = requests.get(STATE_URL, headers=tokens.headers(), params=params, timeout=30)
    if response.status_code == 401:
        tokens.invalidate()
        response = requests.get(STATE_URL, headers=tokens.headers(), params=params, timeout=30)
    if response.status_code == 429:
        retry_after = int(response.headers.get("X-Rate-Limit-Retry-After-Seconds", "60"))
        print(f"OpenSky rate limited. Waiting {retry_after} seconds.")
        time.sleep(retry_after)
        return {}
    response.raise_for_status()
    return response.json()


def _build_state_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    batch_ts = datetime.now(timezone.utc).isoformat()
    states = payload.get("states") or []
    return [_vector_to_record(state, batch_ts) for state in states]


def _serve_client(connection: socket.socket, tokens: TokenManager) -> None:
    while True:
        payload = _request_state_payload(tokens)
        if not payload:
            continue

        records = _build_state_records(payload)
        print(f"Estados recibidos: {len(records)}")

        for record in records:
            message = json.dumps(record, ensure_ascii=False) + "\n"
            connection.sendall(message.encode("utf-8"))

        time.sleep(POLL_SECONDS)


def main() -> None:
    tokens = TokenManager()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(1)

    print(f"Esperando conexión en {HOST}:{PORT}...")

    while True:
        connection, address = server.accept()
        print(f"Cliente conectado: {address}")
        try:
            _serve_client(connection, tokens)
        except (BrokenPipeError, ConnectionResetError, OSError) as exc:
            print(f"Conexión cerrada: {exc}")
        finally:
            connection.close()


if __name__ == "__main__":
    main()