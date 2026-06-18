# OpenSky Streaming Dashboard

Pipeline en tiempo real que toma estados de aeronaves de la [REST API de OpenSky
Network](https://openskynetwork.github.io/opensky-api/rest.html), los procesa
con Spark Streaming y los muestra en un dashboard de Streamlit.

## Arquitectura

```
producer.py  --(socket TCP localhost:9090, JSON por línea)-->  streamingSpark.py  --(SQLite)-->  app.py
   |                                                                  |                              |
OpenSky REST API                                              Spark Streaming                  Streamlit
(OAuth2 client-credentials)                                   (DStream, batch 10s)              (dashboard)
```

- **`producer.py`**: se autentica contra OpenSky vía OAuth2 (client credentials),
  hace polling de `GET /states/all` cada `OPEN_SKY_POLL_SECONDS` segundos
  (default 15s) y sirve cada estado como una línea JSON sobre un socket TCP.
- **`streamingSpark.py`**: job de Spark Streaming (DStream) que se conecta al
  socket, agrupa en micro-batches de 10s y persiste cada batch en SQLite.
- **`storage.py`**: capa de persistencia SQLite (esquema, inserts, queries para
  el dashboard).
- **`app.py`**: dashboard de Streamlit que lee la base SQLite y se autorefresca
  cada 5s.

## Requisitos

- Python 3 con un virtualenv en `venv/` (dependencias en `requirements.txt`).
- Apache Spark instalado localmente (`SPARK_HOME`) con `spark-submit` en el
  `PATH`, y `JAVA_HOME` configurado. En este entorno ya están exportados en
  `~/.bashrc`.
- Credenciales de cliente OAuth2 de OpenSky (`clientId` + `clientSecret`).

## Configuración

1. Instalar dependencias del venv:
   ```bash
   venv/bin/pip install -r requirements.txt
   ```
2. Crear `credentials.json` en la raíz del proyecto (ya está en `.gitignore`,
   nunca se debe subir a un repositorio):
   ```json
   {"clientId": "tu-client-id", "clientSecret": "tu-client-secret"}
   ```
   Alternativamente se pueden usar las variables de entorno
   `OPEN_SKY_CLIENT_ID` y `OPEN_SKY_CLIENT_SECRET`.
3. (Opcional) Variables de entorno para ajustar el productor:
   - `OPEN_SKY_POLL_SECONDS`: segundos entre cada consulta a la API (default `15`).
   - `OPEN_SKY_LAMIN`, `OPEN_SKY_LOMIN`, `OPEN_SKY_LAMAX`, `OPEN_SKY_LOMAX`:
     bounding box de la consulta. Por defecto está acotado a Sudamérica
     (`lamin=-56, lomin=-82, lamax=13, lomax=-34`) para no agotar la cuota
     diaria de créditos de OpenSky (4000 créditos/día en el plan estándar).

## Cómo correr el pipeline

Se necesitan 3 procesos, en este orden (cada uno en su propia terminal):

```bash
# 1. Productor: autentica y empieza a servir estados por socket
venv/bin/python producer.py

# 2. Consumidor Spark Streaming: se conecta al socket y persiste en SQLite
spark-submit streamingSpark.py

# 3. Dashboard
venv/bin/streamlit run app.py
```

Luego abrir `http://localhost:8501` en el navegador.

> El productor debe estar corriendo y escuchando **antes** de arrancar
> `streamingSpark.py`, porque este último se conecta como cliente al socket al
> iniciar.

## Datos que entrega la API de OpenSky (`/states/all`)

Cada estado de aeronave (vector) trae estos 18 campos, persistidos completos en
la tabla `state_snapshots` de `opensky.db`:

| Campo | Significado |
|---|---|
| `icao24` | Dirección hexadecimal única del transpondedor (identifica la aeronave) |
| `callsign` | Indicativo de vuelo (ej. `AVA231`) |
| `origin_country` | País del operador, inferido del `icao24` |
| `time_position` | Timestamp Unix de la última posición conocida |
| `last_contact` | Timestamp Unix del último contacto con la aeronave |
| `longitude`, `latitude` | Coordenadas (WGS-84) |
| `baro_altitude` | Altitud barométrica (metros) |
| `on_ground` | Si está en tierra (booleano) |
| `velocity` | Velocidad sobre el suelo (m/s) |
| `true_track` | Rumbo/dirección (grados, 0 = norte) |
| `vertical_rate` | Velocidad de ascenso/descenso (m/s) |
| `sensors` | IDs de sensores que reportaron (modo extendido) |
| `geo_altitude` | Altitud geométrica (GNSS, metros) |
| `squawk` | Código transpondedor (squawk) |
| `spi` | Special Position Identification (booleano) |
| `position_source` | Origen del dato: 0=ADS-B, 1=ASTERIX, 2=MLAT, 3=FLARM |
| `category` | Categoría de aeronave (liviana, comercial grande, helicóptero, etc.) |

Además, cada registro guarda metadata propia del pipeline: `batch_ts` (marca de
tiempo del micro-batch de Spark) e `ingested_at` (momento en que se guardó en
SQLite).

## Estadísticas del dashboard (`app.py`)

**Tab "Resumen":**
- 4 métricas rápidas: estados mostrados, en vuelo, en tierra, timestamp del
  último batch.
- Gráfico de barras: distribución en vuelo vs. en tierra.
- Gráfico de barras: top 10 países de origen por cantidad de aeronaves.
- Gráfico de barras: distribución por categoría de aeronave.
- Gráfico de líneas: histórico de aeronaves en vuelo/en tierra por batch
  (serie temporal).

**Tab "Mapa":** posición en vivo (lat/lon) de cada aeronave con coordenadas.

**Tab "Detalle":** tabla cruda con `icao24`, `callsign`, país, categoría,
en tierra, lat/lon, velocidad, rumbo, altitudes y squawk, ordenada por más
reciente.

**Filtros disponibles (sidebar):** país de origen, categoría, estado de vuelo,
ICAO24, búsqueda por callsign/ICAO24, solo-con-coordenadas, solo-en-vuelo,
máximo de filas a mostrar.

## Estructura del proyecto

```
producer.py        # Cliente OAuth2 + polling OpenSky + servidor socket
streamingSpark.py  # Job de Spark Streaming (consumidor del socket)
storage.py         # Esquema y queries SQLite
app.py             # Dashboard Streamlit
requirements.txt   # Dependencias Python (venv)
credentials.json   # Credenciales OpenSky (no se versiona)
opensky.db          # Base SQLite generada en runtime (no se versiona)
```
# OpenSky-Dashboard
