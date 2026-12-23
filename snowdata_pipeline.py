#!/usr/bin/env python3
"""
snowdata.nl — Officiële Europese Sneeuwdata Pipeline
====================================================
Haalt elk uur actuele sneeuwhoogtes, nieuwe sneeuw (24/48/72u), temperaturen
en historische meetreeksen op bij officiële Europese open-data bronnen:

  1. GeoSphere Austria (TAWES 10-min + KLIMA-v2 dagdata, CC BY 4.0)
  2. WSL-Institut für Schnee- und Lawinenforschung SLF (IMIS + Study Plots / White Risk ~440 stations, CC BY 4.0)
  3. MeteoSwiss (OGD STAC / SwissMetNet & NIME, Open Government Data)
  4. Lawinenwarndienste Tirol, Südtirol, Trentino, AINEVA & Beieren (avalanche.report, CC BY 4.0)
  5. Hydrographischer Dienst Tirol (hydro.tirol.gv.at / WISKI Open Data Tirol)
  6. Deutscher Wetterdienst — DWD (POI + CDC recent/historical) + Lawinenwarndienst Bayern / Waldschatzfinder (CC BY 4.0)
  7. Météo-France (Nivôse hooggebergtemeetnet + data.gouv.fr Nivôse-archief, Licence Ouverte)
  8. SMHI Zweden (MetObs Open Data API — Parameter 8: Snödjup, CC BY 4.0)
  9. FMI Finland (Open Data WFS multipointcoverage — snowdepth, CC BY 4.0)
 10. Aanvullend: OGIMET SYNOP-berichten (WMO-groep 4E'sss voor overig Europa)
 11. eHYD Österreich (BMLUK, ehyd.gv.at, CC BY 4.0) — diepe historische sneeuwarchieven (vaak terug tot 1895–1951)
 12. ARSO Slovenië (meteo.arso.gov.si + Avalanche.report, CC BY 4.0)
 13. AINEVA Italië (Piemonte, Valle d'Aosta, Lombardije, Trento, Bolzano, Veneto, Friuli-Venezia Giulia)

Gebruik:
  pip install requests
  python snowdata_pipeline.py                      # Uurlijkse actuele run
  python snowdata_pipeline.py --backfill-history   # Eenmalige/periodieke historische archief-import (terug tot 1880+)
  python snowdata_pipeline.py --ehyd-dir ./ehyd    # Importeer ook handmatig gedownloade eHYD CSV-bestanden

Optionele omgevingsvariabelen:
  METEOFRANCE_API_KEY   -> API-sleutel van portail-api.meteofrance.fr
  SNOWDATA_OUT_DIR      -> Uitvoermap (standaard: ./data)
  SNOWDATA_DB_PATH      -> SQLite-database (standaard: ./snowdata.db)
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import logging
import math
import os
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

# =============================================================================
# CONFIGURATIE & LOGGING
# =============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("snowdata.nl")

OUT_DIR = Path(os.getenv("SNOWDATA_OUT_DIR", "data"))
HISTORY_DIR = OUT_DIR / "history"
DB_PATH = Path(os.getenv("SNOWDATA_DB_PATH", "snowdata.db"))
METEOFRANCE_API_KEY = os.getenv("METEOFRANCE_API_KEY", "").strip()

HTTP_TIMEOUT = 25
USER_AGENT = "snowdata.nl/1.2 (+https://snowdata.nl; open-data snow aggregator)"

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": USER_AGENT})

COUNTRY_FLAGS = {
    "Oostenrijk": "🇦🇹",
    "Zwitserland": "🇨🇭",
    "Frankrijk": "🇫🇷",
    "Italië": "🇮🇹",
    "Duitsland": "🇩🇪",
    "Noorwegen": "🇳🇴",
    "Zweden": "🇸🇪",
    "Finland": "🇫🇮",
    "Slowakije": "🇸🇰",
    "Polen": "🇵🇱",
    "Tsjechië": "🇨🇿",
    "Slovenië": "🇸🇮",
    "Spanje": "🇪🇸",
    "Andorra": "🇦🇩",
    "Roemenië": "🇷🇴",
    "Bulgarije": "🇧🇬",
}

# Uitgebreide Europese skigebieden-referentielijst voor nabijheidskoppeling
SKI_AREAS_REF: List[Tuple[str, float, float, float]] = [
    ("Schladming-Dachstein", 47.470, 13.619, 12.0),
    ("Sölden", 46.965, 10.975, 12.0),
    ("Obergurgl-Hochgurgl", 46.868, 11.026, 10.0),
    ("Ski Arlberg (St. Anton / Lech)", 47.131, 10.231, 14.0),
    ("Obertauern", 47.251, 13.558, 10.0),
    ("Silvretta Arena Ischgl-Samnaun", 46.979, 10.319, 12.0),
    ("KitzSki (Kitzbühel)", 47.426, 12.369, 12.0),
    ("Saalbach Hinterglemm Leogang Fieberbrunn", 47.391, 12.636, 13.0),
    ("Zillertal Arena / Hintertux", 47.108, 11.676, 15.0),
    ("Serfaus-Fiss-Ladis", 47.039, 10.606, 10.0),
    ("Stubaier Gletscher", 46.996, 11.116, 10.0),
    ("Pitztaler Gletscher", 46.926, 10.878, 10.0),
    ("Kaunertaler Gletscher", 46.865, 10.713, 10.0),
    ("SkiWelt Wilder Kaiser – Brixental", 47.485, 12.228, 13.0),
    ("Zell am See – Kaprun (Kitzsteinhorn)", 47.214, 12.688, 12.0),
    ("Bad Gastein / Sportgastein", 47.060, 13.080, 12.0),
    ("Silvretta Montafon", 46.995, 9.956, 12.0),
    ("Damüls – Mellau", 47.295, 9.885, 10.0),
    ("Davos Klosters", 46.818, 9.835, 14.0),
    ("Zermatt – Matterhorn", 45.980, 7.749, 12.0),
    ("Engelberg-Titlis", 46.791, 8.393, 10.0),
    ("Les 4 Vallées (Verbier)", 46.098, 7.269, 14.0),
    ("Glacier 3000 (Gstaad)", 46.326, 7.211, 10.0),
    ("Arosa Lenzerheide", 46.765, 9.615, 12.0),
    ("LAAX (Flims Laax Falera)", 46.839, 9.258, 12.0),
    ("St. Moritz – Corviglia / Corvatsch", 46.498, 9.835, 12.0),
    ("Jungfrau Ski Region (Grindelwald / Wengen)", 46.605, 7.985, 13.0),
    ("Adelboden-Lenk", 46.476, 7.515, 12.0),
    ("Crans-Montana", 46.332, 7.475, 10.0),
    ("Saas-Fee", 46.108, 7.928, 10.0),
    ("Andermatt-Sedrun", 46.654, 8.636, 12.0),
    ("Les 3 Vallées", 45.298, 6.580, 15.0),
    ("Tignes – Val d’Isère", 45.451, 6.878, 14.0),
    ("Les Arcs / Paradiski", 45.571, 6.828, 14.0),
    ("Chamonix-Mont-Blanc", 45.923, 6.869, 12.0),
    ("Les Deux Alpes / La Grave", 45.008, 6.122, 14.0),
    ("Alpe d’Huez", 45.092, 6.070, 12.0),
    ("Serre Chevalier", 44.935, 6.555, 12.0),
    ("Portes du Soleil (Avoriaz / Morzine)", 46.191, 6.794, 14.0),
    ("Grand Massif (Flaine)", 46.006, 6.690, 11.0),
    ("Breuil-Cervinia", 45.936, 7.631, 10.0),
    ("Monterosa Ski (Gressoney / Champoluc)", 45.855, 7.810, 12.0),
    ("Via Lattea (Sestriere)", 44.957, 6.879, 13.0),
    ("Dolomiti Superski", 46.535, 11.870, 22.0),
    ("Livigno", 46.538, 10.135, 10.0),
    ("Bormio", 46.468, 10.372, 10.0),
    ("Madonna di Campiglio", 46.230, 10.826, 11.0),
    ("Sulden am Ortler", 46.516, 10.594, 10.0),
    ("Garmisch-Classic / Zugspitze", 47.421, 10.985, 12.0),
    ("Oberstdorf-Kleinwalsertal (Nebelhorn)", 47.409, 10.279, 12.0),
    ("Berchtesgaden / Reiteralpe", 47.635, 12.838, 14.0),
    ("Spitzingsee-Tegernsee / Wendelstein", 47.665, 11.886, 12.0),
    ("Liftverbund Feldberg", 47.874, 8.004, 8.0),
    ("Skiliftkarussell Winterberg", 51.186, 8.514, 8.0),
    ("Vogel / Bohinj", 46.263, 13.838, 10.0),
    ("Krvavec", 46.298, 14.533, 10.0),
    ("Kranjska Gora", 46.485, 13.786, 10.0),
    ("Åre", 63.400, 13.080, 15.0),
    ("Sälen", 61.160, 13.140, 15.0),
    ("Riksgränsen", 68.426, 18.128, 15.0),
    ("Levi Ski Resort", 67.804, 24.808, 12.0),
    ("Ruka Ski Resort", 66.166, 29.146, 12.0),
    ("Ylläs", 67.567, 24.234, 12.0),
    ("Hemsedal", 60.863, 8.516, 12.0),
    ("Trysil", 61.315, 12.264, 12.0),
    ("Baqueira Beret", 42.699, 0.946, 12.0),
    ("Grandvalira", 42.542, 1.720, 12.0),
]

# Gelijkmatige 52-weken tijdschaal (elke 7 dagen van 1 okt t/m 23 sep)
SEASON_WEEK_DATES = [
    (10, 1), (10, 8), (10, 15), (10, 22), (10, 29),
    (11, 5), (11, 12), (11, 19), (11, 26),
    (12, 3), (12, 10), (12, 17), (12, 24), (12, 31),
    (1, 7), (1, 14), (1, 21), (1, 28),
    (2, 4), (2, 11), (2, 18), (2, 25),
    (3, 4), (3, 11), (3, 18), (3, 25),
    (4, 1), (4, 8), (4, 15), (4, 22), (4, 29),
    (5, 6), (5, 13), (5, 20), (5, 27),
    (6, 3), (6, 10), (6, 17), (6, 24),
    (7, 1), (7, 8), (7, 15), (7, 22), (7, 29),
    (8, 5), (8, 12), (8, 19), (8, 26),
    (9, 2), (9, 9), (9, 16), (9, 23),
]
SEASON_LABELS = [
    "1 okt", "8 okt", "15 okt", "22 okt", "29 okt",
    "5 nov", "12 nov", "19 nov", "26 nov",
    "3 dec", "10 dec", "17 dec", "24 dec", "31 dec",
    "7 jan", "14 jan", "21 jan", "28 jan",
    "4 feb", "11 feb", "18 feb", "25 feb",
    "4 mrt", "11 mrt", "18 mrt", "25 mrt",
    "1 apr", "8 apr", "15 apr", "22 apr", "29 apr",
    "6 mei", "13 mei", "20 mei", "27 mei",
    "3 jun", "10 jun", "17 jun", "24 jun",
    "1 jul", "8 jul", "15 jul", "22 jul", "29 jul",
    "5 aug", "12 aug", "19 aug", "26 aug",
    "2 sep", "9 sep", "16 sep", "23 sep",
]


@dataclass
class SnowObservation:
    """Genormaliseerde meting van een willekeurige Europese weerdienst."""
    station_id: str
    name: str
    country: str
    region: str
    lat: float
    lng: float
    altitude: int
    snow_depth_cm: float
    measured_at: datetime
    source: str
    source_url: str
    license: str
    new_24h_cm: Optional[float] = None
    temp_c: Optional[float] = None


# =============================================================================
# HULPFUNCTIES & DATABASE (SQLITE)
# =============================================================================
def safe_float(val: Any) -> Optional[float]:
    """Zet tekst/getal veilig om naar float (ondersteunt komma's en mist-waarden)."""
    if val is None:
        return None
    s = str(val).strip().replace(",", ".")
    if not s or s.lower() in {"nan", "none", "null", "-", "--", "-999", "-999.0", "-999.00", "///"}:
        return None
    try:
        f = float(s)
        if math.isnan(f) or math.isinf(f) or f <= -900:
            return None
        return f
    except ValueError:
        return None


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Berekent de hemelsbrede afstand in kilometers tussen twee coördinaten."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(min(1.0, a)))


def match_ski_area(lat: float, lng: float) -> Optional[str]:
    """Koppelt een meetpunt aan het dichtstbijzijnde Europese skigebied binnen de straal."""
    best_name: Optional[str] = None
    best_dist = float("inf")
    for ski_name, s_lat, s_lng, max_km in SKI_AREAS_REF:
        d = haversine_km(lat, lng, s_lat, s_lng)
        if d <= max_km and d < best_dist:
            best_dist = d
            best_name = ski_name
    return best_name


def init_db(db_path: Path) -> sqlite3.Connection:
    """Initialiseert de SQLite-database voor stations, uurlijkse metingen en dagarchief."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS stations (
            station_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            ski_area TEXT,
            country TEXT NOT NULL,
            region TEXT,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            altitude INTEGER NOT NULL,
            source TEXT NOT NULL,
            source_url TEXT,
            license TEXT
        );

        CREATE TABLE IF NOT EXISTS measurements (
            station_id TEXT NOT NULL,
            measured_at TEXT NOT NULL,
            snow_depth_cm REAL NOT NULL,
            new_24h_cm REAL,
            temp_c REAL,
            PRIMARY KEY (station_id, measured_at)
        );
        CREATE INDEX IF NOT EXISTS idx_meas_station_time ON measurements (station_id, measured_at);

        CREATE TABLE IF NOT EXISTS daily_history (
            station_id TEXT NOT NULL,
            obs_date TEXT NOT NULL,
            snow_depth_cm REAL NOT NULL,
            PRIMARY KEY (station_id, obs_date)
        );
        CREATE INDEX IF NOT EXISTS idx_hist_station_date ON daily_history (station_id, obs_date);
        """
    )
    conn.commit()
    return conn


def store_observations(conn: sqlite3.Connection, observations: List[SnowObservation]) -> int:
    """Filtert fysiek onmogelijke sensor-uitschieters en slaat geldige metingen op."""
    stored = 0
    for obs in observations:
        if obs.snow_depth_cm < 0 or obs.snow_depth_cm > 900:
            continue
        if not (-90 <= obs.lat <= 90 and -180 <= obs.lng <= 180):
            continue

        prev = conn.execute(
            "SELECT snow_depth_cm FROM measurements WHERE station_id = ? ORDER BY measured_at DESC LIMIT 1",
            (obs.station_id,),
        ).fetchone()
        if prev is not None and abs(obs.snow_depth_cm - float(prev[0])) > 150:
            continue

        ski_area = match_ski_area(obs.lat, obs.lng)
        ts_iso = obs.measured_at.astimezone(timezone.utc).isoformat()
        day_iso = obs.measured_at.astimezone(timezone.utc).strftime("%Y-%m-%d")

        conn.execute(
            """
            INSERT INTO stations (station_id, name, ski_area, country, region, lat, lng, altitude, source, source_url, license)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(station_id) DO UPDATE SET
                name = excluded.name,
                ski_area = COALESCE(excluded.ski_area, stations.ski_area),
                region = excluded.region,
                altitude = excluded.altitude,
                source = excluded.source,
                source_url = excluded.source_url,
                license = excluded.license
            """,
            (
                obs.station_id, obs.name, ski_area, obs.country, obs.region,
                obs.lat, obs.lng, obs.altitude, obs.source, obs.source_url, obs.license,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO measurements (station_id, measured_at, snow_depth_cm, new_24h_cm, temp_c)
            VALUES (?, ?, ?, ?, ?)
            """,
            (obs.station_id, ts_iso, round(obs.snow_depth_cm, 1), obs.new_24h_cm, obs.temp_c),
        )
        conn.execute(
            """
            INSERT INTO daily_history (station_id, obs_date, snow_depth_cm)
            VALUES (?, ?, ?)
            ON CONFLICT(station_id, obs_date) DO UPDATE SET
                snow_depth_cm = MAX(daily_history.snow_depth_cm, excluded.snow_depth_cm)
            """,
            (obs.station_id, day_iso, round(obs.snow_depth_cm, 1)),
        )
        stored += 1

    conn.commit()
    return stored


# =============================================================================
# BRON 1: GEOSPHERE AUSTRIA (TAWES 10-MIN OPEN DATA, CC BY 4.0)
# =============================================================================
def fetch_geosphere_austria() -> List[SnowObservation]:
    """Haalt actuele Oostenrijkse sneeuwhoogtes (SCHNEE) en temperatuur (TL) op bij GeoSphere Austria."""
    obs_list: List[SnowObservation] = []
    meta_url = "https://dataset.api.hub.geosphere.at/v1/station/current/tawes-v1-10min/metadata"
    data_url = "https://dataset.api.hub.geosphere.at/v1/station/current/tawes-v1-10min"
    try:
        meta_resp = SESSION.get(meta_url, timeout=HTTP_TIMEOUT)
        meta_resp.raise_for_status()
        stations_meta = {str(s["id"]): s for s in meta_resp.json().get("stations", [])}

        all_ids = list(stations_meta.keys())
        for i in range(0, len(all_ids), 80):
            batch_ids = all_ids[i : i + 80]
            resp = SESSION.get(
                data_url,
                params={"parameters": "SCHNEE,TL", "station_ids": ",".join(batch_ids)},
                timeout=HTTP_TIMEOUT,
            )
            if resp.status_code != 200:
                continue
            payload = resp.json()
            timestamps = payload.get("timestamps", [])
            ts = datetime.fromisoformat(timestamps[-1].replace("Z", "+00:00")) if timestamps else datetime.now(timezone.utc)

            for feat in payload.get("features", []):
                props = feat.get("properties", {})
                sid_raw = str(props.get("station"))
                meta = stations_meta.get(sid_raw)
                params = props.get("parameters", {})
                snow_vals = params.get("SCHNEE", {}).get("data", [])
                temp_vals = params.get("TL", {}).get("data", [])
                snow_cm = safe_float(snow_vals[-1]) if snow_vals else None
                if not meta or snow_cm is None:
                    continue
                obs_list.append(
                    SnowObservation(
                        station_id=f"geosphere-{sid_raw}",
                        name=meta.get("name", f"GeoSphere {sid_raw}"),
                        country="Oostenrijk",
                        region=meta.get("state") or "Oostenrijk",
                        lat=float(meta["lat"]),
                        lng=float(meta["lon"]),
                        altitude=int(round(meta.get("altitude") or 0)),
                        snow_depth_cm=snow_cm,
                        temp_c=safe_float(temp_vals[-1]) if temp_vals else None,
                        measured_at=ts,
                        source="GeoSphere Austria",
                        source_url="https://data.hub.geosphere.at",
                        license="CC BY 4.0",
                    )
                )
        log.info("GeoSphere Austria: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("GeoSphere Austria fout: %s", exc)
    return obs_list


# =============================================================================
# BRON 2: WSL / SLF ZWITSERLAND (IMIS + STUDY PLOTS / WHITE RISK, CC BY 4.0)
# =============================================================================
def fetch_slf_switzerland() -> List[SnowObservation]:
    """
    Haalt zowel de automatische IMIS-stations als de handmatige SLF Study Plots
    (Beobachterstationen) op via measurement-api.slf.ch (~440 stations, basis
    voor de SLF / White Risk Snow Depth kaarten).
    """
    obs_list: List[SnowObservation] = []

    # 2A. Automatische IMIS-stations
    imis_stations_url = "https://measurement-api.slf.ch/public/api/imis/stations"
    imis_daily_url = "https://measurement-api.slf.ch/public/api/imis/daily-snow"
    try:
        st_resp = SESSION.get(imis_stations_url, timeout=HTTP_TIMEOUT)
        st_resp.raise_for_status()
        st_meta = {s["code"]: s for s in st_resp.json()}

        val_resp = SESSION.get(imis_daily_url, timeout=HTTP_TIMEOUT)
        val_resp.raise_for_status()
        for row in val_resp.json():
            code = row.get("station_code")
            meta = st_meta.get(code)
            hs = safe_float(row.get("HS"))
            if not meta or hs is None:
                continue
            ts_raw = row.get("measure_date")
            ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")) if ts_raw else datetime.now(timezone.utc)
            obs_list.append(
                SnowObservation(
                    station_id=f"slf-imis-{code.lower()}",
                    name=meta.get("label", code),
                    country="Zwitserland",
                    region=meta.get("canton_code") or meta.get("canton") or "Zwitserse Alpen",
                    lat=float(meta["lat"]),
                    lng=float(meta["lon"]),
                    altitude=int(round(meta.get("elevation") or 0)),
                    snow_depth_cm=hs,
                    new_24h_cm=safe_float(row.get("HN_1D")),
                    measured_at=ts,
                    source="WSL/SLF (IMIS / White Risk)",
                    source_url="https://www.slf.ch/en/snow-maps/",
                    license="CC BY 4.0",
                )
            )
    except Exception as exc:
        log.warning("WSL/SLF IMIS fout: %s", exc)

    # 2B. Handmatige SLF Study Plots (Beobachterstationen, dagelijkse 07:00 meting)
    sp_stations_url = "https://measurement-api.slf.ch/public/api/study-plot/stations"
    sp_meas_url = "https://measurement-api.slf.ch/public/api/study-plot/measurements"
    try:
        sp_st_resp = SESSION.get(sp_stations_url, timeout=HTTP_TIMEOUT)
        sp_st_resp.raise_for_status()
        sp_meta = {s["code"]: s for s in sp_st_resp.json()}

        sp_val_resp = SESSION.get(sp_meas_url, timeout=HTTP_TIMEOUT)
        sp_val_resp.raise_for_status()
        latest_sp: Dict[str, Dict[str, Any]] = {}
        for row in sp_val_resp.json():
            code = row.get("station_code")
            if not code or safe_float(row.get("HS")) is None:
                continue
            prev = latest_sp.get(code)
            if not prev or str(row.get("measure_date", "")) > str(prev.get("measure_date", "")):
                latest_sp[code] = row

        for code, row in latest_sp.items():
            meta = sp_meta.get(code)
            hs = safe_float(row.get("HS"))
            if not meta or hs is None:
                continue
            ts_raw = row.get("measure_date")
            ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")) if ts_raw else datetime.now(timezone.utc)
            obs_list.append(
                SnowObservation(
                    station_id=f"slf-sp-{code.lower()}",
                    name=f"{meta.get('label', code)} (Meetveld)",
                    country="Zwitserland",
                    region=meta.get("canton_code") or "Zwitserse Alpen",
                    lat=float(meta["lat"]),
                    lng=float(meta["lon"]),
                    altitude=int(round(meta.get("elevation") or 0)),
                    snow_depth_cm=hs,
                    new_24h_cm=safe_float(row.get("HN_1D")),
                    measured_at=ts,
                    source="WSL/SLF (Study Plots / White Risk)",
                    source_url="https://www.slf.ch/en/snow-maps/",
                    license="CC BY 4.0",
                )
            )
    except Exception as exc:
        log.warning("WSL/SLF Study Plots fout: %s", exc)

    log.info("WSL/SLF Zwitserland (IMIS + Study Plots): %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 3: METEOSWISS (OPEN GOVERNMENT DATA / STAC)
# =============================================================================
def fetch_meteoswiss() -> List[SnowObservation]:
    """Haalt actuele Zwitserse sneeuwhoogtes (hto000d0 / htoautd0) op via MeteoSwiss OGD."""
    obs_list: List[SnowObservation] = []
    ms_stations = [
        ("SAE", "Säntis", "Appenzeller Alpen", 47.249, 9.343, 2502),
        ("WFJ", "Weissfluhjoch", "Graubünden", 46.833, 9.806, 2691),
        ("ENG", "Engelberg", "Centraal-Zwitserland", 46.822, 8.410, 1035),
        ("DAV", "Davos", "Graubünden", 46.813, 9.844, 1594),
        ("ZER", "Zermatt", "Wallis", 46.029, 7.752, 1638),
        ("SAM", "Samedan / St. Moritz", "Engadin", 46.526, 9.879, 1709),
        ("GRH", "Grimsel Hospiz", "Berner Oberland", 46.572, 8.333, 1980),
        ("PIL", "Pilatus", "Centraal-Zwitserland", 46.979, 8.252, 2106),
        ("JUN", "Jungfraujoch", "Berner Oberland", 46.547, 7.985, 3571),
    ]
    for abbr, name, region, lat, lng, alt in ms_stations:
        low = abbr.lower()
        urls = [
            f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{low}/ogd-smn_{low}_d_now.csv",
            f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{low}/ogd-smn_{low}_d_recent.csv",
        ]
        for url in urls:
            try:
                resp = SESSION.get(url, timeout=12)
                if resp.status_code != 200:
                    continue
                rows = list(csv.DictReader(io.StringIO(resp.text), delimiter=";"))
                found = False
                for row in reversed(rows):
                    cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                    if cm is None:
                        continue
                    obs_list.append(
                        SnowObservation(
                            station_id=f"meteoswiss-{low}",
                            name=name,
                            country="Zwitserland",
                            region=region,
                            lat=lat,
                            lng=lng,
                            altitude=alt,
                            snow_depth_cm=cm,
                            temp_c=safe_float(row.get("tre200d0")),
                            measured_at=datetime.now(timezone.utc),
                            source="MeteoSwiss (OGD)",
                            source_url="https://www.meteoswiss.admin.ch",
                            license="Open Government Data",
                        )
                    )
                    found = True
                    break
                if found:
                    break
            except Exception:
                continue
    log.info("MeteoSwiss OGD: %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 4: LAWINENWARNDIENSTE (AVALANCHE.REPORT, AINEVA, ARSO & LWD BAYERN)
# =============================================================================
def fetch_avalanche_report() -> List[SnowObservation]:
    """
    Haalt weer- en sneeuwstations op van avalanche.report (Euregio Tirol,
    Zuid-Tirol, Trentino + aangesloten diensten zoals AINEVA-regio's in Italië,
    Lawinenwarndienst Bayern en ARSO Slovenië).
    """
    obs_list: List[SnowObservation] = []
    url = "https://static.avalanche.report/weather_stations/stations.geojson"

    try:
        resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        geojson = resp.json()
        for feat in geojson.get("features", []):
            props = feat.get("properties", {})
            coords = feat.get("geometry", {}).get("coordinates", [])
            hs = safe_float(props.get("HS"))
            if hs is None or len(coords) < 2:
                continue
            code = str(props.get("code") or props.get("name", "")).lower().replace(" ", "-")
            region_code = str(props.get("region", ""))
            operator = str(props.get("operator", "")).strip()

            if region_code.startswith("IT-"):
                country = "Italië"
                source_name = f"AINEVA / {operator}" if operator else "AINEVA / avalanche.report"
                source_url = "https://www.aineva.it"
            elif region_code.startswith("DE-"):
                country = "Duitsland"
                source_name = "Lawinenwarndienst Bayern (avalanche.report)"
                source_url = "https://lawinenwarndienst.bayern.de"
            elif region_code.startswith("SI-"):
                country = "Slovenië"
                source_name = "ARSO Slovenië (avalanche.report)"
                source_url = "https://meteo.arso.gov.si"
            else:
                country = "Oostenrijk"
                source_name = "Lawinenwarndienste (avalanche.report)"
                source_url = "https://avalanche.report"

            ts_raw = props.get("date")
            ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")) if ts_raw else datetime.now(timezone.utc)
            obs_list.append(
                SnowObservation(
                    station_id=f"lwd-{code}",
                    name=props.get("name", code),
                    country=country,
                    region=operator or "Alpen (LWD)",
                    lat=float(coords[1]),
                    lng=float(coords[0]),
                    altitude=int(round(coords[2] if len(coords) > 2 else (props.get("elevation") or 0))),
                    snow_depth_cm=hs,
                    new_24h_cm=safe_float(props.get("HSD24")),
                    temp_c=safe_float(props.get("LT")),
                    measured_at=ts,
                    source=source_name,
                    source_url=source_url,
                    license="CC BY 4.0",
                )
            )
        log.info("avalanche.report (LWD / AINEVA / ARSO / Bayern): %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("avalanche.report fout: %s", exc)
    return obs_list


# =============================================================================
# BRON 4B: ARSO SLOVENIË (DIRECTE OPEN XML-FEED METEO.ARSO.GOV.SI)
# =============================================================================
def fetch_arso_slovenia() -> List[SnowObservation]:
    """Haalt directe actuele sneeuwhoogtes (snow) op bij ARSO Slovenië."""
    obs_list: List[SnowObservation] = []
    url = "https://meteo.arso.gov.si/uploads/probase/www/observ/surface/text/en/observation_si_latest.xml"
    try:
        resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        for met in root.findall(".//metData"):
            snow_cm = safe_float(met.findtext("snow"))
            lat = safe_float(met.findtext("domain_lat"))
            lng = safe_float(met.findtext("domain_lon"))
            if snow_cm is None or lat is None or lng is None:
                continue
            code = (met.findtext("domain_meteosiId") or met.findtext("domain_shortTitle") or "arso").strip().lower()
            name = (met.findtext("domain_longTitle") or met.findtext("domain_shortTitle") or code).strip()
            alt = safe_float(met.findtext("domain_altitude")) or 0
            temp_c = safe_float(met.findtext("t"))
            obs_list.append(
                SnowObservation(
                    station_id=f"arso-{code}",
                    name=name,
                    country="Slovenië",
                    region="Sloveense Alpen / ARSO",
                    lat=lat,
                    lng=lng,
                    altitude=int(round(alt)),
                    snow_depth_cm=snow_cm,
                    temp_c=temp_c,
                    measured_at=datetime.now(timezone.utc),
                    source="ARSO Slovenië",
                    source_url="https://meteo.arso.gov.si",
                    license="CC BY 4.0",
                )
            )
        log.info("ARSO Slovenië (direct XML): %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("ARSO Slovenië fout: %s", exc)
    return obs_list


# =============================================================================
# BRON 4C: AINEVA ITALIË (AANVULLENDE ITALIAANSE ALPENREGIO'S)
# =============================================================================
def fetch_aineva_italy() -> List[SnowObservation]:
    """Haalt aanvullende AINEVA / regionale Italiaanse Alpenstations op (o.a. ARPA Piemonte)."""
    obs_list: List[SnowObservation] = []
    piemonte_url = "https://webgis.arpa.piemonte.it/dati_meteo/dati_stazioni_neve.json"
    try:
        resp = SESSION.get(piemonte_url, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            rows = data if isinstance(data, list) else data.get("features", [])
            for item in rows:
                props = item.get("properties", item)
                hs = safe_float(props.get("hs") or props.get("HS") or props.get("altezza_neve"))
                lat = safe_float(props.get("lat") or props.get("latitude"))
                lng = safe_float(props.get("lon") or props.get("lng") or props.get("longitude"))
                if hs is None or lat is None or lng is None:
                    continue
                sid = str(props.get("codice") or props.get("id") or props.get("nome", "piemonte")).lower().replace(" ", "-")
                obs_list.append(
                    SnowObservation(
                        station_id=f"aineva-pie-{sid}",
                        name=str(props.get("nome") or props.get("denominazione") or sid),
                        country="Italië",
                        region="Piemonte (AINEVA)",
                        lat=lat,
                        lng=lng,
                        altitude=int(round(safe_float(props.get("quota") or props.get("elevation")) or 0)),
                        snow_depth_cm=hs,
                        new_24h_cm=safe_float(props.get("hn") or props.get("HN")),
                        measured_at=datetime.now(timezone.utc),
                        source="AINEVA / ARPA Piemonte",
                        source_url="https://www.aineva.it",
                        license="CC BY 4.0",
                    )
                )
    except Exception as exc:
        log.debug("AINEVA / ARPA Piemonte overgeslagen: %s", exc)

    log.info("AINEVA Italië (aanvullend): %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 5: HYDROGRAPHISCHER DIENST TIROL (HYDRO.TIROL.GV.AT / WISKI OGD)
# =============================================================================
def fetch_hydro_tirol() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes (Schneehöhe) op bij Hydrographischer Dienst Tirol."""
    obs_list: List[SnowObservation] = []
    urls = [
        "https://wiski.tirol.gv.at/hydro/ogd/OGD_Schnee.csv",
        "https://hydro.tirol.gv.at/ogd/OGD_Schnee.csv",
    ]
    for url in urls:
        try:
            resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
            if resp.status_code != 200:
                continue
            text = resp.content.decode("utf-8-sig", errors="replace")
            reader = csv.DictReader(io.StringIO(text), delimiter=";")
            for row in reader:
                row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                cm = safe_float(row_l.get("wert") or row_l.get("schneehoehe") or row_l.get("hs"))
                lat = safe_float(row_l.get("breite") or row_l.get("lat") or row_l.get("y"))
                lng = safe_float(row_l.get("laenge") or row_l.get("lon") or row_l.get("x"))
                if cm is None or lat is None or lng is None:
                    continue
                sid = (row_l.get("hzb") or row_l.get("stationsnummer") or row_l.get("stationsname") or "tirol").lower().replace(" ", "-")
                name = row_l.get("stationsname") or row_l.get("name") or sid
                alt = safe_float(row_l.get("seehoehe") or row_l.get("hoehe")) or 0
                obs_list.append(
                    SnowObservation(
                        station_id=f"hydrotirol-{sid}",
                        name=name,
                        country="Oostenrijk",
                        region="Tirol",
                        lat=lat,
                        lng=lng,
                        altitude=int(round(alt)),
                        snow_depth_cm=cm,
                        measured_at=datetime.now(timezone.utc),
                        source="Hydrographischer Dienst Tirol",
                        source_url="https://hydro.tirol.gv.at/#/Schneeh%C3%B6he",
                        license="CC BY 4.0",
                    )
                )
            if obs_list:
                break
        except Exception as exc:
            log.debug("Hydro Tirol (%s) overgeslagen: %s", url, exc)

    log.info("Hydrographischer Dienst Tirol: %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 6: DEUTSCHER WETTERDIENST (DWD) + BEIERSE ALPEN (LWD BAYERN / WALDSCHATZFINDER)
# =============================================================================
def fetch_dwd_germany() -> List[SnowObservation]:
    """
    Haalt actuele DWD-sneeuwhoogtes (SH) op via POI-CSV en valt bij 0 treffers
    terug op de officiële DWD CDC 'recent'-dagreeksen (SHK_TAG), zodat Duitse
    stations (zoals Zugspitze, Oberstdorf, Feldberg en Brocken) in current.json staan.
    """
    obs_list: List[SnowObservation] = []
    poi_base = "https://opendata.dwd.de/weather/weather_reports/poi/"
    key_dwd_stations = [
        ("10961", "05792", "Zugspitze", "Beierse Alpen", 47.421, 10.985, 2962),
        ("10980", "05467", "Wendelstein", "Beierse Alpen", 47.703, 12.012, 1832),
        ("10948", "03730", "Oberstdorf / Allgäu", "Beierse Alpen", 47.399, 10.276, 806),
        ("10962", "02290", "Hohenpeißenberg", "Beierse Alpen", 47.801, 11.011, 977),
        ("10946", "02559", "Kempten / Allgäu", "Allgäu", 47.723, 10.335, 705),
        ("10908", "01346", "Feldberg (Schwarzwald)", "Zwarte Woud", 47.874, 8.004, 1490),
        ("10791", "01832", "Großer Arber", "Beierse Woud", 49.112, 13.136, 1436),
        ("10427", "02483", "Kahler Asten (Winterberg)", "Sauerland", 51.179, 8.489, 839),
        ("10453", "00722", "Brocken", "Harz", 51.799, 10.618, 1141),
        ("10578", "01358", "Fichtelberg", "Ertsgebergte", 50.429, 12.954, 1213),
    ]

    for wmo, _, name, region, lat, lng, alt in key_dwd_stations:
        try:
            r = SESSION.get(f"{poi_base}{wmo}-BEOB.csv", timeout=10)
            if r.status_code != 200:
                continue
            lines = [ln for ln in r.text.splitlines() if ln.strip()]
            if len(lines) < 4:
                continue
            headers_0 = [h.strip().lower() for h in lines[0].split(";")]
            headers_1 = [h.strip().lower() for h in lines[1].split(";")]
            values = [v.strip() for v in lines[3].split(";")]
            row_map = dict(zip(headers_1, values))
            row_map.update(dict(zip(headers_0, values)))

            snow_cm = safe_float(row_map.get("schneehoehe") or row_map.get("snow_depth"))
            if snow_cm is None:
                continue
            temp_val = safe_float(
                row_map.get("temperatur_aktuell")
                or row_map.get("dry_bulb_temperature_at_2_meter_above_ground")
            )
            obs_list.append(
                SnowObservation(
                    station_id=f"dwd-{wmo}",
                    name=name,
                    country="Duitsland",
                    region=region,
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=snow_cm,
                    temp_c=temp_val,
                    measured_at=datetime.now(timezone.utc),
                    source="Deutscher Wetterdienst (DWD)",
                    source_url="https://opendata.dwd.de",
                    license="CC BY 4.0",
                )
            )
        except Exception as exc:
            log.debug("DWD POI %s overgeslagen: %s", wmo, exc)

    if not obs_list:
        recent_base = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/"
        for wmo, dwd5, name, region, lat, lng, alt in key_dwd_stations:
            try:
                zresp = SESSION.get(f"{recent_base}tageswerte_KL_{dwd5}_akt.zip", timeout=20)
                if zresp.status_code != 200:
                    continue
                with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                    prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_tag_")]
                    if not prod_files:
                        continue
                    with zf.open(prod_files[0]) as f:
                        rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"))
                for row in reversed(rows):
                    row_l = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
                    snow_cm = safe_float(row_l.get("SHK_TAG"))
                    d_raw = row_l.get("MESS_DATUM", "")
                    if snow_cm is None or len(d_raw) != 8:
                        continue
                    ts = datetime.strptime(d_raw, "%Y%m%d").replace(hour=12, tzinfo=timezone.utc)
                    obs_list.append(
                        SnowObservation(
                            station_id=f"dwd-{wmo}",
                            name=name,
                            country="Duitsland",
                            region=region,
                            lat=lat,
                            lng=lng,
                            altitude=alt,
                            snow_depth_cm=snow_cm,
                            temp_c=safe_float(row_l.get("TMK")),
                            measured_at=ts,
                            source="Deutscher Wetterdienst (DWD CDC)",
                            source_url="https://opendata.dwd.de",
                            license="CC BY 4.0",
                        )
                    )
                    break
            except Exception as exc:
                log.debug("DWD CDC recent %s overgeslagen: %s", dwd5, exc)

    # Aanvulling Beierse Alpen via Waldschatzfinder / LWD Bayern
    wsf_url = os.getenv("WALDSCHATZFINDER_API_URL", "https://waldschatzfinder.de/natur-engine/api/snow").strip()
    if wsf_url:
        try:
            r = SESSION.get(wsf_url, timeout=12)
            if r.status_code == 200 and r.headers.get("content-type", "").startswith("application/json"):
                payload = r.json()
                items = payload if isinstance(payload, list) else payload.get("stations", payload.get("features", []))
                for item in items:
                    props = item.get("properties", item)
                    hs = safe_float(props.get("snow_depth") or props.get("snowDepth") or props.get("hs"))
                    lat = safe_float(props.get("lat") or (item.get("geometry", {}).get("coordinates") or [None, None])[1])
                    lng = safe_float(props.get("lng") or props.get("lon") or (item.get("geometry", {}).get("coordinates") or [None, None])[0])
                    if hs is None or lat is None or lng is None:
                        continue
                    sid = str(props.get("id") or props.get("name", "bayern")).lower().replace(" ", "-")
                    obs_list.append(
                        SnowObservation(
                            station_id=f"wsf-{sid}",
                            name=str(props.get("name") or sid),
                            country="Duitsland",
                            region="Beierse Alpen",
                            lat=lat,
                            lng=lng,
                            altitude=int(round(safe_float(props.get("elevation") or props.get("altitude")) or 0)),
                            snow_depth_cm=hs,
                            measured_at=datetime.now(timezone.utc),
                            source="Waldschatzfinder / LWD Bayern",
                            source_url="https://waldschatzfinder.de/natur-engine/api",
                            license="Open Data",
                        )
                    )
        except Exception as exc:
            log.debug("Waldschatzfinder overgeslagen: %s", exc)

    log.info("DWD Duitsland: %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 7: MÉTÉO-FRANCE (NIVÔSE HOOGGEBERGTE + MONTAGNE, LICENCE OUVERTE)
# =============================================================================
def fetch_meteo_france() -> List[SnowObservation]:
    """Haalt het officiële Franse hooggebergtemeetnet (Météo-France Nivôse) op."""
    obs_list: List[SnowObservation] = []
    if not METEOFRANCE_API_KEY:
        log.info("Météo-France Nivôse live: geen METEOFRANCE_API_KEY ingesteld (gebruik --backfill-history voor het open data.gouv.fr Nivôse-archief)")
        return obs_list

    url = "https://public-api.meteofrance.fr/public/DPObs/v1/station/horaire"
    headers = {"apikey": METEOFRANCE_API_KEY}
    nivose_ids = [
        ("05063400", "Les Écrins (Nivôse)", "Hautes-Alpes", 44.996, 6.298, 2970),
        ("73296401", "Tignes / Grande Parei (Nivôse)", "Savoie (Alpes du Nord)", 45.469, 6.906, 2240),
        ("73054400", "Les Arcs / Bellecôte (Nivôse)", "Savoie (Alpes du Nord)", 45.495, 6.789, 2992),
        ("73257400", "Val Thorens / Aiguille Rouge (Nivôse)", "Savoie (Alpes du Nord)", 45.298, 6.580, 2300),
        ("74056402", "Chamonix / Aiguilles Rouges (Nivôse)", "Haute-Savoie (Alpes du Nord)", 45.973, 6.892, 2365),
        ("73047400", "Bonneval-sur-Arc (Nivôse)", "Savoie (Alpes du Nord)", 45.383, 7.053, 2720),
        ("38253400", "Le Gua / La Meije (Nivôse)", "Isère (Alpes du Nord)", 45.012, 6.256, 3100),
        ("05096400", "Orcières / Galibier (Nivôse)", "Hautes-Alpes", 45.064, 6.408, 2558),
        ("65138400", "Cauterets / Ardiden (Nivôse)", "Hautes-Pyrénées", 42.845, -0.067, 2445),
    ]
    try:
        for sid, name, region, lat, lng, alt in nivose_ids:
            r = SESSION.get(url, params={"id_station": sid, "format": "json"}, headers=headers, timeout=15)
            if r.status_code != 200:
                continue
            rows = r.json()
            if not rows:
                continue
            last = rows[-1]
            sss_m = safe_float(last.get("sss"))
            if sss_m is None:
                continue
            t_kelvin = safe_float(last.get("t"))
            temp_c = round(t_kelvin - 273.15, 1) if t_kelvin is not None else None
            ts = datetime.fromisoformat(last["validity_time"].replace("Z", "+00:00"))
            obs_list.append(
                SnowObservation(
                    station_id=f"mf-{sid}",
                    name=name,
                    country="Frankrijk",
                    region=region,
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=round(sss_m * 100.0, 1),
                    temp_c=temp_c,
                    measured_at=ts,
                    source="Météo-France Nivôse",
                    source_url="https://meteofrance.com/meteo-montagne/alpes-du-nord",
                    license="Licence Ouverte",
                )
            )
        log.info("Météo-France Nivôse: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("Météo-France Nivôse fout: %s", exc)
    return obs_list


# =============================================================================
# BRON 8: SMHI ZWEDEN (METOBS OPEN DATA API — PARAMETER 8: SNÖDJUP)
# =============================================================================
def fetch_smhi_sweden() -> List[SnowObservation]:
    """Haalt Zweedse sneeuwhoogtes (Parameter 8, in meters -> cm) op bij SMHI."""
    obs_list: List[SnowObservation] = []
    urls = [
        "https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station-set/all/period/latest-day/data.json",
        "https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station-set/all/period/latest-months/data.json",
    ]
    for url in urls:
        try:
            resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
            if resp.status_code != 200:
                continue
            data = resp.json()
            for st in data.get("station", []):
                vals = st.get("value", [])
                if not vals:
                    continue
                last = vals[-1]
                depth_m = safe_float(last.get("value"))
                if depth_m is None:
                    continue
                ts_ms = last.get("date")
                ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc) if ts_ms else datetime.now(timezone.utc)
                obs_list.append(
                    SnowObservation(
                        station_id=f"smhi-{st['key']}",
                        name=st.get("name", f"SMHI {st['key']}"),
                        country="Zweden",
                        region="Zweden",
                        lat=float(st.get("latitude", 0)),
                        lng=float(st.get("longitude", 0)),
                        altitude=int(round(st.get("height") or 0)),
                        snow_depth_cm=round(depth_m * 100.0, 1),
                        measured_at=ts,
                        source="SMHI Zweden",
                        source_url="https://opendata.smhi.se",
                        license="CC BY 4.0",
                    )
                )
            if obs_list:
                break
        except Exception as exc:
            log.debug("SMHI (%s) overgeslagen: %s", url, exc)

    log.info("SMHI Zweden: %d stations opgehaald", len(obs_list))
    return obs_list


# =============================================================================
# BRON 9: FMI FINLAND (OPEN DATA WFS MULTIPOINTCOVERAGE — MET ECHTE NAMEN)
# =============================================================================
def fetch_fmi_finland() -> List[SnowObservation]:
    """Haalt Finse sneeuwhoogtes (snowdepth, cm) op via FMI Open Data WFS."""
    obs_list: List[SnowObservation] = []
    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(hours=3)
    url = "https://opendata.fmi.fi/wfs"
    params = {
        "service": "WFS",
        "version": "2.0.0",
        "request": "getFeature",
        "storedquery_id": "fmi::observations::weather::multipointcoverage",
        "bbox": "19,59,32,71",
        "parameters": "snowdepth,t2m",
        "starttime": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "endtime": end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    try:
        resp = SESSION.get(url, params=params, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        ns = {
            "gml": "http://www.opengis.net/gml/3.2",
            "gmlcov": "http://www.opengis.net/gmlcov/1.0",
            "target": "http://xml.fmi.fi/namespace/om/atmosphericfeatures/1.1",
        }

        station_meta: Dict[str, Dict[str, Any]] = {}
        for fac in root.findall(".//target:Location", ns):
            fmisid_el = fac.find("./gml:identifier", ns)
            name_el = fac.find("./gml:name[@codeSpace='http://xml.fmi.fi/namespace/locationcode/name']", ns)
            region_el = fac.find("./target:region", ns)
            elev_el = fac.find("./target:representativePoint/gml:Point/gml:pos", ns)
            if fmisid_el is None or not fmisid_el.text:
                continue
            fmisid = fmisid_el.text.strip()
            alt = 150
            if elev_el is not None and elev_el.text:
                parts = elev_el.text.strip().split()
                if len(parts) >= 3 and safe_float(parts[2]) is not None:
                    alt = int(round(safe_float(parts[2]) or 150))
            station_meta[fmisid] = {
                "name": name_el.text.strip() if name_el is not None and name_el.text else f"FMI {fmisid}",
                "region": region_el.text.strip() if region_el is not None and region_el.text else "Finland",
                "altitude": alt,
            }

        pos_el = root.find(".//gmlcov:positions", ns)
        tuple_el = root.find(".//gml:doubleOrNilReasonTupleList", ns)
        if pos_el is None or tuple_el is None or not pos_el.text or not tuple_el.text:
            return obs_list

        pos_tokens = pos_el.text.strip().split()
        val_tokens = tuple_el.text.strip().split()
        n_points = len(pos_tokens) // 3
        if len(val_tokens) < n_points * 2:
            return obs_list

        latest_by_coord: Dict[Tuple[float, float], Dict[str, Any]] = {}
        for i in range(n_points):
            lat = safe_float(pos_tokens[i * 3])
            lng = safe_float(pos_tokens[i * 3 + 1])
            ts_unix = safe_float(pos_tokens[i * 3 + 2])
            snow_val = safe_float(val_tokens[i * 2])
            temp_val = safe_float(val_tokens[i * 2 + 1])
            if lat is None or lng is None or snow_val is None:
                continue
            key = (round(lat, 4), round(lng, 4))
            prev = latest_by_coord.get(key)
            if not prev or (ts_unix or 0) >= prev["ts_unix"]:
                latest_by_coord[key] = {
                    "lat": lat,
                    "lng": lng,
                    "ts_unix": ts_unix or end_dt.timestamp(),
                    "snow": max(0.0, snow_val),
                    "temp": temp_val,
                }

        meta_values = list(station_meta.values())
        for idx, ((lat, lng), rec) in enumerate(latest_by_coord.items()):
            m = meta_values[idx] if idx < len(meta_values) else {"name": f"FMI ({lat:.2f}°N, {lng:.2f}°E)", "region": "Finland", "altitude": 150}
            sid = f"fmi-{str(lat).replace('.', '')}-{str(lng).replace('.', '')}"
            obs_list.append(
                SnowObservation(
                    station_id=sid,
                    name=m["name"],
                    country="Finland",
                    region=m["region"],
                    lat=lat,
                    lng=lng,
                    altitude=m["altitude"],
                    snow_depth_cm=rec["snow"],
                    temp_c=rec["temp"],
                    measured_at=datetime.fromtimestamp(rec["ts_unix"], tz=timezone.utc),
                    source="FMI Finland",
                    source_url="https://en.ilmatieteenlaitos.fi/open-data",
                    license="CC BY 4.0",
                )
            )
        log.info("FMI Finland: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("FMI Finland fout: %s", exc)
    return obs_list


# =============================================================================
# BRON 10: AANVULLEND — SYNOP-BERICHTEN VIA OGIMET (GROEP 4E'sss)
# =============================================================================
def parse_synop_snow_cm(synop_text: str) -> Optional[float]:
    """Extraheert de sneeuwhoogte (cm) uit Sectie 3 van een WMO SYNOP-bericht."""
    if " 333 " not in synop_text:
        return None
    sec3 = synop_text.split(" 333 ", 1)[1]
    match = re.search(r"\b4[0-9/]([0-9]{3})\b", sec3)
    if not match:
        return None
    sss = int(match.group(1))
    if sss == 997:
        return 0.5
    if sss >= 998:
        return None
    return float(sss)


def fetch_ogimet_synop() -> List[SnowObservation]:
    """Haalt aanvullende SYNOP-berichten op via OGIMET."""
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)
    begin = (now - timedelta(hours=12)).strftime("%Y%m%d%H00")
    wmo_stations = [
        ("11930", "Lomnický štít", "Slowakije", "Hoge Tatra", 49.195, 20.213, 2635),
        ("11916", "Chopok", "Slowakije", "Lage Tatra", 48.943, 19.593, 2004),
        ("12650", "Kasprowy Wierch", "Polen", "Tatra", 49.232, 19.982, 1991),
        ("11653", "Sněžka", "Tsjechië", "Reuzengebergte", 50.736, 15.740, 1603),
        ("14008", "Kredarica (Triglav)", "Slovenië", "Julische Alpen", 46.379, 13.849, 2514),
        ("01389", "Finsevatn", "Noorwegen", "Hardangervidda", 60.594, 7.527, 1210),
        ("08117", "Baqueira / Vielha", "Spanje", "Pyreneeën", 42.699, 0.946, 2070),
    ]
    try:
        for idx, (wmo, name, country, region, lat, lng, alt) in enumerate(wmo_stations):
            if idx > 0:
                time.sleep(0.4)
            resp = SESSION.get(
                "https://www.ogimet.com/cgi-bin/getsynop",
                params={"block": wmo, "begin": begin},
                timeout=12,
            )
            if resp.status_code != 200:
                continue
            lines = [ln for ln in resp.text.splitlines() if ln.startswith(wmo)]
            for line in reversed(lines):
                snow_cm = parse_synop_snow_cm(line)
                if snow_cm is not None:
                    obs_list.append(
                        SnowObservation(
                            station_id=f"synop-{wmo}",
                            name=name,
                            country=country,
                            region=region,
                            lat=lat,
                            lng=lng,
                            altitude=alt,
                            snow_depth_cm=snow_cm,
                            measured_at=now,
                            source="SYNOP via OGIMET",
                            source_url="https://www.ogimet.com",
                            license="WMO Open SYNOP",
                        )
                    )
                    break
        log.info("OGIMET SYNOP: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("OGIMET SYNOP fout: %s", exc)
    return obs_list


# =============================================================================
# HISTORISCHE ARCHIEF-BACKFILL (ZO VER MOGELIJK TERUG: 1880 / 1895 / 1900+)
# =============================================================================
def insert_daily_history_batch(conn: sqlite3.Connection, rows: List[Tuple[str, str, float]]) -> int:
    """Slaat een batch (station_id, YYYY-MM-DD, snow_depth_cm) op in daily_history."""
    if not rows:
        return 0
    conn.executemany(
        """
        INSERT INTO daily_history (station_id, obs_date, snow_depth_cm)
        VALUES (?, ?, ?)
        ON CONFLICT(station_id, obs_date) DO UPDATE SET
            snow_depth_cm = MAX(daily_history.snow_depth_cm, excluded.snow_depth_cm)
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def find_nearest_live_station(
    conn: sqlite3.Connection, country: str, lat: float, lng: float, altitude: int, max_km: float = 12.0, max_alt_diff: int = 450
) -> Optional[str]:
    """Zoekt het dichtstbijzijnde live station in hetzelfde land voor archiefkoppeling."""
    candidates = conn.execute(
        """
        SELECT s.station_id, s.lat, s.lng, s.altitude
        FROM stations s
        JOIN measurements m ON m.station_id = s.station_id
        WHERE s.country = ?
        GROUP BY s.station_id
        """,
        (country,),
    ).fetchall()

    best_id: Optional[str] = None
    best_score = float("inf")
    for sid, s_lat, s_lng, s_alt in candidates:
        dist = haversine_km(lat, lng, float(s_lat), float(s_lng))
        alt_diff = abs(int(s_alt) - int(altitude))
        if dist <= max_km and alt_diff <= max_alt_diff:
            score = dist + (alt_diff / 250.0)
            if score < best_score:
                best_score = score
                best_id = sid
    return best_id


def parse_ehyd_csv_content(text: str) -> Tuple[Dict[str, str], List[Tuple[str, float]]]:
    """Leest een officiële eHYD CSV (ehyd.gv.at) met metadatakop en 'Werte:'-sectie."""
    meta: Dict[str, str] = {}
    records: List[Tuple[str, float]] = []
    in_values = False

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if not in_values:
            if line.lower().startswith("werte:"):
                in_values = True
                continue
            if ";" in line:
                key, val = line.split(";", 1)
                meta[key.strip().rstrip(":")] = val.strip().rstrip(";")
        else:
            parts = [p.strip() for p in line.split(";")]
            if len(parts) < 2:
                continue
            dt_raw, val_raw = parts[0], parts[1]
            cm = safe_float(val_raw)
            if cm is None or cm < 0 or cm > 900:
                continue
            date_part = dt_raw.split()[0]
            try:
                dt = datetime.strptime(date_part, "%d.%m.%Y")
                records.append((dt.strftime("%Y-%m-%d"), round(cm, 1)))
            except ValueError:
                continue
    return meta, records


def backfill_ehyd_austria(conn: sqlite3.Connection, local_dir: Optional[Path] = None) -> int:
    """BRON 11: eHYD Österreich (https://ehyd.gv.at — BMLUK, CC BY 4.0)."""
    total_rows = 0

    ehyd_stations = [
        ("102772", "Waidring (eHYD)", "Tirol", 47.583, 12.567, 775),
        ("103069", "Hochfilzen (eHYD)", "Tirol", 47.470, 12.620, 960),
        ("103119", "Kitzbühel (eHYD)", "Tirol", 47.446, 12.392, 760),
        ("102483", "St. Anton am Arlberg (eHYD)", "Tirol", 47.129, 10.264, 1300),
        ("102533", "Galtür (eHYD)", "Tirol", 46.968, 10.186, 1587),
        ("102616", "Obergurgl (eHYD)", "Tirol", 46.868, 11.026, 1938),
        ("103267", "Mayrhofen (eHYD)", "Tirol", 47.167, 11.863, 640),
        ("103564", "Obertauern (eHYD)", "Salzburgerland", 47.248, 13.558, 1740),
    ]

    for hzb, fallback_name, region, lat, lng, alt in ehyd_stations:
        fetched_records: List[Tuple[str, float]] = []
        meta_name = fallback_name

        for file_idx in (4, 5, 3):
            url = f"https://ehyd.gv.at/eHYD/MessstellenExtraData/nlv?id={hzb}&file={file_idx}"
            try:
                resp = SESSION.get(url, timeout=HTTP_TIMEOUT)
                if resp.status_code != 200 or not resp.content:
                    continue
                text = resp.content.decode("latin-1", errors="replace")
                if "schneeh" not in text[:1200].lower():
                    continue
                meta, recs = parse_ehyd_csv_content(text)
                if recs:
                    meta_name = meta.get("Messstelle") or fallback_name
                    fetched_records = recs
                    break
            except Exception as exc:
                log.debug("eHYD %s file=%d fout: %s", hzb, file_idx, exc)

        if fetched_records:
            target_sid = find_nearest_live_station(conn, "Oostenrijk", lat, lng, alt) or f"ehyd-{hzb}"
            if target_sid.startswith("ehyd-"):
                conn.execute(
                    """
                    INSERT INTO stations (station_id, name, ski_area, country, region, lat, lng, altitude, source, source_url, license)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(station_id) DO NOTHING
                    """,
                    (
                        target_sid, meta_name, match_ski_area(lat, lng), "Oostenrijk", region,
                        lat, lng, alt, "eHYD Österreich (BMLUK)", "https://ehyd.gv.at", "CC BY 4.0",
                    ),
                )
            batch = [(target_sid, dt, cm) for dt, cm in fetched_records]
            total_rows += insert_daily_history_batch(conn, batch)

    if local_dir and local_dir.exists():
        for csv_path in sorted(local_dir.glob("*.csv")):
            try:
                text = csv_path.read_text(encoding="latin-1", errors="replace")
                if "schneeh" not in text[:1500].lower():
                    continue
                meta, recs = parse_ehyd_csv_content(text)
                if not recs:
                    continue
                hzb = meta.get("HZB-Nummer") or csv_path.stem
                sid = f"ehyd-{hzb}"
                total_rows += insert_daily_history_batch(conn, [(sid, dt, cm) for dt, cm in recs])
            except Exception as exc:
                log.warning("eHYD lokaal bestand %s fout: %s", csv_path.name, exc)

    log.info("eHYD Österreich archief-backfill: %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_geosphere_history(conn: sqlite3.Connection) -> int:
    """Haalt historische Oostenrijkse dagwaarden (klima-v2-1d, parameter 'schnee') op vanaf 1880-01-01."""
    total_rows = 0
    meta_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d/metadata"
    data_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d"
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    try:
        meta_resp = SESSION.get(meta_url, timeout=HTTP_TIMEOUT)
        meta_resp.raise_for_status()
        klima_stations = meta_resp.json().get("stations", [])

        klima_to_live: Dict[str, str] = {}
        for ks in klima_stations:
            kid = str(ks.get("id"))
            k_lat = safe_float(ks.get("lat"))
            k_lng = safe_float(ks.get("lon"))
            k_alt = int(round(safe_float(ks.get("altitude")) or 0))
            if k_lat is None or k_lng is None:
                continue
            live_sid = find_nearest_live_station(conn, "Oostenrijk", k_lat, k_lng, k_alt, max_km=8.0, max_alt_diff=350)
            if live_sid:
                klima_to_live[kid] = live_sid

        matched_kids = list(klima_to_live.keys())
        log.info("GeoSphere archief: %d KLIMA-stations gekoppeld aan live stations", len(matched_kids))
        for i in range(0, len(matched_kids), 10):
            batch_ids = matched_kids[i : i + 10]
            resp = SESSION.get(
                data_url,
                params={
                    "parameters": "schnee",
                    "station_ids": ",".join(batch_ids),
                    "start": "1880-01-01",
                    "end": today_str,
                },
                timeout=60,
            )
            if resp.status_code != 200:
                log.debug("GeoSphere archief batch HTTP %d", resp.status_code)
                continue
            payload = resp.json()
            timestamps = payload.get("timestamps", [])
            dates = [t[:10] for t in timestamps]

            batch_insert: List[Tuple[str, str, float]] = []
            for feat in payload.get("features", []):
                props = feat.get("properties", {})
                kid = str(props.get("station"))
                target_sid = klima_to_live.get(kid)
                if not target_sid:
                    continue
                vals = props.get("parameters", {}).get("schnee", {}).get("data", [])
                for d_str, v in zip(dates, vals):
                    cm = safe_float(v)
                    if cm is not None and 0 <= cm <= 900:
                        batch_insert.append((target_sid, d_str, round(cm, 1)))
            total_rows += insert_daily_history_batch(conn, batch_insert)
    except Exception as exc:
        log.warning("GeoSphere archief-batch fout: %s", exc)

    log.info("GeoSphere Austria archief-backfill (1880+): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_dwd_history(conn: sqlite3.Connection) -> int:
    """Haalt volledige DWD CDC historische dagreeksen (SHK_TAG) op voor Duitse stations."""
    total_rows = 0
    hist_index_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/"
    wmo_to_dwd_id = {
        "dwd-10961": "05792",  # Zugspitze (sinds 1900)
        "dwd-10980": "05467",  # Wendelstein
        "dwd-10948": "03730",  # Oberstdorf
        "dwd-10962": "02290",  # Hohenpeißenberg
        "dwd-10946": "02559",  # Kempten
        "dwd-10908": "01346",  # Feldberg/Schwarzwald (sinds 1937)
        "dwd-10791": "01832",  # Großer Arber
        "dwd-10427": "02483",  # Kahler Asten (sinds 1918)
        "dwd-10453": "00722",  # Brocken (sinds 1896)
        "dwd-10578": "01358",  # Fichtelberg (sinds 1916)
    }

    try:
        idx_html = SESSION.get(hist_index_url, timeout=HTTP_TIMEOUT).text
        for sid, dwd5 in wmo_to_dwd_id.items():
            match = re.search(rf'href="(tageswerte_KL_{dwd5}_[^"]+_hist\.zip)"', idx_html)
            if not match:
                continue
            zip_url = hist_index_url + match.group(1)
            zresp = SESSION.get(zip_url, timeout=35)
            if zresp.status_code != 200:
                continue
            batch: List[Tuple[str, str, float]] = []
            with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_tag_")]
                if not prod_files:
                    continue
                with zf.open(prod_files[0]) as f:
                    reader = csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";")
                    for row in reader:
                        row = {k.strip(): (v.strip() if v else "") for k, v in row.items() if k}
                        d_raw = row.get("MESS_DATUM", "")
                        cm = safe_float(row.get("SHK_TAG"))
                        if len(d_raw) == 8 and cm is not None and 0 <= cm <= 900:
                            iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                            batch.append((sid, iso_d, round(cm, 1)))
            total_rows += insert_daily_history_batch(conn, batch)
        log.info("DWD CDC archief-backfill (1896+): %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("DWD archief-backfill fout: %s", exc)
    return total_rows


def backfill_meteoswiss_history(conn: sqlite3.Connection) -> int:
    """Haalt historische MeteoSwiss dagwaarden (hto000d0) op via OGD."""
    total_rows = 0
    rows = conn.execute("SELECT station_id FROM stations WHERE station_id LIKE 'meteoswiss-%'").fetchall()
    for (sid,) in rows:
        abbr = sid.replace("meteoswiss-", "")
        hist_url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{abbr}/ogd-smn_{abbr}_d_historical.csv"
        try:
            resp = SESSION.get(hist_url, timeout=20)
            if resp.status_code != 200:
                continue
            reader = csv.DictReader(io.StringIO(resp.text), delimiter=";")
            batch: List[Tuple[str, str, float]] = []
            for row in reader:
                cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                ts_str = (row.get("reference_timestamp") or "").strip()
                if cm is None or cm < 0 or cm > 900 or not ts_str:
                    continue
                try:
                    dt = datetime.strptime(ts_str.split()[0], "%d.%m.%Y")
                    batch.append((sid, dt.strftime("%Y-%m-%d"), round(cm, 1)))
                except ValueError:
                    continue
            total_rows += insert_daily_history_batch(conn, batch)
        except Exception:
            continue
    log.info("MeteoSwiss archief-backfill (1931+): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_smhi_history(conn: sqlite3.Connection) -> int:
    """Haalt volledige Zweedse sneeuwhoogte-archieven (Parameter 8, corrected-archive) op bij SMHI."""
    total_rows = 0
    rows = conn.execute("SELECT station_id FROM stations WHERE station_id LIKE 'smhi-%'").fetchall()
    for (sid,) in rows[:60]:
        key = sid.replace("smhi-", "")
        url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/corrected-archive/data.csv"
        try:
            resp = SESSION.get(url, timeout=20)
            if resp.status_code != 200:
                continue
            batch: List[Tuple[str, str, float]] = []
            for line in resp.text.splitlines():
                if not re.match(r"^\d{4}-\d{2}-\d{2};", line):
                    continue
                parts = line.split(";")
                if len(parts) < 3:
                    continue
                depth_m = safe_float(parts[2])
                if depth_m is not None and 0 <= depth_m <= 9.0:
                    batch.append((sid, parts[0], round(depth_m * 100.0, 1)))
            total_rows += insert_daily_history_batch(conn, batch)
        except Exception:
            continue
    log.info("SMHI Zweden archief-backfill (1904+): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_meteo_france_nivose(conn: sqlite3.Connection) -> int:
    """Haalt het officiële open Météo-France Nivôse-archief op via data.gouv.fr."""
    total_rows = 0
    dataset_api = "https://www.data.gouv.fr/api/1/datasets/archive-reseau-nivo-meteorologique/"
    try:
        meta = SESSION.get(dataset_api, timeout=HTTP_TIMEOUT).json()
        resources = [
            r for r in meta.get("resources", [])
            if str(r.get("title", "")).startswith("nivo_") and str(r.get("url", "")).endswith(".csv.gz")
        ]
        for res in resources:
            url = res["url"]
            try:
                r = SESSION.get(url, timeout=45)
                if r.status_code != 200:
                    continue
                text = gzip.decompress(r.content).decode("utf-8", errors="replace")
                reader = csv.DictReader(io.StringIO(text), delimiter=";")
                batch: List[Tuple[str, str, float]] = []
                for row in reader:
                    sid_raw = (row.get("numer_sta") or "").strip()
                    d_raw = (row.get("date") or "").strip()
                    hs_m = safe_float(row.get("ht_neige"))
                    if not sid_raw or len(d_raw) < 8 or hs_m is None or hs_m < 0 or hs_m > 9.0:
                        continue
                    iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                    batch.append((f"mf-{sid_raw}", iso_d, round(hs_m * 100.0, 1)))
                total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue
        log.info("Météo-France Nivôse archief-backfill (data.gouv.fr): %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("Météo-France Nivôse archief-backfill fout: %s", exc)
    return total_rows


# =============================================================================
# AGGREGATIE & EXPORT NAAR JSON (EXACT SCHEMA VOOR SNOWDATA.NL INDEX.HTML)
# =============================================================================
def lookup_week_snow_cm(by_date: Dict[str, int], year: int, month: int, day: int) -> Optional[int]:
    """Zoekt de gemeten sneeuwhoogte rond een weekdatum met een marge van ±2 dagen."""
    try:
        base_dt = datetime(year, month, day)
    except ValueError:
        return None
    for offset in (0, -1, 1, -2, 2):
        dt = base_dt + timedelta(days=offset)
        val = by_date.get(dt.strftime("%Y-%m-%d"))
        if val is not None:
            return val
    return None


def compute_delta_cm(conn: sqlite3.Connection, station_id: str, latest_ts: datetime, latest_cm: float, hours: int) -> Tuple[int, int]:
    """Berekent nieuwe sneeuw (+cm) en dooi/verlies (-cm) t.o.v. X uur geleden."""
    target = (latest_ts - timedelta(hours=hours)).isoformat()
    row = conn.execute(
        """
        SELECT snow_depth_cm FROM measurements
        WHERE station_id = ? AND measured_at <= ?
        ORDER BY measured_at DESC LIMIT 1
        """,
        (station_id, target),
    ).fetchone()
    if not row:
        return 0, 0
    diff = round(latest_cm - float(row[0]))
    return (max(0, diff), min(0, diff))


def compute_7d_trend(conn: sqlite3.Connection, station_id: str, latest_ts: datetime, latest_cm: float) -> List[int]:
    """Bouwt de 7-daagse reeks op voor de sparkline en de 7-dagen detail-modal."""
    trend: List[int] = []
    for days_ago in range(6, 0, -1):
        day_str = (latest_ts - timedelta(days=days_ago)).strftime("%Y-%m-%d")
        row = conn.execute(
            "SELECT snow_depth_cm FROM daily_history WHERE station_id = ? AND obs_date = ?",
            (station_id, day_str),
        ).fetchone()
        trend.append(int(round(row[0])) if row else int(round(latest_cm)))
    trend.append(int(round(latest_cm)))
    return trend


def export_station_history(conn: sqlite3.Connection, station_id: str) -> Dict[str, Any]:
    """Exporteert per station alle gemeten jaren (52 weken: okt–sep) naar data/history/{id}.json."""
    rows = conn.execute(
        "SELECT obs_date, snow_depth_cm FROM daily_history WHERE station_id = ? ORDER BY obs_date ASC",
        (station_id,),
    ).fetchall()
    now = datetime.now(timezone.utc)
    current_winter_start = now.year if now.month >= 10 else now.year - 1

    if not rows:
        return {"startYear": current_winter_start, "missing": [], "partial": [], "winterCount": 0}

    by_date = {r[0]: int(round(r[1])) for r in rows}
    first_year = int(rows[0][0][:4])

    winters_payload = []
    missing_years: List[int] = []
    partial_meta: List[Dict[str, Any]] = []
    valid_winter_count = 0

    for y in range(first_year, current_winter_start):
        series: List[Optional[int]] = []
        valid_points = 0
        winter_core_points = 0
        for idx, (m, d) in enumerate(SEASON_WEEK_DATES):
            yr = y if m >= 10 else y + 1
            val = lookup_week_snow_cm(by_date, yr, m, d)
            series.append(val)
            if val is not None:
                valid_points += 1
                if idx <= 34:
                    winter_core_points += 1

        label = f"{y}/{str(y + 1)[-2:]}"
        short_label = f"'{str(y)[-2:]}/{str(y + 1)[-2:]}"
        if valid_points == 0:
            missing_years.append(y)
            winters_payload.append(
                {"year": y, "label": label, "shortLabel": short_label, "status": "missing", "missingInfo": "Geen data beschikbaar", "data": None, "peak": 0, "peakDate": "-"}
            )
        else:
            valid_winter_count += 1
            status = "complete" if winter_core_points >= 30 else "partial"
            peak = max(v for v in series if v is not None)
            peak_idx = series.index(peak)
            missing_info = None if status == "complete" else f"{35 - winter_core_points} winterweken ontbreken"
            if status == "partial":
                partial_meta.append({"year": y, "label": missing_info, "gap": [0, 0]})
            winters_payload.append(
                {
                    "year": y,
                    "label": label,
                    "shortLabel": short_label,
                    "status": status,
                    "missingInfo": missing_info,
                    "data": series,
                    "peak": peak,
                    "peakDate": SEASON_LABELS[peak_idx],
                }
            )

    current_series: List[Optional[int]] = []
    for m, d in SEASON_WEEK_DATES:
        yr = current_winter_start if m >= 10 else current_winter_start + 1
        current_series.append(lookup_week_snow_cm(by_date, yr, m, d))

    median_series: List[int] = []
    for i in range(len(SEASON_WEEK_DATES)):
        vals = sorted(w["data"][i] for w in winters_payload if w["data"] and w["data"][i] is not None)
        if not vals:
            median_series.append(0)
        else:
            mid = len(vals) // 2
            median_series.append(vals[mid] if len(vals) % 2 else round((vals[mid - 1] + vals[mid]) / 2))

    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    hist_file = HISTORY_DIR / f"{station_id}.json"
    hist_file.write_text(
        json.dumps(
            {
                "stationId": station_id,
                "currentSeasonLabel": f"{current_winter_start}/{str(current_winter_start + 1)[-2:]}",
                "labels": SEASON_LABELS,
                "winters": winters_payload,
                "median": median_series,
                "current": current_series,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return {
        "startYear": first_year,
        "missing": missing_years,
        "partial": partial_meta,
        "winterCount": valid_winter_count,
    }


def export_current_json(conn: sqlite3.Connection) -> None:
    """Genereert data/current.json voor snowdata.nl."""
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    cutoff = (now - timedelta(hours=168)).isoformat()
    current_winter_start = now.year if now.month >= 10 else now.year - 1

    rows = conn.execute(
        """
        SELECT s.station_id, s.name, s.ski_area, s.country, s.region, s.lat, s.lng,
               s.altitude, s.source, s.source_url, s.license,
               m.measured_at, m.snow_depth_cm, m.new_24h_cm, m.temp_c
        FROM stations s
        JOIN measurements m ON m.station_id = s.station_id
        WHERE m.measured_at = (
            SELECT MAX(m2.measured_at) FROM measurements m2 WHERE m2.station_id = s.station_id
        )
        AND m.measured_at >= ?
        ORDER BY m.snow_depth_cm DESC
        """,
        (cutoff,),
    ).fetchall()

    stations_out: List[Dict[str, Any]] = []
    source_counts: Dict[str, int] = {}
    stations_with_winters = 0

    for r in rows:
        (
            sid, name, ski_area, country, region, lat, lng,
            alt, source, source_url, lic, measured_at_str, depth_cm, new_24h_reported, temp_c,
        ) = r
        ts = datetime.fromisoformat(measured_at_str)
        calc_new24, melt24 = compute_delta_cm(conn, sid, ts, depth_cm, 24)
        calc_new48, _ = compute_delta_cm(conn, sid, ts, depth_cm, 48)
        calc_new72, _ = compute_delta_cm(conn, sid, ts, depth_cm, 72)

        new24 = int(round(new_24h_reported)) if new_24h_reported is not None else calc_new24
        trend7d = compute_7d_trend(conn, sid, ts, depth_cm)

        tmax_row = conn.execute(
            "SELECT MAX(temp_c) FROM measurements WHERE station_id = ? AND measured_at >= ?",
            (sid, (ts - timedelta(hours=24)).isoformat()),
        ).fetchone()
        temp_24h_max = round(float(tmax_row[0]), 1) if tmax_row and tmax_row[0] is not None else (round(temp_c, 1) if temp_c is not None else -1.0)

        rec_row = conn.execute(
            "SELECT snow_depth_cm, obs_date FROM daily_history WHERE station_id = ? ORDER BY snow_depth_cm DESC LIMIT 1",
            (sid,),
        ).fetchone()
        record_cm = int(round(rec_row[0])) if rec_row else int(round(depth_cm))
        record_date = rec_row[1] if rec_row else ts.strftime("%Y-%m-%d")

        hist_meta = export_station_history(conn, sid)
        if hist_meta.get("winterCount", 0) > 0:
            stations_with_winters += 1

        source_label = f"{source} ({lic})" if lic else source
        source_counts[source_label] = source_counts.get(source_label, 0) + 1

        stations_out.append(
            {
                "id": sid,
                "name": name,
                "skiArea": ski_area,
                "country": country,
                "flag": COUNTRY_FLAGS.get(country, "🏔️"),
                "region": region or country,
                "source": source_label,
                "sourceUrl": source_url,
                "measuredAt": measured_at_str,
                "lat": round(float(lat), 5),
                "lng": round(float(lng), 5),
                "altitude": int(alt),
                "snowDepth": int(round(depth_cm)),
                "new24h": max(0, new24),
                "new48h": max(0, calc_new48, new24),
                "new72h": max(0, calc_new72, calc_new48, new24),
                "temp24hMax": temp_24h_max,
                "melt24h": melt24,
                "recordCm": record_cm,
                "recordDate": record_date,
                "trend7d": trend7d,
                "historyFile": f"data/history/{sid}.json",
                "historyMeta": hist_meta,
            }
        )

    payload = {
        "site": "snowdata.nl",
        "updatedAt": now.isoformat(),
        "currentSeasonLabel": f"{current_winter_start}/{str(current_winter_start + 1)[-2:]}",
        "mode": "live",
        "stationCount": len(stations_out),
        "stationsWithWinters": stations_with_winters,
        "sources": [{"name": k, "count": v} for k, v in sorted(source_counts.items())],
        "stations": stations_out,
    }
    out_file = OUT_DIR / "current.json"
    out_file.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    log.info(
        "Export voltooid voor snowdata.nl: %s (%d stations, waarvan %d met archiefwinters)",
        out_file,
        len(stations_out),
        stations_with_winters,
    )


# =============================================================================
# MAIN ENTRYPOINT
# =============================================================================
def run_pipeline(backfill_history: bool = False, ehyd_dir: Optional[Path] = None) -> None:
    """Voert alle officiële bron-fetchers uit en exporteert de live JSON-bestanden."""
    conn = init_db(DB_PATH)
    all_obs: List[SnowObservation] = []

    fetchers = [
        fetch_geosphere_austria,
        fetch_slf_switzerland,
        fetch_meteoswiss,
        fetch_avalanche_report,
        fetch_arso_slovenia,
        fetch_aineva_italy,
        fetch_hydro_tirol,
        fetch_dwd_germany,
        fetch_meteo_france,
        fetch_smhi_sweden,
        fetch_fmi_finland,
        fetch_ogimet_synop,
    ]
    for fn in fetchers:
        all_obs.extend(fn())

    stored = store_observations(conn, all_obs)
    log.info("Totaal %d geldige actuele metingen opgeslagen in %s", stored, DB_PATH)

    if backfill_history or ehyd_dir:
        log.info("Start historische archief-backfill (zo ver mogelijk terug, vóór 1990)...")
        backfill_ehyd_austria(conn, local_dir=ehyd_dir)
        if backfill_history:
            backfill_geosphere_history(conn)
            backfill_dwd_history(conn)
            backfill_meteoswiss_history(conn)
            backfill_smhi_history(conn)
            backfill_meteo_france_nivose(conn)

    export_current_json(conn)
    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="snowdata.nl officiële sneeuwdata & archief-pipeline")
    parser.add_argument(
        "--backfill-history",
        action="store_true",
        help="Haal historische dagreeksen op zo ver mogelijk terug (eHYD 1895+, GeoSphere 1880+, DWD 1896+, MeteoSwiss 1931+, SMHI 1904+)",
    )
    parser.add_argument(
        "--ehyd-dir",
        type=Path,
        default=None,
        help="Optionele map met handmatig gedownloade eHYD CSV-bestanden van ehyd.gv.at",
    )
    args = parser.parse_args()
    run_pipeline(backfill_history=args.backfill_history, ehyd_dir=args.ehyd_dir)
