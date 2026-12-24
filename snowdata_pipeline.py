#!/usr/bin/env python3
"""
snowdata.nl — Officiële Europese Sneeuwdata Pipeline (v2.4)
============================================================
Haalt actuele sneeuwhoogtes, 24/48/72u-verschillen, temperaturen en
historische dagreeksen op bij officiële Europese open-data bronnen:
  - GeoSphere Austria (TAWES 10-min + KLIMA-v2-1d)
  - WSL/SLF Zwitserland (IMIS + Study Plots)
  - MeteoSwiss (OGD SMN CSV + nabijheidskoppeling archief)
  - avalanche.report (LWD / AINEVA / ARSO / Bayern)
  - ARSO Slovenië (direct XML)
  - AINEVA / ARPA Piemonte (aanvullend)
  - Hydrographischer Dienst Tirol (WISKI OGD)
  - DWD Duitsland (CDC SHK_TAG + POI total_snow_depth + SYNOP fallback + CDC historical)
  - Météo-France (Nivôse API + data.gouv.fr archief)
  - SMHI Zweden (MetObs API parameter 8 + archief)
  - FMI Finland (Open Data WFS)
  - OGIMET SYNOP (WMO 4E'sss, strikt binnen sectie 333)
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
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "snowdata.nl/2.4 (+https://snowdata.nl)"})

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

ACRONYM_MAP = {
    "slf": "SLF",
    "imis": "IMIS",
    "dwd": "DWD",
    "wmo": "WMO",
    "ogd": "OGD",
    "lwd": "LWD",
    "arso": "ARSO",
    "aineva": "AINEVA",
    "smhi": "SMHI",
    "fmi": "FMI",
    "ehyd": "eHYD",
}

SMALL_WORDS_NL = {"van", "de", "der", "den", "ten", "ter", "am", "an", "auf", "bei", "im", "in", "und", "sur", "les", "la", "du", "des"}

AT_REGION_CODE_MAP = {
    "AT-01": "Burgenland",
    "AT-02": "Karinthië",
    "AT-03": "Neder-Oostenrijk",
    "AT-04": "Opper-Oostenrijk",
    "AT-05": "Salzburg",
    "AT-06": "Stiermarken",
    "AT-07": "Tirol",
    "AT-08": "Vorarlberg",
    "AT-09": "Wenen",
}

CH_CANTON_MAP = {
    "AG": "Aargau",
    "AI": "Appenzell",
    "AR": "Appenzell",
    "BE": "Bern",
    "BL": "Basel",
    "BS": "Basel",
    "FR": "Fribourg",
    "GE": "Genève",
    "GL": "Glarus",
    "GR": "Graubünden",
    "JU": "Jura",
    "LU": "Luzern",
    "NE": "Neuchâtel",
    "NW": "Nidwalden",
    "OW": "Obwalden",
    "SG": "St. Gallen",
    "SH": "Schaffhausen",
    "SO": "Solothurn",
    "SZ": "Schwyz",
    "TG": "Thurgau",
    "TI": "Ticino",
    "UR": "Uri",
    "VD": "Vaud",
    "VS": "Wallis",
    "ZG": "Zug",
    "ZH": "Zürich",
}

VALLEY_TOWNS_REF: List[Tuple[str, float, float, float]] = [
    ("Rauris / Kolm Saigurn", 47.054, 12.957, 8.0),
    ("St. Anton am Arlberg", 47.131, 10.231, 10.0),
    ("Sölden", 46.965, 10.975, 12.0),
    ("St. Leonhard im Pitztal", 46.926, 10.878, 12.0),
    ("Schladming", 47.470, 13.619, 12.0),
    ("Obertauern", 47.251, 13.558, 10.0),
    ("Ischgl", 46.979, 10.319, 10.0),
    ("Kitzbühel", 47.426, 12.369, 10.0),
    ("Innsbruck", 47.269, 11.404, 10.0),
    ("Davos", 46.818, 9.835, 10.0),
    ("Zermatt", 45.980, 7.749, 10.0),
    ("Engelberg", 46.791, 8.393, 10.0),
    ("Airolo / Quinto", 46.528, 8.609, 12.0),
    ("Hasliberg / Meiringen", 46.735, 8.198, 10.0),
    ("Chamonix", 45.923, 6.869, 10.0),
    ("Val Thorens", 45.298, 6.580, 10.0),
    ("Tignes", 45.451, 6.878, 10.0),
    ("Cortina d'Ampezzo", 46.535, 11.870, 14.0),
    ("Livigno", 46.538, 10.135, 10.0),
    ("Garmisch-Partenkirchen", 47.421, 10.985, 12.0),
    ("Oberstdorf", 47.399, 10.276, 10.0),
    ("Bohinjska Bistrica", 46.263, 13.838, 12.0),
    ("Åre", 63.400, 13.080, 14.0),
    ("Levi", 67.804, 24.808, 12.0),
]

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
    ("Garmisch-Classic / Zugspitze", 47.421, 10.985, 14.0),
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

METEOSWISS_STATIONS = [
    ("SAE", "Säntis", "Appenzell", 47.249, 9.343, 2502),
    ("WFJ", "Weissfluhjoch (MeteoSwiss)", "Graubünden", 46.833, 9.806, 2691),
    ("ENG", "Engelberg", "Obwalden", 46.822, 8.410, 1035),
    ("DAV", "Davos", "Graubünden", 46.813, 9.844, 1594),
    ("ZER", "Zermatt", "Wallis", 46.029, 7.752, 1638),
    ("SAM", "Samedan / St. Moritz", "Graubünden", 46.526, 9.879, 1709),
    ("GRH", "Grimsel Hospiz", "Bern", 46.572, 8.333, 1980),
    ("PIL", "Pilatus", "Obwalden", 46.979, 8.252, 2106),
    ("JUN", "Jungfraujoch", "Bern", 46.547, 7.985, 3571),
]

KEY_DWD_STATIONS = [
    ("10961", "05792", "Zugspitze", "Beieren", 47.421, 10.985, 2962),
    ("10980", "05467", "Wendelstein", "Beieren", 47.703, 12.012, 1832),
    ("10948", "03730", "Oberstdorf / Allgäu", "Beieren", 47.399, 10.276, 806),
    ("10962", "02290", "Hohenpeißenberg", "Beieren", 47.801, 11.011, 977),
    ("10946", "02559", "Kempten / Allgäu", "Beieren", 47.723, 10.335, 705),
    ("10908", "01346", "Feldberg (Schwarzwald)", "Baden-Württemberg", 47.874, 8.004, 1490),
    ("10791", "01832", "Großer Arber", "Beieren", 49.112, 13.136, 1436),
    ("10427", "02483", "Kahler Asten (Winterberg)", "Noordrijn-Westfalen", 51.179, 8.489, 839),
    ("10453", "00722", "Brocken", "Saksen-Anhalt", 51.799, 10.618, 1141),
    ("10578", "01358", "Fichtelberg", "Saksen", 50.429, 12.954, 1213),
]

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


def safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    s = str(val).strip().replace(",", ".")
    if not s or s.lower() in {"nan", "none", "null", "-", "--", "---", "-777", "-999", "-999.0", "-999.00", "///"}:
        return None
    try:
        f = float(s)
        if math.isnan(f) or math.isinf(f) or f <= -700:
            return None
        return f
    except ValueError:
        return None


def parse_iso_utc(ts_raw: Any) -> datetime:
    if not ts_raw:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(str(ts_raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def format_station_name(raw_name: str) -> str:
    """Maakt stationsnamen eenduidig zonder schreeuwende hoofdletters."""
    cleaned = re.sub(r"\s+", " ", (raw_name or "").strip())
    if not cleaned:
        return "Onbekend meetpunt"

    def _cap_part(part: str, is_first: bool) -> str:
        low = part.lower()
        if low in ACRONYM_MAP:
            return ACRONYM_MAP[low]
        if part.isupper() and len(part) <= 4 and not is_first:
            return part
        if not is_first and low in SMALL_WORDS_NL:
            return low
        return low.capitalize()

    tokens = re.split(r"(\s+|/|-|\(|\))", cleaned)
    out: List[str] = []
    seen_word = False
    for tok in tokens:
        if not tok or re.match(r"^(\s+|/|-|\(|\))$", tok):
            out.append(tok)
            continue
        if tok.isupper() or tok.islower():
            out.append(_cap_part(tok, not seen_word))
        else:
            out.append(tok)
        seen_word = True
    return "".join(out).strip()


def infer_austria_state(lat: float, lng: float) -> str:
    """Bepaalt de Oostenrijkse deelstaat op basis van coördinaten."""
    if lng < 10.18:
        return "Vorarlberg"
    if lng < 12.18:
        return "Tirol"
    if lng < 12.95 and lat < 47.14:
        return "Tirol"
    if 48.10 <= lat <= 48.35 and 16.18 <= lng <= 16.58:
        return "Wenen"
    if lng >= 16.12 and lat < 48.12:
        return "Burgenland"
    if lat < 47.07 and 12.95 <= lng < 15.05:
        return "Karinthië"
    if 12.18 <= lng < 13.85 and 47.00 <= lat < 47.98:
        return "Salzburg"
    if lat >= 47.55 and 12.75 <= lng < 14.90:
        return "Opper-Oostenrijk"
    if lat >= 47.70 and lng >= 14.90:
        return "Neder-Oostenrijk"
    return "Stiermarken"


def normalize_region(
    raw_region: Optional[str],
    country: str,
    lat: float,
    lng: float,
    region_code: str = "",
) -> str:
    """Zet regio- of beheerdersnamen om naar echte deelstaten, kantons of regio's."""
    raw = re.sub(r"\s+", " ", (raw_region or "").strip())
    low = raw.lower()
    code_u = (region_code or "").strip().upper()

    if country == "Oostenrijk":
        for prefix, state_name in AT_REGION_CODE_MAP.items():
            if code_u.startswith(prefix):
                return state_name
        if "vorarlberg" in low:
            return "Vorarlberg"
        if "tirol" in low or "innsbruck" in low or "st. anton" in low or "arlberg" in low:
            return "Tirol"
        if "salzburg" in low:
            return "Salzburg"
        if "kärnten" in low or "kaernten" in low or "karinthi" in low:
            return "Karinthië"
        if "steiermark" in low or "stiermarken" in low:
            return "Stiermarken"
        if "oberösterreich" in low or "oberoesterreich" in low or "opper-oostenrijk" in low:
            return "Opper-Oostenrijk"
        if "niederösterreich" in low or "niederoesterreich" in low or "neder-oostenrijk" in low:
            return "Neder-Oostenrijk"
        if "burgenland" in low:
            return "Burgenland"
        if low in {"wien", "wenen"} or "wien" in low:
            return "Wenen"
        return infer_austria_state(lat, lng)

    if country == "Zwitserland":
        if raw.upper() in CH_CANTON_MAP:
            return CH_CANTON_MAP[raw.upper()]
        if "graub" in low or "engadin" in low or "davos" in low:
            return "Graubünden"
        if "wallis" in low or "valais" in low or "zermatt" in low:
            return "Wallis"
        if "bern" in low:
            return "Bern"
        if "ticino" in low or "tessin" in low:
            return "Ticino"
        if "appenzell" in low:
            return "Appenzell"
        if "obwalden" in low or "engelberg" in low or "pilatus" in low:
            return "Obwalden"
        if "nidwalden" in low:
            return "Nidwalden"
        if "uri" == low:
            return "Uri"
        if "gallen" in low:
            return "St. Gallen"
        if "glarus" in low:
            return "Glarus"
        if "schwyz" in low:
            return "Schwyz"
        if "vaud" in low or "waadt" in low:
            return "Vaud"
        if "fribourg" in low or "freiburg" in low:
            return "Fribourg"
        if "luzern" in low:
            return "Luzern"
        if "centraal" in low:
            return "Obwalden"
        if raw and raw.lower() not in {"zwitserland", "zwitserse alpen"}:
            return format_station_name(raw)
        return "Graubünden" if lng >= 9.0 else ("Wallis" if lat < 46.4 else "Bern")

    if country == "Duitsland":
        if code_u.startswith("DE-BY") or any(k in low for k in ("beier", "bayern", "allgäu", "allgaeu", "alpen", "arber")):
            return "Beieren"
        if code_u.startswith("DE-BW") or any(k in low for k in ("baden", "zwarte woud", "schwarzwald")):
            return "Baden-Württemberg"
        if any(k in low for k in ("sauerland", "noordrijn", "nordrhein")):
            return "Noordrijn-Westfalen"
        if any(k in low for k in ("harz", "saksen-anhalt", "sachsen-anhalt")):
            return "Saksen-Anhalt"
        if any(k in low for k in ("ertsgebergte", "erzgebirge", "saksen", "sachsen")):
            return "Saksen"
        return "Beieren" if lat < 49.8 and lng > 9.5 else "Baden-Württemberg"

    if country == "Italië":
        if code_u.startswith("IT-32-BZ") or any(k in low for k in ("südtirol", "suedtirol", "zuid-tirol", "bozen", "bolzano", "alto adige")):
            return "Zuid-Tirol"
        if code_u.startswith("IT-32-TN") or "trent" in low:
            return "Trentino"
        if code_u.startswith("IT-21") or "piemonte" in low:
            return "Piemonte"
        if code_u.startswith("IT-23") or "aosta" in low:
            return "Valle d'Aosta"
        if code_u.startswith("IT-25") or "lombard" in low:
            return "Lombardije"
        if code_u.startswith("IT-34") or "veneto" in low or "arabba" in low or "belluno" in low:
            return "Veneto"
        if code_u.startswith("IT-36") or "friuli" in low or "fvg" in low:
            return "Friuli-Venezia Giulia"
        if code_u.startswith("IT-32"):
            return "Zuid-Tirol" if lat >= 46.45 else "Trentino"
        return "Zuid-Tirol" if lng >= 10.4 and lat >= 46.45 else ("Trentino" if lng >= 10.4 else "Piemonte")

    if country == "Zweden":
        if lat >= 60.6:
            return "Norrland"
        if lat >= 58.6:
            return "Svealand"
        return "Götaland"

    if country == "Slovenië":
        if lat >= 46.25 and lng <= 14.15:
            return "Julische Alpen"
        if lat >= 46.20 and lng > 14.15:
            return "Kamnik-Savinja Alpen"
        return "Centraal-Slovenië"

    if country == "Finland":
        cleaned = re.sub(r"\s*/\s*FMI$", "", raw, flags=re.I).strip()
        if cleaned and cleaned.lower() != "finland":
            return format_station_name(cleaned)
        return "Lapland" if lat >= 66.0 else ("Midden-Finland" if lat >= 62.0 else "Zuid-Finland")

    if raw:
        cleaned = re.sub(r"\s*\((LWD|AINEVA|ARSO|OGD|DWD)\)\s*", "", raw, flags=re.I).strip()
        cleaned = re.sub(r"\s*/\s*(ARSO|LWD|AINEVA)$", "", cleaned, flags=re.I).strip()
        if cleaned:
            return format_station_name(cleaned)
    return country


def match_valley_town(lat: float, lng: float) -> Optional[str]:
    best_name: Optional[str] = None
    best_dist = float("inf")
    for town, t_lat, t_lng, max_km in VALLEY_TOWNS_REF:
        d = haversine_km(lat, lng, t_lat, t_lng)
        if d <= max_km and d < best_dist:
            best_dist = d
            best_name = town
    return best_name


def sanitize_reported_new24(
    reported_cm: Optional[float],
    depth_cm: float,
    prev_24h_cm: Optional[float] = None,
) -> Optional[float]:
    if reported_cm is None:
        return None
    if reported_cm < -150:
        return None
    if reported_cm < 0:
        return 0.0
    if depth_cm < 1.0:
        return 0.0
    if reported_cm > 150.0:
        return None
    if reported_cm > depth_cm + 5.0:
        return None
    if prev_24h_cm is not None:
        net_gain = max(0.0, depth_cm - prev_24h_cm)
        if reported_cm > 25.0 and reported_cm > (net_gain * 2.5 + 20.0):
            return None
    return round(reported_cm, 1)


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(min(1.0, a)))


def match_ski_area(lat: float, lng: float) -> Optional[str]:
    best_name: Optional[str] = None
    best_dist = float("inf")
    for ski_name, s_lat, s_lng, max_km in SKI_AREAS_REF:
        d = haversine_km(lat, lng, s_lat, s_lng)
        if d <= max_km and d < best_dist:
            best_dist = d
            best_name = ski_name
    return best_name


def parse_synop_snow_cm(synop_text: str) -> Optional[float]:
    """Leest WMO-sneeuwhoogte (4E'sss) strikt uit sectie 3 (333) en kapt 444/555 af."""
    if " 333 " not in synop_text:
        return None
    sec3 = synop_text.split(" 333 ", 1)[1]
    sec3 = re.split(r"\s+(?:444|555)\b|=", sec3, maxsplit=1)[0]
    for token in sec3.split():
        if re.fullmatch(r"4[0-9/][0-9]{3}", token):
            sss = int(token[2:])
            if sss == 997:
                return 0.5
            if sss >= 998:
                return None
            return float(sss)
    return None


def fetch_single_ogimet_snow_cm(wmo: str, hours_back: int = 24) -> Optional[float]:
    begin = (datetime.now(timezone.utc) - timedelta(hours=hours_back)).strftime("%Y%m%d%H00")
    try:
        resp = SESSION.get("https://www.ogimet.com/cgi-bin/getsynop", params={"block": wmo, "begin": begin}, timeout=12)
        if resp.status_code != 200:
            return None
        for line in reversed([ln for ln in resp.text.splitlines() if ln.startswith(wmo)]):
            snow_cm = parse_synop_snow_cm(line)
            if snow_cm is not None:
                return snow_cm
    except Exception:
        return None
    return None


def init_db(db_path: Path) -> sqlite3.Connection:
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
            origin TEXT NOT NULL DEFAULT 'live',
            PRIMARY KEY (station_id, obs_date)
        );
        CREATE INDEX IF NOT EXISTS idx_hist_station_date ON daily_history (station_id, obs_date);
        """
    )
    cols = {row[1] for row in conn.execute("PRAGMA table_info(daily_history)").fetchall()}
    if "origin" not in cols:
        conn.execute("ALTER TABLE daily_history ADD COLUMN origin TEXT NOT NULL DEFAULT 'live'")
    conn.commit()
    return conn


def cleanup_invalid_db_rows(conn: sqlite3.Connection) -> None:
    now = datetime.now(timezone.utc)
    del_m = conn.execute("DELETE FROM measurements WHERE snow_depth_cm < 0 OR snow_depth_cm > 700").rowcount
    del_h = conn.execute("DELETE FROM daily_history WHERE snow_depth_cm < 0 OR snow_depth_cm > 700").rowcount
    fix_n = conn.execute(
        """
        UPDATE measurements
        SET new_24h_cm = NULL
        WHERE new_24h_cm IS NOT NULL AND (
            new_24h_cm < -150
            OR new_24h_cm > 150
            OR new_24h_cm > snow_depth_cm + 5
            OR (snow_depth_cm < 1 AND new_24h_cm > 0)
        )
        """
    ).rowcount

    cutoff_14d = (now - timedelta(days=14)).strftime("%Y-%m-%d")
    del_proxy_recent = conn.execute(
        """
        DELETE FROM daily_history
        WHERE obs_date >= ?
          AND (
            origin = 'proxy_archive'
            OR (
              (
                station_id LIKE 'lwd-%'
                OR station_id LIKE 'slf-%'
                OR station_id LIKE 'hydrotirol-%'
                OR station_id LIKE 'arso-%'
                OR station_id LIKE 'aineva-%'
              )
              AND NOT EXISTS (
                SELECT 1 FROM measurements m
                WHERE m.station_id = daily_history.station_id
                  AND substr(m.measured_at, 1, 10) = daily_history.obs_date
              )
            )
          )
        """,
        (cutoff_14d,),
    ).rowcount

    del_zug = 0
    if now.month in (11, 12, 1, 2, 3, 4, 5):
        cutoff_7d = (now - timedelta(days=7)).strftime("%Y-%m-%d")
        del_zug += conn.execute(
            "DELETE FROM measurements WHERE station_id = 'dwd-10961' AND substr(measured_at, 1, 10) >= ? AND snow_depth_cm <= 20",
            (cutoff_7d,),
        ).rowcount
        del_zug += conn.execute(
            "DELETE FROM daily_history WHERE station_id = 'dwd-10961' AND obs_date >= ? AND origin = 'live' AND snow_depth_cm <= 20",
            (cutoff_7d,),
        ).rowcount

    reg_updates = []
    for sid, reg, country, lat, lng in conn.execute("SELECT station_id, region, country, lat, lng FROM stations").fetchall():
        clean_reg = normalize_region(reg, country, float(lat), float(lng))
        if clean_reg != reg:
            reg_updates.append((clean_reg, sid))
    if reg_updates:
        conn.executemany("UPDATE stations SET region = ? WHERE station_id = ?", reg_updates)

    conn.commit()
    if del_m or del_h or fix_n or del_proxy_recent or del_zug or reg_updates:
        log.info(
            "Database-opschoning: %d metingen, %d archiefwaarden, %d 24u-waarden, %d proxy-rijen, %d Zugspitze-correcties, %d regio's genormaliseerd",
            del_m, del_h, fix_n, del_proxy_recent, del_zug, len(reg_updates),
        )


def store_observations(conn: sqlite3.Connection, observations: List[SnowObservation]) -> int:
    stored = 0
    skipped_jump = 0
    for obs in observations:
        if not (0 <= obs.snow_depth_cm <= 700):
            skipped_jump += 1
            continue
        if not (-90 <= obs.lat <= 90 and -180 <= obs.lng <= 180):
            continue

        is_trusted_daily = obs.station_id.startswith(("dwd-", "meteoswiss-", "ehyd-"))
        max_jump = 250.0 if is_trusted_daily else 180.0
        prev = conn.execute(
            "SELECT snow_depth_cm FROM measurements WHERE station_id = ? ORDER BY measured_at DESC LIMIT 1",
            (obs.station_id,),
        ).fetchone()
        if prev is not None and abs(obs.snow_depth_cm - float(prev[0])) > max_jump:
            skipped_jump += 1
            continue

        clean_new24 = sanitize_reported_new24(obs.new_24h_cm, obs.snow_depth_cm)
        clean_name = format_station_name(obs.name)
        clean_region = normalize_region(obs.region, obs.country, obs.lat, obs.lng)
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
                obs.station_id, clean_name, ski_area, obs.country, clean_region,
                obs.lat, obs.lng, obs.altitude, obs.source, obs.source_url, obs.license,
            ),
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO measurements (station_id, measured_at, snow_depth_cm, new_24h_cm, temp_c)
            VALUES (?, ?, ?, ?, ?)
            """,
            (obs.station_id, ts_iso, round(obs.snow_depth_cm, 1), clean_new24, obs.temp_c),
        )
        conn.execute(
            """
            INSERT INTO daily_history (station_id, obs_date, snow_depth_cm, origin)
            VALUES (?, ?, ?, 'live')
            ON CONFLICT(station_id, obs_date) DO UPDATE SET
                snow_depth_cm = CASE
                    WHEN daily_history.origin = 'live' THEN MAX(daily_history.snow_depth_cm, excluded.snow_depth_cm)
                    ELSE excluded.snow_depth_cm
                END,
                origin = 'live'
            """,
            (obs.station_id, day_iso, round(obs.snow_depth_cm, 1)),
        )
        stored += 1

    conn.commit()
    if skipped_jump:
        log.info("Sprongfilter totaal: %d afwijkende metingen overgeslagen", skipped_jump)
    return stored


def fetch_geosphere_austria() -> List[SnowObservation]:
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
            ts = parse_iso_utc(timestamps[-1]) if timestamps else datetime.now(timezone.utc)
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
                lat = float(meta["lat"])
                lng = float(meta["lon"])
                obs_list.append(
                    SnowObservation(
                        station_id=f"geosphere-{sid_raw}",
                        name=meta.get("name", f"GeoSphere {sid_raw}"),
                        country="Oostenrijk",
                        region=normalize_region(meta.get("state"), "Oostenrijk", lat, lng),
                        lat=lat,
                        lng=lng,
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


def fetch_slf_switzerland() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)
    try:
        st_meta = {s["code"]: s for s in SESSION.get("https://measurement-api.slf.ch/public/api/imis/stations", timeout=HTTP_TIMEOUT).json()}
        for row in SESSION.get("https://measurement-api.slf.ch/public/api/imis/daily-snow", timeout=HTTP_TIMEOUT).json():
            code = row.get("station_code")
            meta = st_meta.get(code)
            hs = safe_float(row.get("HS"))
            if not meta or hs is None:
                continue
            lat = float(meta["lat"])
            lng = float(meta["lon"])
            ts = parse_iso_utc(row.get("measure_date"))
            raw_hn = safe_float(row.get("HN_1D")) if (now - ts).total_seconds() <= 36 * 3600 else None
            obs_list.append(
                SnowObservation(
                    station_id=f"slf-imis-{code.lower()}",
                    name=meta.get("label", code),
                    country="Zwitserland",
                    region=normalize_region(meta.get("canton_code"), "Zwitserland", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=int(round(meta.get("elevation") or 0)),
                    snow_depth_cm=hs,
                    new_24h_cm=sanitize_reported_new24(raw_hn, hs),
                    measured_at=ts,
                    source="WSL/SLF (IMIS / White Risk)",
                    source_url="https://www.slf.ch/en/snow-maps/",
                    license="CC BY 4.0",
                )
            )
    except Exception as exc:
        log.warning("WSL/SLF IMIS fout: %s", exc)

    try:
        sp_meta = {s["code"]: s for s in SESSION.get("https://measurement-api.slf.ch/public/api/study-plot/stations", timeout=HTTP_TIMEOUT).json()}
        sp_rows = SESSION.get("https://measurement-api.slf.ch/public/api/study-plot/measurements", timeout=HTTP_TIMEOUT).json()
        sp_rows.sort(key=lambda r: str(r.get("measure_date") or ""))
        for row in sp_rows:
            code = row.get("station_code")
            meta = sp_meta.get(code)
            hs = safe_float(row.get("HS"))
            if not code or not meta or hs is None:
                continue
            lat = float(meta["lat"])
            lng = float(meta["lon"])
            ts = parse_iso_utc(row.get("measure_date"))
            raw_hn = safe_float(row.get("HN_1D")) if (now - ts).total_seconds() <= 36 * 3600 else None
            obs_list.append(
                SnowObservation(
                    station_id=f"slf-sp-{code.lower()}",
                    name=f"{meta.get('label', code)} (meetveld)",
                    country="Zwitserland",
                    region=normalize_region(meta.get("canton_code"), "Zwitserland", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=int(round(meta.get("elevation") or 0)),
                    snow_depth_cm=hs,
                    new_24h_cm=sanitize_reported_new24(raw_hn, hs),
                    measured_at=ts,
                    source="WSL/SLF (Study Plots / White Risk)",
                    source_url="https://www.slf.ch/en/snow-maps/",
                    license="CC BY 4.0",
                )
            )
    except Exception as exc:
        log.warning("WSL/SLF Study Plots fout: %s", exc)

    log.info("WSL/SLF Zwitserland: %d metingen opgehaald", len(obs_list))
    return obs_list


def fetch_meteoswiss() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    for abbr, name, region, lat, lng, alt in METEOSWISS_STATIONS:
        low = abbr.lower()
        for suffix in ("now", "recent"):
            url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{low}/ogd-smn_{low}_d_{suffix}.csv"
            try:
                resp = SESSION.get(url, timeout=12)
                if resp.status_code != 200:
                    continue
                rows = list(csv.DictReader(io.StringIO(resp.text), delimiter=";"))
                found = False
                for row in reversed(rows[-14:]):
                    cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                    if cm is None:
                        continue
                    obs_list.append(
                        SnowObservation(
                            station_id=f"meteoswiss-{low}",
                            name=name,
                            country="Zwitserland",
                            region=normalize_region(region, "Zwitserland", lat, lng),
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


def fetch_avalanche_report() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    try:
        geojson = SESSION.get("https://static.avalanche.report/weather_stations/stations.geojson", timeout=HTTP_TIMEOUT).json()
        for feat in geojson.get("features", []):
            props = feat.get("properties", {})
            coords = feat.get("geometry", {}).get("coordinates", [])
            hs = safe_float(props.get("HS"))
            if hs is None or len(coords) < 2:
                continue
            lat = float(coords[1])
            lng = float(coords[0])
            code = str(props.get("code") or props.get("name", "")).lower().replace(" ", "-")
            region_code = str(props.get("region", "")).strip()
            operator = str(props.get("operator", "")).strip()
            if region_code.startswith("IT-"):
                country, src, url = "Italië", f"AINEVA / {operator}" if operator else "AINEVA", "https://www.aineva.it"
            elif region_code.startswith("DE-"):
                country, src, url = "Duitsland", "Lawinenwarndienst Bayern", "https://lawinenwarndienst.bayern.de"
            elif region_code.startswith("SI-"):
                country, src, url = "Slovenië", "ARSO Slovenië", "https://meteo.arso.gov.si"
            else:
                country, src, url = "Oostenrijk", f"Lawinenwarndienste ({operator})" if operator else "Lawinenwarndienste (avalanche.report)", "https://avalanche.report"

            clean_region = normalize_region(region_code or operator, country, lat, lng, region_code=region_code)
            ts = parse_iso_utc(props.get("date"))
            obs_list.append(
                SnowObservation(
                    station_id=f"lwd-{code}",
                    name=props.get("name", code),
                    country=country,
                    region=clean_region,
                    lat=lat,
                    lng=lng,
                    altitude=int(round(coords[2] if len(coords) > 2 else (props.get("elevation") or 0))),
                    snow_depth_cm=hs,
                    new_24h_cm=sanitize_reported_new24(safe_float(props.get("HSD24")), hs),
                    temp_c=safe_float(props.get("LT")),
                    measured_at=ts,
                    source=src,
                    source_url=url,
                    license="CC BY 4.0",
                )
            )
        log.info("avalanche.report: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("avalanche.report fout: %s", exc)
    return obs_list


def fetch_arso_slovenia() -> List[SnowObservation]:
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
            obs_list.append(
                SnowObservation(
                    station_id=f"arso-{code}",
                    name=name,
                    country="Slovenië",
                    region=normalize_region(None, "Slovenië", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=int(round(alt)),
                    snow_depth_cm=snow_cm,
                    temp_c=safe_float(met.findtext("t")),
                    measured_at=datetime.now(timezone.utc),
                    source="ARSO Slovenië",
                    source_url="https://meteo.arso.gov.si",
                    license="CC BY 4.0",
                )
            )
        log.info("ARSO Slovenië: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("ARSO Slovenië fout: %s", exc)
    return obs_list


def fetch_aineva_italy() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    try:
        resp = SESSION.get("https://webgis.arpa.piemonte.it/dati_meteo/dati_stazioni_neve.json", timeout=15)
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
                        region="Piemonte",
                        lat=lat,
                        lng=lng,
                        altitude=int(round(safe_float(props.get("quota") or props.get("elevation")) or 0)),
                        snow_depth_cm=hs,
                        new_24h_cm=sanitize_reported_new24(safe_float(props.get("hn") or props.get("HN")), hs),
                        measured_at=datetime.now(timezone.utc),
                        source="AINEVA / ARPA Piemonte",
                        source_url="https://www.aineva.it",
                        license="CC BY 4.0",
                    )
                )
    except Exception as exc:
        log.debug("AINEVA Piemonte fout: %s", exc)
    log.info("AINEVA Italië: %d stations opgehaald", len(obs_list))
    return obs_list


def fetch_hydro_tirol() -> List[SnowObservation]:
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
            for row in csv.DictReader(io.StringIO(text), delimiter=";"):
                row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                cm = safe_float(row_l.get("wert") or row_l.get("schneehoehe") or row_l.get("hs"))
                lat = safe_float(row_l.get("breite") or row_l.get("lat") or row_l.get("y"))
                lng = safe_float(row_l.get("laenge") or row_l.get("lon") or row_l.get("x"))
                if cm is None or lat is None or lng is None:
                    continue
                sid = (row_l.get("hzb") or row_l.get("stationsnummer") or row_l.get("stationsname") or "tirol").lower().replace(" ", "-")
                obs_list.append(
                    SnowObservation(
                        station_id=f"hydrotirol-{sid}",
                        name=row_l.get("stationsname") or row_l.get("name") or sid,
                        country="Oostenrijk",
                        region="Tirol",
                        lat=lat,
                        lng=lng,
                        altitude=int(round(safe_float(row_l.get("seehoehe") or row_l.get("hoehe")) or 0)),
                        snow_depth_cm=cm,
                        measured_at=datetime.now(timezone.utc),
                        source="Hydrographischer Dienst Tirol",
                        source_url="https://hydro.tirol.gv.at/#/Schneeh%C3%B6he",
                        license="CC BY 4.0",
                    )
                )
            if obs_list:
                break
        except Exception:
            continue
    log.info("Hydrographischer Dienst Tirol: %d stations opgehaald", len(obs_list))
    return obs_list


def _fetch_dwd_poi_reading(wmo: str, now: datetime) -> Optional[Tuple[float, Optional[float], datetime]]:
    poi_url = f"https://opendata.dwd.de/weather/weather_reports/poi/{wmo}-BEOB.csv"
    try:
        r = SESSION.get(poi_url, timeout=12)
        if r.status_code != 200:
            return None
        try:
            text = r.content.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = r.content.decode("latin-1", errors="replace")
        lines = [ln for ln in text.splitlines() if ln.strip()]
        if len(lines) < 4:
            return None

        h0_list = [h.strip().lower() for h in lines[0].split(";")]
        h1_list = [h.strip().lower() for h in lines[1].split(";")]
        units = [u.strip().lower() for u in lines[2].split(";")]

        snow_names = {"total_snow_depth", "snow_depth", "schneehöhe", "schneehoehe", "gesamtschneehöhe", "gesamtschneehoehe", "sss"}
        temp_names = {"dry_bulb_temperature_at_2_meter_above_ground", "temperatur_aktuell", "lufttemperatur", "t"}

        snow_idx: Optional[int] = None
        temp_idx: Optional[int] = None
        for idx in range(max(len(h0_list), len(h1_list))):
            h0 = h0_list[idx] if idx < len(h0_list) else ""
            h1 = h1_list[idx] if idx < len(h1_list) else ""
            if snow_idx is None and (h0 in snow_names or h1 in snow_names):
                snow_idx = idx
            if temp_idx is None and (h0 in temp_names or h1 in temp_names):
                temp_idx = idx
        if snow_idx is None:
            return None

        unit_str = units[snow_idx] if snow_idx < len(units) else "cm"
        factor = 100.0 if unit_str == "m" else 1.0

        for data_line in lines[3:33]:
            values = [v.strip() for v in data_line.split(";")]
            if snow_idx >= len(values):
                continue
            raw_snow = safe_float(values[snow_idx])
            if raw_snow is None:
                continue
            snow_cm = round(raw_snow * factor, 1)
            if not (0 <= snow_cm <= 700):
                continue
            measured_at = now
            if len(values) >= 2:
                try:
                    measured_at = datetime.strptime(f"{values[0]} {values[1]}", "%d.%m.%y %H:%M").replace(tzinfo=timezone.utc)
                except ValueError:
                    measured_at = now
            temp_val = safe_float(values[temp_idx]) if temp_idx is not None and temp_idx < len(values) else None
            return (snow_cm, temp_val, measured_at)
    except Exception:
        return None
    return None


def _fetch_dwd_cdc_reading(dwd5: str, now: datetime) -> Optional[Tuple[float, Optional[float], datetime]]:
    recent_url = f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/tageswerte_KL_{dwd5}_akt.zip"
    try:
        zresp = SESSION.get(recent_url, timeout=20)
        if zresp.status_code != 200:
            return None
        with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
            prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_tag_")]
            if not prod_files:
                return None
            with zf.open(prod_files[0]) as f:
                rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"))
        for row in reversed(rows[-10:]):
            row_u = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
            snow_cm = safe_float(row_u.get("SHK_TAG"))
            d_raw = row_u.get("MESS_DATUM", "")
            if snow_cm is None or len(d_raw) != 8 or not (0 <= snow_cm <= 700):
                continue
            try:
                obs_dt = datetime.strptime(d_raw, "%Y%m%d").replace(hour=6, tzinfo=timezone.utc)
            except ValueError:
                continue
            if (now - obs_dt).days > 4:
                continue
            return (snow_cm, safe_float(row_u.get("TMK")), obs_dt)
    except Exception:
        return None
    return None


def fetch_dwd_germany() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)

    for wmo, dwd5, name, region, lat, lng, alt in KEY_DWD_STATIONS:
        poi = _fetch_dwd_poi_reading(wmo, now)
        cdc = _fetch_dwd_cdc_reading(dwd5, now)
        synop_cm: Optional[float] = None

        chosen: Optional[Tuple[float, Optional[float], datetime, str]] = None

        if cdc is not None and poi is not None:
            cdc_cm, cdc_temp, cdc_dt = cdc
            poi_cm, poi_temp, poi_dt = poi
            if cdc_cm >= 30 and poi_cm < cdc_cm * 0.4:
                chosen = (cdc_cm, poi_temp if poi_temp is not None else cdc_temp, cdc_dt, "Deutscher Wetterdienst (DWD CDC)")
            elif wmo == "10961":
                chosen = (cdc_cm, poi_temp if poi_temp is not None else cdc_temp, cdc_dt, "Deutscher Wetterdienst (DWD CDC)")
            else:
                chosen = (poi_cm, poi_temp, poi_dt, "Deutscher Wetterdienst (DWD)")
        elif cdc is not None:
            chosen = (cdc[0], cdc[1], cdc[2], "Deutscher Wetterdienst (DWD CDC)")
        elif poi is not None:
            chosen = (poi[0], poi[1], poi[2], "Deutscher Wetterdienst (DWD)")
        else:
            time.sleep(0.3)
            synop_cm = fetch_single_ogimet_snow_cm(wmo, hours_back=36)
            if synop_cm is not None and 0 <= synop_cm <= 700:
                chosen = (synop_cm, None, now, "Deutscher Wetterdienst (DWD / SYNOP)")

        if wmo == "10961":
            log.info(
                "DWD Zugspitze (10961): POI=%s, CDC=%s, SYNOP=%s -> gekozen=%s",
                poi[0] if poi else None,
                f"{cdc[0]} ({cdc[2].strftime('%Y-%m-%d')})" if cdc else None,
                synop_cm,
                f"{chosen[0]} cm ({chosen[3]})" if chosen else None,
            )

        if chosen is not None:
            obs_list.append(
                SnowObservation(
                    station_id=f"dwd-{wmo}",
                    name=name,
                    country="Duitsland",
                    region=normalize_region(region, "Duitsland", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=chosen[0],
                    temp_c=chosen[1],
                    measured_at=chosen[2],
                    source=chosen[3],
                    source_url="https://opendata.dwd.de",
                    license="CC BY 4.0",
                )
            )

    log.info("DWD Duitsland: %d stations opgehaald", len(obs_list))
    return obs_list


def fetch_meteo_france() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    if not METEOFRANCE_API_KEY:
        log.info("Météo-France Nivôse live: geen METEOFRANCE_API_KEY ingesteld")
        return obs_list
    url = "https://public-api.meteofrance.fr/public/DPObs/v1/station/horaire"
    headers = {"apikey": METEOFRANCE_API_KEY}
    nivose_ids = [
        ("05063400", "Les Écrins (Nivôse)", "Hautes-Alpes", 44.996, 6.298, 2970),
        ("73296401", "Tignes / Grande Parei (Nivôse)", "Savoie", 45.469, 6.906, 2240),
        ("73054400", "Les Arcs / Bellecôte (Nivôse)", "Savoie", 45.495, 6.789, 2992),
        ("73257400", "Val Thorens / Aiguille Rouge (Nivôse)", "Savoie", 45.298, 6.580, 2300),
        ("74056402", "Chamonix / Aiguilles Rouges (Nivôse)", "Haute-Savoie", 45.973, 6.892, 2365),
    ]
    for sid, name, region, lat, lng, alt in nivose_ids:
        try:
            r = SESSION.get(url, params={"id_station": sid, "format": "json"}, headers=headers, timeout=15)
            if r.status_code != 200:
                continue
            rows = r.json()
            if not rows:
                continue
            sss_m = safe_float(rows[-1].get("sss"))
            if sss_m is None:
                continue
            ts = parse_iso_utc(rows[-1].get("validity_time"))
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
                    measured_at=ts,
                    source="Météo-France Nivôse",
                    source_url="https://meteofrance.com",
                    license="Licence Ouverte",
                )
            )
        except Exception:
            continue
    log.info("Météo-France Nivôse: %d stations opgehaald", len(obs_list))
    return obs_list


def fetch_smhi_sweden() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    param_url = "https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8.json"
    try:
        meta = SESSION.get(param_url, timeout=HTTP_TIMEOUT).json()
        stations = [s for s in meta.get("station", []) if s.get("active")]
        for st in stations[:120]:
            key = st.get("key")
            if not key:
                continue
            data_url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/latest-months/data.json"
            try:
                r = SESSION.get(data_url, timeout=10)
                if r.status_code != 200:
                    continue
                vals = r.json().get("value", [])
                if not vals:
                    continue
                last = vals[-1]
                depth_m = safe_float(last.get("value"))
                if depth_m is None:
                    continue
                lat = float(st.get("latitude", 0))
                lng = float(st.get("longitude", 0))
                ts_ms = last.get("date")
                ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc) if ts_ms else datetime.now(timezone.utc)
                obs_list.append(
                    SnowObservation(
                        station_id=f"smhi-{key}",
                        name=st.get("name", f"SMHI {key}"),
                        country="Zweden",
                        region=normalize_region(None, "Zweden", lat, lng),
                        lat=lat,
                        lng=lng,
                        altitude=int(round(st.get("height") or 0)),
                        snow_depth_cm=round(depth_m * 100.0, 1),
                        measured_at=ts,
                        source="SMHI Zweden",
                        source_url="https://opendata.smhi.se",
                        license="CC BY 4.0",
                    )
                )
            except Exception:
                continue
        log.info("SMHI Zweden: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("SMHI fout: %s", exc)
    return obs_list


def fetch_fmi_finland() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(hours=3)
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
        resp = SESSION.get("https://opendata.fmi.fi/wfs", params=params, timeout=HTTP_TIMEOUT)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        ns = {
            "gml": "http://www.opengis.net/gml/3.2",
            "gmlcov": "http://www.opengis.net/gmlcov/1.0",
            "target": "http://xml.fmi.fi/namespace/om/atmosphericfeatures/1.1",
        }
        station_meta: List[Dict[str, Any]] = []
        for fac in root.findall(".//target:Location", ns):
            fmisid_el = fac.find("./gml:identifier", ns)
            name_el = fac.find("./gml:name[@codeSpace='http://xml.fmi.fi/namespace/locationcode/name']", ns)
            region_el = fac.find("./target:region", ns)
            elev_el = fac.find("./target:representativePoint/gml:Point/gml:pos", ns)
            if fmisid_el is None or not fmisid_el.text:
                continue
            alt = 150
            if elev_el is not None and elev_el.text:
                parts = elev_el.text.strip().split()
                if len(parts) >= 3 and safe_float(parts[2]) is not None:
                    alt = int(round(safe_float(parts[2]) or 150))
            station_meta.append({
                "name": name_el.text.strip() if name_el is not None and name_el.text else f"FMI {fmisid_el.text.strip()}",
                "region": region_el.text.strip() if region_el is not None and region_el.text else "Finland",
                "altitude": alt,
            })
        pos_el = root.find(".//gmlcov:positions", ns)
        tuple_el = root.find(".//gml:doubleOrNilReasonTupleList", ns)
        if pos_el is None or tuple_el is None or not pos_el.text or not tuple_el.text:
            return obs_list
        pos_tokens = pos_el.text.strip().split()
        val_tokens = tuple_el.text.strip().split()
        n_points = len(pos_tokens) // 3
        latest_by_coord: Dict[Tuple[float, float], Dict[str, Any]] = {}
        for i in range(n_points):
            lat = safe_float(pos_tokens[i * 3])
            lng = safe_float(pos_tokens[i * 3 + 1])
            ts_unix = safe_float(pos_tokens[i * 3 + 2])
            snow_val = safe_float(val_tokens[i * 2]) if i * 2 < len(val_tokens) else None
            temp_val = safe_float(val_tokens[i * 2 + 1]) if i * 2 + 1 < len(val_tokens) else None
            if lat is None or lng is None or snow_val is None:
                continue
            key = (round(lat, 4), round(lng, 4))
            prev = latest_by_coord.get(key)
            if not prev or (ts_unix or 0) >= prev["ts_unix"]:
                latest_by_coord[key] = {"lat": lat, "lng": lng, "ts_unix": ts_unix or end_dt.timestamp(), "snow": max(0.0, snow_val), "temp": temp_val}
        for idx, ((lat, lng), rec) in enumerate(latest_by_coord.items()):
            m = station_meta[idx] if idx < len(station_meta) else {"name": f"FMI ({lat:.2f}°N, {lng:.2f}°E)", "region": "Finland", "altitude": 150}
            obs_list.append(
                SnowObservation(
                    station_id=f"fmi-{str(lat).replace('.', '')}-{str(lng).replace('.', '')}",
                    name=m["name"],
                    country="Finland",
                    region=normalize_region(m["region"], "Finland", lat, lng),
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


def fetch_ogimet_synop() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)
    wmo_stations = [
        ("11930", "Lomnický štít", "Slowakije", "Hoge Tatra", 49.195, 20.213, 2635),
        ("12650", "Kasprowy Wierch", "Polen", "Tatra", 49.232, 19.982, 1991),
        ("11653", "Sněžka", "Tsjechië", "Reuzengebergte", 50.736, 15.740, 1603),
        ("14008", "Kredarica (Triglav)", "Slovenië", "Julische Alpen", 46.379, 13.849, 2514),
        ("01389", "Finsevatn", "Noorwegen", "Hardangervidda", 60.594, 7.527, 1210),
    ]
    for idx, (wmo, name, country, region, lat, lng, alt) in enumerate(wmo_stations):
        if idx > 0:
            time.sleep(0.3)
        snow_cm = fetch_single_ogimet_snow_cm(wmo, hours_back=12)
        if snow_cm is not None:
            obs_list.append(
                SnowObservation(
                    station_id=f"synop-{wmo}",
                    name=name,
                    country=country,
                    region=normalize_region(region, country, lat, lng),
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
    log.info("OGIMET SYNOP: %d stations opgehaald", len(obs_list))
    return obs_list


def insert_daily_history_batch(conn: sqlite3.Connection, rows: List[Tuple[str, str, float, str]]) -> int:
    if not rows:
        return 0
    conn.executemany(
        """
        INSERT INTO daily_history (station_id, obs_date, snow_depth_cm, origin)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(station_id, obs_date) DO UPDATE SET
            snow_depth_cm = CASE
                WHEN daily_history.origin = 'live' THEN daily_history.snow_depth_cm
                ELSE MAX(daily_history.snow_depth_cm, excluded.snow_depth_cm)
            END,
            origin = CASE
                WHEN daily_history.origin = 'live' THEN 'live'
                WHEN excluded.origin = 'own_archive' THEN 'own_archive'
                ELSE daily_history.origin
            END
        """,
        rows,
    )
    conn.commit()
    return len(rows)


def backfill_geosphere_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    meta_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d/metadata"
    data_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d"
    now = datetime.now(timezone.utc)
    today_str = now.strftime("%Y-%m-%d")
    proxy_cutoff = (now - timedelta(days=14)).strftime("%Y-%m-%d")

    try:
        meta_resp = SESSION.get(meta_url, timeout=HTTP_TIMEOUT)
        meta_resp.raise_for_status()
        meta_json = meta_resp.json()

        param_meta = {p["name"]: p for p in meta_json.get("parameters", []) if "name" in p}
        snow_params: List[str] = [c for c in ("sh", "sh_manu", "schnee", "schneehoehe") if c in param_meta]
        if not snow_params:
            for pname, pinfo in param_meta.items():
                desc = f"{pinfo.get('long_name', '')} {pinfo.get('desc', '')}".lower()
                if "schneeh" in desc and "neu" not in desc:
                    snow_params.append(pname)
        if not snow_params:
            return 0

        klima_stations = meta_json.get("stations", [])
        live_austria = conn.execute(
            "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Oostenrijk'"
        ).fetchall()

        klima_to_live: Dict[str, List[Tuple[str, bool]]] = {}
        for sid, s_lat, s_lng, s_alt in live_austria:
            scored: List[Tuple[float, str, bool]] = []
            for ks in klima_stations:
                kid = str(ks.get("id"))
                k_lat = safe_float(ks.get("lat"))
                k_lng = safe_float(ks.get("lon"))
                k_alt = int(round(safe_float(ks.get("altitude")) or 0))
                if k_lat is None or k_lng is None:
                    continue
                dist = haversine_km(float(s_lat), float(s_lng), k_lat, k_lng)
                alt_diff = abs(int(s_alt) - k_alt)
                is_exact_own = sid == f"geosphere-{kid}" or (sid.startswith("geosphere-") and dist <= 0.5 and alt_diff <= 40)
                if is_exact_own or (dist <= 8.0 and alt_diff <= 350):
                    scored.append((0.0 if is_exact_own else (dist + alt_diff / 250.0), kid, is_exact_own))
            scored.sort(key=lambda x: x[0])
            for _, kid, is_own in scored[:1]:
                klima_to_live.setdefault(kid, []).append((sid, is_own))

        matched_kids = list(klima_to_live.keys())
        for i in range(0, len(matched_kids), 3):
            batch_ids = matched_kids[i : i + 3]
            try:
                resp = SESSION.get(
                    data_url,
                    params={
                        "parameters": ",".join(snow_params),
                        "station_ids": ",".join(batch_ids),
                        "start": "1880-01-01",
                        "end": today_str,
                    },
                    timeout=60,
                )
                if resp.status_code != 200:
                    continue
                payload = resp.json()
                dates = [t[:10] for t in payload.get("timestamps", [])]
                batch_insert: List[Tuple[str, str, float, str]] = []
                for feat in payload.get("features", []):
                    props = feat.get("properties", {})
                    target_entries = klima_to_live.get(str(props.get("station")), [])
                    if not target_entries:
                        continue
                    f_params = props.get("parameters", {})
                    day_best: Dict[str, float] = {}
                    for pname in snow_params:
                        p_obj = f_params.get(pname, {})
                        factor = 100.0 if str(p_obj.get("unit", "cm")).strip().lower() == "m" else 1.0
                        for d_str, v in zip(dates, p_obj.get("data", [])):
                            cm = safe_float(v)
                            if cm is None:
                                continue
                            cm_val = round(cm * factor, 1)
                            if 0 <= cm_val <= 700 and (d_str not in day_best or cm_val > day_best[d_str]):
                                day_best[d_str] = cm_val
                    for target_sid, is_own in target_entries:
                        origin = "own_archive" if is_own else "proxy_archive"
                        for d_str, cm_val in day_best.items():
                            if not is_own and d_str >= proxy_cutoff:
                                continue
                            batch_insert.append((target_sid, d_str, cm_val, origin))
                total_rows += insert_daily_history_batch(conn, batch_insert)
                time.sleep(0.1)
            except Exception:
                continue
    except Exception as exc:
        log.warning("GeoSphere archief-backfill fout: %s", exc)

    log.info("GeoSphere Austria archief-backfill (1880+): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_dwd_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    hist_index_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/"
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_de = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Duitsland'"
    ).fetchall()
    try:
        idx_resp = SESSION.get(hist_index_url, timeout=HTTP_TIMEOUT)
        idx_resp.raise_for_status()
        idx_html = idx_resp.text
        for wmo, dwd5, _, _, lat, lng, alt in KEY_DWD_STATIONS:
            sid = f"dwd-{wmo}"
            match = re.search(rf'href="(tageswerte_KL_{dwd5}_[^"]+_hist\.zip)"', idx_html)
            if not match:
                continue
            zresp = SESSION.get(hist_index_url + match.group(1), timeout=35)
            if zresp.status_code != 200:
                continue
            target_entries: Dict[str, bool] = {sid: True}
            for l_sid, l_lat, l_lng, l_alt in live_de:
                if l_sid != sid and haversine_km(lat, lng, float(l_lat), float(l_lng)) <= 6.0 and abs(int(l_alt) - alt) <= 500:
                    target_entries[l_sid] = False
            batch: List[Tuple[str, str, float, str]] = []
            with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_tag_")]
                if not prod_files:
                    continue
                with zf.open(prod_files[0]) as f:
                    for row in csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"):
                        row_u = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
                        d_raw = row_u.get("MESS_DATUM", "")
                        cm = safe_float(row_u.get("SHK_TAG"))
                        if len(d_raw) == 8 and cm is not None and 0 <= cm <= 700:
                            iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                            cm_r = round(cm, 1)
                            for t_sid, is_own in target_entries.items():
                                if not is_own and iso_d >= proxy_cutoff:
                                    continue
                                batch.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
            total_rows += insert_daily_history_batch(conn, batch)
        log.info("DWD CDC archief-backfill: %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("DWD archief-backfill fout: %s", exc)
    return total_rows


def backfill_meteoswiss_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_ch = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Zwitserland'"
    ).fetchall()
    for abbr, _, _, lat, lng, alt in METEOSWISS_STATIONS:
        low = abbr.lower()
        sid = f"meteoswiss-{low}"
        hist_url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{low}/ogd-smn_{low}_d_historical.csv"
        try:
            resp = SESSION.get(hist_url, timeout=20)
            if resp.status_code != 200:
                continue
            target_entries: Dict[str, bool] = {sid: True}
            for l_sid, l_lat, l_lng, l_alt in live_ch:
                if l_sid != sid and haversine_km(lat, lng, float(l_lat), float(l_lng)) <= 4.0 and abs(int(l_alt) - alt) <= 250:
                    target_entries[l_sid] = False
            batch: List[Tuple[str, str, float, str]] = []
            for row in csv.DictReader(io.StringIO(resp.text), delimiter=";"):
                cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                ts_str = (row.get("reference_timestamp") or "").strip()
                if cm is None or not (0 <= cm <= 700) or not ts_str:
                    continue
                try:
                    dt = datetime.strptime(ts_str.split()[0], "%d.%m.%Y")
                    iso_d = dt.strftime("%Y-%m-%d")
                    cm_r = round(cm, 1)
                    for t_sid, is_own in target_entries.items():
                        if not is_own and iso_d >= proxy_cutoff:
                            continue
                        batch.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
                except ValueError:
                    continue
            total_rows += insert_daily_history_batch(conn, batch)
        except Exception:
            continue
    log.info("MeteoSwiss archief-backfill (incl. SLF-koppeling): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_smhi_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    for (sid,) in conn.execute("SELECT station_id FROM stations WHERE station_id LIKE 'smhi-%'").fetchall()[:40]:
        key = sid.replace("smhi-", "")
        url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/corrected-archive/data.csv"
        try:
            resp = SESSION.get(url, timeout=20)
            if resp.status_code != 200:
                continue
            batch: List[Tuple[str, str, float, str]] = []
            for line in resp.text.splitlines():
                if not re.match(r"^\d{4}-\d{2}-\d{2};", line):
                    continue
                parts = line.split(";")
                depth_m = safe_float(parts[2]) if len(parts) >= 3 else None
                if depth_m is not None and 0 <= depth_m <= 7.0:
                    batch.append((sid, parts[0], round(depth_m * 100.0, 1), "own_archive"))
            total_rows += insert_daily_history_batch(conn, batch)
        except Exception:
            continue
    log.info("SMHI archief-backfill: %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_meteo_france_nivose(conn: sqlite3.Connection) -> int:
    total_rows = 0
    try:
        meta = SESSION.get("https://www.data.gouv.fr/api/1/datasets/archive-reseau-nivo-meteorologique/", timeout=HTTP_TIMEOUT).json()
        resources = [
            r for r in meta.get("resources", [])
            if str(r.get("title", "")).startswith("nivo_") and str(r.get("url", "")).endswith(".csv.gz")
        ]
        for res in resources[:6]:
            try:
                r = SESSION.get(res["url"], timeout=45)
                if r.status_code != 200:
                    continue
                text = gzip.decompress(r.content).decode("utf-8", errors="replace")
                batch: List[Tuple[str, str, float, str]] = []
                for row in csv.DictReader(io.StringIO(text), delimiter=";"):
                    sid_raw = (row.get("numer_sta") or "").strip()
                    d_raw = (row.get("date") or "").strip()
                    hs_m = safe_float(row.get("ht_neige"))
                    if not sid_raw or len(d_raw) < 8 or hs_m is None or not (0 <= hs_m <= 7.0):
                        continue
                    batch.append((f"mf-{sid_raw}", f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}", round(hs_m * 100.0, 1), "own_archive"))
                total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue
        log.info("Météo-France archief-backfill: %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("Météo-France archief fout: %s", exc)
    return total_rows


def lookup_week_snow_cm(by_date: Dict[str, int], year: int, month: int, day: int) -> Optional[int]:
    try:
        base_dt = datetime(year, month, day)
    except ValueError:
        return None
    for offset in (0, -1, 1, -2, 2):
        val = by_date.get((base_dt + timedelta(days=offset)).strftime("%Y-%m-%d"))
        if val is not None:
            return val
    return None


def compute_delta_cm(
    conn: sqlite3.Connection,
    station_id: str,
    latest_ts: datetime,
    latest_cm: float,
    hours: int,
) -> Tuple[int, int, Optional[float]]:
    target = (latest_ts - timedelta(hours=hours)).isoformat()
    min_ts = (latest_ts - timedelta(hours=hours + 18)).isoformat()
    row = conn.execute(
        """
        SELECT snow_depth_cm FROM measurements
        WHERE station_id = ? AND measured_at <= ? AND measured_at >= ?
        ORDER BY measured_at DESC LIMIT 1
        """,
        (station_id, target, min_ts),
    ).fetchone()

    prev_cm: Optional[float] = float(row[0]) if row is not None else None

    if prev_cm is None:
        days_back = max(1, round(hours / 24))
        target_day = (latest_ts - timedelta(days=days_back)).strftime("%Y-%m-%d")
        hist_row = conn.execute(
            """
            SELECT snow_depth_cm FROM daily_history
            WHERE station_id = ?
              AND obs_date = ?
              AND origin IN ('live', 'own_archive')
            LIMIT 1
            """,
            (station_id, target_day),
        ).fetchone()
        if hist_row is not None:
            prev_cm = float(hist_row[0])

    if prev_cm is None:
        return 0, 0, None

    diff = round(latest_cm - prev_cm)
    max_abs = 150 if hours <= 24 else (200 if hours <= 48 else 250)
    if abs(diff) > max_abs:
        return 0, 0, prev_cm
    return (max(0, diff), min(0, diff), prev_cm)


def compute_7d_trend(conn: sqlite3.Connection, station_id: str, latest_ts: datetime, latest_cm: float) -> List[Optional[int]]:
    trend: List[Optional[int]] = []
    for days_ago in range(6, 0, -1):
        day_str = (latest_ts - timedelta(days=days_ago)).strftime("%Y-%m-%d")
        row = conn.execute(
            """
            SELECT snow_depth_cm FROM daily_history
            WHERE station_id = ?
              AND obs_date = ?
              AND origin IN ('live', 'own_archive')
            """,
            (station_id, day_str),
        ).fetchone()
        trend.append(int(round(row[0])) if row else None)
    trend.append(int(round(latest_cm)))
    return trend


def compute_recent_series(
    conn: sqlite3.Connection,
    station_id: str,
    latest_ts: datetime,
    latest_cm: float,
    days: int = 7,
    max_points: int = 168,
) -> List[Dict[str, Any]]:
    """Geeft recente metingen (tot 7 dagen terug) met UTC-tijdstip en sneeuwhoogte."""
    cutoff = (latest_ts - timedelta(days=days)).isoformat()
    rows = conn.execute(
        """
        SELECT measured_at, snow_depth_cm
        FROM measurements
        WHERE station_id = ? AND measured_at >= ? AND measured_at <= ?
        ORDER BY measured_at ASC
        """,
        (station_id, cutoff, latest_ts.isoformat()),
    ).fetchall()

    points: List[Dict[str, Any]] = []
    for ts_str, depth_val in rows:
        cm = round(float(depth_val), 1)
        if 0 <= cm <= 700:
            points.append({"ts": ts_str, "cm": cm})

    latest_iso = latest_ts.astimezone(timezone.utc).isoformat()
    if not points or points[-1]["ts"] != latest_iso:
        points.append({"ts": latest_iso, "cm": round(float(latest_cm), 1)})

    if len(points) > max_points:
        step = len(points) / max_points
        sampled = [points[int(i * step)] for i in range(max_points - 1)]
        sampled.append(points[-1])
        return sampled
    return points


def export_station_history(conn: sqlite3.Connection, station_id: str) -> Dict[str, Any]:
    rows = conn.execute(
        "SELECT obs_date, snow_depth_cm FROM daily_history WHERE station_id = ? ORDER BY obs_date ASC",
        (station_id,),
    ).fetchall()
    now = datetime.now(timezone.utc)
    current_winter_start = now.year if now.month >= 10 else now.year - 1
    if not rows:
        return {
            "startYear": current_winter_start,
            "missing": [],
            "partial": [],
            "winterCount": 0,
            "completeWinterCount": 0,
            "partialWinterCount": 0,
        }

    by_date = {r[0]: int(round(r[1])) for r in rows}
    first_year = int(rows[0][0][:4])
    winters_payload = []
    missing_years: List[int] = []
    partial_meta: List[Dict[str, Any]] = []
    complete_winter_count = 0
    partial_winter_count = 0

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
            winters_payload.append({"year": y, "label": label, "shortLabel": short_label, "status": "missing", "missingInfo": "Geen data beschikbaar", "data": None, "peak": 0, "peakDate": "-"})
        else:
            status = "complete" if winter_core_points >= 30 else "partial"
            if status == "complete":
                complete_winter_count += 1
            else:
                partial_winter_count += 1
            peak = max(v for v in series if v is not None)
            peak_idx = series.index(peak)
            missing_info = None if status == "complete" else f"{35 - winter_core_points} winterweken ontbreken"
            if status == "partial":
                partial_meta.append({"year": y, "label": missing_info, "gap": [0, 0]})
            winters_payload.append({"year": y, "label": label, "shortLabel": short_label, "status": status, "missingInfo": missing_info, "data": series, "peak": peak, "peakDate": SEASON_LABELS[peak_idx]})

    current_series = [
        lookup_week_snow_cm(by_date, current_winter_start if m >= 10 else current_winter_start + 1, m, d)
        for m, d in SEASON_WEEK_DATES
    ]
    median_series = []
    for i in range(len(SEASON_WEEK_DATES)):
        vals = sorted(w["data"][i] for w in winters_payload if w["data"] and w["data"][i] is not None)
        if not vals:
            median_series.append(0)
        else:
            mid = len(vals) // 2
            median_series.append(vals[mid] if len(vals) % 2 else round((vals[mid - 1] + vals[mid]) / 2))

    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    (HISTORY_DIR / f"{station_id}.json").write_text(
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
        "winterCount": complete_winter_count + partial_winter_count,
        "completeWinterCount": complete_winter_count,
        "partialWinterCount": partial_winter_count,
    }


def export_current_json(conn: sqlite3.Connection) -> None:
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
        sid, name, ski_area, country, region, lat, lng, alt, source, source_url, lic, measured_at_str, depth_cm, new_24h_reported, temp_c = r
        ts = parse_iso_utc(measured_at_str)
        calc_new24, melt24, prev_24h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 24)
        calc_new48, _, prev_48h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 48)
        calc_new72, _, prev_72h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 72)

        valid_reported = sanitize_reported_new24(new_24h_reported, depth_cm, prev_24h_cm)
        if depth_cm < 1.0:
            new24, new48, new72 = 0, 0, 0
        else:
            new24 = max(0, int(round(valid_reported)) if valid_reported is not None else calc_new24)
            raw_48 = max(0, calc_new48) if prev_48h_cm is not None else new24
            new48 = max(new24, raw_48)
            raw_72 = max(0, calc_new72) if prev_72h_cm is not None else new48
            new72 = max(new48, raw_72)

        trend7d = compute_7d_trend(conn, sid, ts, depth_cm)
        recent_series = compute_recent_series(conn, sid, ts, depth_cm, days=7, max_points=168)

        tmax_row = conn.execute(
            "SELECT MAX(temp_c) FROM measurements WHERE station_id = ? AND measured_at >= ?",
            (sid, (ts - timedelta(hours=24)).isoformat()),
        ).fetchone()
        temp_24h_max = round(float(tmax_row[0]), 1) if tmax_row and tmax_row[0] is not None else (round(float(temp_c), 1) if temp_c is not None else -1.0)

        rec_row = conn.execute("SELECT snow_depth_cm, obs_date FROM daily_history WHERE station_id = ? ORDER BY snow_depth_cm DESC LIMIT 1", (sid,)).fetchone()
        hist_meta = export_station_history(conn, sid)
        winter_count = int(hist_meta.get("winterCount", 0))
        if winter_count > 0:
            stations_with_winters += 1

        clean_name = format_station_name(name)
        clean_region = normalize_region(region, country, float(lat), float(lng))
        valley_town = match_valley_town(float(lat), float(lng))
        melt_active = melt24 <= -2 and temp_24h_max >= 1.0

        source_label = f"{source} ({lic})" if lic else source
        source_counts[source_label] = source_counts.get(source_label, 0) + 1
        stations_out.append(
            {
                "id": sid,
                "name": clean_name,
                "skiArea": format_station_name(ski_area) if ski_area else None,
                "valleyTown": valley_town,
                "country": country,
                "flag": COUNTRY_FLAGS.get(country, "🏔️"),
                "region": clean_region,
                "source": source_label,
                "sourceUrl": source_url,
                "measuredAt": measured_at_str,
                "lat": round(float(lat), 5),
                "lng": round(float(lng), 5),
                "altitude": int(alt),
                "snowDepth": int(round(depth_cm)),
                "new24h": new24,
                "new48h": new48,
                "new72h": new72,
                "temp24hMax": temp_24h_max,
                "melt24h": melt24,
                "meltActive": melt_active,
                "hasHistory": winter_count > 0,
                "recordCm": int(round(rec_row[0])) if rec_row else int(round(depth_cm)),
                "recordDate": rec_row[1] if rec_row else ts.strftime("%Y-%m-%d"),
                "trend7d": trend7d,
                "recentSeries": recent_series,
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
    log.info("Export voltooid: %s (%d stations, %d met archiefwinters)", out_file, len(stations_out), stations_with_winters)


def run_pipeline(backfill_history: bool = False, ehyd_dir: Optional[Path] = None) -> None:
    conn = init_db(DB_PATH)
    cleanup_invalid_db_rows(conn)

    all_obs: List[SnowObservation] = []
    for fn in (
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
    ):
        all_obs.extend(fn())

    stored = store_observations(conn, all_obs)
    log.info("Totaal %d geldige actuele metingen opgeslagen in %s", stored, DB_PATH)

    if backfill_history or ehyd_dir:
        backfill_geosphere_history(conn)
        backfill_dwd_history(conn)
        backfill_meteoswiss_history(conn)
        backfill_smhi_history(conn)
        backfill_meteo_france_nivose(conn)

    export_current_json(conn)
    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="snowdata.nl sneeuwdata-pipeline")
    parser.add_argument("--backfill-history", action="store_true")
    parser.add_argument("--ehyd-dir", type=Path, default=None)
    args = parser.parse_args()
    run_pipeline(backfill_history=args.backfill_history, ehyd_dir=args.ehyd_dir)
