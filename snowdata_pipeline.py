#!/usr/bin/env python3
"""
snowdata.nl — Officiële Europese Sneeuwdata Pipeline (v3.4)
============================================================
Haalt actuele sneeuwhoogtes, 24/48/72u-verschillen, temperaturen en
diepe historische dagreeksen op bij officiële Europese open-data bronnen:
  - GeoSphere Austria (TAWES 10-min + KLIMA-v2-1d vanaf 1880)
  - WSL/SLF Zwitserland (IMIS + Study Plots)
  - MeteoSwiss (OGD SMN + OGD NIME handmatige sneeuwstations + archief vanaf 1864)
  - avalanche.report / ALBINA / EAWS (LWD Tirol, Südtirol, Trentino, Bayern, AINEVA)
  - ARPA Lombardia Italië (dati.lombardia.it Socrata API, CC BY 4.0)
  - Wetter Südtirol / Bolzano & Meteotrentino Italië (open data)
  - ARSO Slovenië (automatische sneeuwstations XML)
  - DWD Duitsland (alle actieve bergstations >=550m via CDC recent + POI + SYNOP + CDC historical)
  - Météo-France (nivo_{jaar} met 8-cijferig NUM_POSTE + gestreamde QUOT autres-parametres vanaf 1950)
  - SMHI Zweden (MetObs API parameter 8 + volledig archief voor alle actieve stations)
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
import sys
import threading
import time
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
    force=True,
)
log = logging.getLogger("snowdata.nl")

OUT_DIR = Path(os.getenv("SNOWDATA_OUT_DIR", "data"))
HISTORY_DIR = OUT_DIR / "history"
DB_PATH = Path(os.getenv("SNOWDATA_DB_PATH", "snowdata.db"))
METEOFRANCE_API_KEY = os.getenv("METEOFRANCE_API_KEY", "").strip()

HTTP_TIMEOUT = 25
USER_AGENT = "snowdata.nl/3.4 (+https://snowdata.nl)"
_THREAD_LOCAL = threading.local()


def get_session() -> requests.Session:
    """Geeft een thread-safe requests.Session per worker-thread."""
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update({"User-Agent": USER_AGENT})
        _THREAD_LOCAL.session = sess
    return sess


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
    "arpa": "ARPA",
    "smhi": "SMHI",
    "fmi": "FMI",
    "ehyd": "eHYD",
}

SMALL_WORDS_NL = {
    "van", "de", "der", "den", "ten", "ter", "am", "an", "auf", "bei",
    "im", "in", "und", "sur", "les", "la", "du", "des", "di", "del", "della",
}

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

FR_DEPT_MAP = {
    "04": "Alpes-de-Haute-Provence",
    "05": "Hautes-Alpes",
    "06": "Alpes-Maritimes",
    "09": "Ariège",
    "15": "Massif Central",
    "20": "Corsica",
    "25": "Jura",
    "26": "Drôme",
    "31": "Haute-Garonne",
    "38": "Isère",
    "39": "Jura",
    "42": "Massif Central",
    "43": "Massif Central",
    "48": "Massif Central",
    "63": "Massif Central",
    "64": "Pyrénées-Atlantiques",
    "65": "Hautes-Pyrénées",
    "66": "Pyrénées-Orientales",
    "68": "Vogezen",
    "73": "Savoie",
    "74": "Haute-Savoie",
    "88": "Vogezen",
}

FR_MOUNTAIN_DEPTS = ("04", "05", "06", "09", "15", "25", "31", "38", "39", "63", "64", "65", "66", "68", "73", "74", "88")

FR_KNOWN_STATIONS: Dict[str, Tuple[str, str, float, float, int]] = {
    "05063400": ("Les Écrins", "Hautes-Alpes", 44.996, 6.298, 2970),
    "05079400": ("Orcières / Les Marches", "Hautes-Alpes", 44.696, 6.326, 2295),
    "05023400": ("Galibier", "Hautes-Alpes", 45.056, 6.404, 2556),
    "05101400": ("Col Agnel", "Hautes-Alpes", 44.687, 6.976, 2630),
    "04020400": ("Restefond", "Alpes-de-Haute-Provence", 44.337, 6.803, 2550),
    "06150400": ("Millefonts", "Alpes-Maritimes", 44.122, 7.196, 2430),
    "38191401": ("Aigleton (Belledonne)", "Isère", 45.236, 6.026, 2240),
    "38253400": ("La Meije", "Isère", 45.025, 6.246, 3100),
    "38185400": ("Le Gua (Vercors)", "Isère", 45.016, 5.588, 1600),
    "73296401": ("Grande Parei (Tignes / Beaufortain)", "Savoie", 45.469, 6.906, 2240),
    "73054400": ("Bellecôte (La Plagne / Les Arcs)", "Savoie", 45.495, 6.789, 2992),
    "73257400": ("Val Thorens / Aiguille Rouge", "Savoie", 45.298, 6.580, 2300),
    "73047400": ("Bonneval-sur-Arc", "Savoie", 45.374, 7.051, 2742),
    "73304400": ("Chevril / Val d'Isère", "Savoie", 45.451, 6.977, 2560),
    "73150400": ("Allues / Courchevel", "Savoie", 45.394, 6.634, 2040),
    "74056402": ("Aiguilles Rouges (Chamonix)", "Haute-Savoie", 45.973, 6.892, 2365),
    "74080400": ("Allant / Aravis", "Haute-Savoie", 45.887, 6.462, 1630),
    "74191406": ("Avoriaz", "Haute-Savoie", 46.191, 6.774, 1768),
    "74191400": ("Avoriaz / Morzine", "Haute-Savoie", 46.191, 6.774, 1800),
    "09139400": ("Port d'Aula", "Ariège", 42.762, 1.116, 2140),
    "09142400": ("Hospitalet-près-l'Andorre", "Ariège", 42.587, 1.797, 2293),
    "31042400": ("Maupas (Luchon)", "Haute-Garonne", 42.717, 0.562, 2430),
    "64035400": ("Soum Couy", "Pyrénées-Atlantiques", 42.961, -0.729, 2150),
    "65138400": ("Lac d'Ardiden", "Hautes-Pyrénées", 42.863, -0.068, 2445),
    "66045400": ("Canigou", "Pyrénées-Orientales", 42.533, 2.456, 2150),
    "07497": ("Bourg-Saint-Maurice", "Savoie", 45.613, 6.763, 865),
    "07591": ("Embrun", "Hautes-Alpes", 44.566, 6.502, 871),
    "07577": ("Montélimar", "Drôme", 44.581, 4.733, 73),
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
    ("Morzine", 46.180, 6.709, 10.0),
    ("Bourg-Saint-Maurice", 45.613, 6.763, 10.0),
    ("Cortina d'Ampezzo", 46.535, 11.870, 14.0),
    ("Livigno", 46.538, 10.135, 10.0),
    ("Bormio", 46.468, 10.372, 10.0),
    ("Madonna di Campiglio", 46.230, 10.826, 10.0),
    ("Sulden", 46.516, 10.594, 10.0),
    ("Garmisch-Partenkirchen", 47.421, 10.985, 12.0),
    ("Oberstdorf", 47.399, 10.276, 10.0),
    ("Bohinjska Bistrica", 46.263, 13.838, 12.0),
    ("Bovec", 46.338, 13.552, 10.0),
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
    ("Passo Tonale / Ponte di Legno", 46.258, 10.581, 10.0),
    ("Madesimo", 46.427, 9.355, 10.0),
    ("Madonna di Campiglio", 46.230, 10.826, 11.0),
    ("Sulden am Ortler", 46.516, 10.594, 10.0),
    ("Garmisch-Classic / Zugspitze", 47.421, 10.985, 14.0),
    ("Oberstdorf-Kleinwalsertal (Nebelhorn)", 47.409, 10.279, 12.0),
    ("Berchtesgaden / Reiteralpe", 47.635, 12.838, 14.0),
    ("Spitzingsee-Tegernsee / Wendelstein", 47.665, 11.886, 12.0),
    ("Liftverbund Feldberg", 47.874, 8.004, 8.0),
    ("Skiliftkarussell Winterberg", 51.186, 8.514, 8.0),
    ("Vogel / Bohinj", 46.263, 13.838, 10.0),
    ("Kanin – Sella Nevea", 46.360, 13.450, 10.0),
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

METEOSWISS_FALLBACK_STATIONS = [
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

DWD_BUNDESLAENDER = (
    "Baden-Württemberg",
    "Bayern",
    "Berlin",
    "Brandenburg",
    "Bremen",
    "Hamburg",
    "Hessen",
    "Mecklenburg-Vorpommern",
    "Niedersachsen",
    "Nordrhein-Westfalen",
    "Rheinland-Pfalz",
    "Saarland",
    "Sachsen-Anhalt",
    "Sachsen",
    "Schleswig-Holstein",
    "Thüringen",
)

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
    new_48h_cm: Optional[float] = None
    new_72h_cm: Optional[float] = None
    temp_c: Optional[float] = None


def safe_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    s = str(val).strip().replace(",", ".")
    if not s or s.lower() in {"nan", "none", "null", "mq", "-", "--", "---", "-777", "-999", "-999.0", "-999.00", "///"}:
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
    s = str(ts_raw).strip()
    for pattern, fmt in (
        (r"^\d{14}$", "%Y%m%d%H%M%S"),
        (r"^\d{12}$", "%Y%m%d%H%M"),
        (r"^\d{10}$", "%Y%m%d%H"),
        (r"^\d{8}$", "%Y%m%d"),
        (r"^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}$", "%d.%m.%Y %H:%M"),
        (r"^\d{2}\.\d{2}\.\d{4}$", "%d.%m.%Y"),
        (r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$", "%d/%m/%Y %H:%M:%S"),
        (r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$", "%d/%m/%Y %H:%M"),
        (r"^\d{2}/\d{2}/\d{4}$", "%d/%m/%Y"),
    ):
        if re.match(pattern, s):
            try:
                dt = datetime.strptime(s, fmt)
                if fmt in ("%Y%m%d", "%d/%m/%Y", "%d.%m.%Y"):
                    dt = dt.replace(hour=6)
                return dt.replace(tzinfo=timezone.utc)
            except ValueError:
                pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def decode_maybe_gzip(raw: bytes) -> str:
    data = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("latin-1", errors="replace")


def format_station_name(raw_name: str) -> str:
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
        if low == "uri":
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
        if "thüring" in low or "thuering" in low:
            return "Thüringen"
        if "hessen" in low:
            return "Hessen"
        if "rheinland" in low:
            return "Rijnland-Palts"
        if "niedersachsen" in low:
            return "Nedersaksen"
        if raw and raw.lower() != "duitsland":
            return format_station_name(raw)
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
        if code_u.startswith("IT-25") or any(k in low for k in ("lombard", "sondrio", "brescia", "bergamo", "como", "lecco")):
            return "Lombardije"
        if code_u.startswith("IT-34") or any(k in low for k in ("veneto", "arabba", "belluno")):
            return "Veneto"
        if code_u.startswith("IT-36") or "friuli" in low or "fvg" in low:
            return "Friuli-Venezia Giulia"
        if code_u.startswith("IT-32"):
            return "Zuid-Tirol" if lat >= 46.45 else "Trentino"
        if lng < 8.4:
            return "Valle d'Aosta" if lat >= 45.55 else "Piemonte"
        if lng < 10.55:
            return "Lombardije"
        if lng < 12.15:
            return "Zuid-Tirol" if lat >= 46.45 else "Trentino"
        return "Veneto" if lng < 12.55 else "Friuli-Venezia Giulia"

    if country == "Frankrijk":
        dept2 = raw[:2].zfill(2) if raw and raw[:2].isdigit() else (raw.zfill(2) if raw.isdigit() and len(raw) == 1 else "")
        if dept2 in FR_DEPT_MAP:
            return FR_DEPT_MAP[dept2]
        if "haute-savoie" in low:
            return "Haute-Savoie"
        if "savoie" in low:
            return "Savoie"
        if "isère" in low or "isere" in low:
            return "Isère"
        if "hautes-alpes" in low:
            return "Hautes-Alpes"
        if "haute-provence" in low:
            return "Alpes-de-Haute-Provence"
        if "alpes-maritimes" in low:
            return "Alpes-Maritimes"
        if "hautes-pyr" in low:
            return "Hautes-Pyrénées"
        if "pyrénées-atlantiques" in low or "pyrenees-atlantiques" in low:
            return "Pyrénées-Atlantiques"
        if "pyrénées-orientales" in low or "pyrenees-orientales" in low:
            return "Pyrénées-Orientales"
        if "ariège" in low or "ariege" in low:
            return "Ariège"
        if "haute-garonne" in low:
            return "Haute-Garonne"
        if any(k in low for k in ("vogezen", "vosges", "haut-rhin")):
            return "Vogezen"
        if "jura" in low or "doubs" in low:
            return "Jura"
        if any(k in low for k in ("corse", "corsica")):
            return "Corsica"
        if any(k in low for k in ("cantal", "puy-de-d", "massif central", "lozère", "lozere")):
            return "Massif Central"
        if raw and not raw.isdigit() and raw.lower() != "frankrijk":
            return format_station_name(raw)
        if lat < 43.4 and lng < 3.5:
            return "Pyreneeën"
        if lat < 43.0 and lng > 8.0:
            return "Corsica"
        if lat >= 47.6 and lng >= 6.5:
            return "Vogezen"
        if lat >= 46.3 and lng >= 5.5:
            return "Jura"
        if lat >= 45.75 and lng >= 5.8:
            return "Haute-Savoie"
        if lat >= 45.15 and lng >= 6.1:
            return "Savoie"
        if lat >= 44.8 and lng < 6.3 and lng >= 5.2:
            return "Isère"
        return "Hautes-Alpes" if lng >= 5.5 else "Massif Central"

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
        cleaned = re.sub(r"\s*\((LWD|AINEVA|ARSO|OGD|DWD|ARPA)\)\s*", "", raw, flags=re.I).strip()
        cleaned = re.sub(r"\s*/\s*(ARSO|LWD|AINEVA|ARPA)$", "", cleaned, flags=re.I).strip()
        if cleaned:
            return format_station_name(cleaned)
    return country


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(min(1.0, a)))


def match_valley_town(lat: float, lng: float) -> Optional[str]:
    best_name: Optional[str] = None
    best_dist = float("inf")
    for town, t_lat, t_lng, max_km in VALLEY_TOWNS_REF:
        d = haversine_km(lat, lng, t_lat, t_lng)
        if d <= max_km and d < best_dist:
            best_dist = d
            best_name = town
    return best_name


def match_ski_area(lat: float, lng: float) -> Optional[str]:
    best_name: Optional[str] = None
    best_dist = float("inf")
    for ski_name, s_lat, s_lng, max_km in SKI_AREAS_REF:
        d = haversine_km(lat, lng, s_lat, s_lng)
        if d <= max_km and d < best_dist:
            best_dist = d
            best_name = ski_name
    return best_name


def sanitize_reported_new24(
    reported_cm: Optional[float],
    depth_cm: float,
    prev_24h_cm: Optional[float] = None,
    max_cm: float = 150.0,
) -> Optional[float]:
    if reported_cm is None:
        return None
    if reported_cm < -150:
        return None
    if reported_cm < 0:
        return 0.0
    if depth_cm < 1.0:
        return 0.0
    if reported_cm > max_cm:
        return None
    if reported_cm > depth_cm + 5.0:
        return None
    if prev_24h_cm is not None:
        net_gain = max(0.0, depth_cm - prev_24h_cm)
        if reported_cm > 25.0 and reported_cm > (net_gain * 2.5 + 20.0):
            return None
    return round(reported_cm, 1)


def parse_synop_snow_cm(synop_text: str) -> Optional[float]:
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
        resp = get_session().get("https://www.ogimet.com/cgi-bin/getsynop", params={"block": wmo, "begin": begin}, timeout=12)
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
    """Opent de SQLite-database en herstelt automatisch indien een gecachete DB beschadigd is."""
    def _create_schema(conn: sqlite3.Connection) -> None:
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
            CREATE TABLE IF NOT EXISTS schema_migrations (
                migration_id TEXT PRIMARY KEY,
                applied_at TEXT NOT NULL
            );
            """
        )
        cols = {row[1] for row in conn.execute("PRAGMA table_info(daily_history)").fetchall()}
        if "origin" not in cols:
            conn.execute("ALTER TABLE daily_history ADD COLUMN origin TEXT NOT NULL DEFAULT 'live'")
        m_cols = {row[1] for row in conn.execute("PRAGMA table_info(measurements)").fetchall()}
        if "new_48h_cm" not in m_cols:
            conn.execute("ALTER TABLE measurements ADD COLUMN new_48h_cm REAL")
        if "new_72h_cm" not in m_cols:
            conn.execute("ALTER TABLE measurements ADD COLUMN new_72h_cm REAL")
        conn.commit()

    try:
        conn = sqlite3.connect(str(db_path))
        check = conn.execute("PRAGMA quick_check;").fetchone()
        if not check or check[0] != "ok":
            raise sqlite3.DatabaseError(f"quick_check failed: {check}")
        _create_schema(conn)
        return conn
    except sqlite3.DatabaseError as exc:
        log.warning("Beschadigde database %s gedetecteerd (%s); bouw schone database op.", db_path, exc)
        try:
            conn.close()
        except Exception:
            pass
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{db_path}{suffix}")
            if p.exists():
                p.unlink(missing_ok=True)
        conn = sqlite3.connect(str(db_path))
        _create_schema(conn)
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
                OR station_id LIKE 'it-%'
              )
              AND origin != 'own_archive'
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

    # Eenmalige migratie (v3.2): verwijder recente live metingen van linea/Zuid-Tirol die eerder
    # in meters (SI) i.p.v. cm zijn opgeslagen, zodat het sprongfilter de echte cm-waarden niet blokkeert.
    # Historische archiefwinters (origin='own_archive'/'proxy_archive') blijven volledig behouden.
    del_si_m = 0
    del_si_h = 0
    mig_id = "fix_linea_si_units_v32"
    if conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (mig_id,)).fetchone() is None:
        cutoff_5d_iso = (now - timedelta(days=5)).isoformat()
        cutoff_5d_day = (now - timedelta(days=5)).strftime("%Y-%m-%d")
        del_si_m = conn.execute(
            "DELETE FROM measurements WHERE measured_at >= ? AND (station_id LIKE 'lwd-%' OR station_id LIKE 'it-bz-%')",
            (cutoff_5d_iso,),
        ).rowcount
        del_si_h = conn.execute(
            "DELETE FROM daily_history WHERE obs_date >= ? AND origin = 'live' AND (station_id LIKE 'lwd-%' OR station_id LIKE 'it-bz-%')",
            (cutoff_5d_day,),
        ).rowcount
        conn.execute(
            "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
            (mig_id, now.isoformat()),
        )

    reg_updates = []
    for sid, reg, country, lat, lng in conn.execute("SELECT station_id, region, country, lat, lng FROM stations").fetchall():
        clean_reg = normalize_region(reg, country, float(lat), float(lng))
        if clean_reg != reg:
            reg_updates.append((clean_reg, sid))
    if reg_updates:
        conn.executemany("UPDATE stations SET region = ? WHERE station_id = ?", reg_updates)

    conn.commit()
    if del_m or del_h or fix_n or del_proxy_recent or del_zug or del_si_m or del_si_h or reg_updates:
        log.info(
            "Database-opschoning: %d metingen, %d archiefwaarden, %d 24u-waarden, %d proxy-rijen, %d Zugspitze, %d/%d SI-meter-herstel, %d regio's",
            del_m, del_h, fix_n, del_proxy_recent, del_zug, del_si_m, del_si_h, len(reg_updates),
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

        is_trusted_daily = obs.station_id.startswith(("dwd-", "meteoswiss-", "ehyd-", "mf-"))
        max_jump = 250.0 if is_trusted_daily else 180.0
        prev = conn.execute(
            "SELECT snow_depth_cm FROM measurements WHERE station_id = ? ORDER BY measured_at DESC LIMIT 1",
            (obs.station_id,),
        ).fetchone()
        if prev is not None and abs(obs.snow_depth_cm - float(prev[0])) > max_jump:
            skipped_jump += 1
            continue

        clean_new24 = sanitize_reported_new24(obs.new_24h_cm, obs.snow_depth_cm)
        clean_new48 = sanitize_reported_new24(obs.new_48h_cm, obs.snow_depth_cm, max_cm=200.0)
        clean_new72 = sanitize_reported_new24(obs.new_72h_cm, obs.snow_depth_cm, max_cm=250.0)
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
                country = excluded.country,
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
            INSERT OR REPLACE INTO measurements (station_id, measured_at, snow_depth_cm, new_24h_cm, new_48h_cm, new_72h_cm, temp_c)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (obs.station_id, ts_iso, round(obs.snow_depth_cm, 1), clean_new24, clean_new48, clean_new72, obs.temp_c),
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
        sess = get_session()
        meta_resp = sess.get(meta_url, timeout=HTTP_TIMEOUT)
        meta_resp.raise_for_status()
        stations_meta = {str(s["id"]): s for s in meta_resp.json().get("stations", [])}
        all_ids = list(stations_meta.keys())
        for i in range(0, len(all_ids), 80):
            batch_ids = all_ids[i : i + 80]
            resp = sess.get(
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
    sess = get_session()
    try:
        st_meta = {s["code"]: s for s in sess.get("https://measurement-api.slf.ch/public/api/imis/stations", timeout=HTTP_TIMEOUT).json()}
        for row in sess.get("https://measurement-api.slf.ch/public/api/imis/daily-snow", timeout=HTTP_TIMEOUT).json():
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
        sp_meta = {s["code"]: s for s in sess.get("https://measurement-api.slf.ch/public/api/study-plot/stations", timeout=HTTP_TIMEOUT).json()}
        sp_rows = sess.get("https://measurement-api.slf.ch/public/api/study-plot/measurements", timeout=HTTP_TIMEOUT).json()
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


def _load_meteoswiss_snow_catalog(collection: str) -> List[Tuple[str, str, str, float, float, int]]:
    base = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-{collection}"
    sess = get_session()
    snow_abbrs: Set[str] = set()
    try:
        inv_r = sess.get(f"{base}/ogd-{collection}_meta_datainventory.csv", timeout=15)
        if inv_r.status_code == 200:
            text = decode_maybe_gzip(inv_r.content)
            delim = ";" if ";" in text.splitlines()[0] else ","
            for row in csv.DictReader(io.StringIO(text), delimiter=delim):
                row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                param = (row_l.get("parameter_shortname") or row_l.get("parameter") or "").lower()
                abbr = (row_l.get("station_abbr") or "").upper()
                if abbr and param in {"hto000d0", "htoautd0"}:
                    snow_abbrs.add(abbr)
    except Exception:
        pass

    stations: List[Tuple[str, str, str, float, float, int]] = []
    try:
        st_r = sess.get(f"{base}/ogd-{collection}_meta_stations.csv", timeout=15)
        if st_r.status_code != 200:
            return stations
        text = decode_maybe_gzip(st_r.content)
        delim = ";" if ";" in text.splitlines()[0] else ","
        for row in csv.DictReader(io.StringIO(text), delimiter=delim):
            row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
            abbr = (row_l.get("station_abbr") or "").upper()
            if not abbr:
                continue
            if snow_abbrs and abbr not in snow_abbrs:
                continue
            lat = safe_float(row_l.get("station_coordinates_wgs84_lat") or row_l.get("lat") or row_l.get("latitude"))
            lng = safe_float(row_l.get("station_coordinates_wgs84_lon") or row_l.get("lon") or row_l.get("longitude"))
            if lat is None or lng is None:
                continue
            name = row_l.get("station_name") or abbr
            canton = row_l.get("station_canton") or ""
            alt = int(round(safe_float(row_l.get("station_height_masl") or row_l.get("station_height_barometer_masl") or row_l.get("altitude")) or 0))
            stations.append((abbr, name, canton, lat, lng, alt))
    except Exception as exc:
        log.debug("MeteoSwiss catalog %s fout: %s", collection, exc)
    return stations


def _fetch_one_meteoswiss(
    collection: str,
    src_label: str,
    entry: Tuple[str, str, str, float, float, int],
    cutoff: datetime,
) -> Optional[SnowObservation]:
    abbr, name, canton, lat, lng, alt = entry
    low = abbr.lower()
    sess = get_session()
    for suffix in ("now", "recent"):
        url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-{collection}/{low}/ogd-{collection}_{low}_d_{suffix}.csv"
        try:
            resp = sess.get(url, timeout=8)
            if resp.status_code != 200:
                continue
            rows = list(csv.DictReader(io.StringIO(decode_maybe_gzip(resp.content)), delimiter=";"))
            for row in reversed(rows[-10:]):
                cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                if cm is None:
                    continue
                ts = parse_iso_utc(row.get("reference_timestamp"))
                if ts < cutoff:
                    continue
                hn = safe_float(row.get("hns000d0"))
                return SnowObservation(
                    station_id=f"meteoswiss-{low}",
                    name=name,
                    country="Zwitserland",
                    region=normalize_region(canton, "Zwitserland", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=cm,
                    new_24h_cm=sanitize_reported_new24(hn, cm),
                    temp_c=safe_float(row.get("tre200d0")),
                    measured_at=ts,
                    source=src_label,
                    source_url="https://www.meteoswiss.admin.ch",
                    license="Open Government Data",
                )
        except Exception:
            continue
    return None


def fetch_meteoswiss() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes parallel op van MeteoSwiss SMN en NIME (>= 700 m)."""
    obs_by_id: Dict[str, SnowObservation] = {}
    cutoff = datetime.now(timezone.utc) - timedelta(days=5)

    smn_stations = _load_meteoswiss_snow_catalog("smn") or list(METEOSWISS_FALLBACK_STATIONS)
    nime_stations = [s for s in _load_meteoswiss_snow_catalog("nime") if s[5] >= 700]
    nime_stations.sort(key=lambda s: s[5], reverse=True)

    tasks: List[Tuple[str, str, Tuple[str, str, str, float, float, int]]] = []
    seen_abbrs: Set[str] = set()
    for s in smn_stations:
        if s[0] not in seen_abbrs:
            seen_abbrs.add(s[0])
            tasks.append(("smn", "MeteoSwiss (OGD SMN)", s))
    for s in nime_stations[:80]:
        if s[0] not in seen_abbrs:
            seen_abbrs.add(s[0])
            tasks.append(("nime", "MeteoSwiss (OGD NIME)", s))

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(_fetch_one_meteoswiss, col, lbl, ent, cutoff) for col, lbl, ent in tasks]
        for fut in as_completed(futs):
            try:
                obs = fut.result()
                if obs is not None:
                    obs_by_id[obs.station_id] = obs
            except Exception:
                continue

    obs_list = list(obs_by_id.values())
    log.info("MeteoSwiss OGD (SMN+NIME): %d stations opgehaald", len(obs_list))
    return obs_list


def _extract_geojson_snow_raw(
    props: Dict[str, Any],
) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float], Optional[float], Optional[str], Optional[str]]:
    """
    Leest sneeuwhoogte, 24u/48u/72u-verschil, temperatuur en datum uit GeoJSON properties.
    Geeft als laatste waarde `explicit_unit` terug ('cm', 'm', of None indien eenheid niet expliciet vermeld staat).
    Ondersteunt zowel oude Euregio-velden (HS, HSD24, LT) als SMET/Linea-velden (HS, HSD_24, HSD_48, HSD_72, TA).
    """
    explicit_unit: Optional[str] = None

    def _pick_first(d: Dict[str, Any], keys: Tuple[str, ...], is_snow: bool = True) -> Optional[float]:
        nonlocal explicit_unit
        for k in keys:
            if k in d and d[k] is not None:
                v = d[k]
                if isinstance(v, dict):
                    val = safe_float(v.get("value") if v.get("value") is not None else v.get("val"))
                    if val is not None:
                        u = str(v.get("unit") or "").strip().lower()
                        if is_snow and u in {"m", "meter", "meters"}:
                            explicit_unit = "cm"
                            return val * 100.0
                        if is_snow and u in {"cm", "centimeter"}:
                            explicit_unit = "cm"
                        return val
                elif isinstance(v, list) and v:
                    # Tijdreeks-array: neem de laatste niet-lege waarde
                    for item in reversed(v):
                        val = safe_float(item.get("value") if isinstance(item, dict) else item)
                        if val is not None:
                            return val
                else:
                    val = safe_float(v)
                    if val is not None:
                        return val
        return None

    hs_keys = ("HS", "hs", "snow_height", "SCHNEE", "snow_depth")
    d24_keys = ("HSD_24", "hsd_24", "HSD24", "hsd24", "HS_24", "HS24", "hs24", "HN_24", "HN24", "hn24", "HN_1D", "HN", "hn", "snow_new_24h", "new_snow_24h", "fresh_snow_24h")
    d48_keys = ("HSD_48", "hsd_48", "HSD48", "hsd48", "HS_48", "HS48", "hs48", "HN_48", "HN48", "hn48", "snow_new_48h")
    d72_keys = ("HSD_72", "hsd_72", "HSD72", "hsd72", "HS_72", "HS72", "hs72", "HN_72", "HN72", "hn72", "snow_new_72h")
    lt_keys = ("TA", "LT", "TL", "temp", "temperature")

    hs = _pick_first(props, hs_keys, is_snow=True)
    hsd24 = _pick_first(props, d24_keys, is_snow=True)
    hsd48 = _pick_first(props, d48_keys, is_snow=True)
    hsd72 = _pick_first(props, d72_keys, is_snow=True)
    lt = _pick_first(props, lt_keys, is_snow=False)
    date_str = props.get("date") or props.get("timestamp") or props.get("lastUpdated")

    for container_key in ("measurements", "data", "values", "sensors", "parameters"):
        sub = props.get(container_key)
        if isinstance(sub, dict):
            if hs is None:
                hs = _pick_first(sub, hs_keys, is_snow=True)
                for k in hs_keys:
                    if isinstance(sub.get(k), dict):
                        date_str = date_str or sub[k].get("date") or sub[k].get("timestamp")
            if hsd24 is None:
                hsd24 = _pick_first(sub, d24_keys, is_snow=True)
            if hsd48 is None:
                hsd48 = _pick_first(sub, d48_keys, is_snow=True)
            if hsd72 is None:
                hsd72 = _pick_first(sub, d72_keys, is_snow=True)
            if lt is None:
                lt = _pick_first(sub, lt_keys, is_snow=False)
        elif isinstance(sub, list):
            for item in sub:
                if not isinstance(item, dict):
                    continue
                tp = str(item.get("type") or item.get("code") or item.get("name") or "").upper()
                val = safe_float(item.get("value") if item.get("value") is not None else item.get("val"))
                if val is None:
                    continue
                u = str(item.get("unit") or "").strip().lower()
                if u in {"m", "meter", "meters"}:
                    val_snow = val * 100.0
                    explicit_unit = "cm"
                else:
                    val_snow = val
                    if u in {"cm", "centimeter"}:
                        explicit_unit = "cm"
                if hs is None and tp in {"HS", "SNOW_HEIGHT", "SCHNEE", "SNOW_DEPTH"}:
                    hs = val_snow
                    date_str = date_str or item.get("date") or item.get("timestamp")
                elif hsd24 is None and tp in {"HSD_24", "HSD24", "HS_24", "HS24", "HN_24", "HN24", "HN_1D", "HN"}:
                    hsd24 = val_snow
                elif hsd48 is None and tp in {"HSD_48", "HSD48", "HS_48", "HS48", "HN_48", "HN48"}:
                    hsd48 = val_snow
                elif hsd72 is None and tp in {"HSD_72", "HSD72", "HS_72", "HS72", "HN_72", "HN72"}:
                    hsd72 = val_snow
                elif lt is None and tp in {"TA", "LT", "TL"}:
                    lt = val

    return hs, hsd24, hsd48, hsd72, lt, (str(date_str) if date_str else None), explicit_unit


def _detect_geojson_uses_meters(
    url: str,
    extracted_rows: List[Tuple[Dict[str, Any], List[Any], Optional[float], Optional[float], Optional[float], Optional[float], Optional[float], Optional[str], Optional[str]]],
) -> bool:
    """
    Detecteert of een GeoJSON-feed sneeuwhoogtes in SI-meters (SMET/Linea, bijv. 1.82 m)
    of in centimeters (oudere stations.geojson, bijv. 182 cm) aanlevert.
    """
    hs_untagged = [r[2] for r in extracted_rows if r[2] is not None and r[2] > 0 and r[8] is None]
    temps = [r[6] for r in extracted_rows if r[6] is not None]
    if not hs_untagged:
        return "linea.geojson" in url.lower()

    max_hs = max(hs_untagged)
    if max_hs > 12.0:
        return False

    has_kelvin = any(t > 150.0 for t in temps)
    has_fractional = any((0 < v < 10.0 and abs(v - round(v)) > 0.001) for v in hs_untagged)
    if has_kelvin or has_fractional or "linea.geojson" in url.lower() or "geoservices.buergernetz.bz.it" in url.lower():
        return True
    return False


def _normalize_si_snow_and_temp(
    hs: Optional[float],
    hsd24: Optional[float],
    hsd48: Optional[float],
    hsd72: Optional[float],
    lt: Optional[float],
    explicit_unit: Optional[str],
    feed_is_meters: bool,
) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[float], Optional[float]]:
    mult = 100.0 if (feed_is_meters and explicit_unit is None) else 1.0
    hs_cm = round(hs * mult, 1) if hs is not None else None
    d24_cm = round(hsd24 * mult, 1) if hsd24 is not None else None
    d48_cm = round(hsd48 * mult, 1) if hsd48 is not None else None
    d72_cm = round(hsd72 * mult, 1) if hsd72 is not None else None
    temp_c = round(lt - 273.15, 1) if (lt is not None and lt > 150.0) else (round(lt, 1) if lt is not None else None)
    return hs_cm, d24_cm, d48_cm, d72_cm, temp_c


def _normalize_station_base_name(name: str) -> str:
    """Normaliseert een stationsnaam voor betrouwbare ontdubbeling tussen bronnen."""
    s = (name or "").lower().strip()
    if " - " in s:
        p1, p2 = [p.strip() for p in s.split(" - ", 1)]
        if p1 == p2:
            s = p1
    s = re.sub(r"\s*\([^)]*\)", "", s)
    s = re.sub(r",\s*.*$", "", s)
    s = re.sub(r"\s*-\s*autom\.?$", "", s)
    s = re.sub(r"(_|\s+)nivo$", "", s)
    s = re.sub(
        r"\s+(schneemessstation|schneestation|schnee|windstation|windmessstation|messfeld\s*\d+|hauptmessfeld|plattform|lwd)$",
        "",
        s,
    )
    s = re.sub(r"_plattform$", "", s)
    for src_ch, dst_ch in (
        ("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss"),
        ("é", "e"), ("è", "e"), ("ê", "e"), ("ë", "e"),
        ("à", "a"), ("â", "a"), ("î", "i"), ("ï", "i"),
        ("ô", "o"), ("û", "u"), ("ù", "u"), ("ç", "c"),
        ("č", "c"), ("ć", "c"), ("š", "s"), ("ž", "z"), ("đ", "d"),
        ("ñ", "n"), ("å", "a"), ("ø", "o"), ("æ", "ae"),
    ):
        s = s.replace(src_ch, dst_ch)
    s = re.sub(r"^s\.\s+", "san ", s)
    s = re.sub(r"^st\.\s*", "st ", s)
    s = re.sub(r"^sta\.\s*", "sta ", s)
    s = re.sub(r"^sveti\s+", "", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return s


def _station_source_group(sid: str, source: str) -> str:
    """Bepaalt de bron-groep van een station om echte naburige sensoren van cross-source duplicaten te onderscheiden."""
    if sid.startswith("geosphere-"):
        return "geosphere"
    if sid.startswith("slf-imis-"):
        return "slf-imis"
    if sid.startswith("slf-sp-"):
        return "slf-sp"
    if sid.startswith("meteoswiss-"):
        return "meteoswiss"
    if sid.startswith("it-bz-"):
        return "it-bz"
    if sid.startswith("it-tn-"):
        return "it-tn"
    if sid.startswith("it-lomb-"):
        return "it-lomb"
    if sid.startswith("arso-meteo-"):
        return "arso-meteo"
    if sid.startswith("arso-"):
        return "arso-ams"
    if sid.startswith("dwd-cdc-"):
        return "dwd-cdc"
    if sid.startswith("dwd-"):
        return "dwd"
    if sid.startswith("mf-"):
        if "live api" in (source or "").lower():
            return "mf-api"
        raw = sid[3:]
        return "mf-nivo-8" if (raw.isdigit() and len(raw) == 8) else "mf-nivo-5"
    if sid.startswith("smhi-"):
        return "smhi"
    if sid.startswith("fmi-"):
        return "fmi"
    if sid.startswith("synop-"):
        return "synop"
    if sid.startswith("lwd-"):
        return f"lwd:{(source or '').strip().lower()}"
    return sid.split("-")[0]


def _station_source_priority(sid: str, name: str, altitude: int) -> int:
    """Bepaalt welke bron voorkeur krijgt wanneer hetzelfde meetpunt bij meerdere bronnen voorkomt."""
    if sid.startswith("geosphere-"):
        return 100
    if sid.startswith("meteoswiss-"):
        return 100
    if sid.startswith("dwd-") and not sid.startswith("dwd-cdc-"):
        return 100
    if sid.startswith("smhi-"):
        return 100
    if sid.startswith("fmi-"):
        return 100
    if sid.startswith("slf-imis-"):
        return 98
    if sid.startswith(("it-bz-", "it-tn-", "it-lomb-")):
        return 96
    if sid.startswith("arso-meteo-"):
        return 96
    if sid.startswith("mf-"):
        raw = sid[3:]
        low_n = (name or "").lower()
        is_generic = low_n.startswith(("météo-france ", "nivôse "))
        if raw.isdigit() and len(raw) == 8:
            return 95 if (not is_generic and altitude > 0) else 65
        return 75 if (not is_generic and altitude > 0) else 62
    if sid.startswith("arso-"):
        return 90
    if sid.startswith("dwd-cdc-"):
        return 90
    if sid.startswith("slf-sp-"):
        return 85
    if sid.startswith("lwd-"):
        return 60
    if sid.startswith("synop-"):
        return 50
    return 40


def _match_duplicate_score(
    lat_a: float,
    lng_a: float,
    alt_a: int,
    base_a: str,
    grp_a: str,
    lat_b: float,
    lng_b: float,
    alt_b: int,
    base_b: str,
    grp_b: str,
) -> Optional[Tuple[int, float]]:
    """Geeft een match-score (tier, afstand_km) als twee stations hetzelfde fysieke meetpunt zijn, anders None."""
    d = haversine_km(lat_a, lng_a, lat_b, lng_b)
    if d > 2.5:
        return None
    alt_unknown = (alt_a == 0 or alt_b == 0)
    alt_d = abs(alt_a - alt_b)
    same_base = bool(base_a and base_b and (base_a == base_b or base_a.replace(" ", "") == base_b.replace(" ", "")))
    same_src = grp_a == grp_b

    # 1. Exact dezelfde meetlocatie (<= 50 m en <= 5 m hoogteverschil, of onbekende hoogte)
    if d <= 0.05 and (alt_d <= 5 or alt_unknown):
        return (0 if same_base else 1, d)

    # 2. Zelfde genormaliseerde stationsnaam binnen 2,5 km en <= 100 m hoogteverschil
    if same_base and (alt_d <= 100 or alt_unknown):
        return (2, d)

    # 3. Zeer nabij fysiek station uit verschillende bronnen/feeds (<= 250 m en <= 40 m hoogteverschil)
    if not same_src and d <= 0.25 and (alt_d <= 40 or alt_unknown):
        return (3, d)

    return None


def deduplicate_export_rows(
    rows: List[Tuple[Any, ...]],
    hist_years_by_sid: Dict[str, int],
) -> List[Tuple[Any, ...]]:
    """
    Ontdubbelt stations vóór export naar current.json.
    Voorkomt dat hetzelfde meetpunt meerdere keren verschijnt (bijv. via GeoSphere + avalanche.report,
    SLF IMIS + avalanche.report, Wetter Südtirol + avalanche.report, meerdere ARSO-feeds of oude/nieuwe Météo-France ID's).
    """
    enriched = []
    for row in rows:
        sid = str(row[0])
        clean_name = format_station_name(str(row[1] or ""))
        lat = float(row[5])
        lng = float(row[6])
        alt = int(row[7] or 0)
        source = str(row[8] or "")
        measured_at_str = str(row[11] or "")
        depth_cm = float(row[12] or 0.0)

        prio = _station_source_priority(sid, clean_name, alt)
        alt_ok = 1 if alt > 0 else 0
        hist_years = int(hist_years_by_sid.get(sid, 0))
        day_str = measured_at_str[:10]
        no_generic = 0 if clean_name.lower().startswith(("météo-france ", "nivôse ")) else 1
        no_underscore = 0 if "_" in clean_name else 1
        rank_key = (prio, alt_ok, hist_years, day_str, no_generic, no_underscore, measured_at_str, -len(clean_name), sid)

        enriched.append(
            (
                rank_key,
                depth_cm,
                lat,
                lng,
                alt,
                _normalize_station_base_name(clean_name),
                _station_source_group(sid, source),
                row,
            )
        )

    enriched.sort(key=lambda item: item[0], reverse=True)
    kept: List[Tuple[Any, ...]] = []
    for item in enriched:
        _, _, lat, lng, alt, base_name, grp, _ = item
        best_idx: Optional[int] = None
        best_score: Optional[Tuple[int, float]] = None
        for idx, rep in enumerate(kept):
            _, _, r_lat, r_lng, r_alt, r_base, r_grp, _ = rep
            if abs(lat - r_lat) > 0.03 or abs(lng - r_lng) > 0.045:
                continue
            score = _match_duplicate_score(lat, lng, alt, base_name, grp, r_lat, r_lng, r_alt, r_base, r_grp)
            if score is not None and (best_score is None or score < best_score):
                best_score = score
                best_idx = idx
        if best_idx is None:
            kept.append(item)

    removed = len(rows) - len(kept)
    if removed > 0:
        log.info("Deduplicatie: %d dubbele stations samengevoegd (%d -> %d unieke stations)", removed, len(rows), len(kept))

    kept.sort(key=lambda item: item[1], reverse=True)
    return [item[7] for item in kept]


def _classify_avalanche_report_country(
    region_code: str,
    operator: str,
    lwd_region: str,
    code: str,
    lat: float,
    lng: float,
) -> Tuple[str, str, str]:
    combined = f"{region_code} {operator} {lwd_region} {code}".lower()
    if (
        region_code.upper().startswith("IT-")
        or any(k in combined for k in ("bozen", "bolzano", "südtirol", "suedtirol", "alto adige", "trentino", "trento", "meteotrentino", "aineva", "arpa ", "veneto", "lombard", "piemonte", "aosta", "friuli", "fvg", "belluno", "eurac", "meteomont", "rifugio", "malga"))
        or (lat < 46.70 and 10.35 <= lng <= 12.40)
    ):
        src = f"AINEVA / {operator}" if operator else "Lawinenwarndienst (avalanche.report)"
        return "Italië", src, "https://avalanche.report"
    if region_code.upper().startswith("DE-") or "bayern" in combined or "dwd" in combined:
        return "Duitsland", "Lawinenwarndienst Bayern", "https://lawinenwarndienst.bayern.de"
    if region_code.upper().startswith("CH-") or "slf" in combined:
        return "Zwitserland", "WSL/SLF", "https://www.slf.ch"
    if region_code.upper().startswith("SI-") or bool(re.search(r"\barso\b", combined)) or "sloven" in combined or "slowen" in combined:
        return "Slovenië", "ARSO Slovenië", "https://meteo.arso.gov.si"
    if region_code.upper().startswith("FR-") or "meteo-france" in combined or "météo-france" in combined:
        return "Frankrijk", "Météo-France", "https://meteofrance.com"
    src = f"Lawinenwarndienste ({operator})" if operator else "Lawinenwarndienste (avalanche.report)"
    return "Oostenrijk", src, "https://avalanche.report"


def fetch_avalanche_report() -> List[SnowObservation]:
    """
    Haalt stations op uit avalanche.report / EAWS (linea.geojson.gz + stations.geojson).
    Detecteert per feed automatisch of SMET SI-eenheden (meters & Kelvin) of cm/°C worden gebruikt
    en voegt 24u/48u/72u-waarden (HSD_24 / HSD_48 / HSD_72) samen bij dubbele stations.
    """
    obs_by_id: Dict[str, SnowObservation] = {}
    sess = get_session()
    feeds = [
        "https://static.avalanche.report/eaws_weather_stations/linea.geojson.gz",
        "https://static.avalanche.report/weather_stations/stations.geojson",
        "https://static.avalanche.report/weather_stations/linea.geojson.gz",
    ]
    for url in feeds:
        try:
            resp = sess.get(url, timeout=HTTP_TIMEOUT)
            if resp.status_code != 200:
                continue
            geojson = json.loads(decode_maybe_gzip(resp.content))
            raw_rows = []
            for feat in geojson.get("features", []):
                props = feat.get("properties") or {}
                coords = (feat.get("geometry") or {}).get("coordinates") or []
                if len(coords) < 2:
                    continue
                hs, d24, d48, d72, lt, date_str, exp_u = _extract_geojson_snow_raw(props)
                if hs is None:
                    continue
                raw_rows.append((props, coords, hs, d24, d48, d72, lt, date_str, exp_u))

            if not raw_rows:
                continue

            is_meters = _detect_geojson_uses_meters(url, raw_rows)
            feed_count = 0
            feed_with_new24 = 0
            max_hs_cm = 0.0
            max_new24_cm = 0.0

            for props, coords, hs_r, d24_r, d48_r, d72_r, lt_r, date_str, exp_u in raw_rows:
                hs, hsd24, hsd48, hsd72, lt = _normalize_si_snow_and_temp(
                    hs_r, d24_r, d48_r, d72_r, lt_r, exp_u, is_meters
                )
                if hs is None or not (0 <= hs <= 700):
                    continue
                lat = float(coords[1])
                lng = float(coords[0])
                raw_code = str(props.get("code") or props.get("id") or props.get("plot") or props.get("name", "")).strip()
                code = re.sub(r"[^a-z0-9_-]+", "-", raw_code.lower()).strip("-")
                if not code:
                    continue
                sid = f"lwd-{code}"
                ts = parse_iso_utc(date_str)
                n24 = sanitize_reported_new24(hsd24, hs)
                n48 = sanitize_reported_new24(hsd48, hs, max_cm=200.0)
                n72 = sanitize_reported_new24(hsd72, hs, max_cm=250.0)

                feed_count += 1
                if hs > max_hs_cm:
                    max_hs_cm = hs
                if n24 is not None and n24 > 0:
                    feed_with_new24 += 1
                    if n24 > max_new24_cm:
                        max_new24_cm = n24

                alt_val = int(round(coords[2] if len(coords) > 2 else (safe_float(props.get("elevation")) or 0)))

                existing: Optional[SnowObservation] = obs_by_id.get(sid)
                if existing is None:
                    for cand in obs_by_id.values():
                        if abs(lat - cand.lat) <= 0.001 and abs(lng - cand.lng) <= 0.0015:
                            if haversine_km(lat, lng, cand.lat, cand.lng) <= 0.05 and abs(alt_val - cand.altitude) <= 5:
                                existing = cand
                                break

                if existing is not None:
                    if ts > existing.measured_at:
                        existing.snow_depth_cm = hs
                        existing.measured_at = ts
                    if existing.new_24h_cm is None or (n24 is not None and n24 > existing.new_24h_cm):
                        existing.new_24h_cm = n24
                    if existing.new_48h_cm is None or (n48 is not None and n48 > existing.new_48h_cm):
                        existing.new_48h_cm = n48
                    if existing.new_72h_cm is None or (n72 is not None and n72 > existing.new_72h_cm):
                        existing.new_72h_cm = n72
                    if existing.temp_c is None and lt is not None:
                        existing.temp_c = lt
                    continue

                region_code = str(props.get("region") or props.get("region_id") or "").strip()
                lwd_region = str(props.get("LWD-Region") or props.get("lwd_region") or "").strip()
                operator = str(props.get("operator") or props.get("provider") or "").strip()
                country, src, src_url = _classify_avalanche_report_country(region_code, operator, lwd_region, raw_code, lat, lng)
                clean_region = normalize_region(lwd_region or region_code or operator, country, lat, lng, region_code=region_code)
                obs_by_id[sid] = SnowObservation(
                    station_id=sid,
                    name=str(props.get("name") or raw_code),
                    country=country,
                    region=clean_region,
                    lat=lat,
                    lng=lng,
                    altitude=alt_val,
                    snow_depth_cm=hs,
                    new_24h_cm=n24,
                    new_48h_cm=n48,
                    new_72h_cm=n72,
                    temp_c=lt,
                    measured_at=ts,
                    source=src,
                    source_url=src_url,
                    license="CC BY 4.0",
                )

            log.info(
                "avalanche.report feed %s: %d stations (eenheid=%s, max_HS=%.0f cm, met_nieuw24=%d, max_24u=%.0f cm)",
                url.rsplit("/", 2)[-2] + "/" + url.rsplit("/", 1)[-1],
                feed_count,
                "SI m->cm" if is_meters else "cm",
                max_hs_cm,
                feed_with_new24,
                max_new24_cm,
            )
        except Exception as exc:
            log.debug("avalanche.report feed %s fout: %s", url, exc)

    obs_list = list(obs_by_id.values())
    by_country: Dict[str, int] = {}
    for o in obs_list:
        by_country[o.country] = by_country.get(o.country, 0) + 1
    log.info("avalanche.report totaal: %d stations (%s)", len(obs_list), ", ".join(f"{k}={v}" for k, v in sorted(by_country.items())))
    return obs_list


def fetch_arso_slovenia() -> List[SnowObservation]:
    obs_by_id: Dict[str, SnowObservation] = {}
    sess = get_session()
    urls = [
        "https://meteo.arso.gov.si/uploads/probase/www/observ/surface/text/sl/observationAms_si-snow_latest.xml",
        "https://meteo.arso.gov.si/uploads/probase/www/observ/surface/text/sl/observationAms_si_latest.xml",
        "https://meteo.arso.gov.si/uploads/probase/www/observ/surface/text/sl/observation_si_latest.xml",
    ]
    for url in urls:
        try:
            resp = sess.get(url, timeout=HTTP_TIMEOUT)
            if resp.status_code != 200:
                continue
            root = ET.fromstring(resp.content)
            for met in root.findall(".//metData"):
                snow_cm = safe_float(met.findtext("snow"))
                lat = safe_float(met.findtext("domain_lat"))
                lng = safe_float(met.findtext("domain_lon"))
                if snow_cm is None or lat is None or lng is None:
                    continue
                code = (met.findtext("domain_meteosiId") or met.findtext("domain_shortTitle") or "arso").strip().lower()
                code = re.sub(r"[^a-z0-9_-]+", "-", code).strip("-")
                sid = f"arso-{code}"
                if sid in obs_by_id:
                    continue
                name = (met.findtext("domain_longTitle") or met.findtext("domain_shortTitle") or code).strip()
                alt = int(round(safe_float(met.findtext("domain_altitude")) or 0))
                base_n = _normalize_station_base_name(name)
                is_dup_arso = False
                for existing in obs_by_id.values():
                    if base_n and base_n == _normalize_station_base_name(existing.name) and abs(alt - existing.altitude) <= 50:
                        is_dup_arso = True
                        break
                    if haversine_km(lat, lng, existing.lat, existing.lng) <= 0.5 and abs(alt - existing.altitude) <= 25:
                        is_dup_arso = True
                        break
                if is_dup_arso:
                    continue
                new_snow = safe_float(met.findtext("snowNew"))
                ts_raw = met.findtext("tsValid_issued_UTC") or met.findtext("tsUpdated_UTC")
                ts = datetime.now(timezone.utc)
                if ts_raw:
                    for fmt in ("%d.%m.%Y %H:%M UTC", "%Y-%m-%d %H:%M:%S"):
                        try:
                            ts = datetime.strptime(ts_raw.strip(), fmt).replace(tzinfo=timezone.utc)
                            break
                        except ValueError:
                            pass
                obs_by_id[sid] = SnowObservation(
                    station_id=sid,
                    name=name,
                    country="Slovenië",
                    region=normalize_region(None, "Slovenië", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=snow_cm,
                    new_24h_cm=sanitize_reported_new24(new_snow, snow_cm),
                    temp_c=safe_float(met.findtext("t")),
                    measured_at=ts,
                    source="ARSO Slovenië",
                    source_url="https://meteo.arso.gov.si",
                    license="CC BY 4.0",
                )
        except Exception as exc:
            log.debug("ARSO feed %s fout: %s", url, exc)

    obs_list = list(obs_by_id.values())
    log.info("ARSO Slovenië: %d stations opgehaald", len(obs_list))
    return obs_list


def fetch_lombardia_italy() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    sess = get_session()
    meta_url = "https://www.dati.lombardia.it/resource/nf78-nj6b.json"
    data_url = "https://www.dati.lombardia.it/resource/647i-nhxk.json"
    try:
        m_resp = sess.get(meta_url, params={"$where": "tipologia='Altezza Neve'", "$limit": 500}, timeout=HTTP_TIMEOUT)
        m_resp.raise_for_status()
        sensors: Dict[str, Dict[str, Any]] = {}
        for s in m_resp.json():
            if str(s.get("storico", "")).upper() == "S":
                continue
            sid = str(s.get("idsensore") or "").strip()
            lat = safe_float(s.get("lat"))
            lng = safe_float(s.get("lng"))
            if sid and lat is not None and lng is not None:
                sensors[sid] = s

        if not sensors:
            return obs_list

        since_str = (datetime.now(timezone.utc) - timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%S")
        sensor_ids = list(sensors.keys())
        latest_by_sensor: Dict[str, Tuple[datetime, float]] = {}

        for i in range(0, len(sensor_ids), 35):
            batch = sensor_ids[i : i + 35]
            id_clause = ",".join(f"'{sid}'" for sid in batch)
            try:
                d_resp = sess.get(
                    data_url,
                    params={
                        "$where": f"idsensore in ({id_clause}) AND data >= '{since_str}'",
                        "$order": "data DESC",
                        "$limit": 2000,
                    },
                    timeout=HTTP_TIMEOUT,
                )
                if d_resp.status_code != 200:
                    continue
                for row in d_resp.json():
                    sid = str(row.get("idsensore") or "").strip()
                    if sid in latest_by_sensor:
                        continue
                    if str(row.get("stato") or "").upper() in {"NA", "NC"}:
                        continue
                    val = safe_float(row.get("valore"))
                    if val is None or not (0 <= val <= 700):
                        continue
                    latest_by_sensor[sid] = (parse_iso_utc(row.get("data")), val)
            except Exception:
                continue

        for sid, (ts, cm) in latest_by_sensor.items():
            s = sensors[sid]
            obs_list.append(
                SnowObservation(
                    station_id=f"it-lomb-{sid}",
                    name=str(s.get("nomestazione") or f"ARPA Lombardia {sid}").strip(),
                    country="Italië",
                    region="Lombardije",
                    lat=float(safe_float(s.get("lat")) or 0),
                    lng=float(safe_float(s.get("lng")) or 0),
                    altitude=int(round(safe_float(s.get("quota")) or 0)),
                    snow_depth_cm=cm,
                    measured_at=ts,
                    source="ARPA Lombardia",
                    source_url="https://www.dati.lombardia.it",
                    license="CC BY 4.0",
                )
            )
        log.info("ARPA Lombardia Italië: %d stations opgehaald", len(obs_list))
    except Exception as exc:
        log.warning("ARPA Lombardia fout: %s", exc)
    return obs_list


def fetch_southtyrol_trentino_italy() -> List[SnowObservation]:
    """Haalt Zuid-Tirol (Provinz Bozen, incl. SI m->cm detectie) en Trentino op."""
    obs_by_id: Dict[str, SnowObservation] = {}
    sess = get_session()

    for url in (
        "https://geoservices.buergernetz.bz.it/services/meteo/v1/station/data/geojson/stations.geojson",
        "https://daten.buergernetz.bz.it/services/meteo/v1/station/data/geojson/stations.geojson",
    ):
        try:
            r = sess.get(url, timeout=15)
            if r.status_code != 200:
                continue
            raw_rows = []
            for feat in (r.json().get("features") or []):
                props = feat.get("properties") or {}
                coords = (feat.get("geometry") or {}).get("coordinates") or []
                if len(coords) < 2:
                    continue
                hs, d24, d48, d72, lt, date_str, exp_u = _extract_geojson_snow_raw(props)
                if hs is None:
                    continue
                raw_rows.append((props, coords, hs, d24, d48, d72, lt, date_str, exp_u))

            if not raw_rows:
                continue
            is_meters = _detect_geojson_uses_meters(url, raw_rows)
            max_hs_bz = 0.0
            for props, coords, hs_r, d24_r, d48_r, d72_r, lt_r, date_str, exp_u in raw_rows:
                hs, hsd24, hsd48, hsd72, lt = _normalize_si_snow_and_temp(
                    hs_r, d24_r, d48_r, d72_r, lt_r, exp_u, is_meters
                )
                if hs is None or not (0 <= hs <= 700):
                    continue
                if hs > max_hs_bz:
                    max_hs_bz = hs
                scode = str(props.get("SCODE") or props.get("code") or props.get("id") or props.get("name") or "").strip().lower()
                if not scode:
                    continue
                sid = f"it-bz-{re.sub(r'[^a-z0-9_-]+', '-', scode)}"
                obs_by_id[sid] = SnowObservation(
                    station_id=sid,
                    name=str(props.get("NAME_D") or props.get("name") or props.get("NAME_I") or scode).strip(),
                    country="Italië",
                    region="Zuid-Tirol",
                    lat=float(coords[1]),
                    lng=float(coords[0]),
                    altitude=int(round(coords[2] if len(coords) > 2 else (safe_float(props.get("ALT") or props.get("elevation")) or 0))),
                    snow_depth_cm=hs,
                    new_24h_cm=sanitize_reported_new24(hsd24, hs),
                    new_48h_cm=sanitize_reported_new24(hsd48, hs, max_cm=200.0),
                    new_72h_cm=sanitize_reported_new24(hsd72, hs, max_cm=250.0),
                    temp_c=lt,
                    measured_at=parse_iso_utc(date_str),
                    source="Wetter Südtirol (Provinz Bozen)",
                    source_url="https://meteo.provincia.bz.it",
                    license="CC0 / Open Data",
                )
            if obs_by_id:
                log.info("Wetter Südtirol GeoJSON: %d stations (eenheid=%s, max_HS=%.0f cm)", len(obs_by_id), "SI m->cm" if is_meters else "cm", max_hs_bz)
                break
        except Exception:
            continue

    if not obs_by_id:
        for base in ("https://daten.buergernetz.bz.it/services/meteo/v1", "http://daten.buergernetz.bz.it/services/meteo/v1"):
            try:
                st_r = sess.get(f"{base}/stations", timeout=15)
                se_r = sess.get(f"{base}/sensors", params={"sensor_code": "HS"}, timeout=15)
                if st_r.status_code != 200 or se_r.status_code != 200:
                    continue
                st_map: Dict[str, Tuple[str, float, float, int]] = {}
                for feat in (st_r.json().get("features") or []):
                    p = feat.get("properties") or {}
                    c = (feat.get("geometry") or {}).get("coordinates") or []
                    sc = str(p.get("SCODE") or "").strip()
                    if sc and len(c) >= 2:
                        st_map[sc] = (str(p.get("NAME_D") or p.get("NAME_I") or sc), float(c[1]), float(c[0]), int(round(safe_float(p.get("ALT")) or 0)))
                for s in (se_r.json() if isinstance(se_r.json(), list) else []):
                    if str(s.get("TYPE") or "").upper() != "HS":
                        continue
                    sc = str(s.get("SCODE") or "").strip()
                    val = safe_float(s.get("VALUE"))
                    if sc not in st_map or val is None:
                        continue
                    name, lat, lng, alt = st_map[sc]
                    sid = f"it-bz-{re.sub(r'[^a-z0-9_-]+', '-', sc.lower())}"
                    obs_by_id[sid] = SnowObservation(
                        station_id=sid,
                        name=name,
                        country="Italië",
                        region="Zuid-Tirol",
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=val,
                        measured_at=parse_iso_utc(s.get("DATE")),
                        source="Wetter Südtirol (Provinz Bozen)",
                        source_url="https://meteo.provincia.bz.it",
                        license="CC0 / Open Data",
                    )
                if obs_by_id:
                    break
            except Exception:
                continue

    now = datetime.now(timezone.utc)
    for days_back in (0, 1):
        d_str = (now - timedelta(days=days_back)).strftime("%d/%m/%Y")
        try:
            r = sess.get(
                "https://dati.meteotrentino.it/service.asmx/rilieviNeveDiUnGiornoJson",
                params={"giorno": d_str},
                timeout=12,
            )
            if r.status_code != 200 or not r.text.strip():
                continue
            txt = r.text.strip()
            if txt.startswith("<"):
                txt = (ET.fromstring(txt).text or "").strip()
            data = json.loads(txt)
            items = data if isinstance(data, list) else data.get("dati", [])
            got_tn = 0
            for item in items or []:
                hs = safe_float(item.get("hs") or item.get("HS") or item.get("altezzaNeve"))
                lat = safe_float(item.get("latitudine") or item.get("lat"))
                lng = safe_float(item.get("longitudine") or item.get("lon") or item.get("lng"))
                if hs is None or lat is None or lng is None:
                    continue
                code = str(item.get("codice") or item.get("codStazione") or item.get("nome", "tn")).strip().lower()
                sid = f"it-tn-{re.sub(r'[^a-z0-9_-]+', '-', code)}"
                hn = safe_float(item.get("hn") or item.get("HN") or item.get("neveFresca"))
                obs_by_id[sid] = SnowObservation(
                    station_id=sid,
                    name=str(item.get("nome") or item.get("stazione") or code).strip(),
                    country="Italië",
                    region="Trentino",
                    lat=lat,
                    lng=lng,
                    altitude=int(round(safe_float(item.get("quota") or item.get("altitudine")) or 0)),
                    snow_depth_cm=hs,
                    new_24h_cm=sanitize_reported_new24(hn, hs),
                    measured_at=now - timedelta(days=days_back),
                    source="Meteotrentino",
                    source_url="https://www.meteotrentino.it",
                    license="CC BY 4.0",
                )
                got_tn += 1
            if got_tn > 0:
                break
        except Exception:
            continue

    obs_list = list(obs_by_id.values())
    log.info("Südtirol & Trentino direct: %d stations opgehaald", len(obs_list))
    return obs_list


def _load_dwd_cdc_mountain_stations(min_alt: int = 550) -> List[Tuple[str, str, str, float, float, int]]:
    url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/KL_Tageswerte_Beschreibung_Stationen.txt"
    result: List[Tuple[str, str, str, float, float, int]] = []
    cutoff_ymd = (datetime.now(timezone.utc) - timedelta(days=20)).strftime("%Y%m%d")
    try:
        r = get_session().get(url, timeout=20)
        if r.status_code != 200:
            return result
        text = r.content.decode("latin-1", errors="replace")
        for line in text.splitlines()[2:]:
            m = re.match(r"^\s*(\d{5})\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+(-?\d+\.\d+)\s+(-?\d+\.\d+)\s+(.+)$", line)
            if not m:
                continue
            dwd5, _, bis_d, alt_s, lat_s, lng_s, tail = m.groups()
            if bis_d < cutoff_ymd:
                continue
            alt = int(alt_s)
            if alt < min_alt:
                continue
            tail_clean = re.sub(r"\s+(Frei|Abgabe)\s*$", "", tail.strip(), flags=re.I).strip()
            bundesland = "Duitsland"
            name = tail_clean
            for bl in DWD_BUNDESLAENDER:
                if tail_clean.endswith(bl):
                    bundesland = bl
                    name = tail_clean[: -len(bl)].strip()
                    break
            result.append((dwd5, name, bundesland, float(lat_s), float(lng_s), alt))
    except Exception as exc:
        log.debug("DWD stationslijst fout: %s", exc)
    return result


def _fetch_dwd_poi_reading(wmo: str, now: datetime) -> Optional[Tuple[float, Optional[float], datetime]]:
    poi_url = f"https://opendata.dwd.de/weather/weather_reports/poi/{wmo}-BEOB.csv"
    try:
        r = get_session().get(poi_url, timeout=10)
        if r.status_code != 200:
            return None
        lines = [ln for ln in decode_maybe_gzip(r.content).splitlines() if ln.strip()]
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
        factor = 100.0 if (snow_idx < len(units) and units[snow_idx] == "m") else 1.0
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
        zresp = get_session().get(recent_url, timeout=12)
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
    seen_dwd5: Set[str] = set()

    for wmo, dwd5, name, region, lat, lng, alt in KEY_DWD_STATIONS:
        seen_dwd5.add(dwd5)
        poi = _fetch_dwd_poi_reading(wmo, now)
        cdc = _fetch_dwd_cdc_reading(dwd5, now)
        synop_cm: Optional[float] = None
        chosen: Optional[Tuple[float, Optional[float], datetime, str]] = None

        if cdc is not None and poi is not None:
            cdc_cm, cdc_temp, cdc_dt = cdc
            poi_cm, poi_temp, poi_dt = poi
            if (cdc_cm >= 30 and poi_cm < cdc_cm * 0.4) or wmo == "10961":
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

    # Extra Duitse bergstations >= 550 m parallel ophalen
    extra_dwd = [s for s in _load_dwd_cdc_mountain_stations(min_alt=550) if s[0] not in seen_dwd5]
    extra_dwd.sort(key=lambda x: x[5], reverse=True)

    def _fetch_extra(entry: Tuple[str, str, str, float, float, int]) -> Optional[SnowObservation]:
        dwd5, name, bundesland, lat, lng, alt = entry
        cdc = _fetch_dwd_cdc_reading(dwd5, now)
        if cdc is None:
            return None
        return SnowObservation(
            station_id=f"dwd-cdc-{dwd5}",
            name=name,
            country="Duitsland",
            region=normalize_region(bundesland, "Duitsland", lat, lng),
            lat=lat,
            lng=lng,
            altitude=alt,
            snow_depth_cm=cdc[0],
            temp_c=cdc[1],
            measured_at=cdc[2],
            source="Deutscher Wetterdienst (DWD CDC)",
            source_url="https://opendata.dwd.de",
            license="CC BY 4.0",
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_fetch_extra, e) for e in extra_dwd[:45]]
        for fut in as_completed(futs):
            try:
                obs = fut.result()
                if obs is not None:
                    obs_list.append(obs)
            except Exception:
                continue

    log.info("DWD Duitsland: %d stations opgehaald", len(obs_list))
    return obs_list


def _index_fr_station(meta: Dict[str, Tuple[str, str, float, float, int]], sid: str, info: Tuple[str, str, float, float, int]) -> None:
    s = sid.strip()
    if not s:
        return
    meta[s] = info
    stripped = s.lstrip("0")
    if stripped:
        meta[stripped] = info
    if s.isdigit():
        if len(s) <= 8:
            meta[s.zfill(8)] = info
        if len(s) <= 5:
            meta[s.zfill(5)] = info


def _load_fr_station_metadata(resources: List[Dict[str, Any]]) -> Dict[str, Tuple[str, str, float, float, int]]:
    meta: Dict[str, Tuple[str, str, float, float, int]] = {}
    for sid, info in FR_KNOWN_STATIONS.items():
        _index_fr_station(meta, sid, info)

    sess = get_session()
    candidate_urls: List[str] = []
    for res in resources:
        title = str(res.get("title") or "").lower()
        url = str(res.get("url") or "")
        fmt = str(res.get("format") or "").lower()
        if (fmt == "csv" or url.lower().endswith(".csv")) and any(k in title or k in url.lower() for k in ("poste", "station", "liste", "meta")):
            candidate_urls.append(url)
    candidate_urls.append("https://donneespubliques.meteofrance.fr/donnees_libres/Txt/Nivo/postesNivo.csv")

    for url in candidate_urls:
        try:
            r = sess.get(url, timeout=15)
            if r.status_code != 200 or len(r.content) < 100:
                continue
            text = decode_maybe_gzip(r.content)
            first_line = text.splitlines()[0]
            delim = ";" if ";" in first_line else ","
            added = 0
            for row in csv.DictReader(io.StringIO(text), delimiter=delim):
                row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                wigos = row_l.get("geo_id_wigos") or ""
                wigos_tail = wigos.rsplit("-", 1)[-1].strip() if wigos else ""
                sid = (
                    row_l.get("num_poste")
                    or row_l.get("numer_sta")
                    or (wigos_tail if wigos_tail.isdigit() and len(wigos_tail) == 8 else "")
                    or row_l.get("id")
                    or row_l.get("geo_id_wmo")
                    or row_l.get("code")
                    or row_l.get("id_station")
                    or wigos_tail
                )
                lat = safe_float(row_l.get("latitude") or row_l.get("lat"))
                lng = safe_float(row_l.get("longitude") or row_l.get("lon") or row_l.get("lng"))
                if not sid or lat is None or lng is None:
                    continue
                name = row_l.get("nom") or row_l.get("nom_usuel") or row_l.get("name") or f"Nivôse {sid}"
                alt = int(round(safe_float(row_l.get("altitude") or row_l.get("alti") or row_l.get("alt")) or 0))
                dept = row_l.get("departement") or row_l.get("dep") or row_l.get("code_dep") or (sid[:2] if sid.isdigit() and len(sid) == 8 else "")
                info = (name, dept, lat, lng, alt)
                for key_cand in (sid, row_l.get("geo_id_wmo") or "", wigos, wigos_tail):
                    if key_cand:
                        _index_fr_station(meta, key_cand, info)
                added += 1
            if added > 10:
                log.info("Météo-France stationslijst geladen: %d stations uit %s", added, url)
                break
        except Exception:
            continue
    return meta


def _detect_nivo_columns(headers: List[str]) -> Tuple[Optional[str], Optional[str], Optional[str], Optional[str], Optional[str]]:
    lows = [h.strip().lower() for h in headers if h and h.strip()]
    low_set = set(lows)

    def pick(candidates: Tuple[str, ...]) -> Optional[str]:
        for c in candidates:
            if c in low_set:
                return c
        return None

    sid_col = pick((
        "num_poste", "numer_sta", "geo_id_wigos", "geo_id_wmo",
        "id_station", "code_station", "poste", "id_omm", "geo_id_insee", "station", "id",
    ))
    date_col = pick(("validity_time", "date", "aaaammjjhhmn", "aaaammjjhh", "aaaammjj", "date_obs", "dh_obs", "reference_time", "jour", "timestamp"))
    hs_col = pick(("ht_neige", "neigetot06", "neigetot", "neigetotx", "hs", "sss", "htn", "hauteur_neige", "ht_neige_sol", "neige_sol", "epaisseur_neige", "neige"))
    if hs_col is None:
        for k in lows:
            if "neige" in k and not any(bad in k for bad in ("frai", "qual", "etat", "type", "grain", "vent", "q_", "qneige", "ts", "temp", "dens", "hum", "pluie")):
                hs_col = k
                break
    hn_col = pick(("ssfrai", "hneigef", "hn", "neige_fraiche", "neigef", "ht_neige_fraiche"))
    temp_col = pick(("t", "t_air", "temp", "temperature", "tm", "tn"))
    return sid_col, date_col, hs_col, hn_col, temp_col


def _extract_fr_station_id(row_l: Dict[str, str], sid_col: Optional[str]) -> Optional[str]:
    """Geeft voorkeur aan het officiële 8-cijferige Météo-France NUM_POSTE (zoals 74191406 voor Avoriaz)."""
    for key in ("num_poste", "numer_sta"):
        val = (row_l.get(key) or "").strip()
        if val:
            return val.zfill(8) if val.isdigit() and 6 <= len(val) <= 8 else val

    wigos = (row_l.get("geo_id_wigos") or "").strip()
    if wigos:
        tail = wigos.rsplit("-", 1)[-1].strip()
        if tail.isdigit() and 6 <= len(tail) <= 8:
            return tail.zfill(8)

    wmo = (row_l.get("geo_id_wmo") or "").strip()
    if wmo:
        return wmo.zfill(5) if wmo.isdigit() and len(wmo) <= 5 else wmo

    if wigos:
        return wigos.rsplit("-", 1)[-1].strip() or wigos

    if sid_col:
        val = (row_l.get(sid_col) or "").strip()
        if val:
            return val.rsplit("-", 1)[-1].strip() if "-" in val else val
    return None


def _fetch_one_dpobs_station(
    sid: str,
    info: Tuple[str, str, float, float, int],
    headers: Dict[str, str],
) -> Optional[SnowObservation]:
    """Vraagt DPObs (v1 en v2 fallback) op voor één bekend Frans bergstation en zoekt de nieuwste niet-lege sss-waarde."""
    name, dept, lat, lng, alt = info
    sess = get_session()
    for ver in ("v1", "v2"):
        url = f"https://public-api.meteofrance.fr/public/DPObs/{ver}/station/horaire"
        try:
            r = sess.get(url, params={"id_station": sid, "format": "json"}, headers=headers, timeout=10)
            if r.status_code != 200:
                continue
            rows = r.json()
            if not isinstance(rows, list) or not rows:
                continue
            # Scan van nieuw naar oud: bij ochtend-/handmetingen is sss vaak alleen om 06:00/07:00 gevuld
            best_row: Optional[Dict[str, Any]] = None
            best_ts: Optional[datetime] = None
            best_sss: Optional[float] = None
            for row in rows:
                if not isinstance(row, dict):
                    continue
                sss_m = safe_float(row.get("sss") if row.get("sss") is not None else row.get("ht_neige"))
                if sss_m is None or not (0 <= sss_m <= 7.0):
                    continue
                ts = parse_iso_utc(row.get("validity_time") or row.get("date"))
                if best_ts is None or ts > best_ts:
                    best_ts = ts
                    best_row = row
                    best_sss = sss_m
            if best_row is not None and best_ts is not None and best_sss is not None:
                t_raw = safe_float(best_row.get("t"))
                temp_c = round(t_raw - 273.15, 1) if (t_raw is not None and t_raw > 150) else t_raw
                return SnowObservation(
                    station_id=f"mf-{sid}",
                    name=name,
                    country="Frankrijk",
                    region=normalize_region(dept, "Frankrijk", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=round(best_sss * 100.0, 1),
                    temp_c=temp_c,
                    measured_at=best_ts,
                    source="Météo-France (Live API)",
                    source_url="https://meteofrance.com",
                    license="Licence Ouverte",
                )
        except Exception:
            continue
    return None


def fetch_meteo_france() -> List[SnowObservation]:
    """
    Haalt actuele Franse sneeuwmetingen op in volgorde van versheid:
      1a. Live Météo-France DPPaquetObs (v1 + v2 fallback, uurlijks per bergdepartement) bij METEOFRANCE_API_KEY.
      1b. Live Météo-France DPObs (v1 + v2) aanvullend voor bekende bergstations (o.a. Avoriaz 74191406) die niet in DPPaquetObs zaten.
      2.  Live 3-uurlijkse open Météo-France SYNOP (geen API-key nodig).
      3.  data.gouv.fr nivo_{jaar} (handmatige pisteursposten zoals Avoriaz, tot 14 dagen terug) zonder live-metingen te overschrijven.
    """
    obs_by_id: Dict[str, SnowObservation] = {}
    sess = get_session()
    now = datetime.now(timezone.utc)

    # 1a. Live Météo-France API: DPPaquetObs (v1 + v2 fallback parallel voor alle 17 bergdepartementen:
    # Alpen, Pyreneeën, Jura, Massif Central en Vogezen)
    api_live_count = 0
    dpobs_extra_count = 0
    if METEOFRANCE_API_KEY:
        headers = {"apikey": METEOFRANCE_API_KEY}

        def _fetch_dppaquet_dept(dept: str) -> List[SnowObservation]:
            dept_obs: List[SnowObservation] = []
            d_sess = get_session()
            rows = None
            for ver in ("v1", "v2"):
                try:
                    r = d_sess.get(
                        f"https://public-api.meteofrance.fr/public/DPPaquetObs/{ver}/paquet/horaire",
                        params={"id-departement": dept, "format": "json"},
                        headers=headers,
                        timeout=15,
                    )
                    if r.status_code == 200:
                        data = r.json()
                        if isinstance(data, list) and data:
                            rows = data
                            break
                except Exception:
                    continue
            if not rows:
                return dept_obs

            latest_by_sta: Dict[str, Dict[str, Any]] = {}
            for row in rows:
                if not isinstance(row, dict):
                    continue
                sid_raw = str(row.get("geo_id_insee") or row.get("id_station") or row.get("num_poste") or "").strip()
                sss_m = safe_float(row.get("sss") if row.get("sss") is not None else row.get("ht_neige"))
                if not sid_raw or sss_m is None or not (0 <= sss_m <= 7.0):
                    continue
                ts = parse_iso_utc(row.get("validity_time") or row.get("date"))
                prev = latest_by_sta.get(sid_raw)
                if prev is None or ts > prev["_ts"]:
                    row["_ts"] = ts
                    row["_sss_m"] = sss_m
                    latest_by_sta[sid_raw] = row

            for sid_raw, row in latest_by_sta.items():
                sid_norm = sid_raw.zfill(8) if sid_raw.isdigit() and 6 <= len(sid_raw) <= 8 else sid_raw
                lat = safe_float(row.get("lat"))
                lng = safe_float(row.get("lon"))
                known = FR_KNOWN_STATIONS.get(sid_norm) or FR_KNOWN_STATIONS.get(sid_raw)
                if lat is None or lng is None:
                    if not known:
                        continue
                    name, _, lat, lng, alt = known
                else:
                    name = str(row.get("name") or (known[0] if known else f"Météo-France {sid_norm}"))
                    alt = int(round(safe_float(row.get("reference_height") or row.get("altitude")) or (known[4] if known else 0)))
                cm = round(float(row["_sss_m"]) * 100.0, 1)
                t_raw = safe_float(row.get("t"))
                temp_c = round(t_raw - 273.15, 1) if (t_raw is not None and t_raw > 150) else t_raw
                dept_obs.append(
                    SnowObservation(
                        station_id=f"mf-{sid_norm}",
                        name=name,
                        country="Frankrijk",
                        region=normalize_region(dept, "Frankrijk", lat, lng),
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=cm,
                        temp_c=temp_c,
                        measured_at=row["_ts"],
                        source="Météo-France (Live API)",
                        source_url="https://meteofrance.com",
                        license="Licence Ouverte",
                    )
                )
            return dept_obs

        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(_fetch_dppaquet_dept, dept) for dept in FR_MOUNTAIN_DEPTS]
            for fut in as_completed(futs):
                try:
                    for obs in fut.result():
                        prev_obs = obs_by_id.get(obs.station_id)
                        if prev_obs is None or obs.measured_at > prev_obs.measured_at:
                            obs_by_id[obs.station_id] = obs
                except Exception:
                    continue
        api_live_count = len(obs_by_id)

        # 1b. Aanvullend: DPObs (v1 + v2) voor bekende bergstations (zoals Avoriaz 74191406) die nog niet in DPPaquetObs zaten
        missing_known = [
            (sid, info)
            for sid, info in FR_KNOWN_STATIONS.items()
            if len(sid) == 8 and f"mf-{sid}" not in obs_by_id
        ]
        if missing_known:
            with ThreadPoolExecutor(max_workers=6) as pool:
                futs = [pool.submit(_fetch_one_dpobs_station, sid, info, headers) for sid, info in missing_known]
                for fut in as_completed(futs):
                    try:
                        obs = fut.result()
                        if obs is not None and obs.station_id not in obs_by_id:
                            obs_by_id[obs.station_id] = obs
                            dpobs_extra_count += 1
                    except Exception:
                        continue

    # 2. Live 3-uurlijkse open Météo-France SYNOP (zonder API-key, altijd actueel van vandaag)
    synop_live_count = 0
    for where_clause in ("ht_neige > 0", "ht_neige IS NOT NULL AND altitude >= 500"):
        try:
            r = sess.get(
                "https://public.opendatasoft.com/api/explore/v2.1/catalog/datasets/donnees-synop-essentielles-omm/records",
                params={"where": where_clause, "order_by": "date DESC", "limit": 100},
                timeout=15,
            )
            if r.status_code != 200:
                continue
            for rec in r.json().get("results", []):
                ts = parse_iso_utc(rec.get("date"))
                if (now - ts).total_seconds() > 36 * 3600:
                    continue
                coords = rec.get("coordonnees") or {}
                lat = safe_float(coords.get("lat"))
                lng = safe_float(coords.get("lon"))
                hs_m = safe_float(rec.get("ht_neige"))
                sid_raw = str(rec.get("numer_sta") or "").strip()
                if not sid_raw or lat is None or lng is None or hs_m is None:
                    continue
                if not (41.0 <= lat <= 51.5 and -5.5 <= lng <= 10.0):
                    continue
                alt = int(round(safe_float(rec.get("altitude")) or 0))
                cm = round(hs_m * 100.0, 1)
                if cm < 1.0 and alt < 500:
                    continue
                sid_key = f"mf-{sid_raw}"
                if sid_key in obs_by_id and obs_by_id[sid_key].measured_at >= ts:
                    continue
                ssfrai_m = safe_float(rec.get("ssfrai"))
                new_cm = round(ssfrai_m * 100.0, 1) if ssfrai_m is not None and ssfrai_m >= 0 else None
                t_raw = safe_float(rec.get("t"))
                temp_c = round(t_raw - 273.15, 1) if (t_raw is not None and t_raw > 150) else t_raw
                dept = str(rec.get("nom_dept") or rec.get("code_dep") or "")
                obs_by_id[sid_key] = SnowObservation(
                    station_id=sid_key,
                    name=str(rec.get("nom") or f"Météo-France {sid_raw}"),
                    country="Frankrijk",
                    region=normalize_region(dept, "Frankrijk", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=cm,
                    new_24h_cm=sanitize_reported_new24(new_cm, cm),
                    temp_c=temp_c,
                    measured_at=ts,
                    source="Météo-France (SYNOP)",
                    source_url="https://meteofrance.com",
                    license="Licence Ouverte",
                )
                synop_live_count += 1
        except Exception:
            continue

    # 3. Aanvulling voor handmatige pisteursposten (zoals Avoriaz 74191406): data.gouv.fr nivo_{jaar} (tot 14 dagen terug)
    nivo_cutoff = now - timedelta(days=14)
    nivo_added_count = 0
    try:
        ds = sess.get(
            "https://www.data.gouv.fr/api/1/datasets/archive-reseau-nivo-meteorologique/",
            timeout=HTTP_TIMEOUT,
        ).json()
        resources = ds.get("resources", [])
        station_meta = _load_fr_station_metadata(resources)

        years_wanted = (str(now.year), str(now.year - 1))
        nivo_res = []
        for r in resources:
            title = str(r.get("title") or "").lower()
            url_str = str(r.get("url") or "")
            url_low = url_str.lower()
            if any(k in title or k in url_low for k in ("poste", "liste", "descriptif", "doc")):
                continue
            if "nivo" in title or "nivo" in url_low:
                for y in years_wanted:
                    if y in title or y in url_low:
                        nivo_res.append((y, title, url_str))
                        break
        nivo_res.sort(key=lambda x: (x[0], x[1]), reverse=True)

        for _, res_title, res_url in nivo_res[:2]:
            r = sess.get(res_url, timeout=45)
            if r.status_code != 200 or len(r.content) < 100:
                continue
            text = decode_maybe_gzip(r.content)
            lines = text.splitlines()
            if len(lines) < 2:
                continue
            delim = ";" if ";" in lines[0] else ","
            reader = csv.DictReader(io.StringIO(text), delimiter=delim)
            raw_headers = reader.fieldnames or []
            sid_col, date_col, hs_col, hn_col, temp_col = _detect_nivo_columns(raw_headers)

            latest_per_sta: Dict[str, Tuple[datetime, float, Optional[float], Optional[float], Optional[Tuple[str, str, float, float, int]]]] = {}
            total_rows_read = 0
            recent_rows = 0
            max_ts_seen: Optional[datetime] = None

            if sid_col and date_col and hs_col:
                for row in reader:
                    total_rows_read += 1
                    row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                    date_val = row_l.get(date_col)
                    if not date_val:
                        continue
                    ts = parse_iso_utc(date_val)
                    if max_ts_seen is None or ts > max_ts_seen:
                        max_ts_seen = ts
                    if ts < nivo_cutoff:
                        continue
                    sid_raw = _extract_fr_station_id(row_l, sid_col)
                    hs_raw = safe_float(row_l.get(hs_col))
                    if not sid_raw or hs_raw is None or hs_raw < 0 or hs_raw > 700:
                        continue
                    recent_rows += 1
                    prev = latest_per_sta.get(sid_raw)
                    if prev is not None and ts < prev[0]:
                        continue
                    hn_raw = safe_float(row_l.get(hn_col)) if hn_col else None
                    t_raw = safe_float(row_l.get(temp_col)) if temp_col else None
                    temp_c = round(t_raw - 273.15, 1) if (t_raw is not None and t_raw > 150) else t_raw

                    inline_meta: Optional[Tuple[str, str, float, float, int]] = None
                    i_lat = safe_float(row_l.get("lat") or row_l.get("latitude"))
                    i_lng = safe_float(row_l.get("lon") or row_l.get("lng") or row_l.get("longitude"))
                    if i_lat is not None and i_lng is not None:
                        i_name = row_l.get("name") or row_l.get("nom_usuel") or row_l.get("nom") or f"Nivôse {sid_raw}"
                        i_alt = int(round(safe_float(row_l.get("altitude") or row_l.get("alti") or row_l.get("alt")) or 0))
                        i_dept = sid_raw[:2] if (sid_raw.isdigit() and len(sid_raw) == 8 and sid_raw[:2] in FR_DEPT_MAP) else ""
                        inline_meta = (i_name, i_dept, i_lat, i_lng, i_alt)

                    latest_per_sta[sid_raw] = (ts, hs_raw, hn_raw, temp_c, inline_meta)

            max_hs_seen = max((v[1] for v in latest_per_sta.values()), default=0.0)
            has_frac = any((0 < v[1] < 10 and (v[1] % 1) != 0) for v in latest_per_sta.values())
            hs_in_meters = (hs_col in {"ht_neige", "sss"} and max_hs_seen <= 10.0) or (max_hs_seen <= 7.0 and has_frac)

            matched_here = 0
            for sid_raw, (ts, hs_raw, hn_raw, temp_c, inline_meta) in latest_per_sta.items():
                cm = round(hs_raw * 100.0, 1) if hs_in_meters else round(hs_raw, 1)
                if not (0 <= cm <= 700):
                    continue
                new_cm: Optional[float] = None
                if hn_raw is not None and hn_raw >= 0:
                    new_cm = round(hn_raw * 100.0, 1) if (hs_in_meters and hn_raw <= 3.0) else round(hn_raw, 1)

                m = (
                    station_meta.get(sid_raw)
                    or station_meta.get(sid_raw.lstrip("0"))
                    or (station_meta.get(sid_raw.zfill(8)) if sid_raw.isdigit() and len(sid_raw) <= 8 else None)
                    or (station_meta.get(sid_raw.zfill(5)) if sid_raw.isdigit() and len(sid_raw) <= 5 else None)
                    or inline_meta
                )
                if not m:
                    continue
                sid_key = f"mf-{sid_raw}"
                if sid_key in obs_by_id and obs_by_id[sid_key].measured_at >= ts:
                    continue
                name, dept, lat, lng, alt = m
                if not (41.0 <= lat <= 51.5 and -5.5 <= lng <= 10.0):
                    continue
                obs_by_id[sid_key] = SnowObservation(
                    station_id=sid_key,
                    name=name,
                    country="Frankrijk",
                    region=normalize_region(dept, "Frankrijk", lat, lng),
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=cm,
                    new_24h_cm=sanitize_reported_new24(new_cm, cm),
                    temp_c=temp_c,
                    measured_at=ts,
                    source="Météo-France (Réseau Nivôse)",
                    source_url="https://www.data.gouv.fr/datasets/archive-reseau-nivo-meteorologique",
                    license="Licence Ouverte",
                )
                matched_here += 1
                nivo_added_count += 1

            log.info(
                "Météo-France %s: %d rijen (max_date=%s) -> %d recent (<=14d), %d gekoppeld",
                res_title, total_rows_read, max_ts_seen.strftime("%Y-%m-%d") if max_ts_seen else None, recent_rows, matched_here,
            )
            if matched_here > 0:
                break
    except Exception as exc:
        log.warning("Météo-France data.gouv.fr fout: %s", exc)

    obs_list = list(obs_by_id.values())
    avoriaz = obs_by_id.get("mf-74191406")
    log.info(
        "Météo-France Frankrijk: %d stations (DPPaquetObs=%d, DPObs=%d, SYNOP=%d, NIVO<=14d=%d) | Avoriaz (74191406): %s",
        len(obs_list),
        api_live_count,
        dpobs_extra_count,
        synop_live_count,
        nivo_added_count,
        f"{avoriaz.snow_depth_cm} cm ({avoriaz.measured_at.strftime('%Y-%m-%d %H:%M UTC')}, {avoriaz.source})" if avoriaz else "niet in recente bronnen",
    )
    return obs_list


def _fetch_one_smhi(st: Dict[str, Any]) -> Optional[SnowObservation]:
    key = st.get("key")
    if not key:
        return None
    data_url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/latest-months/data.json"
    try:
        r = get_session().get(data_url, timeout=8)
        if r.status_code != 200:
            return None
        vals = r.json().get("value", [])
        if not vals:
            return None
        last = vals[-1]
        depth_m = safe_float(last.get("value"))
        if depth_m is None:
            return None
        lat = float(st.get("latitude", 0))
        lng = float(st.get("longitude", 0))
        ts_ms = last.get("date")
        ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc) if ts_ms else datetime.now(timezone.utc)
        return SnowObservation(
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
    except Exception:
        return None


def fetch_smhi_sweden() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    param_url = "https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8.json"
    try:
        meta = get_session().get(param_url, timeout=HTTP_TIMEOUT).json()
        stations = [s for s in meta.get("station", []) if s.get("active")][:120]
        with ThreadPoolExecutor(max_workers=10) as pool:
            futs = [pool.submit(_fetch_one_smhi, st) for st in stations]
            for fut in as_completed(futs):
                try:
                    obs = fut.result()
                    if obs is not None:
                        obs_list.append(obs)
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
        resp = get_session().get("https://opendata.fmi.fi/wfs", params=params, timeout=HTTP_TIMEOUT)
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
        ("16021", "Passo Rolle", "Italië", "Trentino", 46.298, 11.787, 2004),
        ("16022", "Paganella", "Italië", "Trentino", 46.143, 11.037, 2129),
        ("16008", "Passo Resia", "Italië", "Zuid-Tirol", 46.830, 10.506, 1525),
        ("07497", "Bourg-Saint-Maurice", "Frankrijk", "Savoie", 45.613, 6.763, 865),
        ("07591", "Embrun", "Frankrijk", "Hautes-Alpes", 44.566, 6.502, 871),
        ("07560", "Mont Aigoual", "Frankrijk", "Massif Central", 44.122, 3.581, 1567),
    ]
    for idx, (wmo, name, country, region, lat, lng, alt) in enumerate(wmo_stations):
        if idx > 0:
            time.sleep(0.4)
        snow_cm = fetch_single_ogimet_snow_cm(wmo, hours_back=24)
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
    sess = get_session()
    meta_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d/metadata"
    data_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d"
    now = datetime.now(timezone.utc)
    today_str = now.strftime("%Y-%m-%d")
    proxy_cutoff = (now - timedelta(days=14)).strftime("%Y-%m-%d")

    try:
        meta_resp = sess.get(meta_url, timeout=HTTP_TIMEOUT)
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
        for i in range(0, len(matched_kids), 6):
            batch_ids = matched_kids[i : i + 6]
            try:
                resp = sess.get(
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
                time.sleep(0.05)
            except Exception:
                continue
    except Exception as exc:
        log.warning("GeoSphere archief-backfill fout: %s", exc)

    log.info("GeoSphere Austria archief-backfill (1880+): %d dagwaarden verwerkt", total_rows)
    return total_rows


def backfill_dwd_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    sess = get_session()
    hist_index_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/"
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_de = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Duitsland'"
    ).fetchall()

    dwd_targets: Dict[str, Tuple[str, float, float, int]] = {}
    for wmo, dwd5, _, _, lat, lng, alt in KEY_DWD_STATIONS:
        dwd_targets[dwd5] = (f"dwd-{wmo}", lat, lng, alt)
    for l_sid, l_lat, l_lng, l_alt in live_de:
        if l_sid.startswith("dwd-cdc-"):
            dwd5 = l_sid.replace("dwd-cdc-", "").zfill(5)
            dwd_targets[dwd5] = (l_sid, float(l_lat), float(l_lng), int(l_alt))

    try:
        idx_resp = sess.get(hist_index_url, timeout=HTTP_TIMEOUT)
        idx_resp.raise_for_status()
        idx_html = idx_resp.text

        def _download_dwd(dwd5: str, meta: Tuple[str, float, float, int]) -> List[Tuple[str, str, float, str]]:
            own_sid, lat, lng, alt = meta
            match = re.search(rf'href="(tageswerte_KL_{dwd5}_[^"]+_hist\.zip)"', idx_html)
            if not match:
                return []
            zresp = get_session().get(hist_index_url + match.group(1), timeout=30)
            if zresp.status_code != 200:
                return []
            target_entries: Dict[str, bool] = {own_sid: True}
            for l_sid, l_lat, l_lng, l_alt in live_de:
                if l_sid != own_sid and haversine_km(lat, lng, float(l_lat), float(l_lng)) <= 6.0 and abs(int(l_alt) - alt) <= 500:
                    target_entries[l_sid] = False
            rows_out: List[Tuple[str, str, float, str]] = []
            with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_tag_")]
                if not prod_files:
                    return []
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
                                rows_out.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
            return rows_out

        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(_download_dwd, dwd5, meta) for dwd5, meta in dwd_targets.items()]
            for fut in as_completed(futs):
                try:
                    batch = fut.result()
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)
                except Exception:
                    continue

        log.info("DWD CDC archief-backfill (%d stations): %d dagwaarden verwerkt", len(dwd_targets), total_rows)
    except Exception as exc:
        log.warning("DWD archief-backfill fout: %s", exc)
    return total_rows


def backfill_meteoswiss_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_ch = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Zwitserland'"
    ).fetchall()

    smn_list = _load_meteoswiss_snow_catalog("smn") or list(METEOSWISS_FALLBACK_STATIONS)
    nime_list = _load_meteoswiss_snow_catalog("nime")

    tasks: List[Tuple[str, str, Dict[str, bool]]] = []
    seen_low: Set[str] = set()
    for collection, st_list in (("smn", smn_list), ("nime", nime_list)):
        for abbr, _, _, lat, lng, alt in st_list:
            low = abbr.lower()
            if low in seen_low:
                continue
            sid = f"meteoswiss-{low}"
            target_entries: Dict[str, bool] = {}
            for l_sid, l_lat, l_lng, l_alt in live_ch:
                if l_sid == sid:
                    target_entries[l_sid] = True
                elif haversine_km(lat, lng, float(l_lat), float(l_lng)) <= 4.5 and abs(int(l_alt) - alt) <= 250:
                    target_entries.setdefault(l_sid, False)
            if target_entries:
                seen_low.add(low)
                tasks.append((collection, low, target_entries))

    def _download_ch(collection: str, low: str, target_entries: Dict[str, bool]) -> List[Tuple[str, str, float, str]]:
        hist_url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-{collection}/{low}/ogd-{collection}_{low}_d_historical.csv"
        resp = get_session().get(hist_url, timeout=20)
        if resp.status_code != 200:
            return []
        rows_out: List[Tuple[str, str, float, str]] = []
        for row in csv.DictReader(io.StringIO(decode_maybe_gzip(resp.content)), delimiter=";"):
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
                    rows_out.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
            except ValueError:
                continue
        return rows_out

    done_series = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_download_ch, col, low, targets) for col, low, targets in tasks]
        for fut in as_completed(futs):
            try:
                batch = fut.result()
                if batch:
                    done_series += 1
                    total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue

    log.info("MeteoSwiss SMN+NIME archief-backfill (%d reeksen): %d dagwaarden verwerkt", done_series, total_rows)
    return total_rows


def backfill_smhi_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    smhi_sids = [r[0] for r in conn.execute("SELECT station_id FROM stations WHERE station_id LIKE 'smhi-%'").fetchall()]

    def _download_smhi(sid: str) -> List[Tuple[str, str, float, str]]:
        key = sid.replace("smhi-", "")
        url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/corrected-archive/data.csv"
        resp = get_session().get(url, timeout=15)
        if resp.status_code != 200:
            return []
        rows_out: List[Tuple[str, str, float, str]] = []
        for line in resp.text.splitlines():
            if not re.match(r"^\d{4}-\d{2}-\d{2};", line):
                continue
            parts = line.split(";")
            depth_m = safe_float(parts[2]) if len(parts) >= 3 else None
            if depth_m is not None and 0 <= depth_m <= 7.0:
                rows_out.append((sid, parts[0], round(depth_m * 100.0, 1), "own_archive"))
        return rows_out

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(_download_smhi, sid) for sid in smhi_sids]
        for fut in as_completed(futs):
            try:
                batch = fut.result()
                if batch:
                    total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue

    log.info("SMHI archief-backfill (%d stations): %d dagwaarden verwerkt", len(smhi_sids), total_rows)
    return total_rows


def backfill_meteo_france_quot(conn: sqlite3.Connection) -> int:
    """
    Streamt de dagelijkse sneeuwhistorie (NEIGETOT06, vanaf 1950) uit Météo-France
    'donnees-climatologiques-de-base-quotidiennes' (autres-parametres) met minimaal geheugenverbruik.
    """
    total_rows = 0
    sess = get_session()
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_fr = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Frankrijk'"
    ).fetchall()
    if not live_fr:
        return 0

    live_by_num: Dict[str, str] = {}
    wanted_depts: Set[str] = set()
    for sid, _, _, _ in live_fr:
        raw_id = sid.replace("mf-", "")
        live_by_num[raw_id] = sid
        if raw_id.isdigit() and len(raw_id) <= 8:
            z8 = raw_id.zfill(8)
            live_by_num[z8] = sid
            live_by_num[raw_id.lstrip("0")] = sid
            if len(raw_id) == 8 and raw_id[:2] in FR_DEPT_MAP:
                wanted_depts.add(raw_id[:2])
    if not wanted_depts:
        wanted_depts = set(FR_MOUNTAIN_DEPTS)

    try:
        ds = sess.get(
            "https://www.data.gouv.fr/api/1/datasets/donnees-climatologiques-de-base-quotidiennes/",
            timeout=HTTP_TIMEOUT,
        ).json()
        resources = ds.get("resources", [])
        selected_urls: List[Tuple[str, str]] = []
        for res in resources:
            title = str(res.get("title") or "")
            url = str(res.get("url") or "")
            comb = f"{title} {url}".lower()
            if "autres-parametres" not in comb:
                continue
            m = re.search(r"q_(\d{2})_", comb)
            if not m:
                continue
            if m.group(1) in wanted_depts and ("previous" in comb or "latest" in comb):
                selected_urls.append((title or url, url))

        log.info("Météo-France QUOT archief: %d departementsbestanden gevonden voor %d departementen", len(selected_urls), len(wanted_depts))
        post_to_targets_cache: Dict[str, List[Tuple[str, bool]]] = {}

        for title, url in selected_urls:
            try:
                with sess.get(url, timeout=60, stream=True) as r:
                    if r.status_code != 200:
                        continue
                    r.raw.decode_content = False
                    peek = r.raw.read(2)
                    if not peek:
                        continue
                    is_gz = peek == b"\x1f\x8b"
                    raw_stream = io.BufferedReader(_PrefixedRawStream(peek, r.raw))
                    text_stream = io.TextIOWrapper(
                        gzip.GzipFile(fileobj=raw_stream) if is_gz else raw_stream,
                        encoding="utf-8",
                        errors="replace",
                    )

                    header_line = text_stream.readline()
                    if not header_line:
                        continue
                    delim = ";" if ";" in header_line else ","
                    headers = [h.strip().upper() for h in header_line.split(delim)]
                    col_idx = {h: idx for idx, h in enumerate(headers)}
                    idx_post = col_idx.get("NUM_POSTE")
                    idx_date = col_idx.get("AAAAMMJJ")
                    idx_snow = col_idx.get("NEIGETOT06") if "NEIGETOT06" in col_idx else col_idx.get("NEIGETOTX")
                    idx_lat = col_idx.get("LAT")
                    idx_lon = col_idx.get("LON")
                    idx_alt = col_idx.get("ALTI")
                    if idx_post is None or idx_date is None or idx_snow is None:
                        continue

                    batch: List[Tuple[str, str, float, str]] = []
                    for line in text_stream:
                        parts = line.split(delim)
                        if idx_snow >= len(parts):
                            continue
                        snow_str = parts[idx_snow].strip()
                        if not snow_str:
                            continue
                        cm = safe_float(snow_str)
                        if cm is None or not (0 <= cm <= 700):
                            continue
                        num_poste = parts[idx_post].strip()
                        if not num_poste:
                            continue
                        num_norm = num_poste.zfill(8) if num_poste.isdigit() and len(num_poste) <= 8 else num_poste

                        targets = post_to_targets_cache.get(num_norm)
                        if targets is None:
                            targets = []
                            exact_sid = live_by_num.get(num_norm) or live_by_num.get(num_poste) or live_by_num.get(num_poste.lstrip("0"))
                            if exact_sid:
                                targets.append((exact_sid, True))
                            elif idx_lat is not None and idx_lon is not None and idx_alt is not None and max(idx_lat, idx_lon, idx_alt) < len(parts):
                                p_lat = safe_float(parts[idx_lat])
                                p_lng = safe_float(parts[idx_lon])
                                p_alt = safe_float(parts[idx_alt])
                                if p_lat is not None and p_lng is not None and p_alt is not None:
                                    for l_sid, l_lat, l_lng, l_alt in live_fr:
                                        if haversine_km(p_lat, p_lng, float(l_lat), float(l_lng)) <= 2.5 and abs(int(l_alt) - int(round(p_alt))) <= 150:
                                            targets.append((l_sid, False))
                            post_to_targets_cache[num_norm] = targets

                        if not targets:
                            continue
                        d_raw = parts[idx_date].strip()
                        if len(d_raw) != 8:
                            continue
                        iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                        cm_r = round(cm, 1)
                        for t_sid, is_own in targets:
                            if not is_own and iso_d >= proxy_cutoff:
                                continue
                            batch.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))

                        if len(batch) >= 20000:
                            total_rows += insert_daily_history_batch(conn, batch)
                            batch.clear()

                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)
            except Exception as exc:
                log.debug("Météo-France QUOT %s fout: %s", title, exc)
                continue

        log.info("Météo-France QUOT archief-backfill (1950+): %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("Météo-France QUOT archief fout: %s", exc)
    return total_rows


class _PrefixedRawStream(io.RawIOBase):
    """Stream-wrapper die de 2 vooraf gelezen magic-bytes terugzet voor streaming gzip."""

    def __init__(self, prefix: bytes, raw: Any) -> None:
        self._prefix = prefix
        self._raw = raw

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        if self._prefix:
            if size is None or size < 0 or size >= len(self._prefix):
                out = self._prefix
                self._prefix = b""
                if size is None or size < 0:
                    return out + self._raw.read()
                rem = size - len(out)
                return out + (self._raw.read(rem) if rem > 0 else b"")
            out = self._prefix[:size]
            self._prefix = self._prefix[size:]
            return out
        return self._raw.read(size)

    def readinto(self, b: bytearray) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def backfill_meteo_france_nivose(conn: sqlite3.Connection) -> int:
    total_rows = 0
    sess = get_session()
    try:
        meta = sess.get("https://www.data.gouv.fr/api/1/datasets/archive-reseau-nivo-meteorologique/", timeout=HTTP_TIMEOUT).json()
        resources = [
            r for r in meta.get("resources", [])
            if "nivo" in str(r.get("title", "")).lower()
            and not any(k in str(r.get("title", "")).lower() for k in ("poste", "liste", "descriptif", "doc"))
        ]
        resources.sort(key=lambda r: str(r.get("title", "")), reverse=True)
        for res in resources[:35]:
            try:
                r = sess.get(res["url"], timeout=45)
                if r.status_code != 200 or len(r.content) < 100:
                    continue
                text = decode_maybe_gzip(r.content)
                lines = text.splitlines()
                if len(lines) < 2:
                    continue
                delim = ";" if ";" in lines[0] else ","
                reader = csv.DictReader(io.StringIO(text), delimiter=delim)
                sid_col, date_col, hs_col, _, _ = _detect_nivo_columns(reader.fieldnames or [])
                if not (sid_col and date_col and hs_col):
                    continue
                parsed_rows: List[Tuple[str, str, float]] = []
                for row in reader:
                    row_l = {k.strip().lower(): (v.strip() if v else "") for k, v in row.items() if k}
                    sid_raw = _extract_fr_station_id(row_l, sid_col)
                    d_raw = row_l.get(date_col) or ""
                    hs_raw = safe_float(row_l.get(hs_col))
                    if not sid_raw or not d_raw or hs_raw is None or hs_raw < 0 or hs_raw > 700:
                        continue
                    iso_d = parse_iso_utc(d_raw).strftime("%Y-%m-%d")
                    parsed_rows.append((f"mf-{sid_raw}", iso_d, hs_raw))
                if not parsed_rows:
                    continue
                max_hs = max(x[2] for x in parsed_rows)
                hs_in_m = (hs_col in {"ht_neige", "sss"} and max_hs <= 10.0) or max_hs <= 7.0
                batch = [
                    (sid, iso_d, round(val * 100.0, 1) if hs_in_m else round(val, 1), "own_archive")
                    for sid, iso_d, val in parsed_rows
                    if 0 <= (val * 100.0 if hs_in_m else val) <= 700
                ]
                total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue
        log.info("Météo-France Nivôse archief-backfill: %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("Météo-France Nivôse archief fout: %s", exc)
    return total_rows


def _clean_ultrasonic_daily_series(by_day: Dict[str, float], altitude: int) -> Dict[str, float]:
    """
    Filtert typische ultrasoon-sensorfouten uit ruwe dagwaarden (zoals zomergras/onderhoud in jul–okt
    of kortstondige 600 cm-pieken) met behoud van echte winterrecords.
    """
    step1: Dict[str, float] = {}
    for obs_date, val in by_day.items():
        month = int(obs_date[5:7])
        if altitude < 2500:
            if month in (7, 8, 9) and val > 60.0:
                continue
            if month == 10 and val > 150.0:
                continue
            if val > 450.0:
                continue
        step1[obs_date] = val

    dates = sorted(step1.keys())
    if len(dates) < 5:
        return step1

    dts = [datetime.strptime(d, "%Y-%m-%d") for d in dates]
    vals = [step1[d] for d in dates]
    cleaned: Dict[str, float] = {}
    n = len(dates)
    lo = 0
    hi = 0
    for i in range(n):
        d_i = dts[i]
        while lo < i and (d_i - dts[lo]).days > 7:
            lo += 1
        while hi < n and (dts[hi] - d_i).days <= 7:
            hi += 1
        neigh = sorted(vals[j] for j in range(lo, hi) if j != i)
        if len(neigh) >= 4:
            med = neigh[len(neigh) // 2]
            if vals[i] > med + 100.0:
                continue
        cleaned[dates[i]] = vals[i]
    return cleaned


def backfill_southtyrol_history(conn: sqlite3.Connection) -> int:
    """
    Haalt de officiële sneeuwhoogte-historie (HS in cm, vanaf 2014) op bij Wetter Südtirol / Provinz Bozen
    via /services/meteo/v1/timeseries (CC0 / Open Data).
    Gebruikt 2-jaars blokken met dagmediaan (tegen ultrasoon-pieken) en slaat reeds gearchiveerde blokken over.
    """
    total_rows = 0
    sess = get_session()
    now = datetime.now(timezone.utc)
    proxy_cutoff = (now - timedelta(days=14)).strftime("%Y-%m-%d")
    recent_skip_cutoff = (now - timedelta(days=30)).strftime("%Y-%m-%d")

    live_it = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Italië'"
    ).fetchall()
    if not live_it:
        return 0

    base = "https://geoservices.buergernetz.bz.it/services/meteo/v1"
    try:
        hs_resp = sess.get(f"{base}/sensors", params={"sensor_code": "HS"}, timeout=HTTP_TIMEOUT)
        if hs_resp.status_code != 200:
            return 0
        hs_scodes: Set[str] = {
            str(item.get("SCODE") or "").strip()
            for item in (hs_resp.json() if isinstance(hs_resp.json(), list) else [])
            if str(item.get("SCODE") or "").strip()
        }
        if not hs_scodes:
            return 0

        scode_coords: Dict[str, Tuple[float, float, int]] = {}
        try:
            gj_resp = sess.get(f"{base}/station/data/geojson/stations.geojson", timeout=HTTP_TIMEOUT)
            if gj_resp.status_code == 200:
                for feat in (gj_resp.json().get("features") or []):
                    fid = str(feat.get("id") or "").strip()
                    coords = (feat.get("geometry") or {}).get("coordinates") or []
                    if fid in hs_scodes and len(coords) >= 2:
                        alt = int(round(coords[2] if len(coords) > 2 else (safe_float((feat.get("properties") or {}).get("altitude")) or 0)))
                        scode_coords[fid] = (float(coords[1]), float(coords[0]), alt)
        except Exception:
            pass

        if len(scode_coords) < len(hs_scodes):
            try:
                st_resp = sess.get(f"{base}/stations", timeout=HTTP_TIMEOUT)
                if st_resp.status_code == 200:
                    for feat in (st_resp.json().get("features") or []):
                        p = feat.get("properties") or {}
                        sc = str(p.get("SCODE") or "").strip()
                        if sc in hs_scodes and sc not in scode_coords:
                            lat = safe_float(p.get("LAT"))
                            lng = safe_float(p.get("LONG"))
                            alt = int(round(safe_float(p.get("ALT")) or 0))
                            if lat is not None and lng is not None:
                                scode_coords[sc] = (lat, lng, alt)
            except Exception:
                pass

        if not scode_coords:
            return 0

        # Koppel elk live station in Italië aan zijn eigen SCODE (<= 0.5 km, <= 40 m) of dichtstbijzijnde BZ-sensor (<= 8 km, <= 350 m)
        scode_to_targets: Dict[str, List[Tuple[str, bool]]] = {}
        for sid, s_lat, s_lng, s_alt in live_it:
            scored: List[Tuple[float, str, bool]] = []
            for sc, (b_lat, b_lng, b_alt) in scode_coords.items():
                dist = haversine_km(float(s_lat), float(s_lng), b_lat, b_lng)
                alt_diff = abs(int(s_alt) - b_alt)
                is_own = dist <= 0.5 and alt_diff <= 40
                if is_own or (dist <= 8.0 and alt_diff <= 350):
                    scored.append((0.0 if is_own else (dist + alt_diff / 250.0), sc, is_own))
            if scored:
                scored.sort(key=lambda x: x[0])
                _, best_sc, is_own = scored[0]
                scode_to_targets.setdefault(best_sc, []).append((sid, is_own))

        if not scode_to_targets:
            return 0

        # Bouw 2-jaars blokken vanaf 2014-10-01 (API-limiet is 120.000 rijen per request; 2 jaar = ~105.000 rijen)
        chunks: List[Tuple[str, str, str, str]] = []
        end_limit = now + timedelta(days=1)
        cur_year = 2014
        while True:
            c_start = datetime(cur_year, 10, 1, tzinfo=timezone.utc)
            if c_start >= end_limit:
                break
            c_end = min(datetime(cur_year + 2, 10, 1, tzinfo=timezone.utc), end_limit)
            chunks.append(
                (
                    c_start.strftime("%Y%m%d0000"),
                    c_end.strftime("%Y%m%d0000"),
                    c_start.strftime("%Y-%m-%d"),
                    c_end.strftime("%Y-%m-%d"),
                )
            )
            cur_year += 2

        # Bepaal per (scode, chunk) of downloaden nog nodig is (sla reeds gevulde historische blokken over)
        tasks: List[Tuple[str, str, str, List[Tuple[str, bool]]]] = []
        for sc, targets in scode_to_targets.items():
            for d_from, d_to, day_from, day_to in chunks:
                active_targets: List[Tuple[str, bool]] = []
                for t_sid, is_own in targets:
                    if day_to < recent_skip_cutoff:
                        existing_cnt = conn.execute(
                            "SELECT COUNT(*) FROM daily_history WHERE station_id = ? AND obs_date >= ? AND obs_date < ?",
                            (t_sid, day_from, day_to),
                        ).fetchone()[0]
                        if existing_cnt >= 250:
                            continue
                    active_targets.append((t_sid, is_own))
                if active_targets:
                    tasks.append((sc, d_from, d_to, active_targets))

        if not tasks:
            log.info("Wetter Südtirol archief-backfill: alle blokken reeds aanwezig in database")
            return 0

        def _download_bz_chunk(
            sc: str,
            d_from: str,
            d_to: str,
            targets: List[Tuple[str, bool]],
        ) -> List[Tuple[str, str, float, str]]:
            url = f"{base}/timeseries"
            try:
                r = get_session().get(
                    url,
                    params={
                        "station_code": sc,
                        "sensor_code": "HS",
                        "date_from": d_from,
                        "date_to": d_to,
                        "output_format": "CSV",
                    },
                    timeout=45,
                )
                if r.status_code != 200 or not r.content:
                    return []
                by_day: Dict[str, List[float]] = {}
                for line in r.text.splitlines()[1:]:
                    if "," not in line:
                        continue
                    dt_part, val_part = line.split(",", 1)
                    if len(dt_part) < 10 or dt_part[4] != "-":
                        continue
                    cm = safe_float(val_part)
                    if cm is None or not (0.0 <= cm <= 700.0):
                        continue
                    by_day.setdefault(dt_part[:10], []).append(cm)

                day_medians: Dict[str, float] = {}
                for obs_date, vals in by_day.items():
                    vals.sort()
                    day_medians[obs_date] = round(vals[len(vals) // 2], 1)

                sensor_alt = scode_coords.get(sc, (0.0, 0.0, 2000))[2]
                cleaned_days = _clean_ultrasonic_daily_series(day_medians, sensor_alt)

                rows_out: List[Tuple[str, str, float, str]] = []
                for obs_date, med in cleaned_days.items():
                    for t_sid, is_own in targets:
                        if not is_own and obs_date >= proxy_cutoff:
                            continue
                        rows_out.append((t_sid, obs_date, med, "own_archive" if is_own else "proxy_archive"))
                return rows_out
            except Exception:
                return []

        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(_download_bz_chunk, sc, df, dt, tgts) for sc, df, dt, tgts in tasks]
            for fut in as_completed(futs):
                try:
                    batch = fut.result()
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)
                except Exception:
                    continue

        log.info(
            "Wetter Südtirol archief-backfill (%d sensoren, %d blokken): %d dagwaarden verwerkt",
            len(scode_to_targets),
            len(tasks),
            total_rows,
        )
    except Exception as exc:
        log.warning("Wetter Südtirol archief-backfill fout: %s", exc)
    return total_rows


def backfill_italy_zenodo_history(conn: sqlite3.Connection) -> int:
    """
    Vult Italiaanse bergstations (Zuid-Tirol Meteomont/Eurac, Trentino, Lombardije, Friuli) aan met
    dagelijkse sneeuwhistorie (1980–2020) uit het open-data Alpenarchief (Matiu et al. 2021, Zenodo 5109574, CC BY 4.0).
    Overschrijft nooit eigen archieven van Wetter Südtirol wanneer een station al >= 5 eigen archiefjaren heeft.
    """
    total_rows = 0
    sess = get_session()
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")

    live_it = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Italië'"
    ).fetchall()
    if not live_it:
        return 0

    own_years_by_sid: Dict[str, int] = {
        str(r[0]): int(r[1])
        for r in conn.execute(
            """
            SELECT d.station_id, COUNT(DISTINCT substr(d.obs_date, 1, 4))
            FROM daily_history d
            JOIN stations s ON s.station_id = d.station_id
            WHERE s.country = 'Italië' AND d.origin = 'own_archive'
            GROUP BY d.station_id
            """
        ).fetchall()
    }

    providers = ("IT_BZ", "IT_TN", "IT_LOMBARDIA", "IT_FVG")
    zenodo_base = "https://zenodo.org/api/records/5109574/files"
    try:
        m_resp = sess.get(f"{zenodo_base}/meta_all.csv/content", timeout=HTTP_TIMEOUT)
        if m_resp.status_code != 200:
            return 0
        meta_rows = [
            r
            for r in csv.DictReader(io.StringIO(decode_maybe_gzip(m_resp.content)))
            if r.get("Provider") in providers and (r.get("HS_year_start") or "").strip() not in ("", "NA")
        ]
        if not meta_rows:
            return 0

        # Koppel elk Italiaans live station aan het best passende Zenodo-archiefstation
        needed_by_prov: Dict[str, Dict[str, List[Tuple[str, bool]]]] = {}
        for sid, s_lat, s_lng, s_alt in live_it:
            has_own_bz = own_years_by_sid.get(sid, 0) >= 5
            scored: List[Tuple[float, str, str, bool]] = []
            for m in meta_rows:
                mlat = safe_float(m.get("Latitude"))
                mlng = safe_float(m.get("Longitude"))
                malt = safe_float(m.get("Elevation"))
                mname = (m.get("Name") or "").strip()
                prov = (m.get("Provider") or "").strip()
                if mlat is None or mlng is None or malt is None or not mname:
                    continue
                dist = haversine_km(float(s_lat), float(s_lng), mlat, mlng)
                alt_diff = abs(int(s_alt) - int(round(malt)))
                is_exact = dist <= 1.0 and alt_diff <= 80
                if is_exact:
                    scored.append((dist + alt_diff / 250.0, prov, mname, True))
                elif not has_own_bz and dist <= 8.0 and alt_diff <= 350:
                    scored.append((dist + alt_diff / 250.0, prov, mname, False))
            if scored:
                scored.sort(key=lambda x: x[0])
                _, prov, mname, is_exact = scored[0]
                needed_by_prov.setdefault(prov, {}).setdefault(mname, []).append((sid, is_exact))

        if not needed_by_prov:
            return 0

        for prov, name_to_targets in needed_by_prov.items():
            zip_url = f"{zenodo_base}/data_daily_{prov}.zip/content"
            try:
                zresp = sess.get(zip_url, timeout=45)
                if zresp.status_code != 200:
                    continue
                batch: List[Tuple[str, str, float, str]] = []
                with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                    csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
                    if not csv_names:
                        continue
                    with zf.open(csv_names[0]) as f:
                        reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8", errors="replace"))
                        for row in reader:
                            mname = (row.get("Name") or "").strip()
                            targets = name_to_targets.get(mname)
                            if not targets:
                                continue
                            obs_date = (row.get("Date") or "").strip()
                            if len(obs_date) != 10:
                                continue
                            cm = (
                                safe_float(row.get("HS_after_qc"))
                                if (row.get("HS_after_qc") or "").strip() not in ("", "NA")
                                else (
                                    safe_float(row.get("HS"))
                                    if (row.get("HS") or "").strip() not in ("", "NA")
                                    else safe_float(row.get("HS_after_gapfill"))
                                )
                            )
                            if cm is None or not (0.0 <= cm <= 700.0):
                                continue
                            cm_r = round(cm, 1)
                            for t_sid, is_exact in targets:
                                if not is_exact and obs_date >= proxy_cutoff:
                                    continue
                                batch.append((t_sid, obs_date, cm_r, "own_archive" if is_exact else "proxy_archive"))
                            if len(batch) >= 20000:
                                total_rows += insert_daily_history_batch(conn, batch)
                                batch.clear()
                if batch:
                    total_rows += insert_daily_history_batch(conn, batch)
            except Exception as exc:
                log.debug("Zenodo %s fout: %s", prov, exc)
                continue

        log.info(
            "Italië Zenodo archief-backfill (1980–2020, %d regio's): %d dagwaarden verwerkt",
            len(needed_by_prov),
            total_rows,
        )
    except Exception as exc:
        log.warning("Italië Zenodo archief-backfill fout: %s", exc)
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
    """
    Berekent sneeuwhoogteverschil over `hours` uur:
      1. Zoekt dichtstbijzijnde echte meting rond `latest_ts - hours` (met speling -18u .. +3u voor cron-drift).
      2. Als een station minder dan `hours` uur in `measurements` staat (zoals recent toegevoegde stations),
         gebruikt de vroegste meting binnen het tijdvak (> target en minstens 1 uur geleden) — en voorkomt
         dat de late-avondpiek uit `daily_history` de nieuwe sneeuw op 0 zet.
      3. Valt pas terug op `daily_history` voor een eerdere dag als die dag strikt vóór de vroegste
         meting in `measurements` ligt.
    """
    target_dt = latest_ts - timedelta(hours=hours)
    target_iso = target_dt.isoformat()
    min_iso = (target_dt - timedelta(hours=18)).isoformat()
    after_iso = (target_dt + timedelta(hours=3)).isoformat()
    one_hour_ago_iso = (latest_ts - timedelta(hours=1)).isoformat()

    row_before = conn.execute(
        """
        SELECT measured_at, snow_depth_cm FROM measurements
        WHERE station_id = ? AND measured_at <= ? AND measured_at >= ?
        ORDER BY measured_at DESC LIMIT 1
        """,
        (station_id, target_iso, min_iso),
    ).fetchone()

    row_after = conn.execute(
        """
        SELECT measured_at, snow_depth_cm FROM measurements
        WHERE station_id = ? AND measured_at > ? AND measured_at <= ? AND measured_at <= ?
        ORDER BY measured_at ASC LIMIT 1
        """,
        (station_id, target_iso, after_iso, one_hour_ago_iso),
    ).fetchone()

    prev_cm: Optional[float] = None
    if row_before is not None and row_after is not None:
        dt_b = abs((target_dt - parse_iso_utc(row_before[0])).total_seconds())
        dt_a = abs((parse_iso_utc(row_after[0]) - target_dt).total_seconds())
        prev_cm = float(row_before[1]) if dt_b <= dt_a else float(row_after[1])
    elif row_before is not None:
        prev_cm = float(row_before[1])
    elif row_after is not None:
        prev_cm = float(row_after[1])

    if prev_cm is None:
        earliest_in_win = conn.execute(
            """
            SELECT measured_at, snow_depth_cm FROM measurements
            WHERE station_id = ? AND measured_at > ? AND measured_at <= ?
            ORDER BY measured_at ASC LIMIT 1
            """,
            (station_id, target_iso, one_hour_ago_iso),
        ).fetchone()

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

        if earliest_in_win is not None:
            earliest_day = str(earliest_in_win[0])[:10]
            # Gebruik daily_history alleen als target_day strikt eerder is dan de vroegste live meting
            if hist_row is not None and target_day < earliest_day:
                prev_cm = float(hist_row[0])
            else:
                prev_cm = float(earliest_in_win[1])
        elif hist_row is not None:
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
    cutoff = (now - timedelta(hours=72)).isoformat()
    cutoff_nivo = (now - timedelta(days=14)).isoformat()
    current_winter_start = now.year if now.month >= 10 else now.year - 1

    rows = conn.execute(
        """
        SELECT s.station_id, s.name, s.ski_area, s.country, s.region, s.lat, s.lng,
               s.altitude, s.source, s.source_url, s.license,
               m.measured_at, m.snow_depth_cm, m.new_24h_cm, m.new_48h_cm, m.new_72h_cm, m.temp_c
        FROM stations s
        JOIN measurements m ON m.station_id = s.station_id
        WHERE m.measured_at = (
            SELECT MAX(m2.measured_at) FROM measurements m2 WHERE m2.station_id = s.station_id
        )
        AND (
            m.measured_at >= ?
            OR (s.source LIKE '%Réseau Nivôse%' AND m.measured_at >= ?)
        )
        ORDER BY m.snow_depth_cm DESC
        """,
        (cutoff, cutoff_nivo),
    ).fetchall()

    hist_years_by_sid: Dict[str, int] = {
        str(r[0]): int(r[1])
        for r in conn.execute(
            "SELECT station_id, COUNT(DISTINCT substr(obs_date, 1, 4)) FROM daily_history GROUP BY station_id"
        ).fetchall()
    }
    rows = deduplicate_export_rows(rows, hist_years_by_sid)

    stations_out: List[Dict[str, Any]] = []
    source_counts: Dict[str, int] = {}
    country_counts: Dict[str, int] = {}
    stations_with_winters = 0

    for r in rows:
        sid, name, ski_area, country, region, lat, lng, alt, source, source_url, lic, measured_at_str, depth_cm, new_24h_reported, new_48h_reported, new_72h_reported, temp_c = r
        ts = parse_iso_utc(measured_at_str)
        calc_new24, melt24, prev_24h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 24)
        calc_new48, _, prev_48h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 48)
        calc_new72, _, prev_72h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 72)

        valid_rep24 = sanitize_reported_new24(new_24h_reported, depth_cm, prev_24h_cm)
        valid_rep48 = sanitize_reported_new24(new_48h_reported, depth_cm, prev_48h_cm, max_cm=200.0)
        valid_rep72 = sanitize_reported_new24(new_72h_reported, depth_cm, prev_72h_cm, max_cm=250.0)
        if depth_cm < 1.0:
            new24, new48, new72 = 0, 0, 0
        else:
            # Een gerapporteerde 0 (bijv. verouderd dagveld HN_1D=0) mag een echt gemeten stijging nooit overschrijven
            rep24_i = int(round(valid_rep24)) if (valid_rep24 is not None and melt24 > -5) else 0
            rep48_i = int(round(valid_rep48)) if valid_rep48 is not None else 0
            rep72_i = int(round(valid_rep72)) if valid_rep72 is not None else 0
            new24 = max(0, rep24_i, calc_new24)
            raw_48 = max(0, rep48_i, calc_new48 if prev_48h_cm is not None else 0)
            new48 = max(new24, raw_48)
            raw_72 = max(0, rep72_i, calc_new72 if prev_72h_cm is not None else 0)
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
        country_counts[country] = country_counts.get(country, 0) + 1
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
    tmp_file = OUT_DIR / "current.json.tmp"
    tmp_file.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_file.replace(out_file)
    log.info(
        "Export voltooid: %s (%d stations, %d met archiefwinters) | Landen: %s",
        out_file,
        len(stations_out),
        stations_with_winters,
        ", ".join(f"{k}={v}" for k, v in sorted(country_counts.items())),
    )


def run_pipeline(backfill_history: bool = False, ehyd_dir: Optional[Path] = None) -> None:
    t0 = time.monotonic()
    log.info("snowdata.nl pipeline v3.4 gestart (backfill_history=%s, out=%s, db=%s)", backfill_history, OUT_DIR, DB_PATH)
    conn = init_db(DB_PATH)
    cleanup_invalid_db_rows(conn)

    all_obs: List[SnowObservation] = []
    for fn in (
        fetch_geosphere_austria,
        fetch_slf_switzerland,
        fetch_meteoswiss,
        fetch_avalanche_report,
        fetch_lombardia_italy,
        fetch_southtyrol_trentino_italy,
        fetch_arso_slovenia,
        fetch_dwd_germany,
        fetch_meteo_france,
        fetch_smhi_sweden,
        fetch_fmi_finland,
        fetch_ogimet_synop,
    ):
        try:
            all_obs.extend(fn())
        except Exception as exc:
            log.warning("Onverwachte fout in %s: %s", fn.__name__, exc)

    stored = store_observations(conn, all_obs)
    log.info("Totaal %d geldige actuele metingen opgeslagen in %s", stored, DB_PATH)

    if backfill_history or ehyd_dir:
        for bfn in (
            backfill_geosphere_history,
            backfill_dwd_history,
            backfill_meteoswiss_history,
            backfill_smhi_history,
            backfill_meteo_france_quot,
            backfill_meteo_france_nivose,
            backfill_southtyrol_history,
            backfill_italy_zenodo_history,
        ):
            try:
                bfn(conn)
            except Exception as exc:
                log.warning("Fout tijdens %s: %s", bfn.__name__, exc)
    else:
        # Eenmalige automatische aanvulling voor Italië/Zuid-Tirol zodra er nog geen archief in de DB staat
        it_archive_cnt = conn.execute(
            """
            SELECT COUNT(*) FROM daily_history d
            JOIN stations s ON s.station_id = d.station_id
            WHERE s.country = 'Italië' AND d.origin IN ('own_archive', 'proxy_archive')
            """
        ).fetchone()[0]
        if it_archive_cnt == 0:
            log.info("Nog geen Italiaanse archiefhistorie in database; start eenmalige backfill Zuid-Tirol & Noord-Italië...")
            for bfn in (backfill_southtyrol_history, backfill_italy_zenodo_history):
                try:
                    bfn(conn)
                except Exception as exc:
                    log.warning("Fout tijdens %s: %s", bfn.__name__, exc)

    export_current_json(conn)
    conn.close()
    log.info("Pipeline afgerond in %.1f seconden", time.monotonic() - t0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="snowdata.nl sneeuwdata-pipeline")
    parser.add_argument("--backfill-history", action="store_true")
    parser.add_argument("--ehyd-dir", type=Path, default=None)
    args = parser.parse_args()
    run_pipeline(backfill_history=args.backfill_history, ehyd_dir=args.ehyd_dir)
