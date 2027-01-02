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
  - Noorwegen (MET Norway / WMO SYNOP + NOAA GHCN-Daily & GSOD archief)
  - Spanje (Meteocat XEMA Catalonië/Pyreneeën + EAWS/AEMET + WMO SYNOP + XEMA/GHCN/GSOD archief)
  - Andorra (Servei Meteorològic Nacional d'Andorra — live uurlijks + dagarchief vanaf 2016)
  - Tsjechië (ČHMÚ Open Data + WMO SYNOP + ČHMÚ dagarchief vanaf 1961)
  - Slowakije (SHMÚ Open Data + WMO SYNOP + NOAA GHCN-Daily & GSOD archief)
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
SKI_AREAS_CATALOG_PATH = Path(__file__).resolve().parent / "ski_areas_catalog.json"
MAX_SKI_AREA_DIST_KM = 5.0
METEOFRANCE_API_KEY = os.getenv("METEOFRANCE_API_KEY", "").strip()

HTTP_TIMEOUT = 25
USER_AGENT = "snowdata.nl/3.4 (+https://snowdata.nl)"
_THREAD_LOCAL = threading.local()

# Stations die voorlopig verborgen zijn op snowdata.nl, maar wél gewoon in de SQLite-database
# (snowdata.db) verzameld en bewaard blijven zodat ze later met één regel weer actief kunnen worden.
HIDDEN_STATION_IDS: Set[str] = {
    "lwd-pitztalergletscher_tiwag",  # Pitztaler Gletscher (TIWAG, 2.837 m) — wijkt sterk af t.o.v. GeoSphere (2.864 m)
    "lwd-obergurgl",  # Obergurgl (GeoSphere via avalanche.report, 1.941 m) — defecte sneeuwsensor sinds 27 nov 2026 (GeoSphere TAWES/klima levert zelf null)
}

# Expliciete skigebied-toewijzingen voor stations op een bergkam/dalgrens tussen twee skigebieden
STATION_SKI_AREA_OVERRIDES: Dict[str, str] = {
    "lwd-duernbachhorn-schneestation": "at-steinplatte-winklmoosalm",
}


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
    "België": "🇧🇪",
}

ACRONYM_MAP = {
    "slf": "SLF",
    "imis": "IMIS",
    "dwd": "DWD",
    "wmo": "WMO",
    "ogd": "OGD",
    "lwd": "LWD",
    "wlv": "WLV",
    "oebb": "ÖBB",
    "sapc": "SAPC",
    "arso": "ARSO",
    "aineva": "AINEVA",
    "arpa": "ARPA",
    "smhi": "SMHI",
    "fmi": "FMI",
    "ehyd": "eHYD",
    "kmi": "KMI",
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
    "05063410": ("La Grave 3200", "Hautes-Alpes", 45.006, 6.253, 3196),
    "05063402": ("La Meije", "Hautes-Alpes", 45.012, 6.265, 3093),
    "05063400": ("Les Écrins", "Hautes-Alpes", 44.996, 6.298, 2970),
    "05079400": ("Orcières / Les Marches", "Hautes-Alpes", 44.696, 6.326, 2295),
    "05023400": ("Galibier", "Hautes-Alpes", 45.056, 6.404, 2556),
    "05101400": ("Col Agnel", "Hautes-Alpes", 44.687, 6.976, 2630),
    "04020400": ("Restefond", "Alpes-de-Haute-Provence", 44.337, 6.803, 2550),
    "06150400": ("Millefonts", "Alpes-Maritimes", 44.122, 7.196, 2430),
    "38005402": ("Aigleton", "Isère", 45.231, 6.038, 2240),
    "38375402": ("Les Écrins", "Isère", 44.937, 6.346, 2970),
    "38191401": ("Aigleton (Belledonne)", "Isère", 45.236, 6.026, 2240),
    "38253400": ("La Meije", "Isère", 45.025, 6.246, 3100),
    "38185400": ("Le Gua (Vercors)", "Isère", 45.016, 5.588, 1600),
    "73071403": ("Bellecôte", "Savoie", 45.489, 6.771, 2992),
    "73150004": ("La Plagne SAPC", "Savoie", 45.500, 6.675, 2120),
    "73040402": ("Bonneval-sur-Arc", "Savoie", 45.352, 7.051, 2741),
    "73296406": ("Le Chevril", "Savoie", 45.500, 6.955, 2559),
    "73296401": ("Grande Parei", "Savoie", 45.469, 6.906, 2240),
    "73054400": ("Bellecôte", "Savoie", 45.495, 6.789, 2992),
    "73257400": ("Val Thorens / Aiguille Rouge", "Savoie", 45.298, 6.580, 2300),
    "73047400": ("Bonneval-sur-Arc", "Savoie", 45.374, 7.051, 2742),
    "73304400": ("Le Chevril", "Savoie", 45.451, 6.977, 2560),
    "73150400": ("Allues / Courchevel", "Savoie", 45.394, 6.634, 2040),
    "74056421": ("Couvercle (Chamonix)", "Haute-Savoie", 45.910, 6.959, 2758),
    "74056405": ("Aiguilles Rouges (Chamonix)", "Haute-Savoie", 45.986, 6.897, 2365),
    "74056402": ("Aiguilles Rouges (Chamonix)", "Haute-Savoie", 45.973, 6.892, 2365),
    "74080400": ("Allant / Aravis", "Haute-Savoie", 45.887, 6.462, 1630),
    "74191406": ("Avoriaz", "Haute-Savoie", 46.191, 6.774, 1768),
    "74191400": ("Avoriaz", "Haute-Savoie", 46.191, 6.774, 1800),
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


def _strip_source_prefixes_and_dupes(raw_name: str) -> str:
    """Schoont bronvoorvoegsels (WLV, ÖBB, Basis, Eurac, LWD, M4s), sensor-achtervoegsels
    (Schneemessstation, Schnee, SAPC, D, Sa, RTU, Meetveld) en spelling/duplicaten op."""
    s = re.sub(r"\s+", " ", (raw_name or "").replace("_", " ")).strip()
    if not s:
        return ""

    # Specifieke Franse NIVO-/Météo-France-afkortingen en accenten netjes opschonen
    s = re.sub(r"\bserre\s+che[\s-]+le\s+monetier\b", "Serre Chevalier - Le Monêtier", s, flags=re.I)
    s = re.sub(r"\bserre\s+che[\s-]+chantemerle\b", "Serre Chevalier - Chantemerle", s, flags=re.I)
    s = re.sub(r"\bserre\s+che[\s-]+", "Serre Chevalier - ", s, flags=re.I)
    s = re.sub(r"\bst\s+lary\s+lita\b", "Saint-Lary-Soulan", s, flags=re.I)
    s = re.sub(r"\bpuy\s+st\s+vincent\b", "Puy-Saint-Vincent", s, flags=re.I)
    s = re.sub(r"\bla\s+grave\s+3200\s*m\b", "La Grave 3200", s, flags=re.I)
    s = re.sub(r"\bl[\s']+alpe\s+d[\s']+huez\b", "Alpe d'Huez", s, flags=re.I)
    s = re.sub(r"\bl\s+alpe\s+du\s+grand\s+serre\b", "Alpe du Grand Serre", s, flags=re.I)
    s = re.sub(r"\bval\s+d[\s']+isere\b", "Val d'Isère", s, flags=re.I)
    s = re.sub(r"\bla\s+foux\s+d[\s']+allos\b", "La Foux d'Allos", s, flags=re.I)
    s = re.sub(r"\bles\s+portes\s+en\s+valgaudemar\b", "Les Portes-en-Valgaudemar", s, flags=re.I)
    s = re.sub(r"\ble\s+tour\s+balme\b", "Le Tour - Balme", s, flags=re.I)
    s = re.sub(r"\bst\.?\s+sorlin\s+d[\s']+arves\b", "Saint-Sorlin-d'Arves", s, flags=re.I)
    s = re.sub(r"\bst\.?\s+jean\s+d[\s']+arves\b", "Saint-Jean-d'Arves", s, flags=re.I)
    s = re.sub(r"\bst\.?\s+christophe\s+en\s+oisans\b", "Saint-Christophe-en-Oisans", s, flags=re.I)
    s = re.sub(r"\bst\.?\s+francois\s+long(?:champ)?\b", "Saint-François-Longchamp", s, flags=re.I)
    s = re.sub(r"\bste\.?\s+foy\s+station\b", "Sainte-Foy-Tarentaise", s, flags=re.I)
    s = re.sub(r"\bste\.?\s+marie\s+cuines\b", "Sainte-Marie-de-Cuines", s, flags=re.I)
    s = re.sub(r"\bst\.?\s+paul\s+d[\s']+oueil\b", "Saint-Paul-d'Oueil", s, flags=re.I)
    s = re.sub(r"\bbourg\s+st\.?\s+maurice\b", "Bourg-Saint-Maurice", s, flags=re.I)
    s = re.sub(r"\bvillar\s+st\.?\s+pancrace\b", "Villar-Saint-Pancrace", s, flags=re.I)
    s = re.sub(r"\bevian\b", "Évian", s, flags=re.I)
    s = re.sub(r"\bbellecote\b", "Bellecôte", s, flags=re.I)
    s = re.sub(r"\bles\s+ecrins\b", "Les Écrins", s, flags=re.I)
    s = re.sub(r"\borcieres\b", "Orcières", s, flags=re.I)
    s = re.sub(r"\bchatel\b", "Châtel", s, flags=re.I)
    s = re.sub(r"\bla\s+rosiere\b", "La Rosière", s, flags=re.I)
    s = re.sub(r"\bmeribel\b", "Méribel", s, flags=re.I)
    s = re.sub(r"\bla\s+flegere\b", "La Flégère", s, flags=re.I)
    s = re.sub(r"\bles\s+menuires\b", "Les Ménuires", s, flags=re.I)
    s = re.sub(r"\breallon\b", "Réallon", s, flags=re.I)
    s = re.sub(r"\babries\b", "Abriès", s, flags=re.I)
    s = re.sub(r"\s+-s-\s*$", "", s, flags=re.I)

    # Specifieke Duitse/Oostenrijkse/Zwitserse schrijfwijzen, umlauts en onderscheidende namen
    s = re.sub(r"\bschmittenhoehe\s+schneemessfeld\b", "Schmittenhöhe (Schneemessfeld)", s, flags=re.I)
    s = re.sub(r"\bschmittenhoehe\b", "Schmittenhöhe", s, flags=re.I)
    s = re.sub(r"\bzwoelferhorn/bergstation\s+sessellif\w*\b", "Zwölferhorn (Bergstation)", s, flags=re.I)
    s = re.sub(r"\bturracherhoehe\b", "Turracherhöhe", s, flags=re.I)
    s = re.sub(r"\bkanzelhoehe\b", "Kanzelhöhe", s, flags=re.I)
    s = re.sub(r"\bmooshoehe\b", "Mooshöhe", s, flags=re.I)
    s = re.sub(r"\bschroecken\b", "Schröcken", s, flags=re.I)
    s = re.sub(r"\bkitzbuehel\b", "Kitzbühel", s, flags=re.I)
    s = re.sub(r"\bbad\s+voeslau\b", "Bad Vöslau", s, flags=re.I)
    s = re.sub(r"\bfuerstenfeld\b", "Fürstenfeld", s, flags=re.I)
    s = re.sub(r"\bkoeflach\b", "Köflach", s, flags=re.I)
    s = re.sub(r"\bschoenberg\b", "Schönberg", s, flags=re.I)
    s = re.sub(r"\bgamskogelhuette\b", "Gamskogelhütte", s, flags=re.I)
    s = re.sub(r"\bgruenau\b", "Grünau", s, flags=re.I)
    s = re.sub(r"\bploecken\b", "Plöcken", s, flags=re.I)
    s = re.sub(r"\bgadenstaett\b", "Gadenstätt", s, flags=re.I)
    s = re.sub(r"\bhoersching\b", "Hörsching", s, flags=re.I)
    s = re.sub(r"\bweisssee\b", "Weißsee", s, flags=re.I)
    s = re.sub(r"\bst\.poelten\b", "St. Pölten", s, flags=re.I)
    s = re.sub(r"\bklosters\s+kw\b", "Klosters", s, flags=re.I)
    s = re.sub(r"\(\s*bhf\.?\s*\)", "(Bahnhof)", s, flags=re.I)
    s = re.sub(r"\s*\(\d[\d.,]*\s*m\)\s*", " ", s, flags=re.I)
    s = re.sub(r"^pn\s+dels\s+ports\b", "PN dels Ports", s, flags=re.I)

    # Spatie en punt uniformeren bij St. (bijv. 'St.Moritz' -> 'St. Moritz', 'St.anton/Arlberg' -> 'St. Anton/Arlberg', 'St Veit' -> 'St. Veit')
    s = re.sub(r"\bSt\.([A-Za-zÄÖÜäöüß])", lambda m: f"St. {m.group(1).upper()}", s)
    s = re.sub(r"^St\s+([A-ZÄÖÜ])", r"St. \1", s)
    s = re.sub(r"/St\s+([A-ZÄÖÜ])", r"/St. \1", s)

    # Bron-, organisatie- en sensor-voorvoegsels verwijderen (bij naambotsing wordt korte tag tussen haakjes teruggezet)
    s = re.sub(r"^(?:Wlv|Oebb|ÖBB|Basis|M4s)\s+", "", s, flags=re.I).strip()

    # Bron-/sensor-achtervoegsels verwijderen
    s = re.sub(r"\s*\((?:MeteoSwiss|SLF|LWD|WLV|ÖBB|ARSO|DWD|ARPA|AINEVA|Autom\.?|Automat|Hauptstation|Mobil|Meetveld|Niv[oô]se|SATA)\)\s*$", "", s, flags=re.I)
    s = re.sub(r"\s+Rtu\s+\d+(?:/\d+)?\s*$", "", s, flags=re.I)
    s = re.sub(r"\s+Scm\d+\s*$", "", s, flags=re.I)
    s = re.sub(r"-Obs\s*$", "", s, flags=re.I)
    s = re.sub(r"\s+Hauptmessfeld\s*$", " (Hauptmessfeld)", s, flags=re.I)
    s = re.sub(r"\s+Schnee\s+(\d+)\s*$", r" \1", s, flags=re.I)
    s = re.sub(r"\s+Schnee\s+\(", " (", s, flags=re.I)
    s = re.sub(r"\s*(?:[-–/]\s*)?(?:Autom\.?|Niv[oô]se|Nivo|Auxi|Auto|SAPC|LWD|Schneemessstation|Schneestation|Schneemessfeld|Windstation|Schnee)\s*$", "", s, flags=re.I)
    # Zweedse SMHI-typecode ' D' en Franse ' Sa' (Station Automatique) achteraan verwijderen
    s = re.sub(r"\s+(?:D|Sa)\s*$", "", s)

    # Opschonen per segment rond ' - ' (o.a. Zuid-Tirol dubbele en tweetalige namen)
    raw_parts = [p.strip() for p in re.split(r"\s+[-–]\s+", s) if p.strip()]
    cleaned_parts: List[str] = []
    for p in raw_parts:
        p = re.sub(r"^(?:Eurac(?:\s+S\d+)?|Meteomont|LWD|WLV|Oebb|ÖBB|Basis|M4s|SLF|IMIS|ARPA|ARSO|AINEVA|SHM[UÚ]|DWD|SMHI|FMI)\s+", "", p, flags=re.I).strip()
        p = re.sub(r"\s*(?:Autom\.?|Niv[oô]se|Nivo|SAPC|LWD|Schneemessstation|Schneestation|Schnee)\s*$", "", p, flags=re.I).strip()
        if p:
            cleaned_parts.append(p)

    # Verwijder exacte duplicaten (bijv. 'Tristenboden - Tristenboden' of 'Seiser Alm - Zallinger - Zallinger')
    dedup_parts: List[str] = []
    seen_norm: Set[str] = set()
    for p in cleaned_parts:
        k = re.sub(r"[^a-z0-9]+", "", p.lower())
        if k and k not in seen_norm:
            seen_norm.add(k)
            dedup_parts.append(p)

    # Verwijder Italiaanse vertaling in tweetalige Zuid-Tirol paren ('Speikboden - Monte Spico' -> 'Speikboden')
    if len(dedup_parts) == 2:
        p1, p2 = dedup_parts[0], dedup_parts[1]
        p1_l, p2_l = p1.lower(), p2.lower()
        it_markers = (
            "malga ", "rifugio ", "monte ", "passo ", "alpe ", "cima ", "lago ",
            "valles", "anterselva", "vallandro", "clusio", "senta", "fara", "spico", "zirago", "muro",
        )
        de_markers = (
            "alm", "hütte", "huette", "berg", "scharte", "joch", "boden", "spitze", "kofel", "tal",
            "antholz", "vals ", "speikboden", "timmels", "oberettes", "dürrenstein", "duerrenstein",
        )
        if any(m in p2_l for m in it_markers) and (any(m in p1_l for m in de_markers) or len(p1) >= 4):
            dedup_parts = [p1]

    return " - ".join(dedup_parts) if dedup_parts else s


def _extract_disambiguation_tag(raw_name: str, station_id: str, source: str = "") -> Optional[str]:
    """Bepaalt een korte, leesbare toevoeging tussen haakjes wanneer twee stations dezelfde naam krijgen."""
    raw = (raw_name or "").strip()
    raw_l = raw.lower()
    sid_l = (station_id or "").lower()
    src_l = (source or "").lower()
    if re.match(r"^wlv\b", raw_l) or sid_l.startswith("lwd-wlv-"):
        return "WLV"
    if re.match(r"^(?:oebb|öbb|basis)\b", raw_l) or sid_l.startswith(("lwd-oebb-", "lwd-basis-")):
        return "ÖBB"
    if re.search(r"\bsapc\b", raw_l) or sid_l in ("mf-73150004", "mf-73322001"):
        return "SAPC"
    if re.search(r"\bmeetveld\b", raw_l) or sid_l.startswith("slf-sp-"):
        return "Meetveld"
    if re.search(r"-obs\b", raw_l):
        return "Obs"
    if "tiroler wasserkraft" in src_l or "tiwag" in src_l:
        return "TIWAG"
    if "hd tirol" in src_l:
        return "HD Tirol"
    if re.search(r"\blwd\b", raw_l) or sid_l.endswith("_lwd"):
        return "LWD"
    return None


def disambiguate_station_names(
    stations_out: List[Dict[str, Any]],
    raw_name_by_id: Dict[str, str],
) -> None:
    """Zet alleen bij naambotsingen een korte context-tag (zoals (WLV), (TIWAG), (SAPC), (ÖBB), (Meetveld)) achter de naam."""
    groups: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for st in stations_out:
        key = (
            str(st.get("country") or "").lower(),
            re.sub(r"[^a-z0-9]+", "", str(st.get("name") or "").lower()),
        )
        groups.setdefault(key, []).append(st)

    for _, items in groups.items():
        if len(items) < 2:
            continue
        for st in items:
            sid = str(st.get("id") or "")
            tag = _extract_disambiguation_tag(raw_name_by_id.get(sid, ""), sid, str(st.get("source") or ""))
            if tag and f"({tag.lower()})" not in str(st.get("name") or "").lower():
                st["name"] = f"{st['name']} ({tag})"


def format_station_name(raw_name: str) -> str:
    cleaned = _strip_source_prefixes_and_dupes(raw_name)
    if not cleaned:
        return "Onbekend meetpunt"

    keep_upper = {"sapc", "ii", "iii", "iv", "nw", "ne", "sw", "se", "n", "s", "o", "w", "d", "k"}
    small_fr_nl = SMALL_WORDS_NL | {"en", "du", "des", "sur", "sous", "aux", "au", "et", "le", "la", "les", "d", "l"}

    def _cap_part(part: str, is_first: bool) -> str:
        low = part.lower()
        if low in ACRONYM_MAP:
            return ACRONYM_MAP[low]
        if part.isupper() and low in keep_upper and not is_first:
            return part
        if not is_first and low in small_fr_nl:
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
        if "schleswig" in low:
            return "Sleeswijk-Holstein"
        if "berlin" in low:
            return "Berlijn"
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

    if country == "Noorwegen":
        if raw and low not in {"noorwegen", "norway", "no"}:
            return format_station_name(raw)
        if lat >= 65.2:
            return "Noord-Noorwegen"
        if lat >= 62.6:
            return "Trøndelag"
        if lng <= 7.8 and lat >= 59.5:
            return "West-Noorwegen"
        if lat < 59.5 and lng <= 9.2:
            return "Zuid-Noorwegen"
        return "Oost-Noorwegen"

    if country == "Spanje":
        if "aran" in low:
            return "Val d'Aran"
        if raw and low not in {"spanje", "spain", "es", "catalunya", "catalonië"} and not any(
            k in low for k in ("aemet", "conselh", "federaci", "servei", "meteocat", "avalanche")
        ):
            return format_station_name(raw)
        if lat >= 42.1 and lng >= -1.8:
            return "Pyreneeën"
        if lat >= 42.5 and lng < -1.8:
            return "Cantabrisch Gebergte"
        if lat <= 37.6:
            return "Sierra Nevada"
        if 40.2 <= lat <= 41.4 and -5.6 <= lng <= -3.0:
            return "Sierra de Guadarrama"
        return "Spanje"

    if country == "Andorra":
        if raw and low not in {"andorra", "ad"}:
            return format_station_name(raw)
        return "Pyreneeën"

    if country == "Tsjechië":
        if raw and low not in {"tsjechië", "czechia", "czech republic", "cz"}:
            return format_station_name(raw)
        if lat >= 50.55 and 15.1 <= lng <= 16.3:
            return "Reuzengebergte"
        if lat >= 50.25 and lng < 13.8:
            return "Ertsgebergte"
        if lat <= 49.45 and lng < 14.3:
            return "Bohemer Woud"
        if lat >= 49.9 and 16.7 <= lng <= 17.7:
            return "Jeseníky"
        if lng >= 17.8:
            return "Beskiden"
        return "Tsjechië"

    if country == "Slowakije":
        if raw and low not in {"slowakije", "slovakia", "sk"}:
            return format_station_name(raw)
        if lat >= 49.05 and 19.75 <= lng <= 20.55:
            return "Hoge Tatra"
        if 48.75 <= lat < 49.05 and 19.15 <= lng <= 20.35:
            return "Lage Tatra"
        if lat >= 49.20 and 18.85 <= lng < 19.75:
            return "Orava"
        if lat >= 48.85 and 18.60 <= lng < 19.35:
            return "Fatra"
        if lng >= 20.35:
            return "Oost-Slowakije"
        return "Slowakije"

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
    """
    Leest sneeuwhoogte (groep 4E'sss) uit WMO SYNOP sectie 3 (333).
    Volgens WMO FM-12 staan sectie-3 groepen in oplopende volgorde (0..4 vóór 5..9).
    Na groep 5xxxx (zoals 553SS zonneschijn) komen stralingsgroepen 2FFFF/4FFFF voor —
    daarom stoppen we strikt zodra een groep beginnend met 5..9 verschijnt.
    """
    if " 333 " not in synop_text:
        return None
    sec3 = synop_text.split(" 333 ", 1)[1]
    sec3 = re.split(r"\s+(?:444|555)\b|=", sec3, maxsplit=1)[0]
    for token in sec3.split():
        if token and token[0] in "56789":
            break
        if re.fullmatch(r"4[0-9/][0-9]{3}", token):
            sss = int(token[2:])
            if sss == 997:
                return 0.5
            if sss >= 998:
                return None
            return float(sss)
    return None


def parse_synop_temp_c(synop_text: str) -> Optional[float]:
    """Leest luchttemperatuur (1sTTT) uit sectie 1 van een WMO SYNOP-bericht."""
    main_part = synop_text.split(" 333 ", 1)[0]
    tokens = main_part.split()
    # Typisch: AAXX YYGGi IIiii iihVV Nddff 1sTTT 2sTdTdTd ...
    start_idx = 0
    for i, tok in enumerate(tokens):
        if tok in ("AAXX", "BBXX"):
            start_idx = i + 5
            break
    if start_idx == 0:
        start_idx = min(4, len(tokens))
    for tok in tokens[start_idx : start_idx + 5]:
        if re.fullmatch(r"1[01][0-9]{3}", tok):
            sign = -1.0 if tok[1] == "1" else 1.0
            val = sign * (int(tok[2:]) / 10.0)
            if -45.0 <= val <= 45.0:
                return round(val, 1)
            return None
    return None


_OGIMET_BLOCK_CACHE: Dict[Tuple[str, int], Dict[str, List[Tuple[float, Optional[float], datetime]]]] = {}
_NOAA_ISD_CACHE: Optional[Dict[str, Dict[str, Tuple[str, float, float, int, str, int, int]]]] = None


def _fetch_ogimet_block_snow(block: str, hours_back: int = 168) -> Dict[str, List[Tuple[float, Optional[float], datetime]]]:
    """
    Haalt in één verzoek de recente WMO SYNOP-sneeuwhoogtereeks (4E'sss) over de afgelopen dagen
    voor een 2-cijferig WMO-blok op (chronologisch per station, alleen stations met meting <48u).
    """
    cache_key = (block, hours_back)
    if cache_key in _OGIMET_BLOCK_CACHE:
        return _OGIMET_BLOCK_CACHE[cache_key]
    by_wmo_ts: Dict[str, Dict[datetime, Tuple[float, Optional[float]]]] = {}
    now = datetime.now(timezone.utc)
    attempts = [hours_back] if hours_back <= 48 else [hours_back, 48]
    for hrs in attempts:
        begin = (now - timedelta(hours=hrs)).strftime("%Y%m%d%H00")
        try:
            resp = get_session().get(
                "https://www.ogimet.com/cgi-bin/getsynop",
                params={"block": block, "begin": begin},
                timeout=35,
            )
            if resp.status_code != 200 or not resp.text.strip():
                log.warning("OGIMET block=%s (%du) HTTP %d", block, hrs, resp.status_code)
                continue
            for line in resp.text.splitlines():
                parts = line.split(",")
                if len(parts) < 7:
                    continue
                wmo = parts[0].strip()
                if not (len(wmo) == 5 and wmo.isdigit()):
                    continue
                msg = ",".join(parts[6:])
                snow_cm = parse_synop_snow_cm(msg)
                if snow_cm is None or not (0.0 <= snow_cm <= 1300.0):
                    continue
                try:
                    ts = datetime(
                        int(parts[1]),
                        int(parts[2]),
                        int(parts[3]),
                        int(parts[4]),
                        int(parts[5]),
                        tzinfo=timezone.utc,
                    )
                except Exception:
                    continue
                temp_c = parse_synop_temp_c(msg)
                by_wmo_ts.setdefault(wmo, {})[ts] = (snow_cm, temp_c)
            if by_wmo_ts:
                break
        except Exception as exc:
            log.warning("OGIMET block=%s (%du) fout: %s", block, hrs, exc)

    fresh_cutoff = now - timedelta(hours=48)
    result: Dict[str, List[Tuple[float, Optional[float], datetime]]] = {}
    for wmo, ts_map in by_wmo_ts.items():
        series = [(val[0], val[1], ts) for ts, val in sorted(ts_map.items())]
        if series and series[-1][2] >= fresh_cutoff:
            result[wmo] = series
    _OGIMET_BLOCK_CACHE[cache_key] = result
    return result


def _load_noaa_isd_catalog(country_fips: Set[str]) -> Dict[str, Tuple[str, float, float, int, str, int, int]]:
    """
    Laadt stationsmetadata uit NOAA isd-history.csv (gecached in geheugen per run).
    Retourneert per 5-cijferige WMO-code: (naam, lat, lng, alt_m, gsod_id_11, begin_year, end_year).
    """
    global _NOAA_ISD_CACHE
    if _NOAA_ISD_CACHE is None:
        by_ctry: Dict[str, Dict[str, Tuple[str, float, float, int, str, int, int]]] = {}
        try:
            resp = get_session().get(
                "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv",
                timeout=35,
            )
            if resp.status_code == 200:
                reader = csv.DictReader(io.StringIO(resp.text))
                for row in reader:
                    ctry = (row.get("CTRY") or "").strip().upper()
                    if ctry not in {"NO", "LO", "EZ", "SP", "PL", "BE"}:
                        continue
                    usaf = (row.get("USAF") or "").strip()
                    wban = (row.get("WBAN") or "").strip().zfill(5)
                    if not (len(usaf) == 6 and usaf.isdigit() and usaf.endswith("0")):
                        continue
                    wmo = usaf[:5]
                    lat = safe_float(row.get("LAT"))
                    lng = safe_float(row.get("LON"))
                    elev = safe_float(row.get("ELEV(M)"))
                    if lat is None or lng is None or (lat == 0.0 and lng == 0.0):
                        continue
                    name = (row.get("STATION NAME") or "").strip()
                    beg_s = (row.get("BEGIN") or "").strip()
                    end_s = (row.get("END") or "").strip()
                    beg_y = int(beg_s[:4]) if len(beg_s) >= 4 and beg_s[:4].isdigit() else 1973
                    end_y = int(end_s[:4]) if len(end_s) >= 4 and end_s[:4].isdigit() else datetime.now(timezone.utc).year
                    gsod_id = f"{usaf}{wban}"
                    alt_m = int(round(elev)) if elev is not None and elev > -50 else 0
                    bucket = by_ctry.setdefault(ctry, {})
                    prev = bucket.get(wmo)
                    # Kies het record met de meest recente einddatum / meeste historie
                    if prev is None or (end_y, end_y - beg_y, alt_m > 0) > (prev[6], prev[6] - prev[5], prev[3] > 0):
                        bucket[wmo] = (name, lat, lng, alt_m, gsod_id, beg_y, end_y)
        except Exception as exc:
            log.warning("NOAA isd-history.csv fout: %s", exc)
        _NOAA_ISD_CACHE = by_ctry
    out: Dict[str, Tuple[str, float, float, int, str, int, int]] = {}
    for c in country_fips:
        out.update(_NOAA_ISD_CACHE.get(c.upper(), {}))
    return out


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
            CREATE TABLE IF NOT EXISTS proxy_links (
                station_id TEXT PRIMARY KEY,
                proxy_name TEXT NOT NULL,
                proxy_lat REAL NOT NULL,
                proxy_lng REAL NOT NULL,
                proxy_altitude INTEGER NOT NULL,
                proxy_source TEXT NOT NULL,
                distance_km REAL NOT NULL
            );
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
    del_m = conn.execute("DELETE FROM measurements WHERE snow_depth_cm < 0 OR snow_depth_cm > 1300").rowcount
    del_h = conn.execute("DELETE FROM daily_history WHERE snow_depth_cm < 0 OR snow_depth_cm > 1300").rowcount
    # België (max hoogte 673 m): fysiek onmogelijke KMI SYNOP-sensorglitches (> 200 cm, zoals 470 cm) opschonen
    del_m += conn.execute("DELETE FROM measurements WHERE station_id LIKE 'be-wmo-%' AND snow_depth_cm > 200").rowcount
    del_h += conn.execute("DELETE FROM daily_history WHERE station_id LIKE 'be-wmo-%' AND snow_depth_cm > 200").rowcount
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

    # Eenmalige opschoning (v3.5): verwijder extreme korte-termijn sensoruitschieters (>55 cm binnen <=2.5 uur)
    # zoals Brandberg Kolmhaus (+137 cm in 1 uur), Palfau Hochkogel (+169 cm in 1.3u), Le Gua (+90 cm in 1u)
    del_spikes = 0
    mig_spike = "clean_hourly_spikes_v35"
    if conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (mig_spike,)).fetchone() is None:
        cutoff_14d_iso = (now - timedelta(days=14)).isoformat()
        recent_rows = conn.execute(
            "SELECT station_id, measured_at, snow_depth_cm FROM measurements WHERE measured_at >= ? ORDER BY station_id, measured_at ASC",
            (cutoff_14d_iso,),
        ).fetchall()
        by_sta: Dict[str, List[Tuple[str, float]]] = {}
        for sid, ts_s, cm_v in recent_rows:
            by_sta.setdefault(sid, []).append((ts_s, float(cm_v)))
        bad_keys: List[Tuple[str, str]] = []
        affected_days: Set[Tuple[str, str]] = set()
        for sid, pts in by_sta.items():
            if len(pts) < 2:
                continue
            prev_ts = parse_iso_utc(pts[0][0])
            prev_cm = pts[0][1]
            for ts_s, cm_v in pts[1:]:
                cur_ts = parse_iso_utc(ts_s)
                dt_h = max(0.05, (cur_ts - prev_ts).total_seconds() / 3600.0)
                if dt_h <= 2.0 and abs(cm_v - prev_cm) > 55.0:
                    bad_keys.append((sid, ts_s))
                    affected_days.add((sid, ts_s[:10]))
                    continue
                if 2.0 < dt_h <= 3.0 and abs(cm_v - prev_cm) > (55.0 + 20.0 * (dt_h - 2.0)):
                    bad_keys.append((sid, ts_s))
                    affected_days.add((sid, ts_s[:10]))
                    continue
                prev_ts = cur_ts
                prev_cm = cm_v
        if bad_keys:
            conn.executemany("DELETE FROM measurements WHERE station_id = ? AND measured_at = ?", bad_keys)
            del_spikes = len(bad_keys)
            for sid, day_s in affected_days:
                day_vals = [
                    float(r[0]) for r in conn.execute(
                        "SELECT snow_depth_cm FROM measurements WHERE station_id = ? AND substr(measured_at, 1, 10) = ?",
                        (sid, day_s),
                    ).fetchall()
                ]
                if day_vals:
                    day_vals.sort()
                    med = round(day_vals[len(day_vals) // 2], 1)
                    conn.execute(
                        "UPDATE daily_history SET snow_depth_cm = ? WHERE station_id = ? AND obs_date = ? AND origin = 'live'",
                        (med, sid, day_s),
                    )
                else:
                    conn.execute(
                        "DELETE FROM daily_history WHERE station_id = ? AND obs_date = ? AND origin = 'live'",
                        (sid, day_s),
                    )
        conn.execute(
            "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
            (mig_spike, now.isoformat()),
        )

    reg_updates = []
    for sid, reg, country, lat, lng in conn.execute("SELECT station_id, region, country, lat, lng FROM stations").fetchall():
        clean_reg = normalize_region(reg, country, float(lat), float(lng))
        if clean_reg != reg:
            reg_updates.append((clean_reg, sid))
    if reg_updates:
        conn.executemany("UPDATE stations SET region = ? WHERE station_id = ?", reg_updates)

    # Herstel 10x te hoge hoogtes (bijv. Catalaanse Meteocat XEMA-stations in decimeters zoals Bonaigua 22620 -> 2262 m)
    fix_alt = conn.execute(
        "UPDATE stations SET altitude = CAST(ROUND(altitude / 10.0) AS INTEGER) WHERE altitude > 4810 AND altitude <= 48100"
    ).rowcount
    fix_alt += conn.execute(
        "UPDATE proxy_links SET proxy_altitude = CAST(ROUND(proxy_altitude / 10.0) AS INTEGER) WHERE proxy_altitude > 4810 AND proxy_altitude <= 48100"
    ).rowcount

    conn.commit()
    if del_m or del_h or fix_n or del_proxy_recent or del_zug or del_si_m or del_si_h or del_spikes or reg_updates or fix_alt:
        log.info(
            "Database-opschoning: %d metingen, %d archiefwaarden, %d 24u-waarden, %d proxy-rijen, %d Zugspitze, %d/%d SI-meter-herstel, %d uitschieters, %d regio's, %d hoogtes",
            del_m, del_h, fix_n, del_proxy_recent, del_zug, del_si_m, del_si_h, del_spikes, len(reg_updates), fix_alt,
        )


def _max_allowed_snow_jump(dt_hours: float, prev_cm: float, is_trusted_daily: bool) -> float:
    """
    Tijdsafhankelijk uitschietersfilter:
    - <= 2 uur: max 55 cm
    - 2..3 uur: oplopend van 55 cm naar 75 cm
    - 3..24 uur: geleidelijk oplopend van 75 cm naar 175 cm
    - > 24 uur: oplopend van 175 cm naar max 240 cm
    """
    if prev_cm <= 1.0 and dt_hours >= 24.0:
        return 220.0
    if dt_hours <= 2.0:
        allowed = 55.0
    elif dt_hours <= 3.0:
        allowed = 55.0 + 20.0 * (dt_hours - 2.0)
    elif dt_hours <= 24.0:
        allowed = min(175.0, 75.0 + (100.0 / 21.0) * (dt_hours - 3.0))
    else:
        allowed = min(240.0, 175.0 + 2.5 * (dt_hours - 24.0))
    if is_trusted_daily and dt_hours >= 18.0:
        allowed = max(allowed, 175.0)
    return allowed


def store_observations(conn: sqlite3.Connection, observations: List[SnowObservation]) -> int:
    stored = 0
    skipped_jump = 0
    for obs in observations:
        if not (0 <= obs.snow_depth_cm <= 1300):
            skipped_jump += 1
            continue
        if not (-90 <= obs.lat <= 90 and -180 <= obs.lng <= 180):
            continue

        is_trusted_daily = obs.station_id.startswith(("dwd-", "meteoswiss-", "ehyd-", "mf-"))
        prev = conn.execute(
            "SELECT measured_at, snow_depth_cm FROM measurements WHERE station_id = ? ORDER BY measured_at DESC LIMIT 1",
            (obs.station_id,),
        ).fetchone()
        if prev is not None:
            prev_ts = parse_iso_utc(prev[0])
            prev_cm = float(prev[1])
            dt_hours = abs((obs.measured_at.astimezone(timezone.utc) - prev_ts).total_seconds()) / 3600.0
            allowed_jump = _max_allowed_snow_jump(dt_hours, prev_cm, is_trusted_daily)
            is_zero_drop_glitch = (not is_trusted_daily) and dt_hours <= 2.0 and prev_cm >= 20.0 and obs.snow_depth_cm <= 1.0
            if abs(obs.snow_depth_cm - prev_cm) > allowed_jump or is_zero_drop_glitch:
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
                altitude = CASE WHEN excluded.altitude > 0 THEN excluded.altitude ELSE stations.altitude END,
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

        # Haal daily-snow op voor officiële 24u-nieuwe sneeuw (HN_1D) én als fallback
        daily_by_code: Dict[str, Dict[str, Any]] = {}
        try:
            for row in sess.get("https://measurement-api.slf.ch/public/api/imis/daily-snow", timeout=HTTP_TIMEOUT).json():
                code = row.get("station_code")
                if code:
                    daily_by_code[code] = row
        except Exception as exc:
            log.warning("WSL/SLF IMIS daily-snow fout: %s", exc)

        # Haal live 30-minuten metingen op (alle ~134 IMIS-bergstations in één request -> direct actueel en uurlijks)
        live_by_code: Dict[str, List[Tuple[datetime, float, Optional[float]]]] = {}
        try:
            for row in sess.get("https://measurement-api.slf.ch/public/api/imis/measurements", timeout=30).json():
                code = row.get("station_code")
                hs = safe_float(row.get("HS"))
                if not code or hs is None or not (0.0 <= hs <= 1300.0):
                    continue
                ts = parse_iso_utc(row.get("measure_date"))
                temp_v = safe_float(row.get("TA_30MIN_MEAN"))
                if temp_v is not None and not (-50.0 <= temp_v <= 45.0):
                    temp_v = None
                live_by_code.setdefault(code, []).append((ts, round(hs, 1), round(temp_v, 1) if temp_v is not None else None))
        except Exception as exc:
            log.warning("WSL/SLF IMIS live measurements fout (val terug op daily-snow): %s", exc)

        imis_live_sta = 0
        for code, pts in live_by_code.items():
            meta = st_meta.get(code)
            if not meta or not pts:
                continue
            lat = float(meta["lat"])
            lng = float(meta["lon"])
            alt = int(round(meta.get("elevation") or 0))
            name = meta.get("label", code)
            reg = normalize_region(meta.get("canton_code"), "Zwitserland", lat, lng)
            pts.sort(key=lambda x: x[0])
            latest_ts = pts[-1][0]
            # Bewaar heel-uur metingen + altijd het allerlaatste halfuur-meetpunt
            kept = [p for p in pts if p[0].minute == 0 or p[0] == latest_ts]
            if not kept:
                kept = [pts[-1]]
            d_row = daily_by_code.get(code)
            raw_hn = None
            if d_row:
                d_ts = parse_iso_utc(d_row.get("measure_date"))
                if (now - d_ts).total_seconds() <= 36 * 3600:
                    raw_hn = safe_float(d_row.get("HN_1D"))
            imis_live_sta += 1
            for idx, (ts, hs_cm, t_c) in enumerate(kept):
                obs_list.append(
                    SnowObservation(
                        station_id=f"slf-imis-{code.lower()}",
                        name=name,
                        country="Zwitserland",
                        region=reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=hs_cm,
                        new_24h_cm=sanitize_reported_new24(raw_hn, hs_cm) if idx == len(kept) - 1 else None,
                        temp_c=t_c,
                        measured_at=ts,
                        source="WSL/SLF (IMIS / White Risk)",
                        source_url="https://www.slf.ch/en/snow-maps/",
                        license="CC BY 4.0",
                    )
                )

        # Fallback voor IMIS-stations die alleen in daily-snow stonden
        for code, row in daily_by_code.items():
            if code in live_by_code:
                continue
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
        log.info("WSL/SLF IMIS live: %d stations met 30m/uurlijkse metingen", imis_live_sta)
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
                if abbr and param in {"hto000d0", "htoautd0", "htoauths"}:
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
) -> List[SnowObservation]:
    abbr, name, canton, lat, lng, alt = entry
    low = abbr.lower()
    sess = get_session()
    reg = normalize_region(canton, "Zwitserland", lat, lng)

    # Voor automatische SMN-stations eerst de uurlijkse live-feed (_h_now, parameter htoauths) ophalen:
    # direct actueel (<1u oud) en uurlijks verloop i.p.v. het vertraagde dagbestand.
    if collection == "smn":
        hourly_obs: List[SnowObservation] = []
        for suffix in ("now",):
            url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn/{low}/ogd-smn_{low}_h_{suffix}.csv"
            try:
                resp = sess.get(url, timeout=8)
                if resp.status_code != 200:
                    continue
                rows = list(csv.DictReader(io.StringIO(decode_maybe_gzip(resp.content)), delimiter=";"))
                for row in rows[-48:]:
                    cm = safe_float(row.get("htoauths"))
                    if cm is None or not (0.0 <= cm <= 1300.0):
                        continue
                    ts = parse_iso_utc(row.get("reference_timestamp"))
                    if ts < cutoff:
                        continue
                    hourly_obs.append(
                        SnowObservation(
                            station_id=f"meteoswiss-{low}",
                            name=name,
                            country="Zwitserland",
                            region=reg,
                            lat=lat,
                            lng=lng,
                            altitude=alt,
                            snow_depth_cm=round(cm, 1),
                            temp_c=safe_float(row.get("tre200h0")),
                            measured_at=ts,
                            source=src_label,
                            source_url="https://www.meteoswiss.admin.ch",
                            license="Open Government Data",
                        )
                    )
            except Exception:
                continue
        if hourly_obs:
            return hourly_obs

    # Fallback (o.a. handmatige SMN-posten zoals Säntis en NIME-waarnemers): dagelijks bestand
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
                return [
                    SnowObservation(
                        station_id=f"meteoswiss-{low}",
                        name=name,
                        country="Zwitserland",
                        region=reg,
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
                ]
        except Exception:
            continue
    return []


def fetch_meteoswiss() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes parallel op van MeteoSwiss SMN (uurlijks live waar beschikbaar) en NIME (>= 700 m)."""
    obs_list: List[SnowObservation] = []
    seen_sids: Set[str] = set()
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
    for s in nime_stations:
        if s[0] not in seen_abbrs:
            seen_abbrs.add(s[0])
            tasks.append(("nime", "MeteoSwiss (OGD NIME)", s))

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(_fetch_one_meteoswiss, col, lbl, ent, cutoff) for col, lbl, ent in tasks]
        for fut in as_completed(futs):
            try:
                batch = fut.result()
                if batch:
                    obs_list.extend(batch)
                    seen_sids.add(batch[0].station_id)
            except Exception:
                continue

    log.info("MeteoSwiss OGD (SMN+NIME): %d stations opgehaald (%d metingen)", len(seen_sids), len(obs_list))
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
    if sid.startswith("dwd-rr-"):
        return "dwd-rr"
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
    if sid.startswith("no-"):
        return "no-synop"
    if sid.startswith("es-xema-"):
        return "es-xema"
    if sid.startswith("es-wmo-"):
        return "es-wmo"
    if sid.startswith("be-wmo-"):
        return "be-wmo"
    if sid.startswith("ad-"):
        return "ad-meteo"
    if sid.startswith("cz-"):
        return "cz-chmi"
    if sid.startswith("sk-"):
        return "sk-shmu"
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
    if sid.startswith("dwd-") and not sid.startswith(("dwd-cdc-", "dwd-rr-")):
        return 100
    if sid.startswith("smhi-"):
        return 100
    if sid.startswith("fmi-"):
        return 100
    if sid.startswith(("no-", "es-xema-", "ad-", "cz-", "sk-")):
        return 98
    if sid.startswith("slf-imis-"):
        return 98
    if sid.startswith(("it-bz-", "it-tn-", "it-lomb-")):
        return 96
    if sid.startswith("arso-meteo-"):
        return 96
    if sid.startswith(("es-wmo-", "be-wmo-")):
        return 94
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
    if sid.startswith("dwd-rr-"):
        return 88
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
    depth_a: float = 0.0,
    depth_b: float = 0.0,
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

    # Twee verschillende beheerders op > 50 m afstand met een groot sneeuwverschil (>= 40 cm)
    # zijn duidelijk aparte fysieke meetvelden (bijv. Pitztaler Gletscher GeoSphere 120 cm vs TIWAG 256 cm,
    # of Jamtalhütte LWD 109 cm vs HD Tirol 47 cm) — die behouden we allebei.
    if not same_src and d > 0.05 and abs(depth_a - depth_b) >= 40.0:
        return None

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
        _, depth_cm, lat, lng, alt, base_name, grp, _ = item
        best_idx: Optional[int] = None
        best_score: Optional[Tuple[int, float]] = None
        for idx, rep in enumerate(kept):
            _, r_depth, r_lat, r_lng, r_alt, r_base, r_grp, _ = rep
            if abs(lat - r_lat) > 0.03 or abs(lng - r_lng) > 0.045:
                continue
            score = _match_duplicate_score(lat, lng, alt, base_name, grp, r_lat, r_lng, r_alt, r_base, r_grp, depth_cm, r_depth)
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
    if region_code.upper().startswith("AD-") or (42.42 <= lat <= 42.66 and 1.40 <= lng <= 1.79):
        return "Andorra", f"Meteo Andorra ({operator})" if operator else "Servei Meteorològic Nacional d'Andorra", "https://www.meteo.ad"
    if (
        region_code.upper().startswith("ES-")
        or any(k in combined for k in ("aemet", "catalunya", "meteocat", "conselh generau", "aran", "aragonesa", "baqueira", "vaquèira", "maladeta", "pirine"))
        or (42.0 <= lat <= 43.25 and -1.8 <= lng <= 3.35)
    ):
        src = f"{operator} (avalanche.report)" if operator else "Spaanse Pyreneeën (avalanche.report)"
        return "Spanje", src, "https://avalanche.report"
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
                if hs is None or not (0 <= hs <= 1300):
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
                    if val is None or not (0 <= val <= 1300):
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
                if hs is None or not (0 <= hs <= 1300):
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
            if not (0 <= snow_cm <= 1300):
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
            prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_") and n.endswith(".txt")]
            if not prod_files:
                return None
            with zf.open(prod_files[0]) as f:
                rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"))
        for row in reversed(rows[-10:]):
            row_u = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
            snow_cm = safe_float(row_u.get("SHK_TAG"))
            d_raw = row_u.get("MESS_DATUM", "")
            if snow_cm is None or len(d_raw) != 8 or not (0 <= snow_cm <= 1300):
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


def _load_dwd_cdc_rr_stations(min_alt: int = 450) -> List[Tuple[str, str, str, float, float, int]]:
    url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/more_precip/recent/RR_Tageswerte_Beschreibung_Stationen.txt"
    result: List[Tuple[str, str, str, float, float, int]] = []
    cutoff_ymd = (datetime.now(timezone.utc) - timedelta(days=20)).strftime("%Y%m%d")
    try:
        r = get_session().get(url, timeout=25)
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
        log.debug("DWD RR stationslijst fout: %s", exc)
    return result


def _fetch_dwd_rr_reading(dwd5: str, now: datetime) -> Optional[Tuple[float, Optional[float], datetime]]:
    recent_url = f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/more_precip/recent/tageswerte_RR_{dwd5}_akt.zip"
    try:
        zresp = get_session().get(recent_url, timeout=12)
        if zresp.status_code != 200:
            return None
        with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
            prod_files = [n for n in zf.namelist() if n.startswith("produkt_nieder_") and n.endswith(".txt")]
            if not prod_files:
                return None
            with zf.open(prod_files[0]) as f:
                rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"))
        for row in reversed(rows[-10:]):
            row_u = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
            snow_cm = safe_float(row_u.get("SH_TAG"))
            d_raw = row_u.get("MESS_DATUM", "")
            if snow_cm is None or len(d_raw) != 8 or not (0 <= snow_cm <= 1300):
                continue
            try:
                obs_dt = datetime.strptime(d_raw, "%Y%m%d").replace(hour=6, tzinfo=timezone.utc)
            except ValueError:
                continue
            if (now - obs_dt).days > 4:
                continue
            nsh = safe_float(row_u.get("NSH_TAG"))
            new24 = sanitize_reported_new24(nsh, snow_cm) if nsh is not None else None
            return (snow_cm, new24, obs_dt)
    except Exception:
        return None
    return None


def fetch_dwd_germany() -> List[SnowObservation]:
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)
    seen_dwd5: Set[str] = set()

    # DWD splitste per 1 feb 2026 de sneeuwmeting op Zugspitze (05792, 1900–2026) af naar 20278 (Zugspitze_Plattform, exact dezelfde locatie/hoogte 2.956 m)
    dwd_successor_cdc: Dict[str, str] = {"05792": "20278"}

    for wmo, dwd5, name, region, lat, lng, alt in KEY_DWD_STATIONS:
        seen_dwd5.add(dwd5)
        poi = _fetch_dwd_poi_reading(wmo, now)
        cdc = _fetch_dwd_cdc_reading(dwd5, now)
        succ_dwd5 = dwd_successor_cdc.get(dwd5)
        if succ_dwd5:
            seen_dwd5.add(succ_dwd5)
            if cdc is None:
                cdc = _fetch_dwd_cdc_reading(succ_dwd5, now)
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
            if synop_cm is not None and 0 <= synop_cm <= 1300:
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

    # Actieve DWD KL-klimaatstations in Duitsland:
    # - In Beieren en Baden-Württemberg vanaf 600 m (gelijk aan RR; voorkomt brei aan voorlandstations op 400-599 m)
    # - In overige Duitse middelgebergten vanaf 400 m
    extra_dwd = [
        s for s in _load_dwd_cdc_mountain_stations(min_alt=400)
        if s[0] not in seen_dwd5 and not (s[2] in ("Bayern", "Baden-Württemberg") and s[5] < 600)
    ]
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

    with ThreadPoolExecutor(max_workers=24) as pool:
        futs = [pool.submit(_fetch_extra, e) for e in extra_dwd]
        for fut in as_completed(futs):
            try:
                obs = fut.result()
                if obs is not None:
                    seen_dwd5.add(obs.station_id.replace("dwd-cdc-", ""))
                    obs_list.append(obs)
            except Exception:
                continue

    # Extra DWD neerslag-/sneeuwstations (more_precip / RR):
    # - In Beieren en Baden-Württemberg vanaf 600 m (voorkomt brei aan vlakke voorland-dorpen op 450-599 m)
    # - In overige Duitse middelgebergten (o.a. Sauerland, Eifel, Harz, Thüringen, Ertsgebergte) vanaf 450 m
    # Sla stations over die al in KL zitten of op vrijwel dezelfde plek liggen (< 1.5 km en < 80 m hoogteverschil)
    kl_coords = [(o.lat, o.lng, o.altitude) for o in obs_list]
    rr_candidates: List[Tuple[str, str, str, float, float, int]] = []
    for entry in _load_dwd_cdc_rr_stations(min_alt=450):
        dwd5, name, bundesland, lat, lng, alt = entry
        if dwd5 in seen_dwd5:
            continue
        if bundesland in ("Bayern", "Baden-Württemberg") and alt < 600:
            continue
        if any(
            abs(lat - kl_lat) < 0.02 and abs(lng - kl_lng) < 0.03
            and haversine_km(lat, lng, kl_lat, kl_lng) < 1.5
            and abs(alt - kl_alt) < 80
            for kl_lat, kl_lng, kl_alt in kl_coords
        ):
            continue
        rr_candidates.append(entry)

    def _fetch_extra_rr(entry: Tuple[str, str, str, float, float, int]) -> Optional[SnowObservation]:
        dwd5, name, bundesland, lat, lng, alt = entry
        rr = _fetch_dwd_rr_reading(dwd5, now)
        if rr is None:
            return None
        return SnowObservation(
            station_id=f"dwd-rr-{dwd5}",
            name=name,
            country="Duitsland",
            region=normalize_region(bundesland, "Duitsland", lat, lng),
            lat=lat,
            lng=lng,
            altitude=alt,
            snow_depth_cm=rr[0],
            new_24h_cm=rr[1],
            measured_at=rr[2],
            source="Deutscher Wetterdienst (DWD CDC)",
            source_url="https://opendata.dwd.de",
            license="CC BY 4.0",
        )

    rr_added = 0
    if rr_candidates:
        with ThreadPoolExecutor(max_workers=24) as pool:
            futs = [pool.submit(_fetch_extra_rr, e) for e in rr_candidates]
            for fut in as_completed(futs):
                try:
                    obs = fut.result()
                    if obs is not None:
                        obs_list.append(obs)
                        rr_added += 1
                except Exception:
                    continue

    log.info("DWD Duitsland: %d stations opgehaald (waarvan %d extra RR-sneeuwstations)", len(obs_list), rr_added)
    return obs_list


_FR_COMMUNE_CACHE: Optional[Dict[str, str]] = None


def _load_fr_commune_names() -> Dict[str, str]:
    """Haalt eenmalig de officiële Franse INSEE-gemeentenamen op (eerste 5 cijfers van NUM_POSTE)."""
    global _FR_COMMUNE_CACHE
    if _FR_COMMUNE_CACHE is not None:
        return _FR_COMMUNE_CACHE
    mapping: Dict[str, str] = {}
    try:
        r = get_session().get("https://geo.api.gouv.fr/communes", params={"fields": "nom,code"}, timeout=20)
        if r.status_code == 200:
            for item in r.json():
                code = str(item.get("code") or "").strip()
                nom = str(item.get("nom") or "").strip()
                if code and nom:
                    mapping[code] = nom
    except Exception:
        pass
    _FR_COMMUNE_CACHE = mapping
    return mapping


def _resolve_fr_fallback_name(sid_norm: str, lat: float, lng: float) -> str:
    """Geeft een leesbare Franse plaatsnaam op basis van INSEE-code of nabij daldorp i.p.v. 'Météo-France <nummer>'."""
    merged_communes = {"74182": "Annecy - Meythet", "74010": "Annecy", "73026": "Les Belleville"}
    if sid_norm.isdigit() and len(sid_norm) == 8:
        if sid_norm[:5] in merged_communes:
            return merged_communes[sid_norm[:5]]
        communes = _load_fr_commune_names()
        cname = communes.get(sid_norm[:5])
        if cname:
            return cname
    valley = match_valley_town(lat, lng)
    if valley:
        return valley
    ski = match_ski_area(lat, lng)
    if ski:
        return ski
    return f"Station {sid_norm}"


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


_FR_QUOT_META_CACHE: Optional[Dict[str, Tuple[str, float, float, int]]] = None
_FR_QUOT_RECENT_SNOW_CACHE: Optional[Dict[str, Tuple[str, str, float, float, int, str, float]]] = None


def _load_fr_quot_station_meta() -> Dict[str, Tuple[str, float, float, int]]:
    """
    Laadt officiële Météo-France stationsnamen (NOM_USUEL) en hoogtes (ALTI) voor alle 17 bergdepartementen
    uit de actuele QUOT-bestanden, zodat Live API-stations (zoals Bellecôte 73071403, La Grave 3200 05063410,
    Les Écrins 38375402, Couvercle 74056421) hun echte naam en hoogte krijgen i.p.v. 0 m + gemeentenaam.
    Slaat tegelijkertijd recente handmatige dagmetingen (laatste 14 dagen, >= 1000 m) op voor ontbrekende bergposten.
    """
    global _FR_QUOT_META_CACHE, _FR_QUOT_RECENT_SNOW_CACHE
    if _FR_QUOT_META_CACHE is not None:
        return _FR_QUOT_META_CACHE
    meta: Dict[str, Tuple[str, float, float, int]] = {}
    recent_snow: Dict[str, Tuple[str, str, float, float, int, str, float]] = {}
    cutoff_ymd = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y%m%d")

    def _fetch_dept_meta(dept: str) -> Tuple[Dict[str, Tuple[str, float, float, int]], Dict[str, Tuple[str, str, float, float, int, str, float]]]:
        out: Dict[str, Tuple[str, float, float, int]] = {}
        rec_out: Dict[str, Tuple[str, str, float, float, int, str, float]] = {}
        d_sess = get_session()
        for suffix in ("autres-parametres", "RR-T-Vent"):
            url = f"https://meteofrance.s3.sbg.io.cloud.ovh.net/data/synchro_ftp/BASE/QUOT/Q_{dept}_latest-2025-2026_{suffix}.csv.gz"
            try:
                r = d_sess.get(url, timeout=25)
                if r.status_code != 200 or len(r.content) < 100:
                    continue
                with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as gz:
                    reader = csv.DictReader(io.TextIOWrapper(gz, encoding="utf-8", errors="ignore"), delimiter=";")
                    for row in reader:
                        pid = (row.get("NUM_POSTE") or "").strip()
                        if not pid:
                            continue
                        pid_norm = pid.zfill(8) if pid.isdigit() and 6 <= len(pid) <= 8 else pid
                        if pid_norm not in out:
                            nom = (row.get("NOM_USUEL") or "").strip()
                            lat = safe_float(row.get("LAT"))
                            lng = safe_float(row.get("LON"))
                            alt = int(round(safe_float(row.get("ALTI")) or 0))
                            if nom and lat is not None and lng is not None:
                                out[pid_norm] = (nom, lat, lng, alt)
                        if suffix == "autres-parametres":
                            d_ymd = (row.get("AAAAMMJJ") or "").strip()
                            if d_ymd >= cutoff_ymd and pid_norm in out:
                                h_val = safe_float(row.get("NEIGETOTX") or row.get("NEIGETOT06"))
                                if h_val is not None and 0.0 <= h_val <= 1300.0:
                                    nom, lat, lng, alt = out[pid_norm]
                                    if alt >= 1000 or pid_norm in FR_KNOWN_STATIONS:
                                        prev = rec_out.get(pid_norm)
                                        if prev is None or d_ymd >= prev[5]:
                                            rec_out[pid_norm] = (nom, dept, lat, lng, alt, d_ymd, round(h_val, 1))
            except Exception:
                continue
        return out, rec_out

    try:
        with ThreadPoolExecutor(max_workers=6) as pool:
            for d_map, r_map in pool.map(_fetch_dept_meta, FR_MOUNTAIN_DEPTS):
                meta.update(d_map)
                recent_snow.update(r_map)
        if meta:
            log.info("Météo-France officiële stationsnamen & hoogtes geladen: %d stations (%d recente dagmetingen)", len(meta), len(recent_snow))
    except Exception:
        pass
    _FR_QUOT_META_CACHE = meta
    _FR_QUOT_RECENT_SNOW_CACHE = recent_snow
    return meta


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
        quot_meta = _load_fr_quot_station_meta()

        def _fetch_dppaquet_dept(dept: str) -> List[SnowObservation]:
            dept_obs: List[SnowObservation] = []
            d_sess = get_session()
            rows = None
            # Probeer bij departementen < 10 (04, 05, 06, 09) zowel met als zonder voorloopnul
            dept_params = [dept]
            if dept.startswith("0") and dept.isdigit():
                dept_params.append(str(int(dept)))
            for d_param in dept_params:
                for ver in ("v1", "v2"):
                    try:
                        r = d_sess.get(
                            f"https://public-api.meteofrance.fr/public/DPPaquetObs/{ver}/paquet/horaire",
                            params={"id-departement": d_param, "format": "json"},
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
                if rows:
                    break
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
                qmeta = quot_meta.get(sid_norm) or quot_meta.get(sid_raw)
                if lat is None or lng is None:
                    if qmeta:
                        lat, lng = qmeta[1], qmeta[2]
                    elif known:
                        lat, lng = known[2], known[3]
                    else:
                        continue
                raw_nm = str(row.get("name") or "").strip()
                if known:
                    name = known[0]
                elif raw_nm:
                    name = raw_nm
                elif qmeta and qmeta[0]:
                    name = qmeta[0]
                else:
                    name = _resolve_fr_fallback_name(sid_norm, lat, lng)
                api_alt = int(round(safe_float(row.get("reference_height") or row.get("altitude")) or 0))
                alt = api_alt if api_alt > 0 else (qmeta[3] if (qmeta and qmeta[3] > 0) else (known[4] if known else 0))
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
                    if not sid_raw or hs_raw is None or hs_raw < 0 or hs_raw > 1300:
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
                if not (0 <= cm <= 1300):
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

    # 4. Aanvullend: handmatige Franse bergposten uit dagelijkse Météo-France QUOT-bestanden (o.a. La Grave 3200 m 05063410)
    # die niet in de uurlijkse live-feed of nivo_2026 zitten (max 14 dagen oud, zonder dubbele/OCCAS-posten)
    quot_added_count = 0
    _load_fr_quot_station_meta()
    for pid_norm, (raw_nm, dept, lat, lng, alt, d_ymd, cm) in (_FR_QUOT_RECENT_SNOW_CACHE or {}).items():
        sid_key = f"mf-{pid_norm}"
        if sid_key in obs_by_id:
            continue
        nm_up = raw_nm.upper()
        if pid_norm not in FR_KNOWN_STATIONS:
            if "OCCAS" in nm_up or "-S-" in nm_up:
                continue
            is_dup = False
            for ex in obs_by_id.values():
                if abs(lat - ex.lat) < 0.02 and abs(lng - ex.lng) < 0.03:
                    if haversine_km(lat, lng, ex.lat, ex.lng) <= 1.2 and abs(alt - ex.altitude) <= 180:
                        is_dup = True
                        break
            if is_dup:
                continue
        known = FR_KNOWN_STATIONS.get(pid_norm)
        name = known[0] if known else raw_nm
        ts = parse_iso_utc(d_ymd)
        obs_by_id[sid_key] = SnowObservation(
            station_id=sid_key,
            name=name,
            country="Frankrijk",
            region=normalize_region(dept, "Frankrijk", lat, lng),
            lat=lat,
            lng=lng,
            altitude=alt,
            snow_depth_cm=cm,
            measured_at=ts,
            source="Météo-France (Réseau Nivôse)",
            source_url="https://meteofrance.com",
            license="Licence Ouverte",
        )
        quot_added_count += 1

    obs_list = list(obs_by_id.values())
    avoriaz = obs_by_id.get("mf-74191406")
    log.info(
        "Météo-France Frankrijk: %d stations (DPPaquetObs=%d, DPObs=%d, SYNOP=%d, NIVO<=14d=%d, QUOT-dagpost=%d) | Avoriaz (74191406): %s",
        len(obs_list),
        api_live_count,
        dpobs_extra_count,
        synop_live_count,
        nivo_added_count,
        quot_added_count,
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


# Officiële sneeuwmeetstations van Servei Meteorològic Nacional d'Andorra (https://www.meteo.ad/estacions)
ANDORRA_SNOW_STATIONS: List[Tuple[str, str, float, float, int, str]] = [
    ("99130013", "Les Fonts d'Arinsal", 42.5992, 1.4773, 2681, "La Massana"),
    ("99130027", "Envalira Antenes", 42.5330, 1.7168, 2510, "Encamp"),
    ("99130017", "Vall del Riu", 42.5993, 1.5946, 2500, "Canillo"),
    ("99130023", "La Solana", 42.5789, 1.7509, 2470, "Canillo"),
    ("99130010", "Perafita", 42.4689, 1.5837, 2402, "Escaldes-Engordany"),
    ("99130018", "Cabana Sorda", 42.6113, 1.6723, 2295, "Canillo"),
    ("99130025", "Coll Pa", 42.5127, 1.4760, 2280, "La Massana"),
    ("99130014", "Sorteny", 42.6117, 1.5710, 2271, "Ordino"),
    ("99130024", "Caborreu", 42.4349, 1.5471, 2250, "Sant Julià de Lòria"),
    ("99130020", "Grau Roig", 42.5488, 1.6980, 2090, "Encamp"),
    ("99130012", "Bony de les Neres", 42.5494, 1.5717, 2080, "Ordino"),
    ("99130022", "Coll d'Ordino", 42.5564, 1.5686, 1901, "Ordino"),
    ("99130026", "Setúria", 42.5470, 1.4438, 1900, "La Massana"),
    ("99130021", "Fontverd", 42.4914, 1.5947, 1880, "Escaldes-Engordany"),
    ("99130004", "Ransol", 42.5787, 1.6394, 1641, "Canillo"),
    ("99130002", "Engolasters", 42.5168, 1.5654, 1638, "Escaldes-Engordany"),
    ("99130011", "Aixàs", 42.4837, 1.4771, 1538, "Sant Julià de Lòria"),
    ("99130001", "FEDA Central", 42.5156, 1.5536, 1135, "Escaldes-Engordany"),
]

# Aanvullende bekende bergstations voor Slowakije (met exacte hoogte in meters)
SLOVAKIA_MOUNTAIN_META: Dict[str, Tuple[str, float, float, int, str]] = {
    "11930": ("Lomnický štít", 49.1950, 20.2131, 2635, "Hoge Tatra"),
    "11916": ("Chopok", 48.9436, 19.5892, 2005, "Lage Tatra"),
    "11931": ("Skalnaté Pleso", 49.1894, 20.2339, 1778, "Hoge Tatra"),
    "11933": ("Štrbské Pleso", 49.1186, 20.0631, 1322, "Hoge Tatra"),
    "11958": ("Kojšovská hoľa", 48.7825, 20.9878, 1246, "Oost-Slowakije"),
    "11876": ("Podbanské", 49.1419, 19.9039, 972, "Hoge Tatra"),
    "11938": ("Telgárt", 48.8489, 20.1892, 901, "Lage Tatra"),
    "11868": ("Oravská Lesná", 49.3667, 19.1833, 780, "Orava"),
    "11934": ("Poprad-Tatry", 49.0667, 20.2331, 694, "Hoge Tatra"),
    "11875": ("Liesek", 49.3683, 19.6761, 692, "Orava"),
    "11812": ("Malý Javorník", 48.2575, 17.1525, 584, "Slowakije"),
    "11900": ("Sliač", 48.6417, 19.1408, 313, "Slowakije"),
    "11903": ("Sliač", 48.6500, 19.1500, 315, "Slowakije"),
    "11968": ("Košice", 48.6667, 21.2167, 230, "Oost-Slowakije"),
    "11976": ("Stropkov-Tisinec", 49.2167, 21.6500, 216, "Oost-Slowakije"),
    "11993": ("Kamenica nad Cirochou", 48.9333, 22.0000, 178, "Oost-Slowakije"),
    "11826": ("Piešťany", 48.6170, 17.8330, 164, "Slowakije"),
    "11858": ("Hurbanovo", 47.8667, 18.1831, 115, "Slowakije"),
}

NORWAY_EXTRA_META: Dict[str, Tuple[str, float, float, int, str]] = {
    "01389": ("Finsevatn", 60.5940, 7.5270, 1210, "Hardangervidda"),
    "01359": ("Midtstova", 60.6550, 7.2740, 1162, "Hardangervidda"),
    "01378": ("Filefjell-Kyrkjestølane", 61.1780, 8.1130, 956, "Oost-Noorwegen"),
    "01259": ("Røros", 62.5780, 11.3510, 628, "Trøndelag"),
    "01384": ("Oslo-Gardermoen", 60.2070, 11.0840, 202, "Oost-Noorwegen"),
}


def fetch_norway_synop() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes en 7-daagse reeks voor Noorwegen op via WMO SYNOP (blok 01) + NOAA ISD."""
    obs_list: List[SnowObservation] = []
    st_cnt = 0
    try:
        block_data = _fetch_ogimet_block_snow("01", hours_back=168)
        if not block_data:
            return obs_list
        isd = _load_noaa_isd_catalog({"NO"})
        for wmo, series in sorted(block_data.items()):
            extra = NORWAY_EXTRA_META.get(wmo)
            meta = isd.get(wmo)
            if extra is not None:
                name, lat, lng, alt, raw_reg = extra
            elif meta is not None:
                name, lat, lng, alt = meta[0], meta[1], meta[2], meta[3]
                raw_reg = ""
            else:
                continue
            # Beperk tot vasteland Noorwegen (geen Svalbard/Jan Mayen/booreilanden)
            if not (57.8 <= lat <= 71.5 and 4.0 <= lng <= 31.5):
                continue
            clean_name = format_station_name(name)
            clean_reg = normalize_region(raw_reg, "Noorwegen", lat, lng)
            st_cnt += 1
            for snow_cm, temp_c, ts in series:
                obs_list.append(
                    SnowObservation(
                        station_id=f"no-{wmo}",
                        name=clean_name,
                        country="Noorwegen",
                        region=clean_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=temp_c,
                        measured_at=ts,
                        source="MET Norway / WMO SYNOP",
                        source_url="https://www.ogimet.com",
                        license="WMO Open SYNOP",
                    )
                )
        log.info("Noorwegen (MET/WMO SYNOP): %d stations opgehaald (%d metingen over 7d)", st_cnt, len(obs_list))
    except Exception as exc:
        log.warning("Noorwegen SYNOP fout: %s", exc)
    return obs_list


def fetch_spain_snow() -> List[SnowObservation]:
    """
    Haalt actuele sneeuwhoogtes en 7-daagse reeks voor Spanje op:
    1. Meteocat XEMA (Catalaanse Pyreneeën via open-data Socrata API, uurlijkse punten over 7d)
    2. Vasteland Spanje WMO SYNOP (blok 08, strikt gefilterd op Iberisch schiereiland)
    (Daarnaast levert avalanche.report ook AEMET/Aran/FAM Pyreneeën-stations onder Spanje.)
    """
    obs_list: List[SnowObservation] = []
    sess = get_session()
    now = datetime.now(timezone.utc)

    # 1. Catalonië Meteocat XEMA (Socrata open data, geen API-key nodig)
    try:
        r_meta = sess.get(
            "https://analisi.transparenciacatalunya.cat/resource/yqwd-vj5e.json",
            params={"$limit": 1000},
            timeout=HTTP_TIMEOUT,
        )
        r_meta.raise_for_status()
        raw_meta = r_meta.json()
        # Meteocat XEMA Socrata-feed levert altitud soms in decimeters (bijv. 22620 i.p.v. 2262 m)
        xema_raw_alts = [safe_float(st.get("altitud")) for st in raw_meta]
        xema_alt_is_dm = any(a is not None and a > 4000.0 for a in xema_raw_alts)
        meta_by_code: Dict[str, Tuple[str, str, float, float, int]] = {}
        for st in raw_meta:
            code = str(st.get("codi_estacio") or "").strip()
            if not code:
                continue
            lat = safe_float(st.get("latitud"))
            lng = safe_float(st.get("longitud"))
            alt = safe_float(st.get("altitud"))
            if alt is not None and (xema_alt_is_dm or alt > 3500.0):
                alt = alt / 10.0
            if lat is None or lng is None:
                continue
            name = str(st.get("nom_estacio") or code).strip()
            name = re.sub(r"\s*\(\s*[0-9][0-9.,]*\s*m\s*\)\s*$", "", name, flags=re.I).strip() or code
            comarca = str(st.get("nom_comarca") or "Pyreneeën").strip()
            meta_by_code[code] = (name, comarca, lat, lng, int(round(alt or 0)))

        since_7d_iso = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S")
        since_48h_iso = (now - timedelta(hours=48)).strftime("%Y-%m-%dT%H:%M:%S")
        r_snow = sess.get(
            "https://analisi.transparenciacatalunya.cat/resource/nzvn-apee.json",
            params={
                "$select": "codi_estacio,data_lectura,valor_lectura",
                "$where": f"codi_variable='38' AND data_lectura>='{since_7d_iso}'",
                "$order": "data_lectura DESC",
                "$limit": 12000,
            },
            timeout=30,
        )
        r_snow.raise_for_status()
        series_by_code: Dict[str, List[Tuple[datetime, float]]] = {}
        for row in r_snow.json():
            code = str(row.get("codi_estacio") or "").strip()
            if not code:
                continue
            val = safe_float(row.get("valor_lectura"))
            if val is None or not (0.0 <= val <= 600.0):
                continue
            ts = parse_iso_utc(row.get("data_lectura"))
            series_by_code.setdefault(code, []).append((ts, round(val, 1)))

        fresh_cutoff = now - timedelta(hours=48)
        active_codes = [c for c, pts in series_by_code.items() if pts and max(p[0] for p in pts) >= fresh_cutoff]

        # Actuele temperatuur (codi_variable='32') voor dezelfde actieve stations
        latest_temp: Dict[str, float] = {}
        if active_codes:
            codes_sql = ",".join(f"'{c}'" for c in sorted(active_codes))
            try:
                r_temp = sess.get(
                    "https://analisi.transparenciacatalunya.cat/resource/nzvn-apee.json",
                    params={
                        "$select": "codi_estacio,data_lectura,valor_lectura",
                        "$where": f"codi_variable='32' AND codi_estacio IN ({codes_sql}) AND data_lectura>='{since_48h_iso}'",
                        "$order": "data_lectura DESC",
                        "$limit": 2000,
                    },
                    timeout=HTTP_TIMEOUT,
                )
                if r_temp.status_code == 200:
                    for row in r_temp.json():
                        code = str(row.get("codi_estacio") or "").strip()
                        if code and code not in latest_temp:
                            tval = safe_float(row.get("valor_lectura"))
                            if tval is not None and -45.0 <= tval <= 45.0:
                                latest_temp[code] = round(tval, 1)
            except Exception:
                pass

        xema_cnt = 0
        xema_pts = 0
        for code in sorted(active_codes):
            info = meta_by_code.get(code)
            if not info:
                continue
            name, comarca, lat, lng, alt = info
            pts = sorted(series_by_code[code], key=lambda x: x[0])
            # Bewaar heel-uur metingen + altijd het allerlaatste meetpunt (houdt grafiek scherp en compact)
            latest_ts = pts[-1][0]
            kept_pts = [p for p in pts if p[0].minute == 0 or p[0] == latest_ts]
            if not kept_pts:
                kept_pts = [pts[-1]]
            clean_name = format_station_name(name)
            clean_reg = normalize_region(comarca, "Spanje", lat, lng)
            xema_cnt += 1
            for idx, (ts, snow_cm) in enumerate(kept_pts):
                obs_list.append(
                    SnowObservation(
                        station_id=f"es-xema-{code.lower()}",
                        name=clean_name,
                        country="Spanje",
                        region=clean_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=latest_temp.get(code) if idx == len(kept_pts) - 1 else None,
                        measured_at=ts,
                        source="Meteocat XEMA",
                        source_url="https://analisi.transparenciacatalunya.cat",
                        license="CC BY 4.0",
                    )
                )
                xema_pts += 1
        log.info("Spanje (Meteocat XEMA): %d stations opgehaald (%d metingen over 7d)", xema_cnt, xema_pts)
    except Exception as exc:
        log.warning("Spanje Meteocat XEMA fout: %s", exc)

    # 2. Vasteland Spanje WMO SYNOP (blok 08, strikt excl. Antarctica 089xx)
    try:
        block_data = _fetch_ogimet_block_snow("08", hours_back=168)
        isd = _load_noaa_isd_catalog({"SP"})
        wmo_cnt = 0
        for wmo, series in sorted(block_data.items()):
            if wmo.startswith("089"):
                continue
            meta = isd.get(wmo)
            if not meta:
                continue
            name, lat, lng, alt = meta[0], meta[1], meta[2], meta[3]
            if not (36.0 <= lat <= 43.9 and -9.5 <= lng <= 4.5):
                continue
            clean_name = format_station_name(name)
            clean_reg = normalize_region("", "Spanje", lat, lng)
            wmo_cnt += 1
            for snow_cm, temp_c, ts in series:
                obs_list.append(
                    SnowObservation(
                        station_id=f"es-wmo-{wmo}",
                        name=clean_name,
                        country="Spanje",
                        region=clean_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=temp_c,
                        measured_at=ts,
                        source="AEMET / WMO SYNOP",
                        source_url="https://www.ogimet.com",
                        license="WMO Open SYNOP",
                    )
                )
        if wmo_cnt:
            log.info("Spanje (AEMET/WMO SYNOP): %d stations opgehaald", wmo_cnt)
    except Exception as exc:
        log.warning("Spanje WMO SYNOP fout: %s", exc)

    return obs_list


def fetch_belgium_snow() -> List[SnowObservation]:
    """
    Haalt actuele sneeuwhoogtes (WMO SYNOP 4E'sss) voor Belgische KMI-stations (blok 064xx) op,
    verrijkt met exacte stationsnamen, coördinaten en hoogtes uit de officiële KMI WFS open data.
    """
    obs_list: List[SnowObservation] = []
    sess = get_session()
    be_fallback: Dict[str, Tuple[str, str, float, float, int]] = {
        "06494": ("Mont Rigi", "Hoge Venen", 50.5108, 6.0734, 673),
        "06496": ("Elsenborn", "Hoge Venen", 50.4824, 6.1813, 565),
        "06476": ("Saint-Hubert", "Ardennen", 50.0389, 5.4038, 557),
        "06490": ("Spa", "Ardennen", 50.4786, 5.9099, 482),
        "06484": ("Buzenol", "Luxemburg", 49.6204, 5.5872, 324),
        "06472": ("Humain", "Ardennen", 50.1937, 5.2552, 295),
        "06456": ("Florennes", "Namen", 50.2346, 4.6530, 288),
        "06455": ("Dourbes", "Namen", 50.0954, 4.5946, 235),
        "06449": ("Gosselies", "Henegouwen", 50.4544, 4.4421, 192),
        "06478": ("Bierset", "Luik", 50.6453, 5.4587, 178),
        "06459": ("Ernage", "Namen", 50.5819, 4.6892, 159),
        "06458": ("Beauvechain", "Waals-Brabant", 50.7457, 4.7633, 121),
        "06447": ("Ukkel", "Brussel", 50.7969, 4.3579, 101),
        "06432": ("Chièvres", "Henegouwen", 50.5722, 3.8314, 61),
        "06451": ("Zaventem", "Vlaams-Brabant", 50.8964, 4.5268, 58),
        "06479": ("Kleine-Brogel", "Limburg", 51.1688, 5.4627, 55),
        "06465": ("Schaffen", "Vlaams-Brabant", 50.9970, 5.0620, 52),
        "06477": ("Diepenbeek", "Limburg", 50.9155, 5.4503, 39),
        "06428": ("Semmerzake", "Oost-Vlaanderen", 50.9406, 3.6697, 36),
        "06414": ("Beitem", "West-Vlaanderen", 50.9040, 3.1217, 25),
        "06464": ("Retie", "Antwerpen", 51.2214, 5.0272, 22),
        "06434": ("Melle", "Oost-Vlaanderen", 50.9803, 3.8160, 15),
        "06450": ("Deurne", "Antwerpen", 51.1914, 4.4518, 14),
        "06418": ("Zeebrugge", "West-Vlaanderen", 51.3474, 3.2018, 12),
        "06439": ("Sint-Katelijne-Waver", "Antwerpen", 51.0751, 4.5246, 8),
        "06400": ("Koksijde", "West-Vlaanderen", 51.0881, 2.6524, 5),
        "06438": ("Stabroek", "Antwerpen", 51.3248, 4.3638, 4),
        "06407": ("Middelkerke", "West-Vlaanderen", 51.2003, 2.8873, 4),
    }

    def _be_region(wmo: str, lat: float, lng: float, alt: int) -> str:
        if wmo in be_fallback:
            return be_fallback[wmo][1]
        if alt >= 500 and lng >= 5.8:
            return "Hoge Venen"
        if lat < 50.55 and lng >= 4.9:
            return "Ardennen"
        return "Wallonië" if lat < 50.72 else "Vlaanderen"

    kmi_meta: Dict[str, Tuple[str, str, float, float, int]] = dict(be_fallback)
    try:
        r = sess.get(
            "https://opendata.meteo.be/service/wfs",
            params={
                "service": "WFS",
                "version": "2.0.0",
                "request": "GetFeature",
                "typeNames": "synop:synop_station",
                "outputFormat": "application/json",
            },
            timeout=15,
        )
        if r.status_code == 200:
            for feat in (r.json().get("features") or []):
                props = feat.get("properties") or {}
                if props.get("date_end") is not None:
                    continue
                code_raw = str(props.get("code") or "").strip()
                if not code_raw.isdigit():
                    continue
                wmo = code_raw.zfill(5)
                if not wmo.startswith("064"):
                    continue
                coords = (feat.get("geometry") or {}).get("coordinates") or []
                if len(coords) < 2:
                    continue
                lng_v, lat_v = float(coords[0]), float(coords[1])
                alt_v = int(round(safe_float(props.get("altitude")) or 0))
                raw_nm = str(props.get("name") or wmo).strip()
                if wmo in be_fallback:
                    clean_nm = be_fallback[wmo][0]
                else:
                    clean_nm = format_station_name(re.sub(r"\s*\([^)]*\)\s*$", "", raw_nm))
                kmi_meta[wmo] = (clean_nm, _be_region(wmo, lat_v, lng_v, alt_v), lat_v, lng_v, alt_v)
    except Exception as exc:
        log.debug("KMI WFS stationslijst fallback gebruikt: %s", exc)

    try:
        block_data = _fetch_ogimet_block_snow("06", hours_back=168)
        be_cnt = 0
        for wmo, series in sorted(block_data.items()):
            if not wmo.startswith("064"):
                continue
            meta = kmi_meta.get(wmo)
            if not meta:
                continue
            st_name, st_reg, lat, lng, alt = meta
            be_cnt += 1
            for snow_cm, temp_c, ts in series:
                # België (max 673 m): waarden > 200 cm zijn altijd KMI SYNOP-sensorglitches (zoals 4/470 of 4/930)
                if snow_cm > 200.0:
                    continue
                obs_list.append(
                    SnowObservation(
                        station_id=f"be-wmo-{wmo}",
                        name=st_name,
                        country="België",
                        region=st_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=temp_c,
                        measured_at=ts,
                        source="KMI / WMO SYNOP",
                        source_url="https://opendata.meteo.be",
                        license="WMO Open SYNOP",
                    )
                )
        log.info("België (KMI / WMO SYNOP): %d stations met sneeuwmeting opgehaald", be_cnt)
    except Exception as exc:
        log.warning("België WMO SYNOP fout: %s", exc)
    return obs_list


def _parse_meteo_ad_table(html_text: str) -> Tuple[List[str], List[List[str]]]:
    """Leest header-kolommen en data-rijen uit een meteo.ad/climatologia/list2 HTML-tabel op exacte kolomindex."""
    rows_html = re.findall(r"<tr[^>]*>(.*?)</tr>", html_text, re.S | re.I)
    if not rows_html:
        return [], []
    headers: List[str] = []
    data_rows: List[List[str]] = []
    for idx, r_html in enumerate(rows_html):
        cells = [
            re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", c)).strip()
            for c in re.findall(r"<t[hd][^>]*>(.*?)</t[hd]>", r_html, re.S | re.I)
        ]
        if not cells:
            continue
        if idx == 0:
            headers = cells
        else:
            data_rows.append(cells)
    return headers, data_rows


def fetch_andorra_meteo() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes en uurlijkse 7-daagse reeks op bij Servei Meteorològic Nacional d'Andorra (meteo.ad)."""
    obs_list: List[SnowObservation] = []
    now = datetime.now(timezone.utc)
    start_dt = now - timedelta(days=7)
    fresh_cutoff = now - timedelta(hours=48)

    def _fetch_one(st: Tuple[str, str, float, float, int, str]) -> List[SnowObservation]:
        eid, name, lat, lng, alt, parish = st
        params = [
            ("estacio", eid),
            ("dia_desde", str(start_dt.day)),
            ("mes_desde", str(start_dt.month)),
            ("any_desde", str(start_dt.year)),
            ("dia_hasta", str(now.day)),
            ("mes_hasta", str(now.month)),
            ("any_hasta", str(now.year)),
            ("mesura", "1"),
            ("dades", "gruix_neu"),
            ("dades", "temp"),
        ]
        try:
            resp = get_session().get("https://www.meteo.ad/climatologia/list2", params=params, timeout=25)
            if resp.status_code != 200:
                return []
            headers, rows = _parse_meteo_ad_table(resp.text)
            if not headers or not rows:
                return []
            date_i = next((i for i, h in enumerate(headers) if "data" in h.lower()), 0)
            hour_i = next((i for i, h in enumerate(headers) if "hora" in h.lower()), -1)
            snow_i = next((i for i, h in enumerate(headers) if "gruix" in h.lower() or "neu" in h.lower()), -1)
            temp_i = next((i for i, h in enumerate(headers) if "temp" in h.lower()), -1)
            if snow_i < 0:
                return []

            parsed_points: List[Tuple[datetime, float, Optional[float]]] = []
            for row in rows:
                if max(date_i, snow_i, hour_i, temp_i) >= len(row):
                    continue
                d_str = row[date_i].strip()
                s_str = row[snow_i].strip().replace(",", ".")
                if not d_str or not s_str:
                    continue
                snow_val = safe_float(s_str)
                if snow_val is None or not (0.0 <= snow_val <= 600.0):
                    continue
                t_val: Optional[float] = None
                if temp_i >= 0 and row[temp_i].strip():
                    tv = safe_float(row[temp_i].strip().replace(",", "."))
                    if tv is not None and -45.0 <= tv <= 45.0:
                        t_val = round(tv, 1)
                h_str = row[hour_i].strip() if hour_i >= 0 else "00:00"
                try:
                    ts = datetime.strptime(f"{d_str} {h_str}", "%d/%m/%Y %H:%M").replace(tzinfo=timezone.utc)
                except Exception:
                    continue
                parsed_points.append((ts, round(snow_val, 1), t_val))

            if not parsed_points:
                return []
            parsed_points.sort(key=lambda x: x[0])
            # Verwijder het lopende onvolledige uur (lege temperatuur + tijdelijke 0 cm)
            if (
                len(parsed_points) >= 2
                and parsed_points[-1][2] is None
                and parsed_points[-1][1] == 0.0
                and parsed_points[-2][2] is not None
            ):
                parsed_points.pop()
            if not parsed_points or parsed_points[-1][0] < fresh_cutoff:
                return []

            # Filter geïsoleerde uurlijkse ultrasoon-uitschieters (> 35 cm afwijkend t.o.v. beide buren)
            cleaned: List[Tuple[datetime, float, Optional[float]]] = []
            for idx, pt in enumerate(parsed_points):
                if 0 < idx < len(parsed_points) - 1:
                    prev_v = parsed_points[idx - 1][1]
                    next_v = parsed_points[idx + 1][1]
                    if abs(pt[1] - prev_v) > 35.0 and abs(pt[1] - next_v) > 35.0 and abs(prev_v - next_v) <= 15.0:
                        continue
                cleaned.append(pt)
            if not cleaned:
                cleaned = [parsed_points[-1]]

            clean_reg = normalize_region(parish, "Andorra", lat, lng)
            return [
                SnowObservation(
                    station_id=f"ad-{eid}",
                    name=name,
                    country="Andorra",
                    region=clean_reg,
                    lat=lat,
                    lng=lng,
                    altitude=alt,
                    snow_depth_cm=snow_v,
                    temp_c=temp_v,
                    measured_at=ts_v,
                    source="Servei Meteorològic Nacional d'Andorra",
                    source_url="https://www.meteo.ad",
                    license="Open Data Andorra",
                )
                for ts_v, snow_v, temp_v in cleaned
            ]
        except Exception:
            return []

    st_cnt = 0
    with ThreadPoolExecutor(max_workers=6) as pool:
        for res in pool.map(_fetch_one, ANDORRA_SNOW_STATIONS):
            if res:
                st_cnt += 1
                obs_list.extend(res)
    log.info("Andorra (meteo.ad): %d stations opgehaald (%d metingen over 7d)", st_cnt, len(obs_list))
    return obs_list


def _load_chmi_czechia_meta() -> Dict[str, Tuple[str, float, float, int, str]]:
    """Laadt Tsjechische stationsmetadata van ČHMÚ Open Data (wmo5 -> (naam, lat, lng, alt, wsi))."""
    meta: Dict[str, Tuple[str, float, float, int, str]] = {}
    sess = get_session()
    now = datetime.now(timezone.utc)
    for delta in (0, 1, 2, 3):
        day_s = (now - timedelta(days=delta)).strftime("%Y%m%d")
        try:
            resp = sess.get(
                f"https://opendata.chmi.cz/meteorology/climate/now/metadata/meta1-{day_s}.json",
                timeout=20,
            )
            if resp.status_code != 200:
                continue
            data = resp.json()
            vals = data.get("data", {}).get("data", {}).get("values", [])
            for row in vals:
                if len(row) < 6:
                    continue
                wsi = str(row[0] or "").strip()
                name = str(row[2] or "").strip()
                lng = safe_float(row[3])
                lat = safe_float(row[4])
                alt = safe_float(row[5])
                if lat is None or lng is None:
                    continue
                if not (48.5 <= lat <= 51.15 and 12.0 <= lng <= 18.95):
                    continue
                m = re.search(r"0-20000-0-(\d{5})$", wsi)
                if not m:
                    continue
                wmo = m.group(1)
                meta[wmo] = (name, lat, lng, int(round(alt or 0)), wsi)
            if meta:
                break
        except Exception:
            continue
    return meta


def fetch_czechia_chmi() -> List[SnowObservation]:
    """Haalt actuele sneeuwhoogtes en 7-daagse reeks voor Tsjechië op via WMO SYNOP (blok 11, 114xx-117xx) + ČHMÚ metadata."""
    obs_list: List[SnowObservation] = []
    st_cnt = 0
    try:
        block_data = _fetch_ogimet_block_snow("11", hours_back=168)
        if not block_data:
            return obs_list
        chmi_meta = _load_chmi_czechia_meta()
        isd = _load_noaa_isd_catalog({"EZ"})
        for wmo, series in sorted(block_data.items()):
            wmo_num = int(wmo)
            if not (11400 <= wmo_num <= 11799):
                continue
            cm = chmi_meta.get(wmo)
            im = isd.get(wmo)
            if cm is not None:
                name, lat, lng, alt = cm[0], cm[1], cm[2], cm[3]
            elif im is not None:
                name, lat, lng, alt = im[0], im[1], im[2], im[3]
            else:
                continue
            if not (48.5 <= lat <= 51.15 and 12.0 <= lng <= 18.95):
                continue
            clean_name = format_station_name(name)
            clean_reg = normalize_region("", "Tsjechië", lat, lng)
            st_cnt += 1
            for snow_cm, temp_c, ts in series:
                obs_list.append(
                    SnowObservation(
                        station_id=f"cz-{wmo}",
                        name=clean_name,
                        country="Tsjechië",
                        region=clean_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=temp_c,
                        measured_at=ts,
                        source="ČHMÚ / WMO SYNOP",
                        source_url="https://opendata.chmi.cz",
                        license="CC BY 4.0",
                    )
                )
        log.info("Tsjechië (ČHMÚ/WMO SYNOP): %d stations opgehaald (%d metingen over 7d)", st_cnt, len(obs_list))
    except Exception as exc:
        log.warning("Tsjechië fout: %s", exc)
    return obs_list


def _load_shmu_slovakia_meta() -> Dict[str, Tuple[str, float, float, int, str]]:
    """Combineert Slowaakse bergstations-metadata met SHMÚ INSPIRE WFS en NOAA ISD."""
    meta: Dict[str, Tuple[str, float, float, int, str]] = dict(SLOVAKIA_MOUNTAIN_META)
    isd = _load_noaa_isd_catalog({"LO"})
    for wmo, info in isd.items():
        if wmo not in meta and 47.7 <= info[1] <= 49.7 and 16.8 <= info[2] <= 22.6:
            meta[wmo] = (format_station_name(info[0]), info[1], info[2], info[3], "")
    try:
        resp = get_session().get(
            "https://geo.shmu.sk/geoserver/ef-swn-cs/wfs",
            params={
                "SERVICE": "WFS",
                "REQUEST": "GetFeature",
                "VERSION": "2.0.0",
                "TYPENAMES": "ef-swn-cs:EnvironmentalMonitoringFacility",
                "outputFormat": "application/json",
            },
            timeout=20,
        )
        if resp.status_code == 200:
            for feat in resp.json().get("features", []):
                props = feat.get("properties") or {}
                geom = feat.get("geometry") or {}
                coords = geom.get("coordinates") or []
                if len(coords) < 2:
                    continue
                lng, lat = safe_float(coords[0]), safe_float(coords[1])
                if lat is None or lng is None:
                    continue
                local_id = str(props.get("localId") or props.get("inspireId_localId") or "")
                m = re.search(r"(\d{5})", local_id)
                if not m:
                    continue
                wmo = m.group(1)
                name = str(props.get("name") or "").strip()
                if wmo in meta:
                    # Behoud exacte hoogte uit SLOVAKIA_MOUNTAIN_META / ISD, verrijk eventueel de naam
                    old = meta[wmo]
                    if name and old[0].isupper():
                        meta[wmo] = (format_station_name(name), lat, lng, old[3], old[4])
                else:
                    meta[wmo] = (format_station_name(name or f"SHMÚ {wmo}"), lat, lng, 0, "")
    except Exception:
        pass
    return meta


def fetch_slovakia_shmu() -> List[SnowObservation]:
    """
    Haalt actuele sneeuwhoogtes en 7-daagse reeks voor Slowakije op:
    1. Kwaliteitsgecontroleerde WMO SYNOP-stations (blok 11, 118xx-119xx: Lomnický štít, Chopok, Štrbské Pleso, Telgárt, e.d.)
    2. Aanvulling met hooggelegen SHMÚ AWS-bergstations (>= 750 m, bijv. Skalnaté Pleso, Kojšovská hoľa, Podbanské, Oravská Lesná)
       inclusief dagelijkse snapshots over de afgelopen 7 dagen en strikte sensorfilter tegen laagland-uitschieters.
    """
    obs_list: List[SnowObservation] = []
    synop_wmos: Set[str] = set()
    aws_wmos: Set[str] = set()
    try:
        meta = _load_shmu_slovakia_meta()
        # 1. Primair: OGIMET SYNOP blok 11 (11800-11999) over 7 dagen
        block_data = _fetch_ogimet_block_snow("11", hours_back=168)
        for wmo, series in sorted(block_data.items()):
            wmo_num = int(wmo)
            if not (11800 <= wmo_num <= 11999):
                continue
            info = meta.get(wmo)
            if not info:
                continue
            name, lat, lng, alt, raw_reg = info
            if not (47.7 <= lat <= 49.7 and 16.8 <= lng <= 22.6):
                continue
            synop_wmos.add(wmo)
            clean_name = format_station_name(name)
            clean_reg = normalize_region(raw_reg, "Slowakije", lat, lng)
            for snow_cm, temp_c, ts in series:
                obs_list.append(
                    SnowObservation(
                        station_id=f"sk-{wmo}",
                        name=clean_name,
                        country="Slowakije",
                        region=clean_reg,
                        lat=lat,
                        lng=lng,
                        altitude=alt,
                        snow_depth_cm=snow_cm,
                        temp_c=temp_c,
                        measured_at=ts,
                        source="SHMÚ / WMO SYNOP",
                        source_url="https://opendata.shmu.sk",
                        license="CC BY 4.0",
                    )
                )

        # 2. Aanvulling: SHMÚ AWS 1-min open data voor geverifieerde bergstations (>= 750 m) die niet via SYNOP binnenkwamen
        now = datetime.now(timezone.utc)

        def _fetch_shmu_day(day_off: int) -> List[SnowObservation]:
            day_dir = (now - timedelta(days=day_off)).strftime("%Y%m%d")
            idx_url = f"https://opendata.shmu.sk/meteorology/climate/now/data/{day_dir}/"
            out_day: List[SnowObservation] = []
            try:
                sess = get_session()
                r_idx = sess.get(idx_url, timeout=15)
                if r_idx.status_code != 200:
                    return []
                files = sorted(re.findall(r'href="([^"]+\.json)"', r_idx.text))
                if not files:
                    return []
                # Vandaag: nieuwste bestand; eerdere dagen: 1 snapshot rond 06:00 (of midden van dag)
                if day_off == 0:
                    chosen_files = [files[-1]]
                else:
                    morning = [f for f in files if "0600" in f or "0700" in f]
                    chosen_files = [morning[0]] if morning else [files[len(files) // 2]]
                for fname in chosen_files:
                    r_dat = sess.get(idx_url + fname, timeout=20)
                    if r_dat.status_code != 200:
                        continue
                    payload = r_dat.json()
                    for rec in payload.get("data", []):
                        wmo = str(rec.get("ind_kli") or "").strip()
                        if not wmo or wmo in synop_wmos:
                            continue
                        info = meta.get(wmo)
                        if not info:
                            continue
                        name, lat, lng, alt, raw_reg = info
                        if alt < 750:
                            continue
                        snow_val = safe_float(rec.get("sneh_pokr"))
                        if snow_val is None or not (0.0 <= snow_val <= 400.0):
                            continue
                        t_val = safe_float(rec.get("t"))
                        if t_val is not None and not (-45.0 <= t_val <= 45.0):
                            t_val = None
                        if t_val is not None and t_val > 6.0 and snow_val > 80.0 and alt < 1600:
                            continue
                        ts = parse_iso_utc(rec.get("datum") or rec.get("dt"))
                        out_day.append(
                            SnowObservation(
                                station_id=f"sk-{wmo}",
                                name=format_station_name(name),
                                country="Slowakije",
                                region=normalize_region(raw_reg, "Slowakije", lat, lng),
                                lat=lat,
                                lng=lng,
                                altitude=alt,
                                snow_depth_cm=round(snow_val, 1),
                                temp_c=round(t_val, 1) if t_val is not None else None,
                                measured_at=ts,
                                source="SHMÚ Open Data",
                                source_url="https://opendata.shmu.sk",
                                license="CC BY 4.0",
                            )
                        )
            except Exception:
                return []
            return out_day

        # Chronologisch van oud naar nieuw (6 dagen geleden -> vandaag)
        with ThreadPoolExecutor(max_workers=4) as pool:
            day_results = list(pool.map(_fetch_shmu_day, [6, 5, 4, 3, 2, 1, 0]))
        for dr in day_results:
            for o in dr:
                aws_wmos.add(o.station_id)
                obs_list.append(o)

        log.info(
            "Slowakije (SHMÚ/WMO): %d stations opgehaald (%d metingen over 7d)",
            len(synop_wmos) + len(aws_wmos),
            len(obs_list),
        )
    except Exception as exc:
        log.warning("Slowakije SHMÚ fout: %s", exc)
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
                WHEN excluded.origin = 'own_archive' AND daily_history.origin = 'proxy_archive' THEN excluded.snow_depth_cm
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


def upsert_proxy_link(
    conn: sqlite3.Connection,
    station_id: str,
    proxy_name: str,
    proxy_lat: float,
    proxy_lng: float,
    proxy_altitude: int,
    proxy_source: str,
    distance_km: float,
) -> None:
    conn.execute(
        """
        INSERT OR REPLACE INTO proxy_links
            (station_id, proxy_name, proxy_lat, proxy_lng, proxy_altitude, proxy_source, distance_km)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            station_id,
            format_station_name(proxy_name),
            round(float(proxy_lat), 5),
            round(float(proxy_lng), 5),
            int(round(proxy_altitude)),
            proxy_source,
            round(float(distance_km), 2),
        ),
    )


MAX_PROXY_DIST_KM = 1.0
MAX_PROXY_ALT_DIFF_M = 100


def populate_missing_proxy_links(conn: sqlite3.Connection) -> int:
    """
    Zoekt voor stations met `proxy_archive`-rijen in SQLite de exacte naam, locatie en hoogte op
    van het gekoppelde historische station binnen de strikte grens (max 1,0 km en max 100 m hoogteverschil).
    """
    missing = conn.execute(
        """
        SELECT DISTINCT s.station_id, s.country, s.lat, s.lng, s.altitude
        FROM stations s
        JOIN daily_history d ON d.station_id = s.station_id
        WHERE d.origin = 'proxy_archive'
          AND NOT EXISTS (SELECT 1 FROM proxy_links p WHERE p.station_id = s.station_id)
        """
    ).fetchall()
    if not missing:
        return 0

    added = 0
    sess = get_session()

    # 1. Oostenrijk (GeoSphere Austria)
    at_missing = [r for r in missing if r[1] == "Oostenrijk"]
    if at_missing:
        try:
            mr = sess.get("https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d/metadata", timeout=HTTP_TIMEOUT)
            if mr.status_code == 200:
                k_stations = mr.json().get("stations", [])
                for sid, _, slat, slng, salt in at_missing:
                    slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                    best = None
                    for ks in k_stations:
                        klat, klng = safe_float(ks.get("lat")), safe_float(ks.get("lon"))
                        kalt = int(round(safe_float(ks.get("altitude")) or 0))
                        if klat is None or klng is None:
                            continue
                        dist = haversine_km(slat_f, slng_f, klat, klng)
                        adiff = abs(salt_i - kalt)
                        if dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                            sc = dist + adiff / 250.0
                            if best is None or sc < best[0]:
                                best = (sc, dist, str(ks.get("name") or ks.get("id")), klat, klng, kalt)
                    if best is not None:
                        _, dist, pname, plat, plng, palt = best
                        upsert_proxy_link(conn, sid, pname, plat, plng, palt, "GeoSphere Austria", dist)
                        added += 1
        except Exception:
            pass

    # 2. Italië (Wetter Südtirol)
    it_missing = [r for r in missing if r[1] == "Italië"]
    if it_missing:
        try:
            gjr = sess.get("https://geoservices.buergernetz.bz.it/services/meteo/v1/station/data/geojson/stations.geojson", timeout=HTTP_TIMEOUT)
            if gjr.status_code == 200:
                bz_list = []
                for feat in (gjr.json().get("features") or []):
                    coords = (feat.get("geometry") or {}).get("coordinates") or []
                    props = feat.get("properties") or {}
                    if len(coords) < 2:
                        continue
                    b_alt = int(round(coords[2] if len(coords) > 2 else (safe_float(props.get("altitude")) or 0)))
                    b_name = str(props.get("name") or props.get("NAME_D") or props.get("NAME_I") or feat.get("id") or "").strip()
                    bz_list.append((b_name, float(coords[1]), float(coords[0]), b_alt))
                for sid, _, slat, slng, salt in it_missing:
                    slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                    best = None
                    for bname, blat, blng, balt in bz_list:
                        dist = haversine_km(slat_f, slng_f, blat, blng)
                        adiff = abs(salt_i - balt)
                        if 0.05 < dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                            sc = dist + adiff / 250.0
                            if best is None or sc < best[0]:
                                best = (sc, dist, bname, blat, blng, balt)
                    if best is not None:
                        _, dist, pname, plat, plng, palt = best
                        upsert_proxy_link(conn, sid, pname, plat, plng, palt, "Wetter Südtirol", dist)
                        added += 1
        except Exception:
            pass

    # 3. Zwitserland (MeteoSwiss SMN + NIME)
    ch_missing = [r for r in missing if r[1] == "Zwitserland"]
    if ch_missing:
        try:
            ms_cat = (_load_meteoswiss_snow_catalog("smn") or []) + (_load_meteoswiss_snow_catalog("nime") or [])
            for sid, _, slat, slng, salt in ch_missing:
                slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                own_abbr = sid.replace("meteoswiss-", "").upper() if sid.startswith("meteoswiss-") else ""
                best = None
                for abbr, mname, _, mlat, mlng, malt in ms_cat:
                    if own_abbr and abbr.upper() == own_abbr:
                        continue
                    dist = haversine_km(slat_f, slng_f, float(mlat), float(mlng))
                    adiff = abs(salt_i - int(malt))
                    if dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                        sc = dist + adiff / 250.0
                        if best is None or sc < best[0]:
                            best = (sc, dist, mname, float(mlat), float(mlng), int(malt))
                if best is not None:
                    _, dist, pname, plat, plng, palt = best
                    upsert_proxy_link(conn, sid, pname, plat, plng, palt, "MeteoSwiss", dist)
                    added += 1
        except Exception:
            pass

    # 4. Frankrijk (Météo-France QUOT stationscatalogus)
    fr_missing = [r for r in missing if r[1] == "Frankrijk"]
    if fr_missing:
        try:
            qmeta = _load_fr_quot_station_meta()
            for sid, _, slat, slng, salt in fr_missing:
                slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                own_pid = sid[3:] if sid.startswith("mf-") else sid
                best = None
                for pid, (qname, qlat, qlng, qalt) in qmeta.items():
                    if pid == own_pid or "OCCAS" in qname.upper():
                        continue
                    dist = haversine_km(slat_f, slng_f, float(qlat), float(qlng))
                    adiff = abs(salt_i - int(qalt))
                    if 0.05 < dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                        sc = dist + adiff / 250.0
                        if best is None or sc < best[0]:
                            best = (sc, dist, qname, float(qlat), float(qlng), int(qalt))
                if best is not None:
                    _, dist, pname, plat, plng, palt = best
                    upsert_proxy_link(conn, sid, pname, plat, plng, palt, "Météo-France", dist)
                    added += 1
        except Exception:
            pass

    # 5. Duitsland (DWD CDC klimaatstations)
    de_missing = [r for r in missing if r[1] == "Duitsland"]
    if de_missing:
        try:
            dr = sess.get(
                "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/KL_Tageswerte_Beschreibung_Stationen.txt",
                timeout=HTTP_TIMEOUT,
            )
            dwd_list: List[Tuple[str, str, float, float, int]] = []
            if dr.status_code == 200:
                for line in dr.content.decode("latin-1", errors="ignore").splitlines()[2:]:
                    parts = line.split()
                    if len(parts) < 7 or not parts[0].isdigit():
                        continue
                    d_alt = safe_float(parts[3])
                    d_lat = safe_float(parts[4])
                    d_lng = safe_float(parts[5])
                    d_name = " ".join(parts[6:-1]) if len(parts) > 7 else parts[6]
                    if d_lat is not None and d_lng is not None and d_alt is not None:
                        dwd_list.append((parts[0].zfill(5), d_name, d_lat, d_lng, int(round(d_alt))))
            for sid, _, slat, slng, salt in de_missing:
                slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                best = None
                for did, dname, dlat, dlng, dalt in dwd_list:
                    dist = haversine_km(slat_f, slng_f, dlat, dlng)
                    adiff = abs(salt_i - dalt)
                    if 0.05 < dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                        sc = dist + adiff / 250.0
                        if best is None or sc < best[0]:
                            best = (sc, dist, dname, dlat, dlng, dalt)
                if best is not None:
                    _, dist, pname, plat, plng, palt = best
                    upsert_proxy_link(conn, sid, pname, plat, plng, palt, "DWD", dist)
                    added += 1
        except Exception:
            pass

    # 6. Spanje (Meteocat XEMA) & Andorra (Meteo Andorra)
    for ctry_lbl, prefix, src_lbl in (("Spanje", "es-xema-%", "Meteocat XEMA"), ("Andorra", "ad-%", "Servei Meteorològic d'Andorra")):
        c_missing = [r for r in missing if r[1] == ctry_lbl]
        if not c_missing:
            continue
        refs = conn.execute(
            """
            SELECT DISTINCT s.station_id, s.name, s.lat, s.lng, s.altitude
            FROM stations s
            JOIN daily_history d ON d.station_id = s.station_id
            WHERE s.station_id LIKE ? AND d.origin = 'own_archive'
            """,
            (prefix,),
        ).fetchall()
        for sid, _, slat, slng, salt in c_missing:
            slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
            best = None
            for rsid, rname, rlat, rlng, ralt in refs:
                if rsid == sid:
                    continue
                dist = haversine_km(slat_f, slng_f, float(rlat), float(rlng))
                adiff = abs(salt_i - int(ralt))
                if dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                    sc = dist + adiff / 250.0
                    if best is None or sc < best[0]:
                        best = (sc, dist, str(rname), float(rlat), float(rlng), int(ralt))
            if best is not None:
                _, dist, pname, plat, plng, palt = best
                upsert_proxy_link(conn, sid, pname, plat, plng, palt, src_lbl, dist)
                added += 1

    # 7. Noorwegen (NOAA GHCN-Daily / MET Norway)
    no_missing = [r for r in missing if r[1] == "Noorwegen"]
    if no_missing:
        try:
            ghcn_no: List[Tuple[str, str, float, float, int]] = []
            gr = sess.get("https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt", timeout=25)
            if gr.status_code == 200:
                for line in gr.text.splitlines():
                    if not line.startswith("NO"):
                        continue
                    gid = line[:11].strip()
                    glat = safe_float(line[12:20].strip())
                    glng = safe_float(line[21:30].strip())
                    galt = safe_float(line[31:37].strip())
                    gname = line[41:71].strip()
                    if glat is not None and glng is not None:
                        ghcn_no.append((gid, gname, glat, glng, int(round(galt)) if (galt is not None and galt > -50) else 0))
            for sid, _, slat, slng, salt in no_missing:
                slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
                best = None
                for gid, gname, glat, glng, galt in ghcn_no:
                    dist = haversine_km(slat_f, slng_f, glat, glng)
                    adiff = abs(salt_i - galt)
                    if 0.05 < dist <= MAX_PROXY_DIST_KM and adiff <= MAX_PROXY_ALT_DIFF_M:
                        sc = dist + adiff / 250.0
                        if best is None or sc < best[0]:
                            best = (sc, dist, gname, glat, glng, galt)
                if best is not None:
                    _, dist, pname, plat, plng, palt = best
                    upsert_proxy_link(conn, sid, pname, plat, plng, palt, "NOAA GHCN-Daily / MET Norway", dist)
                    added += 1
        except Exception:
            pass

    if added:
        conn.commit()
        log.info("Proxy-station locaties aangevuld (<=%.1f km & <=%d m): %d koppelingen", MAX_PROXY_DIST_KM, MAX_PROXY_ALT_DIFF_M, added)
    return added


def prune_distant_proxy_archives(conn: sqlite3.Connection) -> Tuple[int, int]:
    """
    Houdt de winterhistorie zuiver: verwijdert alle `proxy_links` en `proxy_archive`-rijen
    buiten de strikte grens (max 1,0 km afstand en max 100 m hoogteverschil).
    Eigen archiefrijen (`own_archive`) en live metingen (`live`) blijven 100% behouden.
    """
    del_links = conn.execute(
        """
        DELETE FROM proxy_links
        WHERE distance_km > ?
           OR EXISTS (
               SELECT 1 FROM stations s
               WHERE s.station_id = proxy_links.station_id
                 AND ABS(proxy_links.proxy_altitude - s.altitude) > ?
           )
        """,
        (MAX_PROXY_DIST_KM, MAX_PROXY_ALT_DIFF_M),
    ).rowcount

    del_rows = conn.execute(
        """
        DELETE FROM daily_history
        WHERE origin = 'proxy_archive'
          AND NOT EXISTS (
              SELECT 1 FROM proxy_links p
              JOIN stations s ON s.station_id = p.station_id
              WHERE p.station_id = daily_history.station_id
                AND p.distance_km <= ?
                AND ABS(p.proxy_altitude - s.altitude) <= ?
          )
        """,
        (MAX_PROXY_DIST_KM, MAX_PROXY_ALT_DIFF_M),
    ).rowcount

    if del_links or del_rows:
        conn.commit()
        log.info(
            "Verre proxy-archieven opgeschoond (>%.1f km of >%d m): %d koppelingen, %d archiefrijen verwijderd",
            MAX_PROXY_DIST_KM, MAX_PROXY_ALT_DIFF_M, del_links, del_rows,
        )
    return del_links, del_rows


def backfill_geosphere_history(conn: sqlite3.Connection, min_alt: int = 0) -> int:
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
            "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Oostenrijk' AND station_id NOT LIKE 'archive-%' AND COALESCE(altitude, 0) >= ?",
            (int(min_alt),),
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
                is_exact_own = (
                    sid == f"geosphere-{kid}"
                    or (sid.startswith("geosphere-") and dist <= 0.5 and alt_diff <= 40)
                    or (dist <= 0.15 and alt_diff <= 25)
                )
                if is_exact_own or (dist <= MAX_PROXY_DIST_KM and alt_diff <= MAX_PROXY_ALT_DIFF_M):
                    scored.append((0.0 if is_exact_own else (dist + alt_diff / 250.0), kid, is_exact_own))
            scored.sort(key=lambda x: x[0])
            for _, kid, is_own in scored[:1]:
                klima_to_live.setdefault(kid, []).append((sid, is_own))
                if not is_own:
                    ks_match = next((k for k in klima_stations if str(k.get("id")) == kid), None)
                    if ks_match is not None:
                        klat = safe_float(ks_match.get("lat"))
                        klng = safe_float(ks_match.get("lon"))
                        kalt = int(round(safe_float(ks_match.get("altitude")) or 0))
                        if klat is not None and klng is not None:
                            d_km = haversine_km(float(s_lat), float(s_lng), klat, klng)
                            upsert_proxy_link(conn, sid, str(ks_match.get("name") or kid), klat, klng, kalt, "GeoSphere Austria", d_km)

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
                            if 0 <= cm_val <= 1300 and (d_str not in day_best or cm_val > day_best[d_str]):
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


def backfill_dwd_history(conn: sqlite3.Connection, only_missing: bool = False, min_alt: int = 0) -> int:
    total_rows = 0
    sess = get_session()
    kl_hist_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/"
    rr_hist_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/more_precip/historical/"
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_de = conn.execute(
        "SELECT station_id, name, lat, lng, altitude FROM stations WHERE country = 'Duitsland' AND station_id NOT LIKE 'archive-%'"
    ).fetchall()

    existing_hist_counts: Dict[str, int] = {}
    if only_missing:
        for sid_r, cnt_r in conn.execute(
            """
            SELECT d.station_id, COUNT(*)
            FROM daily_history d
            JOIN stations s ON s.station_id = d.station_id
            WHERE s.country = 'Duitsland' AND d.origin = 'own_archive'
            GROUP BY d.station_id
            """
        ).fetchall():
            existing_hist_counts[str(sid_r)] = int(cnt_r or 0)

    # kind: 'kl' of 'rr' -> (own_sid, st_nm, lat, lng, alt)
    dwd_targets: Dict[Tuple[str, str], Tuple[str, str, float, float, int]] = {}
    dwd_successor_cdc: Dict[str, str] = {"05792": "20278"}
    for wmo, dwd5, st_nm, _, lat, lng, alt in KEY_DWD_STATIONS:
        own_sid = f"dwd-{wmo}"
        if int(alt) < min_alt:
            continue
        if only_missing and existing_hist_counts.get(own_sid, 0) >= 365:
            continue
        dwd_targets[("kl", dwd5)] = (own_sid, st_nm, lat, lng, alt)
    for l_sid, l_name, l_lat, l_lng, l_alt in live_de:
        if int(l_alt or 0) < min_alt:
            continue
        if only_missing and existing_hist_counts.get(l_sid, 0) >= 365:
            continue
        if l_sid.startswith("dwd-cdc-"):
            dwd5 = l_sid.replace("dwd-cdc-", "").zfill(5)
            if dwd5 in dwd_successor_cdc.values():
                continue
            dwd_targets[("kl", dwd5)] = (l_sid, str(l_name or dwd5), float(l_lat), float(l_lng), int(l_alt))
        elif l_sid.startswith("dwd-rr-"):
            dwd5 = l_sid.replace("dwd-rr-", "").zfill(5)
            dwd_targets[("rr", dwd5)] = (l_sid, str(l_name or dwd5), float(l_lat), float(l_lng), int(l_alt))

    if not dwd_targets:
        return 0

    try:
        kl_hist_map: Dict[str, str] = {}
        rr_hist_map: Dict[str, str] = {}
        if any(k == "kl" for k, _ in dwd_targets):
            idx_resp = sess.get(kl_hist_url, timeout=HTTP_TIMEOUT)
            idx_resp.raise_for_status()
            for fname in re.findall(r'href="(tageswerte_KL_\d{5}_[^"]+_hist\.zip)"', idx_resp.text):
                kl_hist_map[fname[14:19]] = fname
        if any(k == "rr" for k, _ in dwd_targets):
            rr_resp = sess.get(rr_hist_url, timeout=HTTP_TIMEOUT)
            if rr_resp.status_code == 200:
                for fname in re.findall(r'href="(tageswerte_RR_\d{5}_[^"]+_hist\.zip)"', rr_resp.text):
                    rr_hist_map[fname[14:19]] = fname

        proxy_links_to_save: List[Tuple[str, str, float, float, int, float]] = []

        def _download_dwd(
            key: Tuple[str, str], meta: Tuple[str, str, float, float, int]
        ) -> Tuple[List[Tuple[str, str, float, str]], List[Tuple[str, str, float, float, int, float]]]:
            kind, dwd5 = key
            own_sid, st_nm, lat, lng, alt = meta
            urls_to_fetch: List[Tuple[str, str, str]] = []  # (url, file_prefix, snow_col)
            if kind == "kl":
                hist_fname = kl_hist_map.get(dwd5)
                if hist_fname:
                    urls_to_fetch.append((kl_hist_url + hist_fname, "produkt_klima_", "SHK_TAG"))
                urls_to_fetch.append((
                    f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/tageswerte_KL_{dwd5}_akt.zip",
                    "produkt_klima_",
                    "SHK_TAG",
                ))
                succ = dwd_successor_cdc.get(dwd5)
                if succ:
                    urls_to_fetch.append((
                        f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/tageswerte_KL_{succ}_akt.zip",
                        "produkt_klima_",
                        "SHK_TAG",
                    ))
            else:
                hist_fname = rr_hist_map.get(dwd5)
                if hist_fname:
                    urls_to_fetch.append((rr_hist_url + hist_fname, "produkt_nieder_", "SH_TAG"))
                urls_to_fetch.append((
                    f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/more_precip/recent/tageswerte_RR_{dwd5}_akt.zip",
                    "produkt_nieder_",
                    "SH_TAG",
                ))

            target_entries: Dict[str, bool] = {own_sid: True}
            local_proxies: List[Tuple[str, str, float, float, int, float]] = []
            if kind == "kl":
                for l_sid, _, l_lat, l_lng, l_alt in live_de:
                    if l_sid != own_sid:
                        d_km = haversine_km(lat, lng, float(l_lat), float(l_lng))
                        if d_km <= MAX_PROXY_DIST_KM and abs(int(l_alt) - alt) <= MAX_PROXY_ALT_DIFF_M:
                            target_entries[l_sid] = False
                            local_proxies.append((l_sid, st_nm, lat, lng, alt, d_km))

            rows_out: List[Tuple[str, str, float, str]] = []
            for z_url, f_prefix, snow_col in urls_to_fetch:
                try:
                    zresp = get_session().get(z_url, timeout=30)
                    if zresp.status_code != 200:
                        continue
                    with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                        prod_files = [n for n in zf.namelist() if n.startswith(f_prefix) and n.endswith(".txt")]
                        if not prod_files:
                            continue
                        with zf.open(prod_files[0]) as f:
                            for row in csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"):
                                row_u = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
                                d_raw = row_u.get("MESS_DATUM", "")
                                cm = safe_float(row_u.get(snow_col))
                                if len(d_raw) == 8 and cm is not None and 0 <= cm <= 1300:
                                    iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                                    cm_r = round(cm, 1)
                                    for t_sid, is_own in target_entries.items():
                                        if not is_own and iso_d >= proxy_cutoff:
                                            continue
                                        rows_out.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
                except Exception:
                    continue
            return rows_out, local_proxies

        with ThreadPoolExecutor(max_workers=20) as pool:
            futs = [pool.submit(_download_dwd, key, meta) for key, meta in dwd_targets.items()]
            for fut in as_completed(futs):
                try:
                    batch, local_proxies = fut.result()
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)
                    if local_proxies:
                        proxy_links_to_save.extend(local_proxies)
                except Exception:
                    continue

        for p_sid, p_nm, p_lat, p_lng, p_alt, p_dist in proxy_links_to_save:
            upsert_proxy_link(conn, p_sid, p_nm, p_lat, p_lng, p_alt, "DWD", p_dist)
        conn.commit()

        log.info("DWD CDC archief-backfill (%d stations): %d dagwaarden verwerkt", len(dwd_targets), total_rows)
    except Exception as exc:
        log.warning("DWD archief-backfill fout: %s", exc)
    return total_rows


def backfill_meteoswiss_history(conn: sqlite3.Connection, min_alt: int = 0) -> int:
    total_rows = 0
    proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
    live_ch = conn.execute(
        "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Zwitserland' AND COALESCE(altitude, 0) >= ?",
        (int(min_alt),),
    ).fetchall()

    smn_list = _load_meteoswiss_snow_catalog("smn") or list(METEOSWISS_FALLBACK_STATIONS)
    nime_list = _load_meteoswiss_snow_catalog("nime")

    # Laad voor overlappende stations ZOWEL nime (vaak 60–120+ jaar handmatige sneeuwhistorie hto000d0)
    # ALS smn (automatische metingen htoautd0), zodat stations zoals Andermatt, Elm, Chaumont, Einsiedeln,
    # Davos, Zermatt en Engelberg hun volledige meerjarige archief tonen.
    tasks_by_low: Dict[str, Tuple[List[str], Dict[str, bool]]] = {}
    proxy_links_ch: List[Tuple[str, str, float, float, int, float]] = []
    for collection, st_list in (("nime", nime_list), ("smn", smn_list)):
        for abbr, st_name, _, lat, lng, alt in st_list:
            low = abbr.lower()
            sid = f"meteoswiss-{low}"
            target_entries: Dict[str, bool] = {}
            for l_sid, l_lat, l_lng, l_alt in live_ch:
                if l_sid == sid:
                    target_entries[l_sid] = True
                else:
                    d_km = haversine_km(lat, lng, float(l_lat), float(l_lng))
                    if d_km <= MAX_PROXY_DIST_KM and abs(int(l_alt) - alt) <= MAX_PROXY_ALT_DIFF_M:
                        target_entries.setdefault(l_sid, False)
                        proxy_links_ch.append((l_sid, st_name, lat, lng, alt, d_km))
            if target_entries:
                if low not in tasks_by_low:
                    tasks_by_low[low] = ([collection], target_entries)
                else:
                    cols, existing_targets = tasks_by_low[low]
                    if collection not in cols:
                        cols.append(collection)
                    for k_sid, k_own in target_entries.items():
                        existing_targets[k_sid] = existing_targets.get(k_sid, False) or k_own

    def _download_ch(low: str, collections: List[str], target_entries: Dict[str, bool]) -> List[Tuple[str, str, float, str]]:
        day_vals: Dict[str, float] = {}
        # Eerst NIME (langjarig handmatig archief), daarna SMN voor aanvullende recente dagen
        for collection in collections:
            for suffix in ("historical", "recent"):
                url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-{collection}/{low}/ogd-{collection}_{low}_d_{suffix}.csv"
                try:
                    resp = get_session().get(url, timeout=20)
                    if resp.status_code != 200:
                        continue
                    for row in csv.DictReader(io.StringIO(decode_maybe_gzip(resp.content)), delimiter=";"):
                        cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                        ts_str = (row.get("reference_timestamp") or "").strip()
                        if cm is None or not (0 <= cm <= 1300) or not ts_str:
                            continue
                        try:
                            dt = datetime.strptime(ts_str.split()[0], "%d.%m.%Y")
                            iso_d = dt.strftime("%Y-%m-%d")
                            # Laat NIME-waarden (eerste collectie) niet overschrijven door lege/afwijkende SMN-waarden op dezelfde dag
                            if iso_d not in day_vals or collection == "nime":
                                day_vals[iso_d] = round(cm, 1)
                        except ValueError:
                            continue
                except Exception:
                    continue
        rows_out: List[Tuple[str, str, float, str]] = []
        for iso_d, cm_r in day_vals.items():
            for t_sid, is_own in target_entries.items():
                if not is_own and iso_d >= proxy_cutoff:
                    continue
                rows_out.append((t_sid, iso_d, cm_r, "own_archive" if is_own else "proxy_archive"))
        return rows_out

    done_series = 0
    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_download_ch, low, cols, targets) for low, (cols, targets) in tasks_by_low.items()]
        for fut in as_completed(futs):
            try:
                batch = fut.result()
                if batch:
                    done_series += 1
                    total_rows += insert_daily_history_batch(conn, batch)
            except Exception:
                continue

    for p_sid, p_nm, p_lat, p_lng, p_alt, p_dist in proxy_links_ch:
        upsert_proxy_link(conn, p_sid, p_nm, p_lat, p_lng, p_alt, "MeteoSwiss", p_dist)
    conn.commit()

    log.info("MeteoSwiss SMN+NIME archief-backfill (%d reeksen): %d dagwaarden verwerkt", done_series, total_rows)
    return total_rows


def backfill_smhi_history(conn: sqlite3.Connection) -> int:
    total_rows = 0
    smhi_sids = [r[0] for r in conn.execute("SELECT station_id FROM stations WHERE station_id LIKE 'smhi-%'").fetchall()]

    def _download_smhi(sid: str) -> List[Tuple[str, str, float, str]]:
        key = sid.replace("smhi-", "")
        rows_out: List[Tuple[str, str, float, str]] = []
        for period in ("corrected-archive", "latest-months"):
            url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/{period}/data.csv"
            try:
                resp = get_session().get(url, timeout=15)
                if resp.status_code != 200:
                    continue
                for line in resp.text.splitlines():
                    if not re.match(r"^\d{4}-\d{2}-\d{2};", line):
                        continue
                    parts = line.split(";")
                    depth_m = safe_float(parts[2]) if len(parts) >= 3 else None
                    if depth_m is not None and 0 <= depth_m <= 7.0:
                        rows_out.append((sid, parts[0], round(depth_m * 100.0, 1), "own_archive"))
            except Exception:
                continue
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
                    idx_nom = col_idx.get("NOM_USUEL")
                    idx_date = col_idx.get("AAAAMMJJ")
                    idx_snow06 = col_idx.get("NEIGETOT06")
                    idx_snowx = col_idx.get("NEIGETOTX")
                    idx_lat = col_idx.get("LAT")
                    idx_lon = col_idx.get("LON")
                    idx_alt = col_idx.get("ALTI")
                    if idx_post is None or idx_date is None or (idx_snow06 is None and idx_snowx is None):
                        continue

                    updated_meta_sids: Set[str] = set()
                    batch: List[Tuple[str, str, float, str]] = []
                    for line in text_stream:
                        parts = line.split(delim)
                        if idx_post >= len(parts) or idx_date >= len(parts):
                            continue
                        num_poste = parts[idx_post].strip()
                        if not num_poste:
                            continue
                        num_norm = num_poste.zfill(8) if num_poste.isdigit() and len(num_poste) <= 8 else num_poste

                        # Werk generieke Franse stationsnamen ('Météo-France 74056421') en ontbrekende hoogte (0 m) bij
                        exact_sid_meta = live_by_num.get(num_norm) or live_by_num.get(num_poste) or live_by_num.get(num_poste.lstrip("0"))
                        if exact_sid_meta and exact_sid_meta not in updated_meta_sids:
                            updated_meta_sids.add(exact_sid_meta)
                            nom_val = parts[idx_nom].strip() if (idx_nom is not None and idx_nom < len(parts)) else ""
                            alt_val = safe_float(parts[idx_alt]) if (idx_alt is not None and idx_alt < len(parts)) else None
                            if nom_val or (alt_val is not None and alt_val > 0):
                                clean_nm = format_station_name(nom_val) if nom_val else None
                                alt_int = int(round(alt_val)) if (alt_val is not None and alt_val > 0) else 0
                                conn.execute(
                                    """
                                    UPDATE stations
                                    SET name = CASE WHEN ? IS NOT NULL AND (name LIKE 'Météo-France %' OR name LIKE 'Station %') THEN ? ELSE name END,
                                        altitude = CASE WHEN ? > 0 AND altitude = 0 THEN ? ELSE altitude END
                                    WHERE station_id = ?
                                    """,
                                    (clean_nm, clean_nm, alt_int, alt_int, exact_sid_meta),
                                )

                        snow_str = ""
                        if idx_snow06 is not None and idx_snow06 < len(parts):
                            snow_str = parts[idx_snow06].strip()
                        if not snow_str and idx_snowx is not None and idx_snowx < len(parts):
                            snow_str = parts[idx_snowx].strip()
                        if not snow_str:
                            continue
                        cm = safe_float(snow_str)
                        if cm is None or not (0 <= cm <= 1300):
                            continue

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
                                    p_alt_i = int(round(p_alt))
                                    p_nm = format_station_name(parts[idx_nom].strip()) if (idx_nom is not None and idx_nom < len(parts) and parts[idx_nom].strip()) else f"Météo-France {num_norm}"
                                    for l_sid, l_lat, l_lng, l_alt in live_fr:
                                        d_km = haversine_km(p_lat, p_lng, float(l_lat), float(l_lng))
                                        if d_km <= MAX_PROXY_DIST_KM and abs(int(l_alt) - p_alt_i) <= MAX_PROXY_ALT_DIFF_M:
                                            targets.append((l_sid, False))
                                            upsert_proxy_link(conn, l_sid, p_nm, p_lat, p_lng, p_alt_i, "Météo-France", d_km)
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
                    if not sid_raw or not d_raw or hs_raw is None or hs_raw < 0 or hs_raw > 1300:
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
                    if 0 <= (val * 100.0 if hs_in_m else val) <= 1300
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
                if is_own or (dist <= MAX_PROXY_DIST_KM and alt_diff <= MAX_PROXY_ALT_DIFF_M):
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
                    if cm is None or not (0.0 <= cm <= 1300.0):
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
                elif not has_own_bz and dist <= MAX_PROXY_DIST_KM and alt_diff <= MAX_PROXY_ALT_DIFF_M:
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
                            if cm is None or not (0.0 <= cm <= 1300.0):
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


def backfill_chmi_czechia_history(conn: sqlite3.Connection) -> int:
    """
    Laadt volledige dagelijkse sneeuwhistorie (1961–heden, tot 65 winters) voor Tsjechische stations
    via ČHMÚ Open Data (historical_csv/data/daily/snow/dly-0-20000-0-<wmo>-SCE.csv).
    """
    total_rows = 0
    try:
        cz_stations = conn.execute(
            "SELECT station_id, name, lat, lng, altitude FROM stations WHERE country = 'Tsjechië'"
        ).fetchall()
        if not cz_stations:
            return 0
        chmi_meta = _load_chmi_czechia_meta()

        def _download_chmi(row: Tuple[Any, ...]) -> List[Tuple[str, str, float, str]]:
            sid, _name, _lat, _lng, _alt = row
            m = re.search(r"(\d{5})$", str(sid))
            if not m:
                return []
            wmo = m.group(1)
            wsi = chmi_meta[wmo][4] if wmo in chmi_meta else f"0-20000-0-{wmo}"
            url = f"https://opendata.chmi.cz/meteorology/climate/historical_csv/data/daily/snow/dly-{wsi}-SCE.csv"
            out: List[Tuple[str, str, float, str]] = []
            try:
                resp = get_session().get(url, timeout=25)
                if resp.status_code != 200:
                    return []
                reader = csv.DictReader(io.StringIO(resp.text))
                for r in reader:
                    dt_s = (r.get("DT") or "").strip()
                    if len(dt_s) < 10:
                        continue
                    val = safe_float(r.get("VALUE"))
                    if val is None or not (0.0 <= val <= 500.0):
                        continue
                    out.append((sid, dt_s[:10], round(val, 1), "own_archive"))
            except Exception:
                return []
            return out

        with ThreadPoolExecutor(max_workers=8) as pool:
            for batch in pool.map(_download_chmi, cz_stations):
                if batch:
                    total_rows += insert_daily_history_batch(conn, batch)
        log.info("Tsjechië ČHMÚ archief-backfill: %d dagwaarden verwerkt", total_rows)
    except Exception as exc:
        log.warning("Tsjechië ČHMÚ archief-backfill fout: %s", exc)
    return total_rows


def backfill_catalonia_xema_history(conn: sqlite3.Connection) -> int:
    """
    Laadt dagelijkse sneeuwhistorie (2001–heden, tot 25 winters) voor Spaanse Pyreneeën-stations
    via Meteocat XEMA dagtabel 7bvh-jvq2 (codi_variable='1600' = gemiddelde dagelijkse sneeuwhoogte in cm).
    Koppelt waar nodig nabije niet-XEMA Pyreneeën-stations (bijv. Baqueira/Aran via avalanche.report) als proxy.
    """
    total_rows = 0
    try:
        es_stations = conn.execute(
            "SELECT station_id, name, lat, lng, altitude FROM stations WHERE country = 'Spanje'"
        ).fetchall()
        if not es_stations:
            return 0
        xema_stations = [r for r in es_stations if str(r[0]).startswith("es-xema-")]
        other_pyrenees = [
            r for r in es_stations
            if not str(r[0]).startswith("es-xema-") and 42.0 <= float(r[2]) <= 43.25 and -1.8 <= float(r[3]) <= 3.35
        ]

        xema_series: Dict[str, Tuple[float, float, int, Dict[str, float]]] = {}

        def _download_xema(row: Tuple[Any, ...]) -> Tuple[str, float, float, int, Dict[str, float]]:
            sid, _name, lat, lng, alt = row
            code = str(sid)[len("es-xema-") :].upper()
            by_day: Dict[str, float] = {}
            offset = 0
            limit = 10000
            try:
                sess = get_session()
                while True:
                    resp = sess.get(
                        "https://analisi.transparenciacatalunya.cat/resource/7bvh-jvq2.json",
                        params={
                            "$select": "data_lectura,valor",
                            "$where": f"codi_estacio='{code}' AND codi_variable='1600'",
                            "$order": "data_lectura ASC",
                            "$limit": limit,
                            "$offset": offset,
                        },
                        timeout=30,
                    )
                    if resp.status_code != 200:
                        break
                    chunk = resp.json()
                    if not chunk:
                        break
                    for rec in chunk:
                        d_s = str(rec.get("data_lectura") or "")[:10]
                        val = safe_float(rec.get("valor"))
                        if len(d_s) == 10 and val is not None and 0.0 <= val <= 600.0:
                            by_day[d_s] = round(val, 1)
                    if len(chunk) < limit:
                        break
                    offset += limit
            except Exception:
                pass
            if by_day:
                by_day = _clean_ultrasonic_daily_series(by_day, int(alt or 1800))
            return sid, float(lat), float(lng), int(alt or 0), by_day

        with ThreadPoolExecutor(max_workers=6) as pool:
            for sid, lat, lng, alt, by_day in pool.map(_download_xema, xema_stations):
                if by_day:
                    xema_series[sid] = (lat, lng, alt, by_day)
                    batch = [(sid, d, v, "own_archive") for d, v in by_day.items()]
                    total_rows += insert_daily_history_batch(conn, batch)

        # Koppel nabije overige Spaanse Pyreneeën-stations (bijv. Baqueira/Colomèrs/Comalada) zonder eigen archief
        proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")
        for sid, _name, lat, lng, alt in other_pyrenees:
            existing = conn.execute(
                "SELECT COUNT(DISTINCT substr(obs_date,1,4)) FROM daily_history WHERE station_id = ? AND origin = 'own_archive'",
                (sid,),
            ).fetchone()[0]
            if existing >= 5:
                continue
            best_ref: Optional[Tuple[float, str, float, float, int, float, Dict[str, float]]] = None
            for xsid, (xlat, xlng, xalt, xdays) in xema_series.items():
                if len(xdays) < 365 * 5:
                    continue
                d_km = haversine_km(float(lat), float(lng), xlat, xlng)
                alt_d = abs(int(alt or 0) - xalt) if (alt and xalt) else 0
                if d_km <= MAX_PROXY_DIST_KM and alt_d <= MAX_PROXY_ALT_DIFF_M:
                    score = d_km + alt_d / 120.0
                    if best_ref is None or score < best_ref[0]:
                        best_ref = (score, xsid, xlat, xlng, xalt, d_km, xdays)
            if best_ref is not None:
                _, xsid, xlat, xlng, xalt, d_km, xdays = best_ref
                xname_row = conn.execute("SELECT name FROM stations WHERE station_id = ?", (xsid,)).fetchone()
                xname = str(xname_row[0]) if xname_row and xname_row[0] else xsid
                upsert_proxy_link(conn, sid, xname, xlat, xlng, xalt, "Meteocat XEMA", d_km)
                batch = [(sid, d, v, "proxy_archive") for d, v in xdays.items() if d < proxy_cutoff]
                total_rows += insert_daily_history_batch(conn, batch)

        log.info("Spanje Meteocat XEMA archief-backfill: %d dagwaarden verwerkt (%d XEMA-stations)", total_rows, len(xema_series))
    except Exception as exc:
        log.warning("Spanje Meteocat XEMA archief-backfill fout: %s", exc)
    return total_rows


def backfill_andorra_history(conn: sqlite3.Connection) -> int:
    """
    Laadt dagelijkse sneeuwhistorie (2016–heden, tot 11 winters) voor Andorra-stations
    via Servei Meteorològic Nacional d'Andorra (meteo.ad/climatologia/list2, mesura=0, dades=neu).
    """
    total_rows = 0
    try:
        ad_stations = conn.execute(
            "SELECT station_id, name, lat, lng, altitude FROM stations WHERE country = 'Andorra'"
        ).fetchall()
        if not ad_stations:
            return 0
        now = datetime.now(timezone.utc)

        ad_series: Dict[str, Tuple[float, float, int, Dict[str, float]]] = {}

        def _download_ad(row: Tuple[Any, ...]) -> Tuple[str, float, float, int, Dict[str, float]]:
            sid, _name, lat, lng, alt = row
            if not str(sid).startswith("ad-"):
                return sid, float(lat), float(lng), int(alt or 0), {}
            eid = str(sid)[3:]
            params = [
                ("estacio", eid),
                ("dia_desde", "1"),
                ("mes_desde", "1"),
                ("any_desde", "2016"),
                ("dia_hasta", str(now.day)),
                ("mes_hasta", str(now.month)),
                ("any_hasta", str(now.year)),
                ("mesura", "0"),
                ("dades", "neu"),
            ]
            raw_vals: List[Tuple[str, float]] = []
            try:
                resp = get_session().get("https://www.meteo.ad/climatologia/list2", params=params, timeout=35)
                if resp.status_code != 200:
                    return sid, float(lat), float(lng), int(alt or 0), {}
                headers, rows = _parse_meteo_ad_table(resp.text)
                if not headers or not rows:
                    return sid, float(lat), float(lng), int(alt or 0), {}
                date_i = next((i for i, h in enumerate(headers) if "data" in h.lower()), 0)
                snow_i = next((i for i, h in enumerate(headers) if "neu" in h.lower() or "gruix" in h.lower()), -1)
                if snow_i < 0:
                    return sid, float(lat), float(lng), int(alt or 0), {}
                for r in rows:
                    if max(date_i, snow_i) >= len(r):
                        continue
                    d_s = r[date_i].strip()
                    v_s = r[snow_i].strip().replace(",", ".")
                    if not d_s or not v_s:
                        continue
                    val = safe_float(v_s)
                    if val is None or val < 0:
                        continue
                    try:
                        obs_date = datetime.strptime(d_s, "%d/%m/%Y").strftime("%Y-%m-%d")
                    except Exception:
                        continue
                    raw_vals.append((obs_date, val))
            except Exception:
                return sid, float(lat), float(lng), int(alt or 0), {}

            if not raw_vals:
                return sid, float(lat), float(lng), int(alt or 0), {}
            # Op meteo.ad staat dagelijkse 'neu' in meters (bijv. 0,510 = 51 cm); detecteer schaal robuust
            non_zero = [v for _, v in raw_vals if v > 0]
            scale = 100.0 if (non_zero and max(non_zero) <= 6.0) else 1.0
            by_day: Dict[str, float] = {}
            for obs_date, val in raw_vals:
                cm = round(val * scale, 1)
                if 0.0 <= cm <= 600.0:
                    by_day[obs_date] = cm
            by_day = _clean_ultrasonic_daily_series(by_day, int(alt or 2000))
            return sid, float(lat), float(lng), int(alt or 0), by_day

        with ThreadPoolExecutor(max_workers=4) as pool:
            for sid, lat, lng, alt, by_day in pool.map(_download_ad, ad_stations):
                if by_day:
                    ad_series[sid] = (lat, lng, alt, by_day)
                    batch = [(sid, d, v, "own_archive") for d, v in by_day.items()]
                    total_rows += insert_daily_history_batch(conn, batch)

        # Koppel eventuele Andorra-stations zonder eigen dagreeks aan het dichtstbijzijnde Andorra-archiefstation
        proxy_cutoff = (now - timedelta(days=14)).strftime("%Y-%m-%d")
        for sid, _name, lat, lng, alt in ad_stations:
            if sid in ad_series and len(ad_series[sid][3]) >= 365 * 3:
                continue
            best_ref: Optional[Tuple[float, Dict[str, float]]] = None
            for rsid, (rlat, rlng, ralt, rdays) in ad_series.items():
                if rsid == sid or len(rdays) < 365 * 3:
                    continue
                d_km = haversine_km(float(lat), float(lng), rlat, rlng)
                alt_d = abs(int(alt or 0) - ralt) if (alt and ralt) else 0
                if d_km <= MAX_PROXY_DIST_KM and alt_d <= MAX_PROXY_ALT_DIFF_M:
                    score = d_km + alt_d / 120.0
                    if best_ref is None or score < best_ref[0]:
                        best_ref = (score, rdays)
            if best_ref is not None:
                batch = [(sid, d, v, "proxy_archive") for d, v in best_ref[1].items() if d < proxy_cutoff]
                total_rows += insert_daily_history_batch(conn, batch)

        log.info("Andorra (meteo.ad) archief-backfill: %d dagwaarden verwerkt (%d stations)", total_rows, len(ad_series))
    except Exception as exc:
        log.warning("Andorra archief-backfill fout: %s", exc)
    return total_rows


def _parse_ghcn_dly_snwd(text: str) -> Dict[str, float]:
    """Leest SNWD (sneeuwhoogte in mm -> cm) uit een NOAA GHCN-Daily .dly-bestand."""
    by_day: Dict[str, float] = {}
    for line in text.splitlines():
        if len(line) < 269 or line[17:21] != "SNWD":
            continue
        year_s = line[11:15]
        month_s = line[15:17]
        if not (year_s.isdigit() and month_s.isdigit()):
            continue
        yr = int(year_s)
        mo = int(month_s)
        if yr < 1900:
            continue
        for day in range(1, 32):
            pos = 21 + (day - 1) * 8
            val_s = line[pos : pos + 5].strip()
            qflag = line[pos + 6 : pos + 7]
            if qflag not in (" ", ""):
                continue
            if not val_s or val_s == "-9999":
                continue
            try:
                mm = int(val_s)
            except ValueError:
                continue
            if 0 <= mm <= 13000:
                by_day[f"{yr:04d}-{mo:02d}-{day:02d}"] = round(mm / 10.0, 1)
    return by_day


def backfill_ghcn_daily_history(conn: sqlite3.Connection) -> int:
    """
    Laadt diepe dagelijkse sneeuwhistorie (tot 50–106+ winters) via NOAA GHCN-Daily (/all/<ID>.dly)
    voor Noorwegen (NO), Slowakije (LO), Spanje (SP) en Tsjechië (EZ).
    """
    total_rows = 0
    country_to_fips = {
        "Noorwegen": "NO",
        "Slowakije": "LO",
        "Spanje": "SP",
        "Tsjechië": "EZ",
    }
    try:
        rows = conn.execute(
            """
            SELECT s.station_id, s.country, s.lat, s.lng, s.altitude,
                   COUNT(DISTINCT CASE WHEN d.origin IN ('own_archive', 'proxy_archive') THEN substr(d.obs_date,1,4) END) AS yr_cnt
            FROM stations s
            LEFT JOIN daily_history d ON d.station_id = s.station_id
            WHERE s.country IN ('Noorwegen', 'Slowakije', 'Spanje', 'Tsjechië')
            GROUP BY s.station_id
            """
        ).fetchall()
        need_stations = [r for r in rows if int(r[5] or 0) < 10]
        if not need_stations:
            return 0

        sess = get_session()
        r_st = sess.get("https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt", timeout=40)
        r_inv = sess.get("https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-inventory.txt", timeout=45)
        if r_st.status_code != 200 or r_inv.status_code != 200:
            log.warning("NOAA GHCN-Daily catalogus niet bereikbaar (HTTP %d/%d)", r_st.status_code, r_inv.status_code)
            return 0

        prefixes = tuple(country_to_fips.values())
        inv_snwd: Dict[str, Tuple[int, int]] = {}
        for line in r_inv.text.splitlines():
            if not line.startswith(prefixes):
                continue
            if "SNWD" not in line[30:38]:
                continue
            parts = line.split()
            if len(parts) >= 6:
                try:
                    inv_snwd[parts[0]] = (int(parts[4]), int(parts[5]))
                except ValueError:
                    continue

        by_fips: Dict[str, List[Tuple[str, float, float, int, str, int, int]]] = {}
        by_wmo: Dict[Tuple[str, str], str] = {}
        for line in r_st.text.splitlines():
            if not line.startswith(prefixes) or len(line) < 72:
                continue
            gid = line[:11].strip()
            if gid not in inv_snwd:
                continue
            y1, y2 = inv_snwd[gid]
            if (y2 - y1) < 4:
                continue
            lat = safe_float(line[12:20])
            lng = safe_float(line[21:30])
            elev = safe_float(line[31:37])
            if lat is None or lng is None:
                continue
            alt_m = int(round(elev)) if elev is not None and elev > -100 else 0
            wmo = line[80:85].strip() if len(line) >= 85 else ""
            fips = gid[:2]
            by_fips.setdefault(fips, []).append((gid, lat, lng, alt_m, wmo, y1, y2))
            if len(wmo) == 5 and wmo.isdigit():
                prev_gid = by_wmo.get((fips, wmo))
                if prev_gid is None or (inv_snwd[gid][1] - inv_snwd[gid][0]) > (inv_snwd[prev_gid][1] - inv_snwd[prev_gid][0]):
                    by_wmo[(fips, wmo)] = gid

        # Koppel elk station aan exacte WMO-match of dichtstbijzijnde GHCN-SNWD station
        gid_to_targets: Dict[str, List[Tuple[str, bool]]] = {}
        for sid, country, lat, lng, alt, _yr_cnt in need_stations:
            fips = country_to_fips.get(country)
            if not fips:
                continue
            m = re.search(r"(\d{5})$", str(sid))
            wmo = m.group(1) if m else ""
            exact_gid = by_wmo.get((fips, wmo)) if wmo else None
            if exact_gid:
                gid_to_targets.setdefault(exact_gid, []).append((sid, True))
                continue
            # Alleen eigen of nabije locatie-match binnen <= 1,0 km en <= 100 m hoogteverschil
            best_gid: Optional[str] = None
            best_exact = False
            best_score = 1e9
            for gid, glat, glng, galt, _gwmo, y1, y2 in by_fips.get(fips, []):
                d_km = haversine_km(float(lat), float(lng), glat, glng)
                if d_km > MAX_PROXY_DIST_KM:
                    continue
                alt_d = abs(int(alt or 0) - galt) if (alt and galt) else 0
                if alt_d > MAX_PROXY_ALT_DIFF_M:
                    continue
                is_same_spot = d_km <= 0.15 and alt_d <= 25
                span_bonus = min(35, y2 - y1) * 0.25
                score = d_km + alt_d / 100.0 - span_bonus - (10.0 if is_same_spot else 0.0)
                if score < best_score:
                    best_score = score
                    best_gid = gid
                    best_exact = is_same_spot
            if best_gid:
                gid_to_targets.setdefault(best_gid, []).append((sid, best_exact))

        if not gid_to_targets:
            return 0

        proxy_cutoff = (datetime.now(timezone.utc) - timedelta(days=14)).strftime("%Y-%m-%d")

        def _download_dly(item: Tuple[str, List[Tuple[str, bool]]]) -> List[Tuple[str, str, float, str]]:
            gid, targets = item
            try:
                resp = get_session().get(
                    f"https://www.ncei.noaa.gov/pub/data/ghcn/daily/all/{gid}.dly",
                    timeout=30,
                )
                if resp.status_code != 200:
                    return []
                by_day = _parse_ghcn_dly_snwd(resp.text)
                if not by_day:
                    return []
                out: List[Tuple[str, str, float, str]] = []
                for t_sid, is_exact in targets:
                    origin = "own_archive" if is_exact else "proxy_archive"
                    for obs_date, cm in by_day.items():
                        if not is_exact and obs_date >= proxy_cutoff:
                            continue
                        out.append((t_sid, obs_date, cm, origin))
                return out
            except Exception:
                return []

        with ThreadPoolExecutor(max_workers=8) as pool:
            for batch in pool.map(_download_dly, list(gid_to_targets.items())):
                if batch:
                    total_rows += insert_daily_history_batch(conn, batch)

        log.info(
            "NOAA GHCN-Daily archief-backfill (%d GHCN-stations): %d dagwaarden verwerkt",
            len(gid_to_targets),
            total_rows,
        )
    except Exception as exc:
        log.warning("NOAA GHCN-Daily archief-backfill fout: %s", exc)
    return total_rows


def backfill_noaa_gsod_history(conn: sqlite3.Connection) -> int:
    """
    Vult eigen-station sneeuwhistorie (1973–heden) aan via NOAA GSOD voor WMO-bergstations
    in Slowakije, Noorwegen, Spanje en Tsjechië die nog minder dan 10 archiefwinters hebben
    (zoals Lomnický štít, Chopok, Štrbské Pleso, Telgárt, Finsevatn, Puerto de Navacerrada, Sněžka).
    """
    total_rows = 0
    country_to_fips = {
        "Noorwegen": "NO",
        "Slowakije": "LO",
        "Spanje": "SP",
        "Tsjechië": "EZ",
        "België": "BE",
    }
    try:
        rows = conn.execute(
            """
            SELECT s.station_id, s.country, s.altitude,
                   COUNT(DISTINCT CASE WHEN d.origin = 'own_archive' THEN substr(d.obs_date,1,4) END) AS own_yrs,
                   COUNT(DISTINCT CASE WHEN d.origin IN ('own_archive', 'proxy_archive') THEN substr(d.obs_date,1,4) END) AS any_yrs
            FROM stations s
            LEFT JOIN daily_history d ON d.station_id = s.station_id
            WHERE s.country IN ('Noorwegen', 'Slowakije', 'Spanje', 'Tsjechië', 'België')
            GROUP BY s.station_id
            """
        ).fetchall()
        isd_by_fips = {fips: _load_noaa_isd_catalog({fips}) for fips in set(country_to_fips.values())}
        now_year = datetime.now(timezone.utc).year

        tasks: List[Tuple[str, str, int]] = []
        target_sids: Set[str] = set()
        for sid, country, _alt, own_yrs, any_yrs in rows:
            # Alleen WMO-stations die nog onvoldoende archief hebben na GHCN-Daily/CHMI/XEMA
            if int(own_yrs or 0) >= 8 or int(any_yrs or 0) >= 12:
                continue
            m = re.search(r"(\d{5})$", str(sid))
            if not m:
                continue
            wmo = m.group(1)
            fips = country_to_fips.get(country)
            if not fips:
                continue
            info = isd_by_fips.get(fips, {}).get(wmo)
            if not info:
                continue
            gsod_id = info[4]
            y_start = max(1980, int(info[5]))
            y_end = min(now_year, int(info[6]))
            if y_end < y_start:
                continue
            target_sids.add(sid)
            for yr in range(y_start, y_end + 1):
                tasks.append((sid, gsod_id, yr))

        if not tasks:
            return 0

        def _download_gsod_year(item: Tuple[str, str, int]) -> List[Tuple[str, str, float, str]]:
            sid, gsod_id, yr = item
            url = f"https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{yr}/{gsod_id}.csv"
            try:
                resp = get_session().get(url, timeout=20)
                if resp.status_code != 200:
                    return []
                snow_days: List[Tuple[str, float]] = []
                zero_candidates: List[str] = []
                reader = csv.DictReader(io.StringIO(resp.text))
                for r in reader:
                    obs_date = (r.get("DATE") or "").strip()
                    if len(obs_date) != 10:
                        continue
                    sndp_s = (r.get("SNDP") or "").strip()
                    if sndp_s and sndp_s != "999.9":
                        val_in = safe_float(sndp_s)
                        if val_in is not None and 0.0 <= val_in <= 250.0:
                            snow_days.append((obs_date, round(val_in * 2.54, 1)))
                            continue
                    # Geldige observatiedag zonder gerapporteerde sneeuw (in randseizoen of bij dooi)
                    temp_f = safe_float(r.get("TEMP"))
                    mo = int(obs_date[5:7])
                    if temp_f is not None and temp_f < 900.0:
                        temp_c = (temp_f - 32.0) * 5.0 / 9.0
                        if mo in (10, 11, 5, 6) or temp_c >= 3.0:
                            zero_candidates.append(obs_date)
                if not snow_days:
                    return []
                out = [(sid, d, cm, "own_archive") for d, cm in snow_days]
                # Vul alleen randseizoen/dooi met 0 cm als dit jaar actief SNDP rapporteerde (>= 5 sneeuwdagen)
                if len(snow_days) >= 5:
                    for d in zero_candidates:
                        out.append((sid, d, 0.0, "own_archive"))
                return out
            except Exception:
                return []

        batch_all: List[Tuple[str, str, float, str]] = []
        with ThreadPoolExecutor(max_workers=20) as pool:
            for chunk in pool.map(_download_gsod_year, tasks):
                if chunk:
                    batch_all.extend(chunk)
                    if len(batch_all) >= 20000:
                        total_rows += insert_daily_history_batch(conn, batch_all)
                        batch_all.clear()
        if batch_all:
            total_rows += insert_daily_history_batch(conn, batch_all)

        log.info(
            "NOAA GSOD archief-backfill (%d WMO-stations, %d station-jaren): %d dagwaarden verwerkt",
            len(target_sids),
            len(tasks),
            total_rows,
        )
    except Exception as exc:
        log.warning("NOAA GSOD archief-backfill fout: %s", exc)
    return total_rows


def _parse_smet_daily_snow(raw_bytes: bytes, season_start_str: str, altitude: int) -> Dict[str, float]:
    """
    Parset een SMET 1.1 bestand (.smet of .smet.gz) naar opgeschoonde dagmedianen van sneeuwhoogte (cm)
    vanaf `season_start_str`. Converteert SI-meters automatisch naar cm.
    """
    txt = decode_maybe_gzip(raw_bytes)
    fields: List[str] = []
    units: List[str] = []
    nodata = -999.0
    in_data = False
    hs_idx = -1
    factor = 100.0  # SMET 1.1 standaardeenheid voor HS is meter
    by_day: Dict[str, List[float]] = {}

    for raw_line in txt.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if not in_data:
            low = line.lower()
            if low == "[data]":
                in_data = True
                for i, fname in enumerate(fields):
                    if fname.lower() in ("hs", "snow_height", "schneehoehe"):
                        hs_idx = i
                        break
                if hs_idx < 0:
                    return {}
                if hs_idx < len(units):
                    u = units[hs_idx].strip().lower()
                    if u == "cm":
                        factor = 1.0
                    elif u == "mm":
                        factor = 0.1
                    elif u == "m":
                        factor = 100.0
                continue
            if "=" in line:
                k, v = line.split("=", 1)
                kl = k.strip().lower()
                if kl == "fields":
                    fields = v.strip().split()
                elif kl == "units":
                    units = v.strip().split()
                elif kl == "nodata":
                    nd = safe_float(v.strip())
                    if nd is not None:
                        nodata = nd
            continue

        parts = line.split()
        if len(parts) <= hs_idx:
            continue
        ts_s = parts[0]
        if len(ts_s) < 10 or ts_s[4] != "-":
            continue
        obs_date = ts_s[:10]
        if obs_date < season_start_str:
            continue
        v = safe_float(parts[hs_idx])
        if v is None or abs(v - nodata) < 1e-6 or v < 0:
            continue
        cm = v * factor
        if 0.0 <= cm <= 1300.0:
            by_day.setdefault(obs_date, []).append(cm)

    if not by_day:
        return {}
    day_medians: Dict[str, float] = {}
    for d_str, vals in by_day.items():
        vals.sort()
        day_medians[d_str] = round(vals[len(vals) // 2], 1)
    return _clean_ultrasonic_daily_series(day_medians, altitude)


def backfill_tirol_smet_history(conn: sqlite3.Connection) -> int:
    """
    Haalt de officiële meerjarige SMET-archieven (`wiski.tirol.gv.at/lawine/grafiken/smet/all/*.smet.gz`,
    vaak 1993–2026) op voor LWD Tirol-stations (o.a. Seegrube, Rettenbachferner, Sölden, Kühtai, Arlberg)
    en slaat deze op als `own_archive` (uitsluitend exact eigen meetpunt, nooit als proxy voor andere stations).
    """
    total_rows = 0
    try:
        live_tirol = conn.execute(
            "SELECT station_id, lat, lng, altitude FROM stations WHERE country = 'Oostenrijk' AND station_id LIKE 'lwd-%'"
        ).fetchall()
        if not live_tirol:
            return 0

        lr = get_session().get(
            "https://static.avalanche.report/eaws_weather_stations/linea.geojson.gz",
            timeout=HTTP_TIMEOUT,
        )
        if lr.status_code != 200:
            return 0
        gj = json.loads(decode_maybe_gzip(lr.content))

        tirol_catalog: List[Tuple[str, float, float, int, str]] = []
        for feat in gj.get("features", []):
            props = feat.get("properties") or {}
            if props.get("HS") is None and props.get("hs") is None:
                continue
            all_url = None
            for u in (props.get("dataURLs") or []):
                ul = str(u).lower()
                if "wiski.tirol.gv.at" in ul and "/smet/all/" in ul and ".smet" in ul:
                    all_url = str(u)
                    break
            if not all_url:
                continue
            coords = (feat.get("geometry") or {}).get("coordinates") or []
            if len(coords) < 2:
                continue
            raw_code = str(props.get("code") or props.get("id") or props.get("plot") or props.get("name", "")).strip()
            code = re.sub(r"[^a-z0-9_-]+", "-", raw_code.lower()).strip("-")
            alt_v = int(round(coords[2] if len(coords) > 2 else (safe_float(props.get("elevation")) or 0)))
            tirol_catalog.append((code, float(coords[1]), float(coords[0]), alt_v, all_url))

        tasks: List[Tuple[str, str, int]] = []
        for sid, slat, slng, salt in live_tirol:
            slat_f, slng_f, salt_i = float(slat), float(slng), int(salt)
            found_url = None
            for code, lat, lng, alt_v, u in tirol_catalog:
                if sid == f"lwd-{code}":
                    found_url = u
                    break
            if not found_url:
                best_d = 999.0
                for code, lat, lng, alt_v, u in tirol_catalog:
                    if abs(slat_f - lat) < 0.008 and abs(slng_f - lng) < 0.012:
                        d_km = haversine_km(slat_f, slng_f, lat, lng)
                        if d_km <= 0.5 and abs(salt_i - alt_v) <= 50 and d_km < best_d:
                            best_d = d_km
                            found_url = u
            if found_url:
                tasks.append((sid, found_url, salt_i))

        if not tasks:
            return 0

        def _dl_tirol_all(item: Tuple[str, str, int]) -> List[Tuple[str, str, float, str]]:
            sid, url, alt_v = item
            try:
                r = get_session().get(url, timeout=35)
                if r.status_code != 200 or not r.content:
                    return []
                cleaned = _parse_smet_daily_snow(r.content, "1980-01-01", alt_v)
                return [(sid, d_str, cm, "own_archive") for d_str, cm in cleaned.items()]
            except Exception:
                return []

        with ThreadPoolExecutor(max_workers=8) as pool:
            for batch in pool.map(_dl_tirol_all, tasks):
                if batch:
                    total_rows += insert_daily_history_batch(conn, batch)

        log.info("LWD Tirol meerjarig eigen archief (%d stations): %d dagwaarden verwerkt", len(tasks), total_rows)
    except Exception as exc:
        log.warning("LWD Tirol archief-backfill fout: %s", exc)
    return total_rows


def backfill_current_winter_recent(conn: sqlite3.Connection) -> int:
    """
    Vult ontbrekende dagen en gaten van de HUIDIGE winter (vanaf 1 okt) snel aan uit lichte seizoensfeeds:
    - MeteoSwiss _d_recent.csv
    - DWD _akt.zip
    - SMHI latest-months
    - Andorra gruix_neu
    - NOAA GSOD lopend jaar (NO/SK/CZ/ES)
    - avalanche.report / EAWS SMET seizoensfeeds (Oostenrijk LWD/ÖBB/Hydrographie, Beieren, Zuid-Tirol smetyear, GeoSphere — ook stations zonder meerjarig archief)
    - WSL/SLF IMIS 7-daagse reeks
    - ARPA Lombardia seizoensreeks (Socrata SoQL vanaf 1 okt)
    """
    total_rows = 0
    now = datetime.now(timezone.utc)
    season_start_year = now.year if now.month >= 10 else now.year - 1
    season_start_str = f"{season_start_year}-10-01"
    recent_21d_str = (now - timedelta(days=21)).strftime("%Y-%m-%d")
    days_since_oct1 = max(1, (now.date() - datetime(season_start_year, 10, 1).date()).days)
    min_season_days = min(40, max(12, int(days_since_oct1 * 0.55)))

    try:
        rows = conn.execute(
            """
            SELECT s.station_id, s.country, s.lat, s.lng, s.altitude,
                   SUM(CASE WHEN d.obs_date >= ? THEN 1 ELSE 0 END) AS cur_days,
                   SUM(CASE WHEN d.obs_date >= ? THEN 1 ELSE 0 END) AS rec_days,
                   SUM(CASE WHEN d.obs_date < ? THEN 1 ELSE 0 END) AS prev_days
            FROM stations s
            LEFT JOIN daily_history d ON d.station_id = s.station_id
            GROUP BY s.station_id
            """,
            (season_start_str, recent_21d_str, season_start_str),
        ).fetchall()
        station_info: Dict[str, Tuple[str, float, float, int, int, int]] = {
            r[0]: (str(r[1] or ""), float(r[2] or 0.0), float(r[3] or 0.0), int(r[4] or 0), int(r[7] or 0), int(r[5] or 0))
            for r in rows
        }
        need_sids = {
            r[0]
            for r in rows
            if int(r[5] or 0) < min_season_days or int(r[6] or 0) < 10
        }
        if not need_sids:
            return 0

        # 1. MeteoSwiss _d_recent.csv (alleen lopend jaar, zeer klein)
        ch_need = [sid for sid in need_sids if sid.startswith("meteoswiss-")]
        if ch_need:
            def _dl_ch_recent(sid: str) -> List[Tuple[str, str, float, str]]:
                low = sid.replace("meteoswiss-", "").lower()
                for col in ("smn", "nime"):
                    url = f"https://data.geo.admin.ch/ch.meteoschweiz.ogd-{col}/{low}/ogd-{col}_{low}_d_recent.csv"
                    try:
                        r = get_session().get(url, timeout=15)
                        if r.status_code != 200:
                            continue
                        out: List[Tuple[str, str, float, str]] = []
                        for row in csv.DictReader(io.StringIO(decode_maybe_gzip(r.content)), delimiter=";"):
                            cm = safe_float(row.get("hto000d0") or row.get("htoautd0"))
                            ts_s = (row.get("reference_timestamp") or "").strip()
                            if cm is None or not (0 <= cm <= 1300) or not ts_s:
                                continue
                            try:
                                iso_d = datetime.strptime(ts_s.split()[0], "%d.%m.%Y").strftime("%Y-%m-%d")
                            except ValueError:
                                continue
                            if iso_d >= season_start_str:
                                out.append((sid, iso_d, round(cm, 1), "own_archive"))
                        if out:
                            return out
                    except Exception:
                        continue
                return []

            with ThreadPoolExecutor(max_workers=12) as pool:
                for batch in pool.map(_dl_ch_recent, ch_need):
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)

        # 2. DWD _akt.zip (alleen recent jaar, KL én RR)
        dwd_map: Dict[str, str] = {f"dwd-{wmo}": dwd5 for wmo, dwd5, *_ in KEY_DWD_STATIONS}
        dwd_need: List[Tuple[str, str, str]] = []
        for sid in need_sids:
            if sid in dwd_map:
                dwd_need.append((sid, dwd_map[sid], "kl"))
                if dwd_map[sid] == "05792":
                    dwd_need.append((sid, "20278", "kl"))
            elif sid.startswith("dwd-cdc-"):
                dwd_need.append((sid, sid.replace("dwd-cdc-", "").zfill(5), "kl"))
            elif sid.startswith("dwd-rr-"):
                dwd_need.append((sid, sid.replace("dwd-rr-", "").zfill(5), "rr"))
        if dwd_need:
            def _dl_dwd_recent(item: Tuple[str, str, str]) -> List[Tuple[str, str, float, str]]:
                sid, dwd5, kind = item
                if kind == "kl":
                    url = f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/recent/tageswerte_KL_{dwd5}_akt.zip"
                    prefix, col = "produkt_klima_", "SHK_TAG"
                else:
                    url = f"https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/more_precip/recent/tageswerte_RR_{dwd5}_akt.zip"
                    prefix, col = "produkt_nieder_", "SH_TAG"
                try:
                    r = get_session().get(url, timeout=20)
                    if r.status_code != 200:
                        return []
                    out: List[Tuple[str, str, float, str]] = []
                    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
                        pf = [n for n in zf.namelist() if n.startswith(prefix) and n.endswith(".txt")]
                        if not pf:
                            return []
                        with zf.open(pf[0]) as f:
                            for row in csv.DictReader(io.TextIOWrapper(f, encoding="latin-1"), delimiter=";"):
                                ru = {k.strip().upper(): (v.strip() if v else "") for k, v in row.items() if k}
                                d_raw = ru.get("MESS_DATUM", "")
                                cm = safe_float(ru.get(col))
                                if len(d_raw) == 8 and cm is not None and 0 <= cm <= 1300:
                                    iso_d = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
                                    if iso_d >= season_start_str:
                                        out.append((sid, iso_d, round(cm, 1), "own_archive"))
                    return out
                except Exception:
                    return []

            with ThreadPoolExecutor(max_workers=16) as pool:
                for batch in pool.map(_dl_dwd_recent, dwd_need):
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)

        # 3. SMHI latest-months (laatste 4 maanden)
        smhi_need = [sid for sid in need_sids if sid.startswith("smhi-")]
        if smhi_need:
            def _dl_smhi_recent(sid: str) -> List[Tuple[str, str, float, str]]:
                key = sid.replace("smhi-", "")
                url = f"https://opendata-download-metobs.smhi.se/api/version/1.0/parameter/8/station/{key}/period/latest-months/data.csv"
                try:
                    r = get_session().get(url, timeout=15)
                    if r.status_code != 200:
                        return []
                    out: List[Tuple[str, str, float, str]] = []
                    for line in r.text.splitlines():
                        if not re.match(r"^\d{4}-\d{2}-\d{2};", line):
                            continue
                        parts = line.split(";")
                        if parts[0] < season_start_str:
                            continue
                        dm = safe_float(parts[2]) if len(parts) >= 3 else None
                        if dm is not None and 0 <= dm <= 7.0:
                            out.append((sid, parts[0], round(dm * 100.0, 1), "own_archive"))
                    return out
                except Exception:
                    return []

            with ThreadPoolExecutor(max_workers=12) as pool:
                for batch in pool.map(_dl_smhi_recent, smhi_need):
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)

        # 4. Andorra lopende winter (mesura=1 gruix_neu vanaf 1 okt -> dagmediaan)
        ad_need = [sid for sid in need_sids if sid.startswith("ad-")]
        if ad_need:
            def _dl_ad_recent(sid: str) -> List[Tuple[str, str, float, str]]:
                eid = sid[3:]
                params = [
                    ("estacio", eid),
                    ("dia_desde", "1"), ("mes_desde", "10"), ("any_desde", str(season_start_year)),
                    ("dia_hasta", str(now.day)), ("mes_hasta", str(now.month)), ("any_hasta", str(now.year)),
                    ("mesura", "1"), ("dades", "gruix_neu"),
                ]
                try:
                    r = get_session().get("https://www.meteo.ad/climatologia/list2", params=params, timeout=30)
                    if r.status_code != 200:
                        return []
                    headers, trows = _parse_meteo_ad_table(r.text)
                    if not headers or not trows:
                        return []
                    date_i = next((i for i, h in enumerate(headers) if "data" in h.lower()), 0)
                    snow_i = next((i for i, h in enumerate(headers) if "gruix" in h.lower() or "neu" in h.lower()), -1)
                    if snow_i < 0:
                        return []
                    by_day_vals: Dict[str, List[float]] = {}
                    for tr in trows:
                        if max(date_i, snow_i) >= len(tr):
                            continue
                        d_s = tr[date_i].strip()
                        v_s = tr[snow_i].strip().replace(",", ".")
                        if not d_s or not v_s:
                            continue
                        v = safe_float(v_s)
                        if v is None or not (0 <= v <= 600):
                            continue
                        try:
                            iso_d = datetime.strptime(d_s, "%d/%m/%Y").strftime("%Y-%m-%d")
                        except ValueError:
                            continue
                        by_day_vals.setdefault(iso_d, []).append(v)
                    out: List[Tuple[str, str, float, str]] = []
                    for iso_d, vals in by_day_vals.items():
                        vals.sort()
                        med = vals[len(vals) // 2]
                        out.append((sid, iso_d, round(med, 1), "own_archive"))
                    return out
                except Exception:
                    return []

            with ThreadPoolExecutor(max_workers=6) as pool:
                for batch in pool.map(_dl_ad_recent, ad_need):
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)

        # 5. NOAA GSOD lopend jaar voor Noorwegen / Slowakije / Tsjechië / Spanje / België WMO-stations
        wmo_need = [sid for sid in need_sids if sid.startswith(("no-", "sk-", "cz-", "es-wmo-", "be-wmo-"))]
        if wmo_need:
            isd = _load_noaa_isd_catalog({"NO", "LO", "EZ", "SP", "BE"})
            gsod_tasks = []
            for sid in wmo_need:
                m = re.search(r"(\d{5})$", sid)
                if m and m.group(1) in isd:
                    gsod_id = isd[m.group(1)][4]
                    for yr in sorted({season_start_year, now.year}):
                        gsod_tasks.append((sid, gsod_id, yr))

            def _dl_gsod_cur(item: Tuple[str, str, int]) -> List[Tuple[str, str, float, str]]:
                sid, gsod_id, yr = item
                url = f"https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{yr}/{gsod_id}.csv"
                try:
                    r = get_session().get(url, timeout=15)
                    if r.status_code != 200:
                        return []
                    out: List[Tuple[str, str, float, str]] = []
                    for row in csv.DictReader(io.StringIO(r.text)):
                        d_s = (row.get("DATE") or "").strip()
                        if d_s < season_start_str:
                            continue
                        sndp = (row.get("SNDP") or "").strip()
                        if sndp and sndp != "999.9":
                            v = safe_float(sndp)
                            if v is not None and 0 <= v <= 250:
                                out.append((sid, d_s, round(v * 2.54, 1), "own_archive"))
                    return out
                except Exception:
                    return []

            with ThreadPoolExecutor(max_workers=16) as pool:
                for batch in pool.map(_dl_gsod_cur, gsod_tasks):
                    if batch:
                        total_rows += insert_daily_history_batch(conn, batch)

        # 6. avalanche.report / EAWS SMET seizoensfeeds (LWD Oostenrijk, Beieren, Zuid-Tirol smetyear, ÖBB, Hydrographie, GeoSphere)
        # Ook voor stations zónder meerjarig archief, zodat de knop "Winter" deze hele winter vanaf 1 okt toont.
        smet_need = [
            sid for sid in need_sids
            if sid.startswith(("lwd-", "it-bz-", "geosphere-"))
        ]
        if smet_need:
            try:
                lr = get_session().get(
                    "https://static.avalanche.report/eaws_weather_stations/linea.geojson.gz",
                    timeout=HTTP_TIMEOUT,
                )
                if lr.status_code == 200:
                    gj = json.loads(decode_maybe_gzip(lr.content))
                    smet_catalog: List[Tuple[str, float, float, int, List[str], List[str]]] = []
                    for feat in gj.get("features", []):
                        props = feat.get("properties") or {}
                        if props.get("HS") is None and props.get("hs") is None:
                            continue
                        coords = (feat.get("geometry") or {}).get("coordinates") or []
                        if len(coords) < 2:
                            continue
                        smet_urls = [u for u in (props.get("dataURLs") or []) if ".smet" in str(u).lower()]
                        if not smet_urls:
                            continue
                        seasonal_urls: List[str] = []
                        for kw in ("winter/", "jahr/", "smetyear/", "_12m.smet", "_6m.smet"):
                            for u in smet_urls:
                                if kw in u.lower() and u not in seasonal_urls:
                                    seasonal_urls.append(u)
                        ordered_urls = list(seasonal_urls)
                        for u in smet_urls:
                            if u not in ordered_urls:
                                ordered_urls.append(u)
                        raw_code = str(props.get("code") or props.get("id") or props.get("plot") or props.get("name", "")).strip()
                        code = re.sub(r"[^a-z0-9_-]+", "-", raw_code.lower()).strip("-")
                        alt_v = int(round(coords[2] if len(coords) > 2 else (safe_float(props.get("elevation")) or 0)))
                        smet_catalog.append((code, float(coords[1]), float(coords[0]), alt_v, seasonal_urls, ordered_urls))

                    smet_tasks: List[Tuple[str, List[str], int]] = []
                    for sid in smet_need:
                        _, slat, slng, salt, _, cur_days_cnt = station_info[sid]
                        found_seasonal: Optional[List[str]] = None
                        found_all: Optional[List[str]] = None
                        for code, lat, lng, alt_v, s_urls, a_urls in smet_catalog:
                            if sid == f"lwd-{code}":
                                found_seasonal, found_all = s_urls, a_urls
                                break
                        if not found_all:
                            best_score = 999.0
                            for code, lat, lng, alt_v, s_urls, a_urls in smet_catalog:
                                if abs(slat - lat) < 0.02 and abs(slng - lng) < 0.03:
                                    d_km = haversine_km(slat, slng, lat, lng)
                                    alt_diff = abs(salt - alt_v)
                                    if d_km <= 1.5 and alt_diff <= 150:
                                        sc = d_km + alt_diff / 300.0
                                        if sc < best_score:
                                            best_score = sc
                                            found_seasonal, found_all = s_urls, a_urls
                        # Als een station al >= 5 dagen heeft, probeer alleen echte seizoensfeeds (geen 7d-feed blijven herhalen)
                        chosen_urls = found_seasonal if (cur_days_cnt >= 5) else found_all
                        if chosen_urls:
                            smet_tasks.append((sid, chosen_urls, salt))

                    def _dl_smet_season(item: Tuple[str, List[str], int]) -> List[Tuple[str, str, float, str]]:
                        sid, urls, alt_v = item
                        for url in urls:
                            try:
                                r = get_session().get(url, timeout=20)
                                if r.status_code != 200 or not r.content:
                                    continue
                                cleaned = _parse_smet_daily_snow(r.content, season_start_str, alt_v)
                                if cleaned:
                                    return [(sid, d_str, cm, "own_archive") for d_str, cm in cleaned.items()]
                            except Exception:
                                continue
                        return []

                    if smet_tasks:
                        with ThreadPoolExecutor(max_workers=16) as pool:
                            for batch in pool.map(_dl_smet_season, smet_tasks):
                                if batch:
                                    total_rows += insert_daily_history_batch(conn, batch)
            except Exception as exc:
                log.debug("avalanche.report SMET seizoensaanvulling fout: %s", exc)

        # 7. WSL/SLF IMIS 7-daagse aanvulling (maximale periode in openbare SLF API)
        slf_need = {sid for sid in need_sids if sid.startswith("slf-imis-")}
        if slf_need:
            try:
                sr = get_session().get(
                    "https://measurement-api.slf.ch/public/api/imis/daily-snow",
                    params={"period_in_days": 7},
                    timeout=HTTP_TIMEOUT,
                )
                if sr.status_code == 200:
                    slf_batch: List[Tuple[str, str, float, str]] = []
                    for item in sr.json():
                        code = str(item.get("station_code") or "").strip().lower()
                        sid = f"slf-imis-{code}"
                        if sid not in slf_need:
                            continue
                        hs = safe_float(item.get("HS"))
                        md = str(item.get("measure_date") or "")[:10]
                        if hs is not None and 0 <= hs <= 1300 and len(md) == 10 and md >= season_start_str:
                            slf_batch.append((sid, md, round(hs, 1), "own_archive"))
                    if slf_batch:
                        total_rows += insert_daily_history_batch(conn, slf_batch)
            except Exception:
                pass

        # 8. ARPA Lombardia seizoensaanvulling vanaf 1 okt via Socrata SoQL GROUP BY (zeer snel, ~45 stations)
        lomb_need = [sid for sid in need_sids if sid.startswith("it-lomb-")]
        if lomb_need:
            try:
                lomb_url = "https://www.dati.lombardia.it/resource/647i-nhxk.json"
                lomb_by_sid: Dict[str, Dict[str, float]] = {}
                for i in range(0, len(lomb_need), 25):
                    chunk = lomb_need[i : i + 25]
                    id_clause = ",".join(f"'{sid[8:]}'" for sid in chunk)
                    r = get_session().get(
                        lomb_url,
                        params={
                            "$select": "idsensore,date_trunc_ymd(data) as obs_day,avg(valore) as avg_val",
                            "$where": (
                                f"idsensore in ({id_clause}) AND data >= '{season_start_str}T00:00:00' "
                                "AND valore >= 0 AND valore <= 1300 AND (stato IS NULL OR (stato != 'NA' AND stato != 'NC'))"
                            ),
                            "$group": "idsensore,date_trunc_ymd(data)",
                            "$order": "idsensore ASC,obs_day ASC",
                            "$limit": 10000,
                        },
                        timeout=30,
                    )
                    if r.status_code != 200:
                        continue
                    for row in r.json():
                        raw_id = str(row.get("idsensore") or "").strip()
                        day_s = str(row.get("obs_day") or "")[:10]
                        val = safe_float(row.get("avg_val"))
                        if raw_id and len(day_s) == 10 and day_s >= season_start_str and val is not None and 0 <= val <= 1300:
                            lomb_by_sid.setdefault(f"it-lomb-{raw_id}", {})[day_s] = round(val, 1)
                lomb_batch: List[Tuple[str, str, float, str]] = []
                for sid, day_map in lomb_by_sid.items():
                    alt_v = station_info.get(sid, ("", 0.0, 0.0, 0, 0, 0))[3]
                    cleaned = _clean_ultrasonic_daily_series(day_map, alt_v)
                    for d_str, cm in cleaned.items():
                        lomb_batch.append((sid, d_str, cm, "own_archive"))
                if lomb_batch:
                    total_rows += insert_daily_history_batch(conn, lomb_batch)
            except Exception as exc:
                log.debug("ARPA Lombardia seizoensaanvulling fout: %s", exc)

        log.info("Huidige winter aanvulling (%s+): %d dagwaarden verwerkt", season_start_str, total_rows)
    except Exception as exc:
        log.warning("Huidige winter aanvulling fout: %s", exc)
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


def _clean_recent_points(
    raw_pts: List[Tuple[str, datetime, float]],
) -> Tuple[List[Tuple[str, datetime, float]], int]:
    """
    Filtert tijdelijke sensor-pieken/dalen ("heen-en-terug"-uitschieters) en plotse 0-dips uit een meetreeks:
    - Blok van 1..3 opeenvolgende metingen binnen <= 24 uur dat >= 25 cm in dezelfde richting afwijkt
      van zowel het punt ervoor als erna, terwijl ervoor en erna binnen <= 20 cm bij elkaar liggen.
    - Plotse slot-daling van >= 20 cm naar <= 1 cm binnen <= 3 uur (zoals sensordip naar 0 cm).
    """
    if len(raw_pts) < 2:
        return list(raw_pts), 0
    arr = list(raw_pts)
    removed = 0
    changed = True
    while changed and len(arr) >= 3:
        changed = False
        i = 1
        while i < len(arr) - 1:
            _, prev_dt, prev_v = arr[i - 1]
            matched_k = 0
            for k in (1, 2, 3):
                if i + k >= len(arr):
                    break
                _, next_dt, next_v = arr[i + k]
                span_h = (next_dt - prev_dt).total_seconds() / 3600.0
                if span_h > 24.0 or abs(next_v - prev_v) > 20.0:
                    continue
                block = [arr[j][2] for j in range(i, i + k)]
                if all(abs(v - prev_v) >= 25.0 and abs(v - next_v) >= 25.0 for v in block):
                    if all(v > max(prev_v, next_v) for v in block) or all(v < min(prev_v, next_v) for v in block):
                        matched_k = k
                        break
            if matched_k:
                del arr[i : i + matched_k]
                removed += matched_k
                changed = True
            else:
                i += 1

    # Verwijder plotse 0-dip helemaal aan het einde van de reeks (bijv. 39 cm -> 0 cm binnen <= 3 uur)
    while len(arr) >= 2:
        dt_h = (arr[-1][1] - arr[-2][1]).total_seconds() / 3600.0
        if dt_h <= 3.0 and arr[-2][2] >= 20.0 and arr[-1][2] <= 1.0:
            arr.pop()
            removed += 1
        else:
            break
    return arr, removed


def _is_unstable_sawtooth_72h(raw_pts: List[Tuple[str, datetime, float]]) -> Tuple[bool, float]:
    """
    Detecteert structureel defecte / wild op-en-neer stuiterende sensoren (zaagtandpatroon)
    op basis van een voortschrijdend 72-uursvenster (exclusief zuivere 0-dips die al worden opgeschoond).
    Zodra een sensor weer 72 uur stabiel meet, zakt de score vanzelf onder de grens en komt hij automatisch terug.
    """
    if len(raw_pts) < 6:
        return False, 0.0
    latest_dt = raw_pts[-1][1]
    cut = latest_dt - timedelta(hours=72)
    win = [p for p in raw_pts if p[1] >= cut and p[2] > 1.0]
    if len(win) < 5:
        return False, 0.0
    up_cnt = 0
    dn_cnt = 0
    up_sum = 0.0
    dn_sum = 0.0
    for i in range(1, len(win)):
        d = win[i][2] - win[i - 1][2]
        if d >= 25.0:
            up_cnt += 1
            up_sum += d
        elif d <= -25.0:
            dn_cnt += 1
            dn_sum += -d
    score = min(up_sum, dn_sum)
    return (up_cnt >= 2 and dn_cnt >= 2 and score >= 90.0), score


def _load_and_clean_recent_points(
    conn: sqlite3.Connection,
    station_id: str,
    latest_ts: datetime,
    latest_cm: float,
    days: int = 7,
) -> Tuple[List[Tuple[str, datetime, float]], List[Tuple[str, datetime, float]]]:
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

    raw_pts: List[Tuple[str, datetime, float]] = []
    prev_dt: Optional[datetime] = None
    prev_cm: Optional[float] = None
    for ts_str, depth_val in rows:
        cm = round(float(depth_val), 1)
        if not (0 <= cm <= 1300):
            continue
        cur_dt = parse_iso_utc(ts_str)
        if prev_dt is not None and prev_cm is not None:
            dt_h = max(0.05, (cur_dt - prev_dt).total_seconds() / 3600.0)
            if dt_h <= 3.0 and abs(cm - prev_cm) > _max_allowed_snow_jump(dt_h, prev_cm, False):
                continue
        raw_pts.append((ts_str, cur_dt, cm))
        prev_dt = cur_dt
        prev_cm = cm

    latest_iso = latest_ts.astimezone(timezone.utc).isoformat()
    if not raw_pts or raw_pts[-1][0] != latest_iso:
        if prev_dt is None or prev_cm is None:
            raw_pts.append((latest_iso, latest_ts, round(float(latest_cm), 1)))
        else:
            dt_l = max(0.05, (latest_ts - prev_dt).total_seconds() / 3600.0)
            if dt_l > 3.0 or abs(float(latest_cm) - prev_cm) <= _max_allowed_snow_jump(dt_l, prev_cm, False):
                raw_pts.append((latest_iso, latest_ts, round(float(latest_cm), 1)))

    cleaned_pts, _ = _clean_recent_points(raw_pts)
    return raw_pts, cleaned_pts


def compute_delta_cm(
    conn: sqlite3.Connection,
    station_id: str,
    latest_ts: datetime,
    latest_cm: float,
    hours: int,
    cleaned_pts: Optional[List[Tuple[str, datetime, float]]] = None,
) -> Tuple[int, int, Optional[float]]:
    """
    Berekent sneeuwhoogteverschil over `hours` uur:
      1. Zoekt dichtstbijzijnde opgeschoonde meting rond `latest_ts - hours` (met speling -18u .. +3u voor cron-drift).
      2. Als een station minder dan `hours` uur in `measurements` staat (zoals recent toegevoegde stations),
         gebruikt de vroegste meting binnen het tijdvak (> target en minstens 1 uur geleden) — en voorkomt
         dat de late-avondpiek uit `daily_history` de nieuwe sneeuw op 0 zet.
      3. Valt pas terug op `daily_history` voor een eerdere dag als die dag strikt vóór de vroegste
         meting in `measurements` ligt.
    """
    target_dt = latest_ts - timedelta(hours=hours)
    target_iso = target_dt.isoformat()
    min_dt = target_dt - timedelta(hours=18)
    after_dt = target_dt + timedelta(hours=3)
    one_hour_ago_dt = latest_ts - timedelta(hours=1)
    min_iso = min_dt.isoformat()
    after_iso = after_dt.isoformat()
    one_hour_ago_iso = one_hour_ago_dt.isoformat()

    prev_cm: Optional[float] = None
    if cleaned_pts:
        before_cands = [p for p in cleaned_pts if min_dt <= p[1] <= target_dt]
        after_cands = [p for p in cleaned_pts if target_dt < p[1] <= after_dt and p[1] <= one_hour_ago_dt]
        rb = before_cands[-1] if before_cands else None
        ra = after_cands[0] if after_cands else None
        if rb is not None and ra is not None:
            dt_b = abs((target_dt - rb[1]).total_seconds())
            dt_a = abs((ra[1] - target_dt).total_seconds())
            prev_cm = rb[2] if dt_b <= dt_a else ra[2]
        elif rb is not None:
            prev_cm = rb[2]
        elif ra is not None:
            prev_cm = ra[2]

    if prev_cm is None and not cleaned_pts:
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

        if row_before is not None and row_after is not None:
            dt_b = abs((target_dt - parse_iso_utc(row_before[0])).total_seconds())
            dt_a = abs((parse_iso_utc(row_after[0]) - target_dt).total_seconds())
            prev_cm = float(row_before[1]) if dt_b <= dt_a else float(row_after[1])
        elif row_before is not None:
            prev_cm = float(row_before[1])
        elif row_after is not None:
            prev_cm = float(row_after[1])

    if prev_cm is None:
        if cleaned_pts:
            win_cands = [p for p in cleaned_pts if target_dt < p[1] <= one_hour_ago_dt]
            earliest_in_win = (win_cands[0][0], win_cands[0][2]) if win_cands else None
        else:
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


def compute_7d_trend(
    conn: sqlite3.Connection,
    station_id: str,
    latest_ts: datetime,
    latest_cm: float,
    cleaned_pts: Optional[List[Tuple[str, datetime, float]]] = None,
) -> List[Optional[int]]:
    cleaned_by_day: Dict[str, List[float]] = {}
    if cleaned_pts:
        for _, dt_p, cm_p in cleaned_pts:
            cleaned_by_day.setdefault(dt_p.strftime("%Y-%m-%d"), []).append(cm_p)

    trend: List[Optional[int]] = []
    for days_ago in range(6, 0, -1):
        day_str = (latest_ts - timedelta(days=days_ago)).strftime("%Y-%m-%d")
        if day_str in cleaned_by_day:
            # Gebruik de opgeschoonde dagmediaan uit live metingen (voorkomt dat een korte piek de 7d-trend vervuilt)
            vals = sorted(cleaned_by_day[day_str])
            trend.append(int(round(vals[len(vals) // 2])))
            continue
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
    cleaned_pts: Optional[List[Tuple[str, datetime, float]]] = None,
) -> List[Dict[str, Any]]:
    if cleaned_pts is None:
        _, cleaned_pts = _load_and_clean_recent_points(conn, station_id, latest_ts, latest_cm, days=days)
    points = [{"ts": ts_s, "cm": cm_v} for ts_s, _, cm_v in cleaned_pts]
    if len(points) > max_points:
        step = len(points) / max_points
        sampled = [points[int(i * step)] for i in range(max_points - 1)]
        sampled.append(points[-1])
        return sampled
    return points


def classify_winter_completeness(
    series: List[Optional[int]], labels: List[str]
) -> Tuple[str, Optional[str]]:
    """Bepaalt zuiver of een winterseizoen volledig of echt onvolledig is.

    Houdt rekening met archieven (zoals GeoSphere Austria) die op sneeuwvrije dagen
    in okt/nov of apr/mei geen meting (NULL) i.p.v. 0 cm opslaan: een volledig gemeten
    sneeuwperiode zonder onderbrekingen is gewoon 'complete', ook zonder oktober/mei-rijen.
    """
    non_null = [i for i, v in enumerate(series) if v is not None]
    if not non_null:
        return "missing", "Geen data beschikbaar"

    first, last = non_null[0], non_null[-1]
    peak = max(series[i] for i in non_null if series[i] is not None)

    # 1. Interne gaten tijdens een aanwezig sneeuwdek (nov–apr, idx 5..30).
    snow_gap_weeks = 0
    max_snow_gap = 0
    i = max(first, 5)
    end_check = min(last, 30)
    while i <= end_check:
        if series[i] is None:
            j = i
            while j <= end_check and series[j] is None:
                j += 1
            gap_len = j - i
            left_v = series[i - 1] if i - 1 >= 0 else None
            right_v = series[j] if j < len(series) else None
            in_core = i <= 25 and (j - 1) >= 9  # overlapt met dec–mrt
            is_real_gap = (
                (left_v is not None and right_v is not None and left_v >= 20 and right_v >= 20)
                or (in_core and ((left_v is not None and left_v >= 30) or (right_v is not None and right_v >= 30)))
                or (gap_len >= 3 and ((left_v is not None and left_v >= 25) or (right_v is not None and right_v >= 25)))
            )
            if is_real_gap:
                snow_gap_weeks += gap_len
                if gap_len > max_snow_gap:
                    max_snow_gap = gap_len
            i = j
        else:
            i += 1

    # 2. Afgekapt begin of einde midden in een flink sneeuwdek
    start_val = series[first] or 0
    end_val = series[last] or 0
    truncated_start = (first >= 9 and start_val >= 35) or (first >= 12 and start_val >= 20)
    truncated_end = (last <= 30 and end_val >= 45) or (last <= 24 and end_val >= 25)

    # 3. Zeer dunne dekking in de kernwinter (dec–mrt, idx 9..25 = 17 weken) terwijl er wel sneeuw viel
    core_present = sum(1 for k in range(9, 26) if series[k] is not None)
    core_missing = 17 - core_present

    reasons: List[str] = []
    if max_snow_gap >= 2 or snow_gap_weeks >= 3:
        reasons.append(f"{snow_gap_weeks} weken onderbroken")
    if truncated_start:
        reasons.append(f"start pas {labels[first]} ({start_val} cm)")
    if truncated_end:
        reasons.append(f"stopt al {labels[last]} ({end_val} cm)")
    if not reasons and peak >= 30 and core_present <= 10:
        reasons.append(f"{core_missing} kernwinterweken ontbreken")
    elif not reasons and peak >= 20 and len(non_null) <= 4:
        reasons.append(f"slechts {len(non_null)} metingen")

    if reasons:
        return "partial", " · ".join(reasons)
    return "complete", None


def backfill_stopped_archive_stations(conn: sqlite3.Connection) -> int:
    """Haalt eenmalig gestopte historische bergstations (naslagwerk) op uit GeoSphere Austria en DWD CDC.

    Alleen unieke bergstations met minstens 10 echte winters sneeuwdata die niet al gedekt zijn
    door een actief station op dezelfde locatie (<= 1,0 km en <= 100 m hoogteverschil).
    Ze krijgen station_id 'archive-...' en geen rijen in 'measurements', zodat kaart/ranglijst onaangeroerd blijven.
    """
    sess = get_session()
    added_stations = 0
    total_rows = 0

    # Huidige actieve stations met historie ophalen om duplicaten te vermijden
    active_with_hist = conn.execute(
        """
        SELECT DISTINCT s.station_id, s.name, s.country, s.lat, s.lng, s.altitude
        FROM stations s
        JOIN daily_history d ON d.station_id = s.station_id
        WHERE s.station_id NOT LIKE 'archive-%'
        """
    ).fetchall()

    def _is_covered_by_active(country: str, name: str, lat: float, lng: float, alt: int) -> bool:
        base = _normalize_station_base_name(format_station_name(name))
        for _, a_name, a_ctry, a_lat, a_lng, a_alt in active_with_hist:
            if a_ctry != country:
                continue
            d = haversine_km(lat, lng, float(a_lat), float(a_lng))
            ad = abs(alt - int(a_alt))
            if d <= MAX_PROXY_DIST_KM and ad <= MAX_PROXY_ALT_DIFF_M:
                return True
            if base and d <= 2.5 and ad <= 100 and base == _normalize_station_base_name(format_station_name(a_name)):
                return True
        return False

    # 1. Oostenrijk — GeoSphere Austria klima-v2-1d (gestopte bergstations >= 1.000 m, >= 10 jaar)
    try:
        meta_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d/metadata"
        data_url = "https://dataset.api.hub.geosphere.at/v1/station/historical/klima-v2-1d"
        mr = sess.get(meta_url, timeout=HTTP_TIMEOUT)
        if mr.status_code == 200:
            mj = mr.json()
            param_meta = {p["name"]: p for p in mj.get("parameters", []) if "name" in p}
            snow_params = [c for c in ("sh", "sh_manu", "schnee", "schneehoehe") if c in param_meta]
            if snow_params:
                raw_cands = []
                for ks in mj.get("stations", []):
                    if ks.get("is_active"):
                        continue
                    lat = safe_float(ks.get("lat"))
                    lng = safe_float(ks.get("lon"))
                    alt = int(round(safe_float(ks.get("altitude")) or 0))
                    if lat is None or lng is None or alt < 1000:
                        continue
                    vf = str(ks.get("valid_from") or "")[:4]
                    vt = str(ks.get("valid_to") or "")[:4]
                    if not (vf.isdigit() and vt.isdigit()):
                        continue
                    y1, y2 = int(vf), int(vt)
                    if y2 > 2026 or (y2 - y1) < 10:
                        continue
                    nm = str(ks.get("name") or ks.get("id"))
                    if _is_covered_by_active("Oostenrijk", nm, lat, lng, alt):
                        continue
                    raw_cands.append((y2 - y1, alt, str(ks.get("id")), nm, lat, lng, str(ks.get("state") or "")))

                # Ontdubbel gestopte GeoSphere-stations op dezelfde plek (<= 0,5 km & <= 50 m, of zelfde naam <= 2,5 km & <= 100 m)
                raw_cands.sort(key=lambda x: (-x[0], -x[1]))
                selected_at = []
                for cand in raw_cands:
                    _, c_alt, _, c_nm, c_lat, c_lng, _ = cand
                    c_base = _normalize_station_base_name(format_station_name(c_nm))
                    if any(
                        (haversine_km(c_lat, c_lng, s[4], s[5]) <= 0.5 and abs(c_alt - s[1]) <= 50)
                        or (
                            c_base
                            and c_base == _normalize_station_base_name(format_station_name(s[3]))
                            and haversine_km(c_lat, c_lng, s[4], s[5]) <= 2.5
                            and abs(c_alt - s[1]) <= 100
                        )
                        for s in selected_at
                    ):
                        continue
                    selected_at.append(cand)

                cand_by_kid = {c[2]: c for c in selected_at}
                kids = list(cand_by_kid.keys())
                for i in range(0, len(kids), 8):
                    batch_kids = kids[i : i + 8]
                    try:
                        resp = sess.get(
                            data_url,
                            params={
                                "parameters": ",".join(snow_params),
                                "station_ids": ",".join(batch_kids),
                                "start": "1880-01-01",
                                "end": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                            },
                            timeout=60,
                        )
                        if resp.status_code != 200:
                            continue
                        payload = resp.json()
                        dates = [t[:10] for t in payload.get("timestamps", [])]
                        for feat in payload.get("features", []):
                            props = feat.get("properties", {})
                            kid = str(props.get("station"))
                            cand = cand_by_kid.get(kid)
                            if not cand:
                                continue
                            _, c_alt, _, c_name, c_lat, c_lng, c_state = cand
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
                                    if 0 <= cm_val <= 1300 and (d_str not in day_best or cm_val > day_best[d_str]):
                                        day_best[d_str] = cm_val
                            winters_seen = {
                                (int(d[:4]) if int(d[5:7]) >= 10 else int(d[:4]) - 1)
                                for d, v in day_best.items()
                                if v > 0
                            }
                            if len(winters_seen) < 10:
                                continue
                            sid = f"archive-at-{kid}"
                            clean_name = format_station_name(c_name)
                            clean_region = normalize_region(c_state, "Oostenrijk", c_lat, c_lng)
                            ski_area = match_ski_area(c_lat, c_lng)
                            conn.execute(
                                """
                                INSERT INTO stations (station_id, name, ski_area, country, region, lat, lng, altitude, source, source_url, license)
                                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                ON CONFLICT(station_id) DO UPDATE SET
                                    name=excluded.name, ski_area=excluded.ski_area, region=excluded.region,
                                    lat=excluded.lat, lng=excluded.lng, altitude=excluded.altitude,
                                    source=excluded.source, source_url=excluded.source_url, license=excluded.license
                                """,
                                (
                                    sid, clean_name, ski_area, "Oostenrijk", clean_region,
                                    c_lat, c_lng, c_alt,
                                    "GeoSphere Austria (historisch archief)",
                                    "https://data.hub.geosphere.at",
                                    "CC BY 4.0",
                                ),
                            )
                            batch_insert = [(sid, d_str, cm_val, "own_archive") for d_str, cm_val in day_best.items()]
                            total_rows += insert_daily_history_batch(conn, batch_insert)
                            added_stations += 1
                        time.sleep(0.05)
                    except Exception:
                        continue
    except Exception as exc:
        log.warning("GeoSphere archiefstations-backfill fout: %s", exc)

    # 2. Duitsland — DWD CDC kl/historical (gestopte bergstations >= 900 m, >= 15 jaar)
    try:
        hist_index_url = "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/daily/kl/historical/"
        desc_url = hist_index_url + "KL_Tageswerte_Beschreibung_Stationen.txt"
        dr = sess.get(desc_url, timeout=HTTP_TIMEOUT)
        ir = sess.get(hist_index_url, timeout=HTTP_TIMEOUT)
        if dr.status_code == 200 and ir.status_code == 200:
            idx_html = ir.text
            desc_txt = dr.content.decode("latin-1", errors="replace")
            de_cands = []
            for line in desc_txt.splitlines()[2:]:
                parts = line.split()
                if len(parts) < 7:
                    continue
                dwd5 = parts[0].zfill(5)
                try:
                    y1, y2 = int(parts[1][:4]), int(parts[2][:4])
                    alt = int(round(float(parts[3])))
                    lat, lng = float(parts[4]), float(parts[5])
                except Exception:
                    continue
                if alt < 900 or y2 > 2024 or (y2 - y1) < 15:
                    continue
                # DWD-regel eindigt vaak op "<Bundesland> Frei"; strip die losse kolommen netjes uit de stationsnaam
                tail_tokens = parts[6:]
                if tail_tokens and tail_tokens[-1].lower() in ("frei", "kostenpflichtig"):
                    tail_tokens = tail_tokens[:-1]
                de_states = {
                    "bayern", "baden-württemberg", "sachsen", "thüringen", "hessen",
                    "niedersachsen", "nordrhein-westfalen", "rheinland-pfalz", "saarland",
                    "sachsen-anhalt", "brandenburg", "schleswig-holstein", "mecklenburg-vorpommern",
                }
                if len(tail_tokens) >= 2 and tail_tokens[-1].lower() in de_states:
                    state = tail_tokens[-1]
                    raw_nm = " ".join(tail_tokens[:-1])
                else:
                    state = ""
                    raw_nm = " ".join(tail_tokens)
                raw_nm = re.sub(r"\bGrosser\b", "Großer", raw_nm)
                if _is_covered_by_active("Duitsland", raw_nm, lat, lng, alt):
                    continue
                de_cands.append((y2 - y1, alt, dwd5, raw_nm, lat, lng, state))

            de_cands.sort(key=lambda x: (-x[0], -x[1]))
            selected_de = []
            for cand in de_cands:
                if any(haversine_km(cand[4], cand[5], s[4], s[5]) <= 0.5 and abs(cand[1] - s[1]) <= 50 for s in selected_de):
                    continue
                selected_de.append(cand)

            for _, c_alt, dwd5, raw_nm, c_lat, c_lng, c_state in selected_de:
                m = re.search(rf'href="(tageswerte_KL_{dwd5}_[^"]+_hist\.zip)"', idx_html)
                if not m:
                    continue
                try:
                    zresp = sess.get(hist_index_url + m.group(1), timeout=30)
                    if zresp.status_code != 200:
                        continue
                    day_best_de: Dict[str, float] = {}
                    with zipfile.ZipFile(io.BytesIO(zresp.content)) as zf:
                        prod_files = [n for n in zf.namelist() if n.startswith("produkt_klima_") and n.endswith(".txt")]
                        if not prod_files:
                            continue
                        with zf.open(prod_files[0]) as pf:
                            reader = csv.DictReader(io.TextIOWrapper(pf, encoding="latin-1"), delimiter=";")
                            for row in reader:
                                row_s = {k.strip(): (v or "").strip() for k, v in row.items() if k}
                                md = row_s.get("MESS_DATUM", "")
                                sh = safe_float(row_s.get("SHK_TAG"))
                                if len(md) == 8 and sh is not None and 0 <= sh <= 1300:
                                    d_str = f"{md[:4]}-{md[4:6]}-{md[6:8]}"
                                    day_best_de[d_str] = round(sh, 1)
                    winters_seen = {
                        (int(d[:4]) if int(d[5:7]) >= 10 else int(d[:4]) - 1)
                        for d, v in day_best_de.items()
                        if v > 0
                    }
                    if len(winters_seen) < 10:
                        continue
                    sid = f"archive-de-{dwd5}"
                    clean_name = format_station_name(raw_nm)
                    clean_region = normalize_region(c_state, "Duitsland", c_lat, c_lng)
                    ski_area = match_ski_area(c_lat, c_lng)
                    conn.execute(
                        """
                        INSERT INTO stations (station_id, name, ski_area, country, region, lat, lng, altitude, source, source_url, license)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(station_id) DO UPDATE SET
                            name=excluded.name, ski_area=excluded.ski_area, region=excluded.region,
                            lat=excluded.lat, lng=excluded.lng, altitude=excluded.altitude,
                            source=excluded.source, source_url=excluded.source_url, license=excluded.license
                        """,
                        (
                            sid, clean_name, ski_area, "Duitsland", clean_region,
                            c_lat, c_lng, c_alt,
                            "Deutscher Wetterdienst (historisch archief)",
                            "https://opendata.dwd.de",
                            "CC BY 4.0",
                        ),
                    )
                    batch_insert = [(sid, d_str, cm_val, "own_archive") for d_str, cm_val in day_best_de.items()]
                    total_rows += insert_daily_history_batch(conn, batch_insert)
                    added_stations += 1
                except Exception:
                    continue
    except Exception as exc:
        log.warning("DWD archiefstations-backfill fout: %s", exc)

    conn.commit()
    log.info("Historische archiefstations (naslagwerk): %d stations, %d dagwaarden verwerkt", added_stations, total_rows)
    return added_stations


def export_station_history(conn: sqlite3.Connection, station_id: str, is_archive: bool = False) -> Dict[str, Any]:
    rows = conn.execute(
        "SELECT obs_date, snow_depth_cm, origin FROM daily_history WHERE station_id = ? ORDER BY obs_date ASC",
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
            "ownWinterCount": 0,
            "proxyWinterCount": 0,
            "archiveMode": "none",
        }

    by_date: Dict[str, int] = {}
    origin_by_date: Dict[str, str] = {}
    ref_start = datetime(2026, 10, 1)
    nl_months_short = ("jan", "feb", "mrt", "apr", "mei", "jun", "jul", "aug", "sep", "okt", "nov", "dec")
    season_days_by_year: Dict[int, List[Tuple[int, int, str, str]]] = {}
    for d_str, cm_v, orig in rows:
        cm_i = int(round(cm_v))
        orig_s = str(orig or "own_archive")
        by_date[d_str] = cm_i
        origin_by_date[d_str] = orig_s
        try:
            yr_i = int(d_str[:4])
            m_i = int(d_str[5:7])
            d_i = int(d_str[8:10])
            w_yr = yr_i if m_i >= 10 else yr_i - 1
            ref_d = 28 if (m_i == 2 and d_i == 29) else d_i
            ref_yr = 2026 if m_i >= 10 else 2027
            day_off = (datetime(ref_yr, m_i, ref_d) - ref_start).days
            if 0 <= day_off <= 364:
                lbl_d = f"{d_i} {nl_months_short[m_i - 1]}"
                season_days_by_year.setdefault(w_yr, []).append((day_off, cm_i, lbl_d, orig_s))
        except (ValueError, IndexError):
            continue

    first_year = int(rows[0][0][:4])
    winters_payload = []
    missing_years: List[int] = []
    partial_meta: List[Dict[str, Any]] = []
    complete_winter_count = 0
    partial_winter_count = 0
    own_years: List[int] = []
    proxy_years: List[int] = []

    def _lookup_week_with_origin(yr: int, m: int, d: int) -> Tuple[Optional[int], Optional[str]]:
        try:
            base_dt = datetime(yr, m, d)
        except ValueError:
            return None, None
        for offset in (0, -1, 1, -2, 2):
            key = (base_dt + timedelta(days=offset)).strftime("%Y-%m-%d")
            val = by_date.get(key)
            if val is not None:
                return val, origin_by_date.get(key, "own_archive")
        return None, None

    for y in range(first_year, current_winter_start):
        series: List[Optional[int]] = []
        valid_points = 0
        winter_core_points = 0
        own_points = 0
        proxy_points = 0
        for idx, (m, d) in enumerate(SEASON_WEEK_DATES):
            yr = y if m >= 10 else y + 1
            val, orig = _lookup_week_with_origin(yr, m, d)
            series.append(val)
            if val is not None:
                valid_points += 1
                if orig == "proxy_archive":
                    proxy_points += 1
                else:
                    own_points += 1
                if idx <= 34:
                    winter_core_points += 1
        label = f"{y}/{str(y + 1)[-2:]}"
        short_label = f"'{str(y)[-2:]}/{str(y + 1)[-2:]}"
        if valid_points == 0:
            missing_years.append(y)
            winters_payload.append({"year": y, "label": label, "shortLabel": short_label, "status": "missing", "sourceType": "none", "missingInfo": "Geen data beschikbaar", "data": None, "peak": 0, "peakDate": "-", "peakDay": None})
        else:
            status, missing_info = classify_winter_completeness(series, SEASON_LABELS)
            src_type = "proxy" if proxy_points > own_points else "own"
            if src_type == "proxy":
                proxy_years.append(y)
            else:
                own_years.append(y)
            peak = max(v for v in series if v is not None)
            peak_idx = series.index(peak)
            peak_day = peak_idx * 7
            peak_date = SEASON_LABELS[peak_idx]
            # Neem het exacte hoogste dagpunt van deze winter mee zodat geen enkele piek of record tussen twee weekpunten verdwijnt
            day_entries = season_days_by_year.get(y, [])
            if src_type == "own":
                own_entries = [e for e in day_entries if e[3] != "proxy_archive"]
                if own_entries:
                    day_entries = own_entries
            if day_entries:
                best_day_entry = max(day_entries, key=lambda e: e[1])
                if best_day_entry[1] > peak:
                    peak_day, peak, peak_date = best_day_entry[0], best_day_entry[1], best_day_entry[2]
            winters_payload.append({
                "year": y,
                "label": label,
                "shortLabel": short_label,
                "status": status,
                "sourceType": src_type,
                "missingInfo": missing_info,
                "data": series,
                "peak": peak,
                "peakDate": peak_date,
                "peakDay": peak_day,
            })

    if is_archive or station_id.startswith("archive-"):
        current_series = [None] * len(SEASON_WEEK_DATES)
        current_daily: List[List[int]] = []
    else:
        current_series = [
            lookup_week_snow_cm(by_date, current_winter_start if m >= 10 else current_winter_start + 1, m, d)
            for m, d in SEASON_WEEK_DATES
        ]
        # Dagelijkse waarden voor de lopende winter (dagnummer 0 = 1 okt t/m 364 = 30 sep)
        season_start_str = f"{current_winter_start}-10-01"
        season_end_str = min(now.strftime("%Y-%m-%d"), f"{current_winter_start + 1}-09-30")
        ref_start = datetime(2026, 10, 1)
        daily_by_off: Dict[int, int] = {}
        for d_str in sorted(by_date.keys()):
            if not (season_start_str <= d_str <= season_end_str):
                continue
            try:
                m_i = int(d_str[5:7])
                d_i = int(d_str[8:10])
                if m_i == 2 and d_i == 29:
                    d_i = 28
                ref_yr = 2026 if m_i >= 10 else 2027
                day_off = (datetime(ref_yr, m_i, d_i) - ref_start).days
                if 0 <= day_off <= 364:
                    daily_by_off[day_off] = int(by_date[d_str])
            except ValueError:
                continue
        current_daily = [[off, daily_by_off[off]] for off in sorted(daily_by_off.keys())]
    own_count = len(own_years)
    proxy_count = len(proxy_years)
    default_mode = "own" if own_count >= 5 else ("proxy" if proxy_count > 0 else "own")
    median_pool = [
        w for w in winters_payload
        if w.get("data") and (default_mode != "own" or own_count < 5 or w.get("sourceType") != "proxy")
    ]
    valid_winter_count = len(median_pool)
    min_median_samples = max(3, int(math.ceil(valid_winter_count * 0.35))) if valid_winter_count >= 6 else max(1, int(math.ceil(valid_winter_count * 0.5)))
    median_series: List[Optional[int]] = []
    for i in range(len(SEASON_WEEK_DATES)):
        vals = sorted(w["data"][i] for w in median_pool if w["data"] and w["data"][i] is not None)
        if len(vals) < min_median_samples:
            median_series.append(None)
        else:
            mid = len(vals) // 2
            median_series.append(vals[mid] if len(vals) % 2 else round((vals[mid - 1] + vals[mid]) / 2))

    own_span = f"{min(own_years)}–{max(own_years) + 1}" if own_years else None
    proxy_span = f"{min(proxy_years)}–{max(proxy_years) + 1}" if proxy_years else None
    display_winter_count = own_count if own_count >= 5 else (own_count + proxy_count)

    proxy_station_info: Optional[Dict[str, Any]] = None
    if proxy_count > 0:
        prow = conn.execute(
            "SELECT proxy_name, proxy_lat, proxy_lng, proxy_altitude, proxy_source, distance_km FROM proxy_links WHERE station_id = ?",
            (station_id,),
        ).fetchone()
        if prow is not None:
            st_row = conn.execute("SELECT altitude FROM stations WHERE station_id = ?", (station_id,)).fetchone()
            st_alt = int(st_row[0]) if st_row and st_row[0] is not None else 0
            # Als het gekoppelde archiefstation op exact dezelfde plek & hoogte staat (<=150 m en <=25 m hoogteverschil,
            # zoals Schmittenhöhe 1.956 m of Obergurgl 1.941 m), behandel het dan als het eigen archief van dit meetpunt.
            if float(prow[5]) <= 0.15 and abs(int(prow[3]) - st_alt) <= 25:
                for w in winters_payload:
                    if w.get("sourceType") == "proxy":
                        w["sourceType"] = "own"
                own_years = sorted(set(own_years + proxy_years))
                proxy_years = []
                own_count = len(own_years)
                proxy_count = 0
                default_mode = "own"
                own_span = f"{min(own_years)}–{max(own_years) + 1}" if own_years else None
                proxy_span = None
                display_winter_count = own_count
            else:
                proxy_station_info = {
                    "name": str(prow[0]),
                    "lat": float(prow[1]),
                    "lng": float(prow[2]),
                    "altitude": int(prow[3]),
                    "source": str(prow[4]),
                    "distanceKm": float(prow[5]),
                }

    active_winters = [
        w for w in winters_payload
        if w.get("data") and (own_count < 5 or w.get("sourceType") != "proxy")
    ]
    complete_winter_count = sum(1 for w in active_winters if w.get("status") == "complete")
    partial_winter_count = sum(1 for w in active_winters if w.get("status") == "partial")
    partial_meta = [
        {"year": w["year"], "label": w.get("missingInfo"), "gap": [0, 0]}
        for w in active_winters
        if w.get("status") == "partial"
    ]

    active_years = [w["year"] for w in active_winters]
    end_year = (max(active_years) + 1) if active_years else current_winter_start
    ref_now_yr = 2026 if now.month >= 10 else 2027
    ref_now_d = 28 if (now.month == 2 and now.day == 29) else now.day
    today_day_off = (datetime(ref_now_yr, now.month, ref_now_d) - datetime(2026, 10, 1)).days
    cur_week_idx = min(len(median_series) - 1, max(0, today_day_off // 7)) if median_series else -1
    median_now_cm = (
        int(round(median_series[cur_week_idx]))
        if (not is_archive and 0 <= cur_week_idx < len(median_series) and median_series[cur_week_idx] is not None)
        else None
    )

    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    (HISTORY_DIR / f"{station_id}.json").write_text(
        json.dumps(
            {
                "stationId": station_id,
                "isArchive": bool(is_archive or station_id.startswith("archive-")),
                "currentSeasonLabel": f"{current_winter_start}/{str(current_winter_start + 1)[-2:]}",
                "labels": SEASON_LABELS,
                "historySources": {
                    "ownCount": own_count,
                    "proxyCount": proxy_count,
                    "ownSpan": own_span,
                    "proxySpan": proxy_span,
                    "defaultMode": default_mode,
                    "proxyStation": proxy_station_info,
                },
                "winters": winters_payload,
                "median": median_series,
                "current": current_series,
                "currentDaily": current_daily,
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return {
        "startYear": min(active_years) if active_years else (min(own_years) if (own_count >= 5 and own_years) else first_year),
        "endYear": end_year,
        "missing": missing_years,
        "partial": partial_meta,
        "winterCount": display_winter_count,
        "completeWinterCount": complete_winter_count,
        "partialWinterCount": partial_winter_count,
        "ownWinterCount": own_count,
        "proxyWinterCount": proxy_count,
        "archiveMode": default_mode,
        "medianNowCm": median_now_cm,
    }


def _point_in_ring(lat: float, lng: float, ring: List[List[float]]) -> bool:
    """Ray-casting check voor [lat, lng]-ring."""
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        yi, xi = ring[i][0], ring[i][1]
        yj, xj = ring[j][0], ring[j][1]
        if ((yi > lat) != (yj > lat)) and (lng < (xj - xi) * (lat - yi) / (yj - yi + 1e-15) + xi):
            inside = not inside
        j = i
    return inside


def _build_ski_area_polygons(area: Dict[str, Any]) -> List[List[List[float]]]:
    """
    Levert compacte kaartpolygonen [[lat, lng], ...] voor een skigebied:
    - Gebruikt bij voorkeur de echte OpenSkiMap-omtrekken uit `polys`.
    - Als een skigebied alleen lift-/pistepunten (`pts`) heeft (bijv. Sölden of Serfaus-Fiss-Ladis),
      worden die punten per deelgebied (cluster <= 2,5 km) omvat met een zachte gebufferde omtrek.
    """
    raw_polys = area.get("polys") or []
    if raw_polys:
        cleaned: List[List[List[float]]] = []
        for ring in raw_polys:
            if len(ring) < 3:
                continue
            pts_r = [[round(float(p[0]), 4), round(float(p[1]), 4)] for p in ring]
            if len(pts_r) >= 3:
                cleaned.append(pts_r)
        if cleaned:
            return cleaned

    pts = area.get("pts") or []
    if not pts:
        return []

    # Groepeer lift-/pistepunten in aaneengesloten clusters (<= 2,5 km) zodat losse deelgebieden
    # binnen een dal (bijv. Stubaital) aparte omtrekken krijgen en geen leeg dal opvullen.
    n = len(pts)
    visited = [False] * n
    clusters: List[List[Tuple[float, float]]] = []
    for i in range(n):
        if visited[i]:
            continue
        stack = [i]
        visited[i] = True
        comp: List[Tuple[float, float]] = []
        while stack:
            cur = stack.pop()
            la1, ln1 = float(pts[cur][0]), float(pts[cur][1])
            comp.append((la1, ln1))
            for j in range(n):
                if visited[j]:
                    continue
                la2, ln2 = float(pts[j][0]), float(pts[j][1])
                if abs(la1 - la2) > 0.03 or abs(ln1 - ln2) > 0.045:
                    continue
                if haversine_km(la1, ln1, la2, ln2) <= 2.5:
                    visited[j] = True
                    stack.append(j)
        clusters.append(comp)

    out_rings: List[List[List[float]]] = []
    for comp in clusters:
        mean_lat = sum(p[0] for p in comp) / len(comp)
        cos_lat = max(0.25, math.cos(math.radians(mean_lat)))
        # Zet om naar lokale km-coördinaten (x=oost, y=noord)
        uniq = sorted({(round(p[1], 5), round(p[0], 5)) for p in comp})
        if len(uniq) <= 2:
            # Kleine 1-2-punts lift: zachte 12-hoeks omtrek (~300 m) rondom het middelpunt
            c_lat = sum(u[1] for u in uniq) / len(uniq)
            c_lng = sum(u[0] for u in uniq) / len(uniq)
            rad_lat = 0.30 / 111.0
            rad_lng = 0.30 / (111.0 * cos_lat)
            ring = [
                [round(c_lat + rad_lat * math.sin(2 * math.pi * k / 12), 4), round(c_lng + rad_lng * math.cos(2 * math.pi * k / 12), 4)]
                for k in range(12)
            ]
            out_rings.append(ring)
            continue

        # Andrew's monotone chain convex hull in (x, y)
        xy = sorted((u[0] * cos_lat, u[1], u[0], u[1]) for u in uniq)

        def _cross(o: Tuple[float, float, float, float], a: Tuple[float, float, float, float], b: Tuple[float, float, float, float]) -> float:
            return (a[0] - o[0]) * (b[1] - o[1]) - (a[1] - o[1]) * (b[0] - o[0])

        lower: List[Tuple[float, float, float, float]] = []
        for p in xy:
            while len(lower) >= 2 and _cross(lower[-2], lower[-1], p) <= 0:
                lower.pop()
            lower.append(p)
        upper: List[Tuple[float, float, float, float]] = []
        for p in reversed(xy):
            while len(upper) >= 2 and _cross(upper[-2], upper[-1], p) <= 0:
                upper.pop()
            upper.append(p)
        hull = lower[:-1] + upper[:-1]
        if len(hull) < 3:
            continue

        # Zachte buitenbuffer (~220 m) vanaf het zwaartepunt zodat de buitenste liften binnen de omtrek liggen
        cx = sum(p[0] for p in hull) / len(hull)
        cy = sum(p[1] for p in hull) / len(hull)
        buf_deg = 0.22 / 111.0
        ring_pts: List[List[float]] = []
        for hx, hy, lng_v, lat_v in hull:
            dx, dy = hx - cx, hy - cy
            norm = math.hypot(dx, dy)
            if norm > 1e-9:
                lat_b = lat_v + (dy / norm) * buf_deg
                lng_b = lng_v + ((dx / norm) * buf_deg) / cos_lat
            else:
                lat_b, lng_b = lat_v, lng_v
            ring_pts.append([round(lat_b, 4), round(lng_b, 4)])
        out_rings.append(ring_pts)
    return out_rings


def assign_ski_areas_from_catalog(
    stations_out: List[Dict[str, Any]],
    archive_stations_out: List[Dict[str, Any]],
    max_dist_km: float = MAX_SKI_AREA_DIST_KM,
) -> List[Dict[str, Any]]:
    """
    Koppelt elk meetpunt (actief én archief) aan hooguit één skigebied op basis van
    OpenSkiMap-omtrekken en liftlocaties (ski_areas_catalog.json) met wintersport.nl-indeling:
    - Alleen binnen de omtrek of binnen max. 5,0 km van een lift/piste van dat gebied.
    - Bij meerdere kandidaten wint altijd het dichtstbijzijnde skigebied (alleen bij exact
      gelijke afstand <= 0,05 km door overlappende deelgebieden wint het overkoepelende gebied).
    """
    if not SKI_AREAS_CATALOG_PATH.exists():
        log.warning("Skigebiedencatalogus ontbreekt: %s", SKI_AREAS_CATALOG_PATH)
        return []

    try:
        raw_cat = json.loads(SKI_AREAS_CATALOG_PATH.read_text(encoding="utf-8"))
        catalog = raw_cat.get("skiAreas", [])
    except Exception as exc:
        log.warning("Kon %s niet lezen: %s", SKI_AREAS_CATALOG_PATH, exc)
        return []

    matched_area_ids: Set[str] = set()
    area_by_id = {a["id"]: a for a in catalog}
    pad_lat = (max_dist_km / 111.0) + 0.01
    pad_lng = (max_dist_km / 65.0) + 0.015

    for st in stations_out + archive_stations_out:
        lat = st.get("lat")
        lng = st.get("lng")
        if lat is None or lng is None:
            st["skiArea"] = None
            st["skiAreaId"] = None
            st["skiAreaDistKm"] = None
            st["skiAreaInArea"] = False
            continue
        lat_f, lng_f = float(lat), float(lng)

        override_id = STATION_SKI_AREA_OVERRIDES.get(str(st.get("id") or ""))
        if override_id and override_id in area_by_id:
            ov = area_by_id[override_id]
            ov_pts = ov.get("pts") or ()
            ov_dist = min(haversine_km(lat_f, lng_f, p[0], p[1]) for p in ov_pts) if ov_pts else 0.0
            st["skiArea"] = ov["name"]
            st["skiAreaId"] = ov["id"]
            st["skiAreaDistKm"] = round(ov_dist, 2)
            st["skiAreaInArea"] = bool(ov_dist <= 0.8)
            matched_area_ids.add(ov["id"])
            continue
        candidates = []
        for area in catalog:
            min_la, max_la, min_ln, max_ln = area["bbox"]
            if lat_f < min_la - pad_lat or lat_f > max_la + pad_lat or lng_f < min_ln - pad_lng or lng_f > max_ln + pad_lng:
                continue
            inside = any(_point_in_ring(lat_f, lng_f, ring) for ring in (area.get("polys") or ()))
            if inside:
                dist = 0.0
            else:
                pts = area.get("pts") or ()
                if not pts:
                    continue
                dist = min(haversine_km(lat_f, lng_f, p[0], p[1]) for p in pts)
            if inside or dist <= max_dist_km:
                candidates.append((dist, -float(area.get("pisteKm") or 0.0), inside, area))

        if not candidates:
            st["skiArea"] = None
            st["skiAreaId"] = None
            st["skiAreaDistKm"] = None
            st["skiAreaInArea"] = False
            continue

        candidates.sort(key=lambda x: x[0])
        min_d = candidates[0][0]
        # Dichtstbijzijnd skigebied is altijd leidend; alleen bij gelijke afstand (<= 50 m,
        # bijv. genest deelgebied binnen overkoepelend aaneengesloten skigebied) wint het grotere gebied.
        tied = [c for c in candidates if c[0] <= min_d + 0.05]
        tied.sort(key=lambda x: (x[1], x[0]))
        best_dist, _, best_inside, best_area = tied[0]

        st["skiArea"] = best_area["name"]
        st["skiAreaId"] = best_area["id"]
        st["skiAreaDistKm"] = round(best_dist, 2)
        st["skiAreaInArea"] = bool(best_inside or best_dist <= 0.8)
        matched_area_ids.add(best_area["id"])

    exported_areas: List[Dict[str, Any]] = []
    polys_payload: Dict[str, Any] = {}
    for area in catalog:
        if area["id"] not in matched_area_ids:
            continue
        exported_areas.append(
            {
                "id": area["id"],
                "name": area["name"],
                "villages": area.get("villages") or "",
                "country": area["country"],
                "flag": area["flag"],
                "region": area["region"],
                "lat": area["lat"],
                "lng": area["lng"],
                "minAlt": area.get("minAlt") or 0,
                "maxAlt": area.get("maxAlt") or 0,
                "pisteKm": area.get("pisteKm") or 0,
            }
        )
        area_polys = _build_ski_area_polygons(area)
        if area_polys:
            all_lats = [p[0] for ring in area_polys for p in ring]
            all_lngs = [p[1] for ring in area_polys for p in ring]
            polys_payload[area["id"]] = {
                "name": area["name"],
                "bbox": [round(min(all_lats), 4), round(max(all_lats), 4), round(min(all_lngs), 4), round(max(all_lngs), 4)],
                "polys": area_polys,
            }

    try:
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        poly_file = OUT_DIR / "ski_areas_polys.json"
        poly_tmp = OUT_DIR / "ski_areas_polys.json.tmp"
        poly_tmp.write_text(json.dumps(polys_payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        poly_tmp.replace(poly_file)
        lifts_src = Path(__file__).resolve().parent / "ski_lifts.json"
        if lifts_src.exists():
            lifts_dst = OUT_DIR / "ski_lifts.json"
            if lifts_src.resolve() != lifts_dst.resolve():
                lifts_dst.write_bytes(lifts_src.read_bytes())
    except Exception as exc:
        log.warning("Kon ski_areas_polys.json / ski_lifts.json niet schrijven: %s", exc)

    return exported_areas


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
    raw_name_by_id: Dict[str, str] = {}
    source_counts: Dict[str, int] = {}
    country_counts: Dict[str, int] = {}
    stations_with_winters = 0
    hidden_unstable: List[str] = []

    for r in rows:
        sid, name, ski_area, country, region, lat, lng, alt, source, source_url, lic, measured_at_str, depth_cm, new_24h_reported, new_48h_reported, new_72h_reported, temp_c = r
        if sid in HIDDEN_STATION_IDS:
            continue
        ts = parse_iso_utc(measured_at_str)
        raw_pts, cleaned_pts = _load_and_clean_recent_points(conn, sid, ts, float(depth_cm), days=7)
        is_sawtooth, saw_score = _is_unstable_sawtooth_72h(raw_pts)
        if is_sawtooth:
            hidden_unstable.append(f"{name} ({sid}, score={saw_score:.0f}cm)")
            continue
        if cleaned_pts:
            measured_at_str, ts, depth_cm = cleaned_pts[-1]

        calc_new24, melt24, prev_24h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 24, cleaned_pts=cleaned_pts)
        calc_new48, melt48, prev_48h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 48, cleaned_pts=cleaned_pts)
        calc_new72, melt72, prev_72h_cm = compute_delta_cm(conn, sid, ts, depth_cm, 72, cleaned_pts=cleaned_pts)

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

        trend7d = compute_7d_trend(conn, sid, ts, depth_cm, cleaned_pts=cleaned_pts)
        recent_series = compute_recent_series(conn, sid, ts, depth_cm, days=7, max_points=168, cleaned_pts=cleaned_pts)

        tmax_row = conn.execute(
            "SELECT MAX(temp_c) FROM measurements WHERE station_id = ? AND measured_at >= ?",
            (sid, (ts - timedelta(hours=24)).isoformat()),
        ).fetchone()
        temp_24h_max = round(float(tmax_row[0]), 1) if tmax_row and tmax_row[0] is not None else (round(float(temp_c), 1) if temp_c is not None else -1.0)

        hist_meta = export_station_history(conn, sid)
        if int(hist_meta.get("ownWinterCount", 0)) >= 5:
            rec_row = conn.execute(
                "SELECT snow_depth_cm, obs_date FROM daily_history WHERE station_id = ? AND origin IN ('live', 'own_archive') ORDER BY snow_depth_cm DESC LIMIT 1",
                (sid,),
            ).fetchone()
        else:
            rec_row = conn.execute(
                "SELECT snow_depth_cm, obs_date FROM daily_history WHERE station_id = ? ORDER BY snow_depth_cm DESC LIMIT 1",
                (sid,),
            ).fetchone()
        winter_count = int(hist_meta.get("winterCount", 0))
        if winter_count > 0:
            stations_with_winters += 1

        clean_name = format_station_name(name)
        raw_name_by_id[sid] = str(name or "")
        clean_region = normalize_region(region, country, float(lat), float(lng))
        valley_town = match_valley_town(float(lat), float(lng))
        melt_active = melt24 <= -2

        source_label = f"{source} ({lic})" if lic else source
        source_counts[source_label] = source_counts.get(source_label, 0) + 1
        country_counts[country] = country_counts.get(country, 0) + 1
        median_now_cm = hist_meta.get("medianNowCm")
        diff_normal_cm = (int(round(depth_cm)) - int(median_now_cm)) if median_now_cm is not None else None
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
                "melt48h": melt48,
                "melt72h": melt72,
                "meltActive": melt_active,
                "hasHistory": winter_count > 0,
                "medianNowCm": median_now_cm,
                "diffNormalCm": diff_normal_cm,
                "recordCm": int(round(rec_row[0])) if rec_row else int(round(depth_cm)),
                "recordDate": rec_row[1] if rec_row else ts.strftime("%Y-%m-%d"),
                "trend7d": trend7d,
                "recentSeries": recent_series,
                "historyFile": f"data/history/{sid}.json",
                "historyMeta": hist_meta,
            }
        )

    if hidden_unstable:
        log.info(
            "Tijdelijk verborgen onstabiele zaagtand-sensoren (72u-venster, automatisch herstel): %d -> %s",
            len(hidden_unstable),
            ", ".join(hidden_unstable),
        )

    # Ruimtelijke buur-controle (voorkomt dat een enkele defecte/weggelopen sensor zoals 470 cm in België
    # of +242 cm terwijl alle omliggende stations <40 cm hebben de cijferblokken of ranglijst vervuilt).
    # Metingen blijven bewaard in snowdata.db zodat het station automatisch terugkomt zodra het normaal meet.
    spatial_hidden: List[str] = []
    spatial_new_clamped: List[str] = []
    keep_stations: List[Dict[str, Any]] = []
    for st in stations_out:
        st_depth = float(st.get("snowDepth") or 0)
        st_alt = int(st.get("altitude") or 0)
        n24_v = float(st.get("new24h") or 0)
        n48_v = float(st.get("new48h") or 0)
        n72_v = float(st.get("new72h") or 0)
        if st_depth < 100 and n24_v < 60 and n48_v < 80 and n72_v < 100:
            keep_stations.append(st)
            continue

        max_r = 55.0 if st_alt < 1200 else 40.0
        comp_nbs: List[Dict[str, Any]] = []
        st_lat = float(st["lat"])
        st_lng = float(st["lng"])
        for o in stations_out:
            if o["id"] == st["id"]:
                continue
            o_lat = float(o["lat"])
            o_lng = float(o["lng"])
            if abs(o_lat - st_lat) > 0.6 or abs(o_lng - st_lng) > 0.9:
                continue
            if int(o.get("altitude") or 0) < st_alt - 350:
                continue
            if haversine_km(st_lat, st_lng, o_lat, o_lng) <= max_r:
                comp_nbs.append(o)

        if len(comp_nbs) < 3:
            keep_stations.append(st)
            continue

        nb_depths = sorted(float(o.get("snowDepth") or 0) for o in comp_nbs)
        nb_med = nb_depths[len(nb_depths) // 2]
        nb_max = nb_depths[-1]

        # Regel A: extreem afwijkende sneeuwhoogte t.o.v. alle vergelijkbare/hogere buren -> tijdelijk verbergen
        if st_depth >= 120 and st_depth >= nb_max + 100 and st_depth >= (nb_med * 2.3 + 70):
            spatial_hidden.append(
                f"{st['name']} ({st['id']}: {st_depth:.0f} cm vs buren med {nb_med:.0f}/max {nb_max:.0f} cm)"
            )
            continue

        # Regel B: onbevestigde eenmalige sneeuwval-piek -> reset alleen de ongeloofwaardige sneeuwval
        clamped_lbls: List[str] = []
        for lbl, val, thresh in (("24h", n24_v, 65.0), ("48h", n48_v, 85.0), ("72h", n72_v, 110.0)):
            if val >= thresh:
                key = f"new{lbl}"
                nb_news = sorted(float(o.get(key) or 0) for o in comp_nbs)
                nb_nmed = nb_news[len(nb_news) // 2]
                nb_nmax = nb_news[-1]
                if nb_nmax < val * 0.35 and (val - nb_nmed) >= 65.0:
                    st[key] = 0
                    clamped_lbls.append(f"{lbl}:+{val:.0f}->0")
        if clamped_lbls:
            spatial_new_clamped.append(f"{st['name']} ({st['id']}: {', '.join(clamped_lbls)})")

        keep_stations.append(st)

    if spatial_hidden:
        log.info(
            "Tijdelijk verborgen ruimtelijke sensor-uitschieters (%d): %s",
            len(spatial_hidden),
            " | ".join(spatial_hidden),
        )
        stations_out = keep_stations
        stations_with_winters = sum(1 for s in stations_out if s.get("hasHistory"))
        country_counts = {}
        source_counts = {}
        for s in stations_out:
            c_nm = str(s.get("country") or "")
            s_nm = str(s.get("source") or "")
            country_counts[c_nm] = country_counts.get(c_nm, 0) + 1
            source_counts[s_nm] = source_counts.get(s_nm, 0) + 1
    if spatial_new_clamped:
        log.info(
            "Onbevestigde sneeuwval-uitschieters op 0 gezet (%d): %s",
            len(spatial_new_clamped),
            " | ".join(spatial_new_clamped),
        )

    disambiguate_station_names(stations_out, raw_name_by_id)

    # Exporteer uitsluitend echte gestopte historische archiefstations ('archive-%') apart
    # (voorkomt dat oude hernoemde of verweesde actieve ID's zoals lwd-* als spookarchief verschijnen).
    exported_active_ids = {s["id"] for s in stations_out}
    archive_rows = conn.execute(
        """
        SELECT s.station_id, s.name, s.ski_area, s.country, s.region, s.lat, s.lng,
               s.altitude, s.source, s.source_url, s.license
        FROM stations s
        WHERE s.station_id LIKE 'archive-%'
        ORDER BY s.altitude DESC, s.name ASC
        """
    ).fetchall()

    archive_stations_out: List[Dict[str, Any]] = []
    for ar in archive_rows:
        asid, aname, aski, actry, areg, alat, alng, aalt, asrc, asrc_url, alic = ar
        if asid in exported_active_ids or asid in HIDDEN_STATION_IDS:
            continue
        alat_f, alng_f, aalt_i = float(alat), float(alng), int(aalt)
        # Sla over als dit archiefstation al direct gedekt is door een actief station met historie op dezelfde plek
        if any(
            s.get("hasHistory")
            and s.get("country") == actry
            and haversine_km(alat_f, alng_f, float(s["lat"]), float(s["lng"])) <= MAX_PROXY_DIST_KM
            and abs(aalt_i - int(s["altitude"])) <= MAX_PROXY_ALT_DIFF_M
            for s in stations_out
        ):
            continue
        ahist_meta = export_station_history(conn, asid, is_archive=True)
        aw_cnt = int(ahist_meta.get("winterCount", 0))
        if aw_cnt < 10:
            continue
        arec_row = conn.execute(
            "SELECT snow_depth_cm, obs_date FROM daily_history WHERE station_id = ? AND origin IN ('own_archive', 'live') ORDER BY snow_depth_cm DESC LIMIT 1",
            (asid,),
        ).fetchone()
        aclean_name = format_station_name(aname)
        aclean_region = normalize_region(areg, actry, alat_f, alng_f)
        avalley_town = match_valley_town(alat_f, alng_f)
        asource_label = f"{asrc} ({alic})" if alic and f"({alic})" not in str(asrc) else asrc
        archive_stations_out.append(
            {
                "id": asid,
                "name": aclean_name,
                "skiArea": format_station_name(aski) if aski else match_ski_area(alat_f, alng_f),
                "valleyTown": avalley_town,
                "country": actry,
                "flag": COUNTRY_FLAGS.get(actry, "🏔️"),
                "region": aclean_region,
                "source": asource_label,
                "sourceUrl": asrc_url,
                "lat": round(alat_f, 5),
                "lng": round(alng_f, 5),
                "altitude": aalt_i,
                "isArchive": True,
                "hasHistory": True,
                "archiveStartYear": int(ahist_meta.get("startYear") or 0),
                "archiveEndYear": int(ahist_meta.get("endYear") or 0),
                "recordCm": int(round(arec_row[0])) if arec_row else 0,
                "recordDate": arec_row[1] if arec_row else None,
                "historyFile": f"data/history/{asid}.json",
                "historyMeta": ahist_meta,
            }
        )

    ski_areas_out = assign_ski_areas_from_catalog(stations_out, archive_stations_out)

    payload = {
        "site": "snowdata.nl",
        "updatedAt": now.isoformat(),
        "currentSeasonLabel": f"{current_winter_start}/{str(current_winter_start + 1)[-2:]}",
        "mode": "live",
        "stationCount": len(stations_out),
        "stationsWithWinters": stations_with_winters,
        "archiveStationCount": len(archive_stations_out),
        "skiAreaCount": len(ski_areas_out),
        "sources": [{"name": k, "count": v} for k, v in sorted(source_counts.items())],
        "skiAreas": ski_areas_out,
        "stations": stations_out,
        "archiveStations": archive_stations_out,
    }
    out_file = OUT_DIR / "current.json"
    tmp_file = OUT_DIR / "current.json.tmp"
    tmp_file.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_file.replace(out_file)
    log.info(
        "Export voltooid: %s (%d stations, %d met archiefwinters, %d archiefstations) | Landen: %s",
        out_file,
        len(stations_out),
        stations_with_winters,
        len(archive_stations_out),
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
        fetch_norway_synop,
        fetch_spain_snow,
        fetch_belgium_snow,
        fetch_andorra_meteo,
        fetch_czechia_chmi,
        fetch_slovakia_shmu,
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
            backfill_tirol_smet_history,
            backfill_dwd_history,
            backfill_meteoswiss_history,
            backfill_smhi_history,
            backfill_meteo_france_quot,
            backfill_meteo_france_nivose,
            backfill_southtyrol_history,
            backfill_italy_zenodo_history,
            backfill_chmi_czechia_history,
            backfill_catalonia_xema_history,
            backfill_andorra_history,
            backfill_ghcn_daily_history,
            backfill_noaa_gsod_history,
        ):
            try:
                bfn(conn)
            except Exception as exc:
                log.warning("Fout tijdens %s: %s", bfn.__name__, exc)
    else:
        # Eenmalige aanvulling van officiële meerjarige LWD Tirol-eigen archieven (o.a. Seegrube 1993-2026)
        tirol_mig = "tirol_all_smet_v1"
        if conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (tirol_mig,)).fetchone() is None:
            try:
                backfill_tirol_smet_history(conn)
                conn.execute(
                    "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                    (tirol_mig, datetime.now(timezone.utc).isoformat()),
                )
                conn.commit()
            except Exception as exc:
                log.warning("Fout tijdens eenmalige LWD Tirol backfill: %s", exc)

        # Eenmalige herlabeling (v3.6): oudere GeoSphere-rijen (<1990, zoals Hafelekar 1938-1951 bij Seegrube)
        # bij LWD-stations netjes markeren als 'proxy_archive' (ook als ze vroeger het default 'live'-label kregen)
        retag_mig = "retag_lwd_proxy_archives_v36"
        if conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (retag_mig,)).fetchone() is None:
            try:
                retagged = conn.execute(
                    """
                    UPDATE daily_history
                    SET origin = 'proxy_archive'
                    WHERE station_id LIKE 'lwd-%'
                      AND obs_date < '1990-01-01'
                    """
                ).rowcount
                conn.execute(
                    "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                    (retag_mig, datetime.now(timezone.utc).isoformat()),
                )
                conn.commit()
                if retagged:
                    log.info("LWD proxy-archief herlabeld (<1990 -> proxy_archive): %d dagwaarden", retagged)
            except Exception as exc:
                log.warning("Fout tijdens LWD proxy-herlabeling: %s", exc)

        # Eenmalige automatische aanvulling per nieuw land zodra er nog geen archief in de DB staat
        auto_backfills: List[Tuple[str, List[Any]]] = [
            ("Italië", [backfill_southtyrol_history, backfill_italy_zenodo_history]),
            ("Tsjechië", [backfill_chmi_czechia_history]),
            ("Spanje", [backfill_catalonia_xema_history]),
            ("Andorra", [backfill_andorra_history]),
        ]
        for ctry_name, bfns in auto_backfills:
            cnt = conn.execute(
                """
                SELECT COUNT(*) FROM daily_history d
                JOIN stations s ON s.station_id = d.station_id
                WHERE s.country = ? AND d.origin IN ('own_archive', 'proxy_archive')
                """,
                (ctry_name,),
            ).fetchone()[0]
            if cnt == 0:
                log.info("Nog geen archiefhistorie voor %s in database; start eenmalige backfill...", ctry_name)
                for bfn in bfns:
                    try:
                        bfn(conn)
                    except Exception as exc:
                        log.warning("Fout tijdens %s: %s", bfn.__name__, exc)

        # Controleer GHCN-Daily & GSOD voor Noorwegen, Slowakije, Spanje, Tsjechië en België indien nog leeg
        need_global_archive = False
        for ctry_name in ("Noorwegen", "Slowakije", "Spanje", "Tsjechië", "België"):
            cnt = conn.execute(
                """
                SELECT COUNT(*) FROM daily_history d
                JOIN stations s ON s.station_id = d.station_id
                WHERE s.country = ? AND d.origin IN ('own_archive', 'proxy_archive')
                """,
                (ctry_name,),
            ).fetchone()[0]
            if cnt == 0:
                need_global_archive = True
                break
        if need_global_archive:
            log.info("Start eenmalige NOAA GHCN-Daily & GSOD archief-backfill voor nieuwe landen...")
            for bfn in (backfill_ghcn_daily_history, backfill_noaa_gsod_history):
                try:
                    bfn(conn)
                except Exception as exc:
                    log.warning("Fout tijdens %s: %s", bfn.__name__, exc)

    # Eenmalige volledige her-backfill voor opgeloste archief-gaten:
    # - DWD Zugspitze (05792 -> 20278 opvolger + produkt_klima_zug_tag_)
    # - MeteoSwiss SMN+NIME samenvoeging (Andermatt, Elm, Chaumont, Einsiedeln + ~35 stations met extra decennia)
    # - Météo-France nieuw toegevoegde Live API stations (o.a. La Meije, Col Agnel, Restefond, Barcelonnette, Galibier, Embrun, La Grave 3200)
    # - Tsjechië ČHMÚ (4 ontbrekende stations) & Spanje Meteocat XEMA (Das - Aeròdrom)
    arch_fix_mig = "archive_completeness_fix_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (arch_fix_mig,)).fetchone() is None:
        log.info("Start eenmalige archief-aanvulling (%s)...", arch_fix_mig)
        for bfn in (
            backfill_dwd_history,
            backfill_meteoswiss_history,
            backfill_meteo_france_quot,
            backfill_meteo_france_nivose,
            backfill_chmi_czechia_history,
            backfill_catalonia_xema_history,
            backfill_tirol_smet_history,
        ):
            try:
                bfn(conn)
            except Exception as exc:
                log.warning("Fout tijdens %s (%s): %s", bfn.__name__, arch_fix_mig, exc)
        conn.execute(
            "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
            (arch_fix_mig, datetime.now(timezone.utc).isoformat()),
        )
        conn.commit()

    # Eenmalige snelle archief-backfill voor nieuw toegevoegde Duitse DWD KL/RR-stations (alleen stations zonder archief)
    dwd_exp_mig = "dwd_expanded_history_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (dwd_exp_mig,)).fetchone() is None:
        log.info("Start eenmalige DWD archief-aanvulling voor uitgebreide Duitse stations (%s)...", dwd_exp_mig)
        try:
            backfill_dwd_history(conn, only_missing=True)
            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (dwd_exp_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens %s: %s", dwd_exp_mig, exc)

    # Eenmalige snelle her-import voor hooggebergtestations (>= 1.400 m) na verhoging bovengrens 700 -> 1.300 cm
    # (herstelt o.a. Sonnblick 1.190 cm 1944, Säntis 815 cm 1999, Zugspitze 780 cm 1980 en sluit gaten > 700 cm)
    deep_rec_mig = "restore_deep_records_1300_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (deep_rec_mig,)).fetchone() is None:
        log.info("Start eenmalige her-import diepe sneeuwrecords >700 cm (%s)...", deep_rec_mig)
        try:
            backfill_dwd_history(conn, only_missing=False, min_alt=1400)
            backfill_geosphere_history(conn, min_alt=1400)
            backfill_meteoswiss_history(conn, min_alt=1400)
            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (deep_rec_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens %s: %s", deep_rec_mig, exc)

    # Eenmalige update:
    # 1. Verwijder Duitse DWD KL/RR laaglandstations (< 400 m) uit cache/export
    # 2. Vul historie aan voor nieuw ontsloten Zwitserse MeteoSwiss NIME-stations (boven de oude limiet van 80)
    # 3. Her-importeer officiële historische archieven van Frankrijk en Italië voor diepe sneeuwrecords > 700 cm
    fr_it_mig = "fr_it_records_ch_nime_de400_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (fr_it_mig,)).fetchone() is None:
        log.info("Start eenmalige update (%s): DE <400m opschonen, CH NIME historie & FR/IT records >700 cm...", fr_it_mig)
        try:
            low_de_sids = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT station_id FROM stations
                    WHERE country = 'Duitsland'
                      AND (station_id LIKE 'dwd-cdc-%' OR station_id LIKE 'dwd-rr-%')
                      AND COALESCE(altitude, 0) < 400
                    """
                ).fetchall()
            ]
            if low_de_sids:
                for i in range(0, len(low_de_sids), 200):
                    chunk = low_de_sids[i : i + 200]
                    ph = ",".join("?" for _ in chunk)
                    conn.execute(f"DELETE FROM measurements WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM daily_history WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM proxy_links WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM stations WHERE station_id IN ({ph})", chunk)
                conn.commit()
                log.info("Duitsland <400 m opgeschoond: %d laaglandstations verwijderd uit actieve cache", len(low_de_sids))

            for bfn in (
                lambda c: backfill_meteoswiss_history(c, min_alt=700),
                backfill_meteo_france_quot,
                backfill_meteo_france_nivose,
                backfill_southtyrol_history,
                backfill_italy_zenodo_history,
            ):
                try:
                    bfn(conn)
                except Exception as exc:
                    log.warning("Fout tijdens onderdeel van %s: %s", fr_it_mig, exc)

            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (fr_it_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens %s: %s", fr_it_mig, exc)

    # Eenmalige opschoning van Zuid-Duitse DWD RR-dorpsposten (< 600 m in Beieren en Baden-Württemberg)
    south_rr_mig = "de_south_rr_min600_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (south_rr_mig,)).fetchone() is None:
        try:
            low_south_rr = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT station_id FROM stations
                    WHERE country = 'Duitsland'
                      AND station_id LIKE 'dwd-rr-%'
                      AND region IN ('Beieren', 'Baden-Württemberg')
                      AND COALESCE(altitude, 0) < 600
                    """
                ).fetchall()
            ]
            if low_south_rr:
                for i in range(0, len(low_south_rr), 200):
                    chunk = low_south_rr[i : i + 200]
                    ph = ",".join("?" for _ in chunk)
                    conn.execute(f"DELETE FROM measurements WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM daily_history WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM proxy_links WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM stations WHERE station_id IN ({ph})", chunk)
                log.info("Zuid-Duitsland RR <600 m opgeschoond: %d dorpsposten verwijderd", len(low_south_rr))
            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (south_rr_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens %s: %s", south_rr_mig, exc)

    # Eenmalige opschoning van álle Zuid-Duitse DWD-stations (KL én RR) onder 600 m in Beieren en Baden-Württemberg
    south_all_mig = "de_south_all_min600_v1"
    if not backfill_history and conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (south_all_mig,)).fetchone() is None:
        try:
            low_south_all = [
                str(r[0])
                for r in conn.execute(
                    """
                    SELECT station_id FROM stations
                    WHERE country = 'Duitsland'
                      AND (station_id LIKE 'dwd-cdc-%' OR station_id LIKE 'dwd-rr-%')
                      AND region IN ('Beieren', 'Baden-Württemberg')
                      AND COALESCE(altitude, 0) < 600
                    """
                ).fetchall()
            ]
            if low_south_all:
                for i in range(0, len(low_south_all), 200):
                    chunk = low_south_all[i : i + 200]
                    ph = ",".join("?" for _ in chunk)
                    conn.execute(f"DELETE FROM measurements WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM daily_history WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM proxy_links WHERE station_id IN ({ph})", chunk)
                    conn.execute(f"DELETE FROM stations WHERE station_id IN ({ph})", chunk)
                log.info("Zuid-Duitsland alle DWD <600 m opgeschoond: %d stations verwijderd", len(low_south_all))
            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (south_all_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens %s: %s", south_all_mig, exc)

    # Vul lopende winter (vanaf 1 okt) automatisch aan voor stations met archief die < 12 dagen in dit seizoen hebben
    try:
        backfill_current_winter_recent(conn)
    except Exception as exc:
        log.warning("Fout tijdens backfill_current_winter_recent: %s", exc)

    # Eenmalige opbouw van gestopte historische archiefstations (naslagwerk: o.a. Hafelekar, Patscherkofel, Wendelstein)
    archive_mig = "stopped_archive_stations_v1"
    if backfill_history or conn.execute("SELECT 1 FROM schema_migrations WHERE migration_id = ?", (archive_mig,)).fetchone() is None:
        try:
            backfill_stopped_archive_stations(conn)
            conn.execute(
                "INSERT OR REPLACE INTO schema_migrations (migration_id, applied_at) VALUES (?, ?)",
                (archive_mig, datetime.now(timezone.utc).isoformat()),
            )
            conn.commit()
        except Exception as exc:
            log.warning("Fout tijdens backfill_stopped_archive_stations: %s", exc)

    # Vul ontbrekende proxy-station locaties aan (binnen <= 1,0 km & <= 100 m) en verwijder verre proxy-archieven
    try:
        populate_missing_proxy_links(conn)
        prune_distant_proxy_archives(conn)
    except Exception as exc:
        log.warning("Fout tijdens proxy-link controle/opschoning: %s", exc)

    export_current_json(conn)
    conn.close()
    log.info("Pipeline afgerond in %.1f seconden", time.monotonic() - t0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="snowdata.nl sneeuwdata-pipeline")
    parser.add_argument("--backfill-history", action="store_true")
    parser.add_argument("--ehyd-dir", type=Path, default=None)
    args = parser.parse_args()
    run_pipeline(backfill_history=args.backfill_history, ehyd_dir=args.ehyd_dir)
