#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import requests
import gzip
import io
import xml.etree.ElementTree as ET
import re
import time
import logging
import sys
import threading
import unicodedata
import json
import sqlite3
import signal
import os
import tempfile
import subprocess
import zipfile

from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed
from collections import Counter, defaultdict
from datetime import datetime
from difflib import SequenceMatcher
from urllib.parse import urlparse


# ============================================================================
# ПУТИ И НАСТРОЙКИ
# ============================================================================

BASE_DIR = Path(__file__).resolve().parent


def env_flag(name, default=False):
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on", "да"}


def configured_path(name, default):
    value = os.environ.get(name, "").strip()
    path = Path(value).expanduser() if value else Path(default)
    if not path.is_absolute():
        path = BASE_DIR / path
    return path.resolve()


RESULT_DIR = configured_path("FINDER_RESULT_DIR", "Finder_result")
RESULT_DIR.mkdir(parents=True, exist_ok=True)

DATABASE_FILE = configured_path(
    "FINDER_DB", RESULT_DIR / "finder_checkpoint.sqlite3"
)
LOG_FILE = configured_path("FINDER_LOG", RESULT_DIR / "finder.log")
RECOVERY_SEED_FILE = configured_path(
    "FINDER_RECOVERY_SEED", RESULT_DIR / "recovery" / "seed_58.m3u"
) if os.environ.get("FINDER_RECOVERY_SEED", "").strip() else None
USE_RECOVERY_SEED = env_flag(
    "FINDER_USE_RECOVERY_SEED", RECOVERY_SEED_FILE is not None
)

EPG_URL = "http://epg.one/epg2.xml.gz"

SERVER_1_IP = "193.30.239.250"
SERVER_2_IP = "217.113.17.129"

# Дополнительные узлы задаются здесь же, в Python. Пустой список означает,
# что Finder работает строго по прежней конфигурации SERVER_1 и SERVER_2.
# Пример записи:
# {"name": "OTHER_SERVER_1", "address": "203.0.113.10",
#  "ports": [80, 8080], "channels": [("news", "Новости", "news")]}
# Каждый канал проверяется на каждом указанном порту.
OTHER_SERVERS = []

PROCESS_COUNT = 10
INITIAL_THREADS_PER_PROCESS = 24
MAX_THREADS_PER_PROCESS = 48
AUTO_SCALE_MIN_URL_PER_SEC = 8.0
AUTO_SCALE_MAX_ERROR_RATIO = 0.20

TIMEOUT = 12


def env_int(name, default, minimum=1, maximum=None):
    """Безопасно читает целочисленную настройку из окружения."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        value = default
    else:
        try:
            value = int(raw)
        except ValueError:
            logging.getLogger("finder").warning("Некорректное значение %s=%r; используется %d", name, raw, default)
            value = default
    value = max(minimum, value)
    if maximum is not None and value > maximum:
        logging.getLogger("finder").warning("%s ограничен безопасным максимумом %d (запрошено %d)", name, maximum, value)
        value = maximum
    return value


def env_float(name, default, minimum=0.0, maximum=None):
    """Безопасно прочитать число с плавающей точкой из окружения."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        value = float(default)
    else:
        try:
            value = float(raw.replace(",", "."))
        except (TypeError, ValueError):
            logging.getLogger("finder").warning(
                "Некорректное значение %s=%r; используется %.3f",
                name,
                raw,
                default,
            )
            value = float(default)

    if value < minimum:
        logging.getLogger("finder").warning(
            "%s ниже допустимого минимума %.3f; значение исправлено",
            name,
            minimum,
        )
        value = float(minimum)

    if maximum is not None and value > maximum:
        logging.getLogger("finder").warning(
            "%s ограничен максимумом %.3f; запрошено %.3f",
            name,
            maximum,
            value,
        )
        value = float(maximum)

    return value

# Один общий пул HTTP-проверок. Для удалённых узлов нельзя запускать
# 10 x 48 = 480 одновременных запросов: это создаёт лишнюю нагрузку.
# Расширяем текущий пул до 48 потоков с отдельным ограничением на узел.
# MAX_WORKERS оставлен для совместимости со старой конфигурацией/отчётами.
# Фактический режим: 10 процессов, сначала по 24 потока, затем при
# недостаточной скорости — по 48 потоков в каждом процессе.
MAX_WORKERS = env_int("FINDER_MAX_WORKERS", MAX_THREADS_PER_PROCESS, minimum=1, maximum=48)
MAX_WORKERS_PER_HOST = env_int("FINDER_MAX_WORKERS_PER_HOST", 48, minimum=1, maximum=48)
REQUEST_DELAY = env_float("FINDER_REQUEST_DELAY", 0.10, minimum=0.0, maximum=5.0)

BATCH_SIZE = 250
CHECKPOINT_INTERVAL = 1000

RETRY_PREVIOUS_ERRORS = env_flag("FINDER_RETRY_PREVIOUS_ERRORS", True)
# RESET_CHECKPOINT больше не удаляет базу безвозвратно: он означает новый
# проход с архивированием старых результатов для последующего сравнения.
RESET_CHECKPOINT = env_flag("FINDER_RESET_CHECKPOINT", False)
FORCE_NEW_SCAN = env_flag("FINDER_FORCE_NEW_SCAN", False)

# Первый контрольный отчёт — на 2000 URL, далее каждые 1000 URL.
# Промежуточное сохранение выполняется после каждой партии из 250 URL.
CHECKPOINT_FIRST = 2000

HISTORY_JSON_FILE = RESULT_DIR / "finder_previous_found_urls.json"
HISTORY_IMPORT_DIR = configured_path(
    "FINDER_HISTORY_DIR", RESULT_DIR / "previous_artifacts"
)
SCAN_STATE_FILE = RESULT_DIR / "finder_scan_state.json"
HISTORY_COMPARISON_FILE = RESULT_DIR / "finder_history_comparison.txt"

# Идентификатор GitHub Actions run позволяет отличать новый запуск от rerun.
# При локальной работе состояние сохраняется до явного FORCE_NEW_SCAN.
CURRENT_SCAN_ID = (
    os.environ.get("FINDER_SCAN_ID", "").strip()
    or os.environ.get("GITHUB_RUN_ID", "").strip()
    or "local"
)

# GitHub Actions workflow обычно публикует Finder_result самостоятельно.
AUTO_GIT_COMMIT = env_flag("FINDER_AUTO_GIT_COMMIT", False)

RESOLUTIONS = [
    "_720x576",
    "_1920x1080",
    "_hd",
    "_fhd",
    ""
]

FUZZY_THRESHOLD = 0.93
FUZZY_MARGIN = 0.04

SEARCH_ALL_EPG = True
EPG_SEARCH_SERVER_1 = True
EPG_SEARCH_SERVER_2 = True

EPG_MAX_SLUGS_PER_CHANNEL = 3
MIN_SLUG_LENGTH = 3
MAX_SLUG_LENGTH = 48

REQUIRE_HLS_MARKERS = True

# Анализ языка EPG.
#
# Язык названия канала и язык содержимого — разные признаки.
# Например, Hollywood и Bridge могут иметь английские названия,
# но русскоязычное программное наполнение.

EPG_RUSSIAN_TEXT_MIN_LETTERS = 8
EPG_RUSSIAN_TEXT_RATIO = 0.55
EPG_RUSSIAN_PROGRAMME_RATIO = 0.35
EPG_MIN_PROGRAMMES_FOR_TEXT_DETECTION = 2

# Не генерировать технические URL из каждого алиаса.
# Для неизвестных каналов используется один канонический slug.
# Для известных каналов — только явно заданные технические slug.

STRICT_EPG_SLUGS = True

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}


# ============================================================================
# ИМЕНА ФАЙЛОВ
# ============================================================================

FILES = {
    "working": RESULT_DIR / "finder_working_streams.txt",
    "playlist": RESULT_DIR / "finder_all_streams.m3u",
    "final_playlist": RESULT_DIR / "finder_all_streams_final.m3u",
    "report": RESULT_DIR / "finder_streams_report.txt",
    "epg_russian": RESULT_DIR / "finder_epg_russian_channels.txt",
    "epg_all": RESULT_DIR / "finder_epg_all_channels.txt",
    "unmatched": RESULT_DIR / "finder_epg_unmatched.txt",
    "without_stream": RESULT_DIR / "finder_epg_without_stream.txt",
    "ambiguous": RESULT_DIR / "finder_epg_ambiguous.txt",
    "candidates": RESULT_DIR / "finder_search_candidates.txt",
    "forced": RESULT_DIR / "finder_forced_checks_report.txt",
    "status": RESULT_DIR / "finder_checkpoint_status.txt",
    "epg_language": RESULT_DIR / "finder_epg_language_analysis.txt",
    "epg_candidates": RESULT_DIR / "finder_epg_search_candidates.txt",
    "history": HISTORY_JSON_FILE,
    "comparison": HISTORY_COMPARISON_FILE,
    "run_state": SCAN_STATE_FILE,
}


# ============================================================================
# КАРТА ПОРТОВ ПЕРВОГО СЕРВЕРА
# ============================================================================

PORT_MAP = {
    16065: {
        "title": "Кино и Развлечения",
        "channels": [
            "extreme", "hollywood", "eurokino",
            "kinosemya", "kinosvidanie",
            "viju-megahit", "viju", "viju-plus",
            "vijuplus", "viju-comedy",
            "viju-premiere", "viju-premier",
            "viju-serial", "viju-planet",
            "viju-novella", "viju-romantika",
            "viju-romantic", "viju-tv1000",
            "kinohit", "kinopremera",
            "dom-kino", "domkino",
            "russkiy-roman", "russkiy-bestseller",
            "russkiy-detektiv", "nashe-novoe-kino",
            "star-cinema", "star-family",
            "kinoujas", "horror", "scream", "ujas",
            "amedia-hit", "amedia-premium",
            "kineko", "komediya",
            "muzhskoe-kino", "kamedi",
        ]
    },

    16064: {
        "title": "Спорт",
        "channels": [
            "khl", "ntv-serial", "o",
            "match-tv", "match",
            "match-football-1", "match-football-2",
            "match-football-3", "match-premier",
            "match-premer", "match-planeta",
            "match-strana", "match-boets", "boks-tv",
        ]
    },

    16063: {
        "title": "Федеральные и Познавательные",
        "channels": [
            "dom-kino-premium-hd", "dikiy", "istoriya",
            "karusel", "moya-planeta",
            "russkiy-bestseller", "russkiy-detektiv",
            "star-cinema", "star-family",
            "rossiya-1", "rossiya-24", "rossiya-kultura",
            "1tv", "perviy", "pervyy",
            "ntv", "zvezda", "mir",
            "eda", "kuhnya", "kuhnya-tv",
            "klyuch", "kluch", "klyuch-tv",
            "kluch-tv", "key-tv",
            "tv3", "tv-3", "tv3-international",
            "tv3-belarus", "tv3-int",
        ]
    },

    16062: {
        "title": "Спорт (подписки)",
        "channels": [
            "boks-tv", "kamedi", "match-planeta",
            "match-premer", "match-strana",
            "match-boets",
        ]
    },

    16061: {
        "title": "Фильмовые пакеты",
        "channels": [
            "amedia-hit", "amedia-premium", "kineko",
            "kinohit", "komediya", "muzhskoe-kino",
            "kinosemya", "kinosvidanie", "eurokino",
            "star-cinema", "star-family",
        ]
    },

    16060: {
        "title": "Отдельные трансляции",
        "channels": [
            "match-strana", "match-planeta",
            "match-premer",
        ]
    },
}


# ============================================================================
# ПРИНУДИТЕЛЬНЫЕ ПРОВЕРКИ
# ============================================================================

FORCE_CHECK_M3U = r"""#EXTM3U
#EXTINF:-1 tvg-name="extreme",extreme
http://193.30.239.250:16065/streams/media/extreme_720x576/index.m3u8
#EXTINF:-1 tvg-name="Голливуд",Голливуд
http://193.30.239.250:16065/streams/media/hollywood_720x576/index.m3u8
#EXTINF:-1 tvg-name="Киносемья",Киносемья
http://193.30.239.250:16065/streams/media/kinosemya_720x576/index.m3u8
#EXTINF:-1 tvg-name="Киносвидание",Киносвидание
http://193.30.239.250:16065/streams/media/kinosvidanie_720x576/index.m3u8
#EXTINF:-1 tvg-name="viju-megahit",viju-megahit
http://193.30.239.250:16065/streams/media/viju-megahit_720x576/index.m3u8
#EXTINF:-1 tvg-name="khl",khl
http://193.30.239.250:16064/streams/media/khl_720x576/index.m3u8
#EXTINF:-1 tvg-name="ntv-serial",ntv-serial
http://193.30.239.250:16064/streams/media/ntv-serial_720x576/index.m3u8
#EXTINF:-1 tvg-name="o",o
http://193.30.239.250:16064/streams/media/o_720x576/index.m3u8
#EXTINF:-1 tvg-name="dom-kino-premium-hd",dom-kino-premium-hd
http://193.30.239.250:16063/streams/media/dom-kino-premium-hd_1920x1080/index.m3u8
#EXTINF:-1 tvg-name="dikiy",dikiy
http://193.30.239.250:16063/streams/media/dikiy_720x576/index.m3u8
#EXTINF:-1 tvg-name="istoriya",istoriya
http://193.30.239.250:16063/streams/media/istoriya_720x576/index.m3u8
#EXTINF:-1 tvg-name="karusel",karusel
http://193.30.239.250:16063/streams/media/karusel_720x576/index.m3u8
#EXTINF:-1 tvg-name="Моя планета",Моя планета
http://193.30.239.250:16063/streams/media/moya-planeta_720x576/index.m3u8
#EXTINF:-1 tvg-name="Русский бестселлер",Русский бестселлер
http://193.30.239.250:16063/streams/media/russkiy-bestseller_720x576/index.m3u8
#EXTINF:-1 tvg-name="Русский детектив",Русский детектив
http://193.30.239.250:16063/streams/media/russkiy-detektiv_720x576/index.m3u8
#EXTINF:-1 tvg-name="Star Cinema",Star Cinema
http://193.30.239.250:16063/streams/media/star-cinema_720x576/index.m3u8
#EXTINF:-1 tvg-name="Star Family",Star Family
http://193.30.239.250:16063/streams/media/star-family_720x576/index.m3u8
#EXTINF:-1 tvg-name="boks-tv",boks-tv
http://193.30.239.250:16062/streams/media/boks-tv_720x576/index.m3u8
#EXTINF:-1 tvg-name="kamedi",kamedi
http://193.30.239.250:16062/streams/media/kamedi_720x576/index.m3u8
#EXTINF:-1 tvg-name="match-planeta",match-planeta
http://193.30.239.250:16062/streams/media/match-planeta_720x576/index.m3u8
#EXTINF:-1 tvg-name="match-premer",match-premer
http://193.30.239.250:16062/streams/media/match-premer_720x576/index.m3u8
#EXTINF:-1 tvg-name="amedia-hit",amedia-hit
http://193.30.239.250:16061/streams/media/amedia-hit_720x576/index.m3u8
#EXTINF:-1 tvg-name="amedia-premium",amedia-premium
http://193.30.239.250:16061/streams/media/amedia-premium_720x576/index.m3u8
#EXTINF:-1 tvg-name="kineko",kineko
http://193.30.239.250:16061/streams/media/kineko_720x576/index.m3u8
#EXTINF:-1 tvg-name="kinohit",kinohit
http://193.30.239.250:16061/streams/media/kinohit_720x576/index.m3u8
#EXTINF:-1 tvg-name="komediya",komediya
http://193.30.239.250:16061/streams/media/komediya_720x576/index.m3u8
#EXTINF:-1 tvg-name="muzhskoe-kino",muzhskoe-kino
http://193.30.239.250:16061/streams/media/muzhskoe-kino_720x576/index.m3u8
#EXTINF:-1 tvg-name="match-strana",match-strana
http://193.30.239.250:16060/streams/media/match-strana_720x576/index.m3u8
#EXTINF:-1 tvg-name="12 канал",12 канал
http://217.113.17.129:80/12kanal/index.m3u8
#EXTINF:-1 tvg-name="Amedia Premium",Amedia Premium
http://217.113.17.129:80/Amedia_Premium/index.m3u8
#EXTINF:-1 tvg-name="Че",Че
http://217.113.17.129:80/Che/index.m3u8
#EXTINF:-1 tvg-name="Discovery",Discovery
http://217.113.17.129:80/Discovery/index.m3u8
#EXTINF:-1 tvg-name="Food Network",Food Network
http://217.113.17.129:80/Food_network/index.m3u8
#EXTINF:-1 tvg-name="H2",H2
http://217.113.17.129:80/H2/index.m3u8
#EXTINF:-1 tvg-name="Кто куда",Кто куда
http://217.113.17.129:80/Ktokuda/index.m3u8
#EXTINF:-1 tvg-name="Luxury",Luxury
http://217.113.17.129:80/Luxury/index.m3u8
#EXTINF:-1 tvg-name="Мир 24",Мир 24
http://217.113.17.129:80/Mir24/index.m3u8
#EXTINF:-1 tvg-name="Мир",Мир
http://217.113.17.129:80/Mir/index.m3u8
#EXTINF:-1 tvg-name="360",360
http://217.113.17.129:80/360/index.m3u8
#EXTINF:-1 tvg-name="Москва 24",Москва 24
http://217.113.17.129:80/Moskva24/index.m3u8
#EXTINF:-1 tvg-name="Ностальгия",Ностальгия
http://217.113.17.129:80/Nostalgia/index.m3u8
#EXTINF:-1 tvg-name="Россия 1",Россия 1
http://217.113.17.129:80/Russia1/index.m3u8
#EXTINF:-1 tvg-name="Россия 24",Россия 24
http://217.113.17.129:80/Russia24/index.m3u8
#EXTINF:-1 tvg-name="Shant",Shant
http://217.113.17.129:80/Shant/index.m3u8
#EXTINF:-1 tvg-name="TLC",TLC
http://217.113.17.129:80/Tlc/index.m3u8
#EXTINF:-1 tvg-name="ТНТ",ТНТ
http://217.113.17.129:80/Tnt/index.m3u8
#EXTINF:-1 tvg-name="France 24",France 24
http://217.113.17.129:80/France_24/index.m3u8
#EXTINF:-1 tvg-name="Армения",Армения
http://217.113.17.129:80/Armenia/index.m3u8
#EXTINF:-1 tvg-name="Суббота",Суббота
http://217.113.17.129:80/Subota/index.m3u8
#EXTINF:-1 tvg-name="Кентрон",Кентрон
http://217.113.17.129:80/Kentron/index.m3u8
#EXTINF:-1 tvg-name="НТВ-Сериал",НТВ-Сериал
http://217.113.17.129:80/Ntvserial/index.m3u8
#EXTINF:-1 tvg-name="НТВ Право",НТВ Право
http://217.113.17.129:80/Ntvpravo/index.m3u8
#EXTINF:-1 tvg-name="НТВ Мир",НТВ Мир
http://217.113.17.129:80/Ntvmir/index.m3u8
#EXTINF:-1 tvg-name="НТВ Хит",НТВ Хит
http://217.113.17.129:80/Ntvxit/index.m3u8
#EXTINF:-1 tvg-name="ATV",ATV
http://217.113.17.129:80/Atv/index.m3u8
#EXTINF:-1 tvg-name="Bridge",Bridge
http://193.30.239.250:16064/streams/media/bridge_720x576/index.m3u8
#EXTINF:-1 tvg-name="Волейбол HD",Волейбол HD
http://193.30.239.250:16064/streams/media/voleybol_720x576/index.m3u8
#EXTINF:-1 tvg-name="RT Doc orig",RT Doc orig
http://193.30.239.250:16061/streams/media/rt-documentary_720x576/index.m3u8
"""


def parse_force_check_m3u(content):
    """Преобразует встроенный M3U-каталог в обычные записи Finder."""
    records = []
    current_name = ""
    current_display = ""
    seen = set()

    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line == "#EXTM3U":
            continue

        if line.startswith("#EXTINF:"):
            match = re.search(r'tvg-name="([^"]*)"', line, re.IGNORECASE)
            if match:
                current_name = match.group(1).strip()
            else:
                current_name = line.split(",", 1)[-1].strip()
            current_display = line.split(",", 1)[-1].strip()
            continue

        if not line.lower().startswith(("http://", "https://")):
            continue
        if line in seen:
            current_name = current_display = ""
            continue
        seen.add(line)

        parsed = urlparse(line)
        host = (parsed.hostname or "").lower()
        if host == SERVER_1_IP.lower():
            server = "SERVER_1"
            group = PORT_MAP.get(parsed.port, {}).get("title", "Принудительные проверки")
        elif host == SERVER_2_IP.lower():
            server = "SERVER_2"
            group = "Каналы второго узла"
        else:
            log.warning("Принудительный URL пропущен: неизвестный узел %s", host)
            current_name = current_display = ""
            continue

        parts = [part for part in parsed.path.split("/") if part]
        technical_name = parts[-2] if len(parts) >= 2 else current_name or "forced_stream"
        technical_name = re.sub(r"\.m3u8$", "", technical_name, flags=re.IGNORECASE)
        display_name = current_display or current_name or technical_name

        records.append({
            "url": line,
            "server": server,
            "technical_name": technical_name,
            "display_name": display_name,
            "group": group,
            "discovery": "FORCED",
        })
        current_name = current_display = ""

    return records


FORCE_CHECK_URLS = parse_force_check_m3u(FORCE_CHECK_M3U)



# ============================================================================
# ВТОРОЙ СЕРВЕР
# ============================================================================

SERVER_2_CHANNELS = [
    ("12kanal", "12 канал", "12kanal"),
    ("360", "360", "360"),
    ("Amedia_Premium", "Amedia Premium", "Amedia_Premium"),
    ("Che", "Че", "Che"),
    ("Discovery", "Discovery", "Discovery"),
    ("Food_network", "Food Network", "Food_network"),
    ("H2", "H2", "H2"),
    ("Ktokuda", "Кто куда", "Ktokuda"),
    ("Luxury", "Luxury", "Luxury"),
    ("Mir24", "Мир 24", "Mir24"),
    ("Mir", "Мир", "Mir"),
    ("Moskva24", "Москва 24", "Moskva24"),
    ("Nostalgia", "Ностальгия", "Nostalgia"),
    ("Russia1", "Россия 1", "Russia1"),
    ("Russia24", "Россия 24", "Russia24"),
    ("Shant", "Shant", "Shant"),
    ("Tlc", "TLC", "Tlc"),
    ("Tnt", "ТНТ", "Tnt"),
    ("France_24", "France 24", "France_24"),
    ("Armenia", "Армения", "Armenia"),
    ("Subota", "Суббота", "Subota"),
    ("Kentron", "Кентрон", "Kentron"),
    ("Ntvserial", "НТВ-Сериал", "Ntvserial"),
    ("pravo", "НТВ Право", "Ntvpravo"),
    ("mir", "НТВ Мир", "Ntvmir"),
    ("Ntvxit", "НТВ Хит", "Ntvxit"),
    ("Atv", "ATV", "Atv"),
]


# ============================================================================
# ТРАНСЛИТЕРАЦИЯ
# ============================================================================

TRANSLIT = {
    "а": "a", "б": "b", "в": "v", "г": "g",
    "д": "d", "е": "e", "ё": "yo", "ж": "zh",
    "з": "z", "и": "i", "й": "y", "к": "k",
    "л": "l", "м": "m", "н": "n", "о": "o",
    "п": "p", "р": "r", "с": "s", "т": "t",
    "у": "u", "ф": "f", "х": "kh", "ц": "ts",
    "ч": "ch", "ш": "sh", "щ": "sch",
    "ъ": "", "ы": "y", "ь": "", "э": "e",
    "ю": "yu", "я": "ya",
}


# ============================================================================
# ПРОФИЛИ КАНАЛОВ И ТОЧНЫЕ АЛИАСЫ
# ============================================================================

# ВАЖНО:
# aliases — варианты написания для сопоставления.
# slugs — только реальные/разрешённые технические имена URL.
#
# Алиас НЕ становится автоматически URL.
#
# Hollywood:
#   Название в EPG: Hollywood
#   Название для пользователя: Голливуд
#   Язык контента: русский
#   Технический slug: hollywood
#
# Bridge:
#   Английское название не мешает русской классификации.
#   Для поиска используется только bridge.
#
# Discovery и другие каналы без подтверждённого профиля
# классифицируются по фактическому содержимому EPG.

CHANNEL_ALIAS_GROUPS = {
    "hollywood": {
        "display_name": "Голливуд",
        "aliases": [
            "hollywood",
            "голливуд",
            "gollivud",
            "hollywood hd",
            "голливуд hd",
        ],
        "slugs": ["hollywood"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "bridge": {
        "display_name": "Bridge",
        "aliases": [
            "bridge",
            "bridge tv",
            "bridge tv hd",
            "бридж",
            "бридж тв",
        ],
        "slugs": ["bridge"],
        "language": "ru",
        "group": "Музыка",
    },

    "dom-kino": {
        "display_name": "Дом кино",
        "aliases": [
            "dom kino",
            "domkino",
            "дом кино",
        ],
        "slugs": ["dom-kino", "domkino"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "russkiy-bestseller": {
        "display_name": "Русский бестселлер",
        "aliases": [
            "russkiy bestseller",
            "русский бестселлер",
        ],
        "slugs": ["russkiy-bestseller"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "russkiy-detektiv": {
        "display_name": "Русский детектив",
        "aliases": [
            "russkiy detektiv",
            "русский детектив",
        ],
        "slugs": ["russkiy-detektiv"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "russkiy-roman": {
        "display_name": "Русский роман",
        "aliases": [
            "russkiy roman",
            "русский роман",
        ],
        "slugs": ["russkiy-roman"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "moya-planeta": {
        "display_name": "Моя планета",
        "aliases": [
            "moya planeta",
            "моя планета",
        ],
        "slugs": ["moya-planeta"],
        "language": "ru",
        "group": "Познавательные",
    },

    "star-cinema": {
        "display_name": "Star Cinema",
        "aliases": [
            "star cinema",
            "стар синема",
        ],
        "slugs": ["star-cinema"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "star-family": {
        "display_name": "Star Family",
        "aliases": [
            "star family",
            "стар фэмили",
        ],
        "slugs": ["star-family"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "eurokino": {
        "display_name": "Еврокино",
        "aliases": [
            "eurokino",
            "еврокино",
        ],
        "slugs": ["eurokino"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "kinosemya": {
        "display_name": "Киносемья",
        "aliases": [
            "kinosemya",
            "киносемья",
        ],
        "slugs": ["kinosemya"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },

    "kinosvidanie": {
        "display_name": "Киносвидание",
        "aliases": [
            "kinosvidanie",
            "киносвидание",
        ],
        "slugs": ["kinosvidanie"],
        "language": "ru",
        "group": "Кино и Развлечения",
    },
}


# ============================================================================
# ОБРАТНЫЙ ИНДЕКС АЛИАСОВ
# ============================================================================

def normalize_name(value):
    value = unicodedata.normalize("NFKC", str(value or ""))
    value = value.lower().strip()

    # Убираем технические разрешения.
    value = re.sub(
        r"[_\-\s]?(1920x1080|1280x720|720x576|"
        r"854x480|640x360|3840x2160)$",
        "",
        value
    )

    # Убираем только отдельные технические суффиксы.
    value = re.sub(
        r"[_\-\s]+(hd|fhd|uhd|4k|sd)$",
        "",
        value
    )

    value = re.sub(
        r"\.(ru|com|tv|net)$",
        "",
        value
    )

    value = re.sub(
        r"[^a-zа-яё0-9]+",
        " ",
        value
    )

    return " ".join(value.split())


def transliterate(value):
    return "".join(
        TRANSLIT.get(char, char)
        for char in str(value or "").lower()
    )


ALIAS_TO_GROUP = {}

for profile_key, profile in CHANNEL_ALIAS_GROUPS.items():
    all_names = set(profile["aliases"])
    all_names.add(profile_key)
    all_names.add(profile["display_name"])

    for alias in all_names:
        normalized = normalize_name(alias)

        if normalized:
            ALIAS_TO_GROUP[normalized] = profile_key


def get_channel_profile(name):
    normalized = normalize_name(name)

    if not normalized:
        return None

    profile_key = ALIAS_TO_GROUP.get(normalized)

    if profile_key:
        return CHANNEL_ALIAS_GROUPS[profile_key]

    latin = normalize_name(transliterate(normalized))
    profile_key = ALIAS_TO_GROUP.get(latin)

    if profile_key:
        return CHANNEL_ALIAS_GROUPS[profile_key]

    return None


def make_aliases(name):
    aliases = set()

    normalized = normalize_name(name)

    if not normalized:
        return aliases

    latin = normalize_name(transliterate(normalized))

    for value in (normalized, latin):
        if not value:
            continue

        aliases.add(value)
        aliases.add(value.replace(" ", ""))
        aliases.add(value.replace(" ", "-"))
        aliases.add(value.replace(" ", "_"))

    profile = get_channel_profile(name)

    if profile:
        for alias in profile["aliases"]:
            value = normalize_name(alias)

            if value:
                aliases.add(value)
                aliases.add(value.replace(" ", ""))
                aliases.add(value.replace(" ", "-"))
                aliases.add(value.replace(" ", "_"))

    return aliases


def make_slug_candidates(name):
    """
    Создаёт технические имена для поиска URL.

    Известный канал:
        только явно заданные slugs.

    Неизвестный канал:
        один канонический slug.

    Не создаёт URL из всех вариантов алиаса.
    """

    normalized = normalize_name(name)

    if not normalized:
        return []

    profile = get_channel_profile(name)

    if profile:
        result = []

        for slug in profile["slugs"]:
            slug = re.sub(
                r"[^a-z0-9_-]+",
                "",
                slug.lower()
            )

            if (
                MIN_SLUG_LENGTH <= len(slug) <= MAX_SLUG_LENGTH
                and slug not in result
            ):
                result.append(slug)

        return result[:EPG_MAX_SLUGS_PER_CHANNEL]

    # Для неизвестного имени создаём один канонический slug.
    latin = normalize_name(transliterate(normalized))

    slug = re.sub(
        r"[^a-z0-9]+",
        "-",
        latin
    ).strip("-")

    if not (
        MIN_SLUG_LENGTH <= len(slug) <= MAX_SLUG_LENGTH
    ):
        return []

    return [slug]


# ============================================================================
# ЛОГИРОВАНИЕ
# ============================================================================

class RussianLogFormatter(logging.Formatter):
    """Форматирует журнал событий на русском языке, включая сообщения urllib3."""

    LEVEL_NAMES = {
        "DEBUG": "ОТЛАДКА",
        "INFO": "ИНФОРМАЦИЯ",
        "WARNING": "ВНИМАНИЕ",
        "ERROR": "ОШИБКА",
        "CRITICAL": "КРИТИЧНО",
    }

    TEXT_REPLACEMENTS = (
        ("[FOUND]", "[НАЙДЕН ПОТОК]"),
        ("[EPG MATCH]", "[СОВПАДЕНИЕ В ПРОГРАММЕ ПЕРЕДАЧ]"),
        ("[EPG AMBIGUOUS]", "[НЕОДНОЗНАЧНОЕ СОВПАДЕНИЕ В ПРОГРАММЕ ПЕРЕДАЧ]"),
        ("SERVER_1", "СЕРВЕР 1"),
        ("SERVER_2", "СЕРВЕР 2"),
        ("Recovery seed", "список восстановления"),
        ("recovery seed", "список восстановления"),
        ("SQLite checkpoint", "контрольная точка SQLite"),
        ("checkpoint", "контрольная точка"),
        ("Checkpoint", "Контрольная точка"),
        ("path:", "путь:"),
        ("URL", "адрес"),
    )

    @staticmethod
    def translate_urllib3_retry(message):
        """Переводит предупреждение urllib3, сохраняя все диагностические поля."""
        retry_match = re.search(
            r"Retry\(total=(?P<total>[^,]+),\s*connect=(?P<connect>[^,]+),"
            r"\s*read=(?P<read>[^,]+),\s*redirect=(?P<redirect>[^,]+),"
            r"\s*status=(?P<status>[^)]+)\)",
            message,
        )
        host_match = re.search(r"HTTPConnection\(host='(?P<host>[^']+)',\s*port=(?P<port>\d+)\)", message)
        timeout_match = re.search(r"connect timeout=(?P<timeout>[0-9.]+)", message)
        path_match = re.search(r"timed out[^']*'\):\s*(?P<path>/[^\s']+)", message)
        if not path_match:
            path_match = re.search(r"':\s*(?P<path>/[^\s']+)", message)

        if "ConnectTimeoutError" in message:
            lines = ["Повторная попытка соединения после превышения времени ожидания."]
            if retry_match:
                r = retry_match.groupdict()
                lines.append(
                    "Параметры повторных попыток: "
                    f"всего осталось={r['total']}; подключение={r['connect']}; "
                    f"чтение={r['read']}; перенаправление={r['redirect']}; "
                    f"ответ сервера={r['status']}."
                )
            if host_match:
                lines.append(
                    "Соединение по протоколу HTTP: "
                    f"узел={host_match.group('host')}; порт={host_match.group('port')}."
                )
            if timeout_match:
                lines.append(
                    f"Причина: узел не ответил за {timeout_match.group('timeout')} секунд."
                )
            if path_match:
                lines.append(f"Запрошенный путь: {path_match.group('path')}")
            lines.append("Тип сетевой ошибки: превышено время ожидания подключения.")
            return " | ".join(lines)

        if "ReadTimeoutError" in message:
            return "Превышено время ожидания ответа при чтении данных. Подробности: " + message
        if "NewConnectionError" in message:
            return "Не удалось установить новое соединение. Подробности: " + message
        if "ProtocolError" in message:
            return "Нарушение протокола передачи данных. Подробности: " + message
        return message

    def format(self, record):
        original_level = record.levelname
        original_message = record.msg
        original_args = record.args
        try:
            if record.name.startswith(("urllib3", "requests.packages.urllib3")):
                try:
                    raw_message = record.getMessage()
                except Exception:
                    raw_message = str(record.msg)
                record.msg = self.translate_urllib3_retry(raw_message)
                record.args = ()

            record.levelname = self.LEVEL_NAMES.get(
                original_level, original_level
            )
            rendered = super().format(record)
            for source, target in self.TEXT_REPLACEMENTS:
                rendered = rendered.replace(source, target)
            return rendered
        finally:
            record.levelname = original_level
            record.msg = original_message
            record.args = original_args


_formatter = RussianLogFormatter(
    "%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%H:%M:%S"
)

_stream_handler = logging.StreamHandler(sys.stdout)
_stream_handler.setFormatter(_formatter)
_file_handler = logging.FileHandler(
    LOG_FILE,
    encoding="utf-8",
    mode="a"
)
_file_handler.setFormatter(_formatter)

_root_logger = logging.getLogger()
_root_logger.setLevel(logging.INFO)
_root_logger.handlers.clear()
_root_logger.addHandler(_stream_handler)
_root_logger.addHandler(_file_handler)

log = logging.getLogger("finder")


# ============================================================================
# ОСТАНОВКА
# ============================================================================

STOP_REQUESTED = False


def request_stop(signum, frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True

    log.warning(
        "Получен сигнал остановки. "
        "Текущая партия будет сохранена."
    )


signal.signal(signal.SIGINT, request_stop)

if hasattr(signal, "SIGTERM"):
    signal.signal(signal.SIGTERM, request_stop)


# ============================================================================
# АТОМАРНАЯ ЗАПИСЬ ФАЙЛОВ
# ============================================================================

def atomic_write(path, content):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    temp_name = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            prefix=path.name + ".",
            suffix=".tmp",
            delete=False
        ) as temp:

            temp_name = temp.name
            temp.write(content)
            temp.flush()
            os.fsync(temp.fileno())

        os.replace(temp_name, path)

    except Exception:
        if temp_name and os.path.exists(temp_name):
            try:
                os.remove(temp_name)
            except OSError:
                pass
        raise


def write_lines(path, lines):
    atomic_write(path, "\n".join(lines) + "\n")


# ============================================================================
# HTTP SESSION
# ============================================================================

thread_local = threading.local()

# Ограничение конкурентных запросов отдельно для каждого hostname.
# Это действует поверх общего пула из MAX_WORKERS потоков.
HOST_SEMAPHORES = {
    SERVER_1_IP.lower(): threading.BoundedSemaphore(MAX_WORKERS_PER_HOST),
    SERVER_2_IP.lower(): threading.BoundedSemaphore(MAX_WORKERS_PER_HOST),
}
for _other_server in OTHER_SERVERS:
    if isinstance(_other_server, dict) and _other_server.get("address"):
        HOST_SEMAPHORES[str(_other_server["address"]).lower()] = threading.BoundedSemaphore(MAX_WORKERS_PER_HOST)
DEFAULT_HOST_SEMAPHORE = threading.BoundedSemaphore(MAX_WORKERS_PER_HOST)


def get_session():
    if not hasattr(thread_local, "session"):

        session = requests.Session()
        session.headers.update(HEADERS)

        adapter = HTTPAdapter(
            pool_connections=4,
            pool_maxsize=1,
            max_retries=Retry(
                total=1,
                connect=1,
                read=0,
                status=1,
                backoff_factor=0.25,
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["GET"],
            )
        )

        session.mount("http://", adapter)
        session.mount("https://", adapter)

        thread_local.session = session

    return thread_local.session


# ============================================================================
# SQLITE CHECKPOINT
# ============================================================================

def open_database():
    # Историческая база не удаляется здесь. Перед новым проходом её данные
    # архивируются в отдельный словарь, после чего очищается только таблица
    # текущей проверки. Это сохраняет старые находки для сравнения.
    DATABASE_FILE.parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(
        str(DATABASE_FILE),
        timeout=60
    )

    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA busy_timeout=60000")

    connection.execute("""
        CREATE TABLE IF NOT EXISTS checks (
            url TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            record_json TEXT NOT NULL,
            error TEXT,
            checked_at TEXT
        )
    """)

    connection.execute("""
        CREATE INDEX IF NOT EXISTS idx_checks_status
        ON checks(status)
    """)

    connection.commit()

    log.info("SQLite checkpoint: %s", DATABASE_FILE)

    return connection


def load_completed_urls(connection):
    if RETRY_PREVIOUS_ERRORS:
        query = """
            SELECT url FROM checks
            WHERE status IN ('ok', 'bad')
        """
    else:
        query = """
            SELECT url FROM checks
            WHERE status IN ('ok', 'bad', 'error')
        """

    return {row[0] for row in connection.execute(query)}


def load_previous_statistics(connection):
    result = {
        "checked": 0,
        "ok": 0,
        "bad": 0,
        "errors": 0,
    }

    for status, count in connection.execute(
        "SELECT status, COUNT(*) FROM checks GROUP BY status"
    ):

        if status == "ok":
            result["ok"] = count
        elif status == "bad":
            result["bad"] = count
        elif status == "error":
            result["errors"] = count

    result["checked"] = (
        result["ok"] + result["bad"] + result["errors"]
    )

    return result


def load_detailed_statistics(connection):
    """Сводка по серверам и по принудительным адресам из SQLite."""
    result = {
        server: {"checked": 0, "ok": 0, "bad": 0, "errors": 0}
        for server in ("SERVER_1", "SERVER_2", *[item["name"] for item in configured_other_servers()], "FORCED")
    }

    for status, record_json in connection.execute(
        "SELECT status, record_json FROM checks"
    ):
        try:
            record = json.loads(record_json)
        except (TypeError, ValueError):
            continue

        server = record.get("server")
        bucket = "errors" if status == "error" else status
        if server in result and server != "FORCED" and bucket in ("ok", "bad", "errors"):
            result[server]["checked"] += 1
            result[server][bucket] += 1

        if record.get("discovery") == "FORCED" and bucket in ("ok", "bad", "errors"):
            result["FORCED"]["checked"] += 1
            result["FORCED"][bucket] += 1

    return result


def load_found_from_database(connection):
    unique = {}

    for row in connection.execute(
        "SELECT record_json FROM checks WHERE status='ok'"
    ):

        try:
            item = json.loads(row[0])
            unique[item["url"]] = item

        except Exception:
            log.warning("Не удалось прочитать запись checkpoint.")

    return list(unique.values())


def save_batch_to_database(connection, results):
    now = datetime.now().isoformat()

    connection.executemany(
        """
        INSERT INTO checks (
            url, status, record_json, error, checked_at
        )
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(url) DO UPDATE SET
            status=excluded.status,
            record_json=excluded.record_json,
            error=excluded.error,
            checked_at=excluded.checked_at
        """,
        [
            (
                record["url"],
                status,
                json.dumps(record, ensure_ascii=False),
                error,
                now
            )
            for record, status, error in results
        ]
    )

    connection.commit()


# ============================================================================
# ИСТОРИЯ ПРЕДЫДУЩИХ SHA / АРТЕФАКТОВ И НОВЫЙ ПРОХОД С НУЛЯ
# ============================================================================

def _history_add_url(history, url, metadata=None):
    url = str(url or "").strip().rstrip(",;)")
    if not url.lower().startswith(("http://", "https://")):
        return
    if not url.lower().endswith(".m3u8"):
        return
    history.setdefault(url, metadata or {"url": url})


def _history_read_text(content, history, source_name):
    url_pattern = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
    source_lower = str(source_name).lower()
    if source_lower.endswith(".log") or ".log!/" in source_lower:
        # В логах сохраняем только явно найденные рабочие потоки, а не URL
        # из предупреждений о timeout и неудачных попыток подключения.
        for line in (content or "").splitlines():
            if "[FOUND]" not in line and "[НАЙДЕН ПОТОК]" not in line:
                continue
            for url in url_pattern.findall(line):
                _history_add_url(history, url, {"url": url, "source": source_name})
        return
    for url in url_pattern.findall(content or ""):
        _history_add_url(history, url, {"url": url, "source": source_name})


def _history_read_file(path, history):
    path = Path(path)
    if not path.is_file():
        return
    suffix = path.suffix.lower()
    try:
        if suffix in {".sqlite", ".sqlite3", ".db"}:
            db = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
            try:
                tables = {
                    row[0] for row in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                if "checks" in tables:
                    for row in db.execute(
                        "SELECT url, status, record_json FROM checks WHERE status='ok'"
                    ):
                        metadata = {"url": row[0], "source": str(path), "status": row[1]}
                        try:
                            metadata.update(json.loads(row[2]))
                        except Exception:
                            pass
                        _history_add_url(history, row[0], metadata)
            finally:
                db.close()
            return

        if suffix == ".zip":
            with zipfile.ZipFile(path, "r") as archive:
                for member in archive.namelist():
                    if member.endswith("/"):
                        continue
                    low = member.lower()
                    if not low.endswith((".m3u", ".m3u8", ".txt", ".log", ".json", ".csv")):
                        continue
                    try:
                        data = archive.read(member).decode("utf-8-sig", errors="replace")
                    except Exception:
                        continue
                    _history_read_text(data, history, f"{path}!/{member}")
            return

        content = path.read_text(encoding="utf-8-sig", errors="replace")
        _history_read_text(content, history, str(path))
    except Exception as error:
        log.warning("Исторический файл не прочитан %s: %s", path, error)


def collect_historical_urls(connection):
    """Собирает старые рабочие URL из SQLite, результатов и загруженных артефактов."""
    history = {}

    # Существующая SQLite до её очистки — главный исторический источник.
    try:
        for url, status, record_json in connection.execute(
            "SELECT url, status, record_json FROM checks"
        ):
            if status != "ok":
                continue
            metadata = {"url": url, "source": "previous_sqlite", "status": status}
            try:
                metadata.update(json.loads(record_json))
            except Exception:
                pass
            _history_add_url(history, url, metadata)
    except sqlite3.Error as error:
        log.warning("Не удалось прочитать старую SQLite для истории: %s", error)

    # Уже имеющиеся результаты читаются до перезаписи текущих отчётов.
    for key in ("working", "playlist", "final_playlist", "report", "forced"):
        _history_read_file(FILES[key], history)

    # Каталог для распакованных SHA / GitHub Actions artifacts.
    if HISTORY_IMPORT_DIR.exists():
        for path in HISTORY_IMPORT_DIR.rglob("*"):
            if path.is_file() and path.suffix.lower() in {
                ".m3u", ".m3u8", ".txt", ".log", ".json", ".csv",
                ".sqlite", ".sqlite3", ".db", ".zip"
            }:
                _history_read_file(path, history)

    # Дополнительные файлы можно передать из workflow через переменную окружения.
    extra_files = os.environ.get("FINDER_HISTORY_FILES", "")
    for raw_path in re.split(r"[;\\n]", extra_files):
        raw_path = raw_path.strip()
        if raw_path:
            _history_read_file(Path(raw_path).expanduser(), history)

    # Не теряем словарь, созданный предыдущим запуском.
    if HISTORY_JSON_FILE.is_file():
        try:
            previous = json.loads(HISTORY_JSON_FILE.read_text(encoding="utf-8"))
            if isinstance(previous, dict):
                for url, metadata in previous.items():
                    _history_add_url(history, url, metadata if isinstance(metadata, dict) else {"url": url})
        except Exception as error:
            log.warning("Предыдущий словарь истории не прочитан: %s", error)

    return history


def prepare_fresh_scan(connection, queue):
    """Архивирует прошлые находки и очищает текущую проверку только один раз на run ID."""
    state = {}
    if SCAN_STATE_FILE.is_file():
        try:
            state = json.loads(SCAN_STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            state = {}

    force_new = RESET_CHECKPOINT or FORCE_NEW_SCAN
    same_run = state.get("scan_id") == CURRENT_SCAN_ID
    initialized = bool(state.get("initialized"))

    if initialized and same_run and not force_new:
        log.info(
            "Возобновление текущего полного прохода: run_id=%s | ранее проверено=%s",
            CURRENT_SCAN_ID,
            load_previous_statistics(connection)["checked"]
        )
        return

    history = collect_historical_urls(connection)
    atomic_write(
        HISTORY_JSON_FILE,
        json.dumps(history, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    )

    connection.execute("DELETE FROM checks")
    connection.commit()

    state = {
        "initialized": True,
        "scan_id": CURRENT_SCAN_ID,
        "started_at": datetime.now().isoformat(),
        "queue_total": len(queue),
        "historical_unique_urls": len(history),
        "start_from_zero": True,
    }
    atomic_write(
        SCAN_STATE_FILE,
        json.dumps(state, ensure_ascii=False, indent=2) + "\n"
    )

    log.info("НОВЫЙ ПОЛНЫЙ ПРОХОД: оба узла проверяются с самого начала.")
    log.info("Исторических уникальных URL для сравнения: %d", len(history))
    log.info("Текущая SQLite очищена после архивирования старых результатов.")
    log.info("Каталог импортируемых SHA/артефактов: %s", HISTORY_IMPORT_DIR)


def merge_history_urls_into_queue(queue):
    """Добавляет все исторические рабочие URL в новую очередь для повторной проверки."""
    if not HISTORY_JSON_FILE.is_file():
        return queue

    try:
        history = json.loads(HISTORY_JSON_FILE.read_text(encoding="utf-8"))
    except Exception as error:
        log.warning("Не удалось прочитать исторический словарь для очереди: %s", error)
        return queue

    existing = {item["url"] for item in queue}
    added = 0
    skipped = 0

    for url, metadata in history.items():
        if url in existing:
            continue
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if host == SERVER_1_IP.lower():
            server = "SERVER_1"
            group = PORT_MAP.get(parsed.port, {}).get("title", "Исторические адреса")
        elif host == SERVER_2_IP.lower():
            server = "SERVER_2"
            group = "Каналы второго узла"
        else:
            skipped += 1
            continue

        parts = [part for part in parsed.path.split("/") if part]
        technical_name = parts[-2] if len(parts) >= 2 else "historical_stream"
        technical_name = re.sub(r"\.m3u8$", "", technical_name, flags=re.IGNORECASE)
        old = metadata if isinstance(metadata, dict) else {}
        display_name = old.get("display_name") or old.get("name") or re.sub(
            r"[_-]+", " ", technical_name
        )
        record = make_record(
            url, server,
            old.get("technical_name") or technical_name,
            display_name,
            old.get("group") or group,
            "HISTORY_SHA"
        )
        queue.append(record)
        existing.add(url)
        added += 1

    log.info(
        "Исторические URL добавлены в повторную проверку: новых=%d | "
        "уже присутствовали в очереди=%d | пропущено посторонних узлов=%d | всего=%d",
        added, len(history) - added - skipped, skipped, len(queue)
    )

    # Обновляем состояние после добавления исторических кандидатов.
    state = {}
    if SCAN_STATE_FILE.is_file():
        try:
            state = json.loads(SCAN_STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            state = {}
    state["queue_total"] = len(queue)
    state["historical_candidates_added"] = added
    atomic_write(SCAN_STATE_FILE, json.dumps(state, ensure_ascii=False, indent=2) + "\n")
    return queue


def write_history_comparison(connection, found, scan_complete):
    """Сравнивает новый результат с историческим словарём, не смешивая статусы."""
    history = {}
    if HISTORY_JSON_FILE.is_file():
        try:
            history = json.loads(HISTORY_JSON_FILE.read_text(encoding="utf-8"))
        except Exception as error:
            log.warning("Не удалось загрузить историю для сравнения: %s", error)

    old_urls = set(history)
    new_found = {item["url"]: item for item in found}
    new_urls = set(new_found)
    checked = {
        row[0]: row[1]
        for row in connection.execute("SELECT url, status FROM checks")
    }

    confirmed_old = sorted(old_urls & new_urls)
    not_confirmed = sorted(
        url for url in old_urls
        if url not in new_urls and checked.get(url) == "bad"
    )
    transient_errors = sorted(
        url for url in old_urls
        if url not in new_urls and checked.get(url) == "error"
    )
    not_checked = sorted(
        url for url in old_urls
        if url not in new_urls and url not in checked
    )
    newly_found = sorted(new_urls - old_urls)

    lines = [
        "СРАВНЕНИЕ НОВОГО ПРОХОДА С ИСТОРИЕЙ ПРЕДЫДУЩИХ SHA / АРТЕФАКТОВ",
        "=" * 78,
        f"Дата: {datetime.now().isoformat()}",
        f"Полный проход завершён: {'ДА' if scan_complete else 'НЕТ'}",
        f"Исторических уникальных URL: {len(old_urls)}",
        f"Новых рабочих URL: {len(new_urls)}",
        f"Ранее найденные и повторно подтверждённые: {len(confirmed_old)}",
        f"Ранее найденные, ответ признан некорректным: {len(not_confirmed)}",
        f"Ранее найденные, но временная сетевая ошибка: {len(transient_errors)}",
        f"Ранее найденные, ещё не проверенные: {len(not_checked)}",
        f"Новые находки, отсутствовавшие в истории: {len(newly_found)}",
        "",
        "--- РАНЕЕ НАЙДЕННЫЕ И ПОВТОРНО ПОДТВЕРЖДЁННЫЕ ---",
        *confirmed_old,
        "",
        "--- РАНЕЕ НАЙДЕННЫЕ, НО НЕКОРРЕКТНЫЕ ПРИ НОВОЙ ПРОВЕРКЕ ---",
        *not_confirmed,
        "",
        "--- ВРЕМЕННЫЕ СЕТЕВЫЕ ОШИБКИ (НЕ СЧИТАТЬ НЕРАБОЧИМИ) ---",
        *transient_errors,
        "",
        "--- ЕЩЁ НЕ ПРОВЕРЕНЫ ---",
        *not_checked,
        "",
        "--- НОВЫЕ НАХОДКИ ---",
        *newly_found,
    ]
    atomic_write(HISTORY_COMPARISON_FILE, "\n".join(lines) + "\n")
    log.info(
        "Сравнение с историей: подтверждено старых=%d | некорректных=%d | "
        "сетевые ошибки=%d | новых=%d | не проверено=%d",
        len(confirmed_old), len(not_confirmed), len(transient_errors),
        len(newly_found), len(not_checked)
    )


# ============================================================================
# EPG: ВСПОМОГАТЕЛЬНЫЙ АНАЛИЗ ЯЗЫКА
# ============================================================================

def get_xml_language(element):
    return (
        element.attrib.get("lang")
        or element.attrib.get(
            "{http://www.w3.org/XML/1998/namespace}lang"
        )
        or ""
    ).strip().lower()


def is_russian_language_tag(language):
    language = (language or "").lower().strip()

    return (
        language in ("ru", "ru-ru", "rus", "russian")
        or language.startswith("ru-")
    )


def get_text_language_evidence(text):
    """
    Возвращает признаки русскоязычного текста.

    Это эвристика, а не полноценное определение языка.
    """

    text = str(text or "")

    letters = [
        char for char in text
        if char.isalpha()
    ]

    if len(letters) < EPG_RUSSIAN_TEXT_MIN_LETTERS:
        return False

    cyrillic = sum(
        1 for char in letters
        if "а" <= char.lower() <= "я" or char.lower() == "ё"
    )

    ratio = cyrillic / max(1, len(letters))

    return ratio >= EPG_RUSSIAN_TEXT_RATIO


def extract_programme_language(programme):
    """
    Анализирует title, sub-title, desc и их XML lang.
    """

    languages = []
    texts = []

    for child in programme:

        tag = child.tag.split("}")[-1]

        if tag not in ("title", "sub-title", "desc"):
            continue

        language = get_xml_language(child)

        if language:
            languages.append(language)

        text = " ".join(child.itertext()).strip()

        if text:
            texts.append(text)

    explicit_russian = any(
        is_russian_language_tag(language)
        for language in languages
    )

    russian_text = any(
        get_text_language_evidence(text)
        for text in texts
    )

    return {
        "languages": languages,
        "texts": texts,
        "explicit_russian": explicit_russian,
        "russian_text": russian_text,
    }


# ============================================================================
# ЗАГРУЗКА ПОЛНОГО EPG
# ============================================================================

def load_epg():
    log.info("=" * 70)
    log.info("ЗАГРУЗКА ПОЛНОГО EPG")
    log.info("Источник: %s", EPG_URL)

    channels = {}
    programme_stats = defaultdict(lambda: {
        "total": 0,
        "explicit_ru": 0,
        "russian_text": 0,
        "languages": set(),
        "samples": [],
    })

    try:
        response = requests.get(
            EPG_URL,
            headers=HEADERS,
            timeout=TIMEOUT
        )

        response.raise_for_status()
        content = response.content
        response.close()

        if content[:2] == b"\x1f\x8b":
            content = gzip.decompress(content)

        context = ET.iterparse(
            io.BytesIO(content),
            events=("end",)
        )

        for _, element in context:

            tag = element.tag.split("}")[-1]

            if tag == "channel":

                channel_id = element.attrib.get(
                    "id", ""
                ).strip()

                names = []
                languages = []
                logo = ""

                for child in element:

                    child_tag = child.tag.split("}")[-1]

                    if child_tag == "display-name":

                        name = "".join(
                            child.itertext()
                        ).strip()

                        if name:
                            names.append(name)

                            lang = get_xml_language(child)

                            if lang:
                                languages.append(lang)

                    elif child_tag == "icon":
                        logo = child.attrib.get(
                            "src", ""
                        ).strip()

                if channel_id and names:

                    names = list(dict.fromkeys(names))

                    aliases = set()

                    for name in names:
                        aliases.update(make_aliases(name))

                    channels[channel_id] = {
                        "id": channel_id,
                        "names": names,
                        "languages": list(dict.fromkeys(languages)),
                        "aliases": aliases,
                        "logo": logo,
                        "content_languages": [],
                        "programme_total": 0,
                        "programme_russian_explicit": 0,
                        "programme_russian_text": 0,
                        "russian_ratio": 0.0,
                        "language_classification": "UNKNOWN",
                        "language_reason": "",
                    }

                element.clear()

            elif tag == "programme":

                channel_id = element.attrib.get(
                    "channel", ""
                ).strip()

                if channel_id:

                    evidence = extract_programme_language(
                        element
                    )

                    stats = programme_stats[channel_id]

                    stats["total"] += 1

                    if evidence["explicit_russian"]:
                        stats["explicit_ru"] += 1

                    if evidence["russian_text"]:
                        stats["russian_text"] += 1

                    for language in evidence["languages"]:
                        stats["languages"].add(language)

                    if len(stats["samples"]) < 5:
                        for sample in evidence["texts"]:
                            if sample:
                                stats["samples"].append(
                                    sample[:180]
                                )

                element.clear()

        # Привязываем собранную статистику к каналам.
        for channel_id, channel in channels.items():

            stats = programme_stats[channel_id]

            total = stats["total"]
            explicit_ru = stats["explicit_ru"]
            russian_text = stats["russian_text"]

            ratio = (
                russian_text / total
                if total else 0.0
            )

            channel["content_languages"] = sorted(
                stats["languages"]
            )

            channel["programme_total"] = total
            channel["programme_russian_explicit"] = explicit_ru
            channel["programme_russian_text"] = russian_text
            channel["russian_ratio"] = ratio
            channel["programme_samples"] = stats["samples"]

            if explicit_ru > 0:

                channel["language_classification"] = "RU"
                channel["language_reason"] = (
                    "Языковая метка ru в передачах EPG"
                )

            elif (
                total >= EPG_MIN_PROGRAMMES_FOR_TEXT_DETECTION
                and ratio >= EPG_RUSSIAN_PROGRAMME_RATIO
            ):

                channel["language_classification"] = "RU"
                channel["language_reason"] = (
                    "Преобладает кириллический текст передач EPG"
                )

            else:

                channel["language_classification"] = "UNKNOWN"
                channel["language_reason"] = (
                    "Недостаточно подтверждений русского языка"
                )

        log.info("Всего каналов EPG: %d", len(channels))

        total_programmes = sum(
            item["programme_total"]
            for item in channels.values()
        )

        russian_explicit = sum(
            item["programme_russian_explicit"]
            for item in channels.values()
        )

        russian_text = sum(
            item["programme_russian_text"]
            for item in channels.values()
        )

        log.info("Проанализировано передач: %d", total_programmes)
        log.info("Передач с lang=ru: %d", russian_explicit)
        log.info("Передач с русским текстом: %d", russian_text)

        return channels

    except Exception as error:

        log.error("Ошибка загрузки EPG: %s", error)
        return {}


# ============================================================================
# ОПРЕДЕЛЕНИЕ РУССКОЯЗЫЧНОГО КАНАЛА
# ============================================================================

def is_russian_channel(channel):
    # 1. Явная метка языка у программ.
    if channel.get("programme_russian_explicit", 0) > 0:
        return True

    # 2. Преобладание русского текста в передачах.
    if (
        channel.get("programme_total", 0)
        >= EPG_MIN_PROGRAMMES_FOR_TEXT_DETECTION
        and channel.get("russian_ratio", 0.0)
        >= EPG_RUSSIAN_PROGRAMME_RATIO
    ):
        return True

    # 3. Языковая метка у названия канала.
    for language in channel.get("languages", []):
        if is_russian_language_tag(language):
            return True

    # 4. Явный профиль канала.
    for name in channel.get("names", []):

        profile = get_channel_profile(name)

        if profile and profile.get("language") == "ru":
            return True

    # Кириллица в названии сама по себе не используется
    # как достаточное доказательство языка содержимого.
    return False


def filter_russian_epg(all_channels):
    result = {
        channel_id: channel
        for channel_id, channel in all_channels.items()
        if is_russian_channel(channel)
    }

    log.info(
        "Русскоязычных EPG-каналов: %d из %d",
        len(result),
        len(all_channels)
    )

    return result


# ============================================================================
# СОЗДАНИЕ ЗАПИСИ КАНДИДАТА
# ============================================================================

def make_record(
    url,
    server,
    technical_name,
    display_name,
    group,
    discovery
):
    parsed = urlparse(url)

    profile = get_channel_profile(display_name)

    if profile:
        display_name = profile["display_name"]

        if profile.get("group"):
            group = profile["group"]

    return {
        "url": url,
        "server": server,
        "host": parsed.hostname or "",
        "port": parsed.port,
        "technical_name": technical_name,
        "display_name": display_name,
        "group": group,
        "discovery": discovery,
    }


DISCOVERY_PRIORITY = {
    "EPG": 1,
    "PORT_MAP": 2,
    "KNOWN_SERVER_2": 3,
    "HISTORY_SHA": 4,
    "FORCED": 5,
}


# ============================================================================
# ДОПОЛНИТЕЛЬНЫЕ СЕРВЕРЫ И ПОРТЫ (КОНФИГУРАЦИЯ В PYTHON)
# ============================================================================

def configured_other_servers():
    """Вернуть только корректно заполненные дополнительные узлы."""
    result = []
    used_names = {"SERVER_1", "SERVER_2"}
    used_hosts = {SERVER_1_IP.lower(), SERVER_2_IP.lower()}
    for index, item in enumerate(OTHER_SERVERS, 1):
        if not isinstance(item, dict):
            log.warning("OTHER_SERVERS[%d] пропущен: ожидается dict", index - 1)
            continue
        name = str(item.get("name") or f"OTHER_SERVER_{index}").strip().upper()
        address = str(item.get("address") or "").strip()
        if not address:
            continue
        if name in used_names or address.lower() in used_hosts:
            log.warning("Дополнительный сервер %s пропущен: повтор имени или адреса", name)
            continue
        ports = item.get("ports") or [80]
        ports = [int(port) for port in ports if str(port).isdigit() and 1 <= int(port) <= 65535]
        if not ports:
            log.warning("Дополнительный сервер %s пропущен: нет корректных портов", name)
            continue
        channels = item.get("channels") or []
        result.append({**item, "name": name, "address": address, "ports": ports, "channels": channels})
        used_names.add(name)
        used_hosts.add(address.lower())
    return result


def server_name_for_host(host):
    host = str(host or "").lower()
    if host == SERVER_1_IP.lower():
        return "SERVER_1"
    if host == SERVER_2_IP.lower():
        return "SERVER_2"
    for item in configured_other_servers():
        if host == item["address"].lower():
            return item["name"]
    return "UNKNOWN"


# ============================================================================
# ПОСТРОЕНИЕ ОЧЕРЕДИ
# ============================================================================

def build_queue(epg_channels):
    records = {}

    epg_candidate_report = []

    def add_record(record):

        url = record["url"]
        old_record = records.get(url)

        if old_record is None:
            records[url] = record
            return

        old_priority = DISCOVERY_PRIORITY.get(
            old_record["discovery"], 0
        )

        new_priority = DISCOVERY_PRIORITY.get(
            record["discovery"], 0
        )

        if new_priority > old_priority:
            records[url] = record

    log.info("=" * 70)
    log.info("ПОСТРОЕНИЕ ОЧЕРЕДИ ПОИСКА")

    # ------------------------------------------------------------------------
    # Первый сервер: исходная карта портов.
    # ------------------------------------------------------------------------

    for port, data in PORT_MAP.items():

        log.info(
            "Сервер 1 | порт %d | %s | каналов: %d",
            port,
            data["title"],
            len(data["channels"])
        )

        for name in data["channels"]:

            variants = {
                name,
                name.replace("-", ""),
                name.replace("-", "_"),
            }

            for variant in sorted(variants):

                for resolution in RESOLUTIONS:

                    url = (
                        f"http://{SERVER_1_IP}:{port}"
                        f"/streams/media/"
                        f"{variant}{resolution}/index.m3u8"
                    )

                    add_record(
                        make_record(
                            url,
                            "SERVER_1",
                            variant + resolution,
                            name,
                            data["title"],
                            "PORT_MAP"
                        )
                    )

    # ------------------------------------------------------------------------
    # Второй сервер: исходный список.
    # ------------------------------------------------------------------------

    log.info(
        "Сервер 2 | известных каналов: %d",
        len(SERVER_2_CHANNELS)
    )

    for technical, display, path in SERVER_2_CHANNELS:

        url = (
            f"http://{SERVER_2_IP}:80/"
            f"{path}/index.m3u8"
        )

        add_record(
            make_record(
                url,
                "SERVER_2",
                technical,
                display,
                "Каналы второго узла",
                "KNOWN_SERVER_2"
            )
        )

    # ------------------------------------------------------------------------
    # Other servers / Other ports. Если раздел не заполнен, старые два узла
    # работают без каких-либо изменений.
    # ------------------------------------------------------------------------

    other_servers = configured_other_servers()
    if other_servers:
        log.info("Other servers: %d", len(other_servers))
    else:
        log.info("Other servers: не заданы; используется прежняя конфигурация двух узлов")

    for other in other_servers:
        log.info("%s | адрес: %s | Other ports: %s | каналов: %d",
                 other["name"], other["address"],
                 ",".join(str(port) for port in other["ports"]),
                 len(other["channels"]))
        for channel in other["channels"]:
            if isinstance(channel, dict):
                technical = str(channel.get("technical") or channel.get("slug") or "stream")
                display = str(channel.get("display") or technical)
                path = str(channel.get("path") or channel.get("slug") or technical)
                group = str(channel.get("group") or other["name"])
            else:
                values = tuple(channel)
                if len(values) < 3:
                    log.warning("Канал %r на %s пропущен: нужны technical, display, path", channel, other["name"])
                    continue
                technical, display, path = map(str, values[:3])
                group = str(values[3]) if len(values) > 3 else other["name"]
            for port in other["ports"]:
                url = f"http://{other['address']}:{port}/{path.strip('/')}/index.m3u8"
                add_record(make_record(url, other["name"], technical, display, group, "OTHER_SERVER"))

    # ------------------------------------------------------------------------
    # Принудительные адреса.
    # ------------------------------------------------------------------------

    for item in FORCE_CHECK_URLS:

        parsed = urlparse(item["url"])

        add_record({
            "url": item["url"],
            "server": item["server"],
            "host": parsed.hostname or "",
            "port": parsed.port,
            "technical_name": item["technical_name"],
            "display_name": item["display_name"],
            "group": item["group"],
            "discovery": "FORCED",
        })

    log.info(
        "Принудительных URL из встроенного M3U: %d (уникальные адреса обоих узлов)",
        len(FORCE_CHECK_URLS)
    )

    # ------------------------------------------------------------------------
    # Дополнительный поиск по всему EPG.
    # ------------------------------------------------------------------------

    if SEARCH_ALL_EPG:

        log.info(
            "Дополнительный поиск по всему EPG: %d каналов",
            len(epg_channels)
        )

        epg_slug_count = 0

        for channel_id, channel in epg_channels.items():

            # Не отбрасываем канал из-за английского названия.
            # Проверка языка нужна для отчёта, но поиск кандидатов
            # проводится по всему EPG.
            channel_slugs = set()

            for display_name in channel["names"]:

                for slug in make_slug_candidates(display_name):
                    channel_slugs.add(slug)

            # Если имя не дало slug, пробуем технический ID
            # только при условии, что он похож на обычное имя.
            #
            # Домены, расширения и длинные идентификаторы
            # не превращаются в адреса.

            if not channel_slugs:

                clean_id = normalize_name(channel_id)

                if (
                    clean_id
                    and len(clean_id) <= MAX_SLUG_LENGTH
                    and not re.search(r"\.(ru|com|net|tv)$", channel_id)
                ):

                    candidate_id = re.sub(
                        r"[^a-z0-9]+",
                        "-",
                        normalize_name(transliterate(clean_id))
                    ).strip("-")

                    if MIN_SLUG_LENGTH <= len(candidate_id) <= MAX_SLUG_LENGTH:
                        channel_slugs.add(candidate_id)

            channel_slugs = sorted(channel_slugs)[
                :EPG_MAX_SLUGS_PER_CHANNEL
            ]

            if not channel_slugs:
                continue

            for slug in channel_slugs:

                epg_slug_count += 1

                russian = is_russian_channel(channel)

                epg_candidate_report.append(
                    f"{channel_id} | "
                    f"{'RU' if russian else 'UNKNOWN'} | "
                    f"{' / '.join(channel['names'])} | "
                    f"slug={slug}"
                )

                # Сервер 1.
                if EPG_SEARCH_SERVER_1:

                    for port, data in PORT_MAP.items():

                        for resolution in RESOLUTIONS:

                            url = (
                                f"http://{SERVER_1_IP}:{port}"
                                f"/streams/media/"
                                f"{slug}{resolution}/index.m3u8"
                            )

                            display_name = channel["names"][0]

                            add_record(
                                make_record(
                                    url,
                                    "SERVER_1",
                                    slug + resolution,
                                    display_name,
                                    data["title"],
                                    "EPG"
                                )
                            )

                # Сервер 2.
                if EPG_SEARCH_SERVER_2:

                    url = (
                        f"http://{SERVER_2_IP}:80/"
                        f"{slug}/index.m3u8"
                    )

                    display_name = channel["names"][0]

                    add_record(
                        make_record(
                            url,
                            "SERVER_2",
                            slug,
                            display_name,
                            "Каналы второго узла",
                            "EPG"
                        )
                    )

        write_lines(
            FILES["epg_candidates"],
            [
                "КАНДИДАТЫ ПОИСКА ПО EPG",
                "=" * 70,
                f"Дата: {datetime.now()}",
                f"Кандидатов slug: {epg_slug_count}",
                "",
                *epg_candidate_report
            ]
        )

    queue = list(records.values())

    log.info("=" * 70)
    log.info("Всего уникальных URL для проверки: %d", len(queue))

    for server in ("SERVER_1", "SERVER_2", *[item["name"] for item in configured_other_servers()]):

        count = sum(
            1 for item in queue
            if item["server"] == server
        )

        log.info("%s: %d", server, count)

    log.info(
        "Принудительных URL: %d",
        sum(
            1 for item in queue
            if item["discovery"] == "FORCED"
        )
    )

    log.info(
        "Профилей точных алиасов: %d",
        len(CHANNEL_ALIAS_GROUPS)
    )

    return queue


# ============================================================================
# ВОССТАНОВЛЕНИЕ ИСТОРИЧЕСКИХ URL
# ============================================================================

def load_recovery_seed_records():
    """Загружает исторические URL как кандидатов для повторной проверки.

    Историческая запись сама по себе не считается рабочей: каждый URL
    проходит обычную проверку HLS и сохраняется в SQLite по её результату.
    Допускаются только два сервера, заданные в конфигурации Finder.
    """
    if not USE_RECOVERY_SEED:
        log.info("Список восстановления отключён настройкой FINDER_USE_RECOVERY_SEED.")
        return []

    if RECOVERY_SEED_FILE is None:
        log.info("Список восстановления не задан; используется обычная очередь.")
        return []

    seed_path = RECOVERY_SEED_FILE
    if seed_path.is_dir():
        candidates = [seed_path / "seed_58_urls.txt", seed_path / "seed_58.m3u"]
        seed_path = next((item for item in candidates if item.is_file()), candidates[0])
    elif not seed_path.is_file():
        alternatives = [
            seed_path.with_name("seed_58_urls.txt"),
            seed_path.with_name("seed_58.m3u"),
        ]
        found_alternative = next((item for item in alternatives if item.is_file()), None)
        if found_alternative:
            seed_path = found_alternative

    if not seed_path.is_file():
        log.warning("Файл списка восстановления не найден: %s", seed_path)
        return []

    try:
        content = seed_path.read_text(encoding="utf-8-sig", errors="replace")
    except OSError as error:
        log.error("Не удалось прочитать список восстановления %s: %s", seed_path, error)
        return []

    url_pattern = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
    unique_urls = set()
    records = []
    skipped = 0

    for raw_url in url_pattern.findall(content):
        url = raw_url.rstrip("),;]}")
        if url in unique_urls:
            continue
        unique_urls.add(url)

        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        path = parsed.path.rstrip("/")
        if not path.lower().endswith(".m3u8"):
            skipped += 1
            continue

        detected_server = server_name_for_host(host)
        if detected_server == "UNKNOWN":
            skipped += 1
            continue

        parts = [part for part in path.split("/") if part]
        technical_name = parts[-2] if len(parts) >= 2 else "recovered_stream"
        technical_name = re.sub(r"\.m3u8$", "", technical_name, flags=re.IGNORECASE)
        display_name = re.sub(
            r"[_-](1920x1080|1280x720|720x576|854x480|640x360|hd|fhd|uhd|4k)$",
            "", technical_name, flags=re.IGNORECASE
        )
        display_name = re.sub(r"[_-]+", " ", display_name).strip() or technical_name

        server = detected_server
        port = parsed.port or 80
        if server == "SERVER_1":
            group = PORT_MAP.get(port, {}).get("title", "Восстановленные адреса")
        elif server == "SERVER_2":
            group = "Каналы второго узла"
        else:
            group = server

        record = make_record(
            url, server, technical_name, display_name, group, "RECOVERY_SEED"
        )
        records.append(record)

    log.info(
        "Список восстановления: файл=%s | уникальных адресов=%d | принято=%d | пропущено=%d",
        seed_path, len(unique_urls), len(records), skipped
    )
    return records


def merge_recovery_seed(queue):
    """Добавляет seed-кандидатов, не дублируя основную очередь."""
    seed_records = load_recovery_seed_records()
    if not seed_records:
        return queue

    existing = {item["url"] for item in queue}
    added = 0
    for record in seed_records:
        if record["url"] not in existing:
            queue.append(record)
            existing.add(record["url"])
            added += 1

    log.info(
        "Адреса из списка восстановления добавлены в очередь: новых=%d | уже были в очереди=%d | всего в очереди=%d",
        added, len(seed_records) - added, len(queue)
    )
    return queue


# ============================================================================
# ПРОВЕРКА HLS
# ============================================================================

def is_valid_m3u8(response):
    if response.status_code != 200:
        return False

    content = (response.text or "").strip()

    if not content.startswith("#EXTM3U"):
        return False

    if not REQUIRE_HLS_MARKERS:
        return True

    markers = (
        "#EXTINF",
        "#EXT-X-STREAM-INF",
        "#EXT-X-TARGETDURATION",
        "#EXT-X-MEDIA-SEQUENCE",
        "#EXT-X-VERSION",
        "#EXT-X-PLAYLIST-TYPE",
    )

    return any(marker in content for marker in markers)


# ============================================================================
# ПРОВЕРКА ОДНОГО URL
# ============================================================================

def check_url(record):
    """Проверяет один адрес в общем пуле с ограничением нагрузки на узел."""
    parsed = urlparse(record.get("url", ""))
    host = (parsed.hostname or "").lower()
    host_semaphore = HOST_SEMAPHORES.get(host, DEFAULT_HOST_SEMAPHORE)

    try:
        with host_semaphore:
            response = get_session().get(
                record["url"],
                timeout=(5, TIMEOUT),
                allow_redirects=True
            )

            try:
                valid = is_valid_m3u8(response)
            finally:
                response.close()

            # Небольшая пауза удерживается внутри лимитера узла,
            # чтобы сгладить частоту запросов к одному серверу.
            if REQUEST_DELAY > 0:
                time.sleep(REQUEST_DELAY)

        if valid:
            return record, "ok", None

        return record, "bad", None

    except requests.RequestException as error:
        return record, "error", str(error)

    except Exception as error:
        return record, "error", repr(error)


# ============================================================================
# ФОРМАТИРОВАНИЕ ПЛЕЙЛИСТА
# ============================================================================

def m3u_escape(value):
    return (
        str(value or "")
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("\r", " ")
        .replace("\n", " ")
    )


def make_name(record):
    return (
        record.get("display_name")
        or record.get("technical_name")
        or "Unknown"
    )


def get_group(record):
    return record.get("group") or "Без категории"


def build_m3u(found, matches=None, final=False):
    matches = matches or {}

    lines = [
        "#EXTM3U",
        "#PLAYLIST:Общий плейлист мультисерверной сети",
        f"#Generated:{datetime.now().isoformat()}",
        ""
    ]

    ordered = sorted(
        found,
        key=lambda item: (
            item.get("server", ""),
            item.get("group", ""),
            make_name(item).lower(),
            item["url"]
        )
    )

    for record in ordered:

        url = record["url"]
        stream_name = make_name(record)
        group = get_group(record)

        if url in matches:

            item = matches[url]

            tvg_id = m3u_escape(item["id"])
            tvg_name = m3u_escape(item["name"])

            logo_attribute = ""

            if item.get("logo"):
                logo_attribute = (
                    f' tvg-logo="{m3u_escape(item["logo"])}"'
                )

            display_name = tvg_name

        else:

            tvg_id = ""
            tvg_name = m3u_escape(stream_name)
            logo_attribute = ""
            display_name = tvg_name

        lines.append(
            f'#EXTINF:-1 '
            f'tvg-id="{tvg_id}" '
            f'tvg-name="{tvg_name}"'
            f'{logo_attribute} '
            f'group-title="{m3u_escape(group)}",'
            f'{display_name}'
        )

        lines.append(url)
        lines.append("")

    return "\n".join(lines) + "\n"


# ============================================================================
# ФОРМАТИРОВАНИЕ ВРЕМЕНИ РАБОТЫ
# ============================================================================

def format_elapsed(seconds):
    seconds = max(0, int(seconds or 0))
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


# ============================================================================
# ПРОМЕЖУТОЧНОЕ СОХРАНЕНИЕ
# ============================================================================

def save_intermediate_results(
    found,
    connection,
    total_candidates,
    scan_complete=False,
    completed_current=None,
    elapsed_seconds=0.0
):

    stats = load_previous_statistics(connection)

    playlist = build_m3u(found)

    atomic_write(FILES["playlist"], playlist)

    write_lines(
        FILES["working"],
        [
            item["url"]
            for item in sorted(
                found,
                key=lambda item: (
                    item.get("server", ""),
                    make_name(item).lower()
                )
            )
        ]
    )

    if completed_current is None:
        completed_current = 0

    remaining = max(
        0,
        total_candidates - completed_current
    )

    detailed = load_detailed_statistics(connection)
    status_lines = [
        "СОСТОЯНИЕ FINDER",
        "=" * 65,
        f"Обновлено: {datetime.now().isoformat()}",
        f"Всего кандидатов текущей очереди: {total_candidates}",
        f"Завершено в текущей очереди: {completed_current}",
        f"Осталось кандидатов: {remaining}",
        f"Записей в контрольной базе: {connection.execute('SELECT COUNT(*) FROM checks').fetchone()[0]}",
        f"Проверено всего: {stats['checked']}",
        f"Рабочих потоков: {len(found)}",
        f"Ошибок: {stats['errors']}",
        f"Некорректных ответов: {stats['bad']}",
        f"Сервер 1: проверено={detailed['SERVER_1']['checked']} | рабочих={detailed['SERVER_1']['ok']} | ошибок={detailed['SERVER_1']['errors']} | некорректных={detailed['SERVER_1']['bad']}",
        f"Сервер 2: проверено={detailed['SERVER_2']['checked']} | рабочих={detailed['SERVER_2']['ok']} | ошибок={detailed['SERVER_2']['errors']} | некорректных={detailed['SERVER_2']['bad']}",
        *[f"{name}: проверено={detailed[name]['checked']} | рабочих={detailed[name]['ok']} | ошибок={detailed[name]['errors']} | некорректных={detailed[name]['bad']}" for name in detailed if name not in ("SERVER_1", "SERVER_2", "FORCED")],
        f"FORCED: проверено={detailed['FORCED']['checked']} | рабочих={detailed['FORCED']['ok']} | ошибок={detailed['FORCED']['errors']} | некорректных={detailed['FORCED']['bad']}",
        f"Время работы текущего прохода: {format_elapsed(elapsed_seconds)}",
        f"Сетевых ошибок: {stats['errors']}",
        f"Завершён: {'ДА' if scan_complete else 'НЕТ'}",
        f"SQLite: {DATABASE_FILE}",
        f"Папка результатов: {RESULT_DIR}",
    ]

    atomic_write(
        FILES["status"],
        "\n".join(status_lines) + "\n"
    )

    log.info(
        "ПРОМЕЖУТОЧНЫЙ РЕЗУЛЬТАТ СОХРАНЁН | "
        "рабочих потоков: %d | проверено: %d | время работы: %s",
        len(found),
        stats["checked"],
        format_elapsed(elapsed_seconds)
    )


# ============================================================================
# МОНИТОРИНГ С ВОЗОБНОВЛЕНИЕМ
# ============================================================================

def _check_batch_in_process(batch, thread_count):
    """Проверить одну партию внутри отдельного процесса с локальным пулом потоков."""
    results = []
    with ThreadPoolExecutor(max_workers=thread_count) as executor:
        futures = {executor.submit(check_url, record): record for record in batch}
        for future in as_completed(futures):
            try:
                results.append(future.result())
            except Exception as error:
                results.append((futures[future], "error", repr(error)))
    return results


def scan_queue(queue, connection):
    global STOP_REQUESTED

    total = len(queue)
    queue_urls = {record["url"] for record in queue}
    completed_urls = load_completed_urls(connection)
    completed_current = completed_urls.intersection(queue_urls)
    found = load_found_from_database(connection)

    log.info("=" * 70)
    log.info("ПОЛНЫЙ МОНИТОРИНГ ДВУХ УЗЛОВ")
    log.info("Всего уникальных URL: %d", total)
    log.info("Параллельная схема: %d процессов × %d потоков (старт)",
             PROCESS_COUNT, INITIAL_THREADS_PER_PROCESS)
    log.info("Верхняя ступень: %d процессов × %d потоков",
             PROCESS_COUNT, MAX_THREADS_PER_PROCESS)
    log.info("Лимит одновременных запросов на один узел в каждом процессе: %d",
             MAX_WORKERS_PER_HOST)
    log.info("Пауза между запросами одного узла: %.3f сек.", REQUEST_DELAY)
    log.info("Режим Other servers: %d дополнительных узлов", len(configured_other_servers()))
    forced_queue = [record for record in queue if record.get("discovery") == "FORCED"]
    forced_expected = {item["url"] for item in FORCE_CHECK_URLS}
    forced_present = {record["url"] for record in forced_queue}
    forced_missing = forced_expected - forced_present
    log.info("Принудительных URL в общем пуле: %d/%d", len(forced_present), len(forced_expected))
    if forced_missing:
        log.error("ВНИМАНИЕ: %d принудительных URL отсутствуют в очереди!", len(forced_missing))
    else:
        log.info("Все принудительные URL включены в общий пул проверки.")
    log.info("Размер партии: %d", BATCH_SIZE)
    log.info("Промежуточное сохранение: каждые %d URL", BATCH_SIZE)
    log.info(
        "Контрольные точки: первая на %d URL, далее каждые %d URL",
        CHECKPOINT_FIRST, CHECKPOINT_INTERVAL
    )
    log.info("Уже завершено в текущей очереди: %d", len(completed_current))
    log.info("Уже найдено в текущем проходе: %d", len(found))

    pending = [record for record in queue if record["url"] not in completed_current]
    log.info("Осталось проверить в этом запуске: %d", len(pending))

    if not pending:
        log.info("Все адреса текущей очереди уже проверены.")
        save_intermediate_results(
            found, connection, total, scan_complete=True,
            completed_current=total, elapsed_seconds=0
        )
        return found

    started = time.monotonic()
    processed_this_run = 0
    initially_completed = len(completed_current)
    next_checkpoint = CHECKPOINT_FIRST
    if len(completed_current) >= CHECKPOINT_FIRST:
        next_checkpoint = (
            (len(completed_current) // CHECKPOINT_INTERVAL) + 1
        ) * CHECKPOINT_INTERVAL
        if next_checkpoint < CHECKPOINT_FIRST:
            next_checkpoint = CHECKPOINT_FIRST

    thread_count = INITIAL_THREADS_PER_PROCESS
    process_pool = ProcessPoolExecutor(max_workers=PROCESS_COUNT)
    batches = [pending[offset:offset + BATCH_SIZE]
               for offset in range(0, len(pending), BATCH_SIZE)]

    try:
        for wave_start in range(0, len(batches), PROCESS_COUNT):
            if STOP_REQUESTED:
                break
            wave_batches = batches[wave_start:wave_start + PROCESS_COUNT]
            wave_started = time.monotonic()
            wave_processed = 0
            wave_errors = 0
            futures = {
                process_pool.submit(_check_batch_in_process, batch, thread_count): batch
                for batch in wave_batches
            }

            # Каждая завершившаяся партия фиксируется отдельно: SQLite и
            # промежуточный плейлист обновляются после каждых 250 URL.
            for future in as_completed(futures):
                batch = futures[future]
                try:
                    batch_results = future.result()
                except Exception as exception:
                    batch_results = [(record, "error", repr(exception)) for record in batch]

                save_batch_to_database(connection, batch_results)
                processed_this_run += len(batch_results)
                wave_processed += len(batch_results)
                wave_errors += sum(1 for _, status, _ in batch_results if status == "error")
                completed_current.update(
                    record["url"] for record, status, _ in batch_results
                    if status in ("ok", "bad")
                )

                for record, status, error in batch_results:
                    if status == "ok":
                        log.info("[FOUND] [РАБОЧИЙ | НАЙДЕНО] [%s] [%s] %s | %s",
                                 record.get("discovery", "UNKNOWN"), record.get("server", "UNKNOWN"),
                                 record.get("display_name", record.get("technical_name", "Unknown")),
                                 record["url"])

                found = load_found_from_database(connection)
                elapsed = time.monotonic() - started
                save_intermediate_results(
                    found, connection, total, scan_complete=False,
                    completed_current=len(completed_current), elapsed_seconds=elapsed
                )

                stats = load_previous_statistics(connection)
                detailed = load_detailed_statistics(connection)
                for server_name in ("SERVER_1", "SERVER_2", *[item["name"] for item in configured_other_servers()]):
                    server_stats = detailed.get(server_name, {"checked": 0, "ok": 0, "errors": 0, "bad": 0})
                    log.info("%s: проверено=%d | рабочих=%d | ошибок=%d | некорректных=%d",
                             server_name, server_stats["checked"], server_stats["ok"],
                             server_stats["errors"], server_stats["bad"])
                forced_stats = detailed["FORCED"]
                log.info("FORCED: проверено=%d/%d | рабочих=%d | ошибок=%d | некорректных=%d",
                         forced_stats["checked"], len(forced_expected), forced_stats["ok"],
                         forced_stats["errors"], forced_stats["bad"])

                done = min(total, initially_completed + processed_this_run)
                remaining = max(0, total - done)
                speed = processed_this_run / elapsed if elapsed > 0 else 0.0
                log.info("Прогресс: %d/%d | найдено: %d | ошибок: %d | некорректных: %d | осталось: %d | скорость: %.1f URL/с | время работы: %s",
                         done, total, stats["ok"], stats["errors"], stats["bad"],
                         remaining, speed, format_elapsed(elapsed))

                while done >= next_checkpoint:
                    log.info("Контрольная точка: %d URL | время работы: %s | найдено: %d | ошибок: %d | некорректных: %d | осталось: %d",
                             next_checkpoint, format_elapsed(elapsed), stats["ok"],
                             stats["errors"], stats["bad"], remaining)
                    next_checkpoint += CHECKPOINT_INTERVAL

            wave_elapsed = max(0.001, time.monotonic() - wave_started)
            wave_speed = wave_processed / wave_elapsed
            error_ratio = wave_errors / max(1, wave_processed)
            if (thread_count == INITIAL_THREADS_PER_PROCESS
                    and wave_speed < AUTO_SCALE_MIN_URL_PER_SEC
                    and error_ratio <= AUTO_SCALE_MAX_ERROR_RATIO
                    and not STOP_REQUESTED
                    and wave_start + PROCESS_COUNT < len(batches)):
                thread_count = MAX_THREADS_PER_PROCESS
                log.warning("АВТОМАСШТАБИРОВАНИЕ: скорость %.1f URL/с; следующий этап — %d процессов × %d потоков",
                            wave_speed, PROCESS_COUNT, thread_count)

            if STOP_REQUESTED:
                break

    finally:
        process_pool.shutdown(wait=True, cancel_futures=True)
        connection.commit()

    found = load_found_from_database(connection)
    stats = load_previous_statistics(connection)
    elapsed = time.monotonic() - started
    scan_complete = not STOP_REQUESTED and len(completed_current) >= total

    save_intermediate_results(
        found, connection, total, scan_complete=scan_complete,
        completed_current=len(completed_current), elapsed_seconds=elapsed
    )

    log.info("=" * 70)
    if STOP_REQUESTED:
        log.warning("МОНИТОРИНГ ПРИОСТАНОВЛЕН.")
        log.warning(
            "SQLite и промежуточные файлы сохранены. "
            "Продолжение возможно в рамках того же run_id."
        )
    elif scan_complete:
        log.info("МОНИТОРИНГ ЗАВЕРШЁН.")
    else:
        log.warning("МОНИТОРИНГ НЕ ЗАВЕРШЁН.")

    log.info("Проверено уникальных URL: %d", len(completed_current))
    log.info("Найдено: %d", len(found))
    log.info("Ошибок: %d", stats["errors"])
    log.info("Некорректных: %d", stats["bad"])
    log.info("Время работы мониторинга: %s", format_elapsed(elapsed))
    return found


# ============================================================================
# СОПОСТАВЛЕНИЕ EPG
# ============================================================================

def match_epg(streams, epg_channels):
    matches = {}
    ambiguous = {}

    log.info("=" * 70)
    log.info("ПОВТОРНАЯ ПРИВЯЗКА EPG")

    for index, record in enumerate(streams, 1):

        url = record["url"]

        names = [
            record.get("display_name", ""),
            record.get("technical_name", ""),
        ]

        stream_aliases = set()

        for name in names:
            stream_aliases.update(make_aliases(name))

        candidates = {}

        # Точное совпадение.

        for channel_id, channel in epg_channels.items():

            common = stream_aliases.intersection(
                channel["aliases"]
            )

            if common:
                candidates[channel_id] = 1.0

        # Приблизительное совпадение.

        if not candidates:

            normalized_names = [
                normalize_name(name)
                for name in names
                if normalize_name(name)
            ]

            for channel_id, channel in epg_channels.items():

                best_score = 0.0

                for stream_name in normalized_names:

                    if len(stream_name) < 4:
                        continue

                    for alias in channel["aliases"]:

                        if len(alias) < 4:
                            continue

                        score = SequenceMatcher(
                            None,
                            stream_name,
                            alias
                        ).ratio()

                        best_score = max(
                            best_score,
                            score
                        )

                if best_score >= FUZZY_THRESHOLD:
                    candidates[channel_id] = best_score

        ranked = sorted(
            candidates.items(),
            key=lambda item: item[1],
            reverse=True
        )

        if not ranked:
            continue

        best_id, best_score = ranked[0]

        if len(ranked) > 1:

            second_id, second_score = ranked[1]

            if best_score - second_score < FUZZY_MARGIN:

                ambiguous[url] = {
                    "stream": record,
                    "first_id": best_id,
                    "first_score": best_score,
                    "second_id": second_id,
                    "second_score": second_score,
                }

                log.warning(
                    "[EPG AMBIGUOUS] %s | %s / %s",
                    make_name(record),
                    best_id,
                    second_id
                )

                continue

        if best_score >= FUZZY_THRESHOLD:

            channel = epg_channels[best_id]

            matches[url] = {
                "id": best_id,
                "name": channel["names"][0],
                "score": best_score,
                "logo": channel.get("logo", ""),
                "names": channel["names"],
                "language": channel.get(
                    "language_classification", "UNKNOWN"
                ),
                "language_reason": channel.get(
                    "language_reason", ""
                ),
            }

            log.info(
                "[EPG MATCH] %s -> %s | %.3f | язык: %s",
                make_name(record),
                best_id,
                best_score,
                channel.get("language_classification", "UNKNOWN")
            )

        if index % 100 == 0:

            log.info(
                "EPG сопоставление: %d/%d",
                index,
                len(streams)
            )

    log.info("Совпадений EPG: %d", len(matches))
    log.info("Неоднозначных совпадений: %d", len(ambiguous))

    return matches, ambiguous


# ============================================================================
# ФИНАЛЬНЫЕ ОТЧЁТЫ
# ============================================================================

def save_results(
    found,
    matches,
    ambiguous,
    all_epg,
    russian_epg,
    connection,
    scan_complete
):

    log.info("=" * 70)
    log.info("СОХРАНЕНИЕ ФИНАЛЬНЫХ РЕЗУЛЬТАТОВ")

    stats = load_previous_statistics(connection)

    # Рабочие URL.

    write_lines(
        FILES["working"],
        [
            item["url"]
            for item in found
        ]
    )

    # Плейлист с EPG.

    playlist = build_m3u(found, matches)

    atomic_write(
        FILES["playlist"],
        playlist
    )

    if scan_complete:

        atomic_write(
            FILES["final_playlist"],
            playlist
        )

    else:

        log.warning(
            "Поиск не завершён: финальный плейлист "
            "не перезаписывается. Промежуточный обновлён."
        )

    # ------------------------------------------------------------------------
    # Общий отчёт.
    # ------------------------------------------------------------------------

    lines = [
        "=" * 75,
        "ОБЩИЙ ОТЧЁТ ПРОГРАММЫ IPTV FINDER",
        "=" * 75,
        "",
        f"Дата: {datetime.now()}",
        f"Статус полного поиска: {'ЗАВЕРШЁН' if scan_complete else 'НЕ ЗАВЕРШЁН'}",
        f"Всего EPG: {len(all_epg)}",
        f"Русскоязычных EPG: {len(russian_epg)}",
        f"Проверено URL: {stats['checked']}",
        f"Рабочих потоков: {len(found)}",
        f"Ошибок: {stats['errors']}",
        f"Некорректных ответов: {stats['bad']}",
        f"Совпадений EPG: {len(matches)}",
        f"Неоднозначных совпадений: {len(ambiguous)}",
    ]

    for server, address in (
        ("SERVER_1", SERVER_1_IP),
        ("SERVER_2", SERVER_2_IP),
    ):

        count = sum(
            1 for item in found
            if item["server"] == server
        )

        lines.extend([
            "",
            "-" * 60,
            f"{server}: {address}",
            f"Рабочих потоков: {count}",
        ])

    for record in found:

        url = record["url"]

        lines.extend([
            "",
            "=" * 60,
            f"Сервер: {record['server']}",
            f"Канал: {make_name(record)}",
            f"Техническое имя: {record['technical_name']}",
            f"Группа: {get_group(record)}",
            f"Источник: {record['discovery']}",
            f"Порт: {record['port']}",
            f"URL: {url}",
        ])

        if url in matches:

            item = matches[url]

            lines.extend([
                f"EPG ID: {item['id']}",
                f"Название в программе передач: {item['name']}",
                f"Оценка совпадения: {item['score']:.3f}",
                f"Язык: {item.get('language', 'UNKNOWN')}",
                f"Причина: {item.get('language_reason', '')}",
            ])

        else:
            lines.append("EPG: совпадение не найдено")

    atomic_write(
        FILES["report"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Русскоязычный EPG.
    # ------------------------------------------------------------------------

    lines = [
        "РУССКОЯЗЫЧНЫЕ КАНАЛЫ EPG",
        "=" * 70,
        ""
    ]

    for channel_id, channel in sorted(russian_epg.items()):

        lines.extend([
            f"ID: {channel_id}",
            f"Названия: {' | '.join(channel['names'])}",
            f"Языки названий: {', '.join(channel['languages'])}",
            f"Языки передач: {', '.join(channel.get('content_languages', []))}",
            f"Всего передач: {channel.get('programme_total', 0)}",
            f"Передач с явной отметкой русского языка: {channel.get('programme_russian_explicit', 0)}",
            f"Передач с русским текстом: {channel.get('programme_russian_text', 0)}",
            f"Доля передач с русским текстом: {channel.get('russian_ratio', 0):.2f}",
            f"Причина: {channel.get('language_reason', '')}",
        ])

        if channel.get("logo"):
            lines.append(f"Логотип: {channel['logo']}")

        for sample in channel.get("programme_samples", []):
            lines.append(f"Пример EPG: {sample}")

        lines.append("")

    atomic_write(
        FILES["epg_russian"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Полный EPG.
    # ------------------------------------------------------------------------

    lines = [
        "ПОЛНЫЙ КАТАЛОГ EPG",
        "=" * 70,
        ""
    ]

    for channel_id, channel in sorted(all_epg.items()):

        lines.extend([
            f"ID: {channel_id}",
            f"Названия: {' | '.join(channel['names'])}",
            f"Языки названий: {', '.join(channel['languages'])}",
            f"Языки передач: {', '.join(channel.get('content_languages', []))}",
            f"Классификация: {channel.get('language_classification', 'UNKNOWN')}",
            f"Причина: {channel.get('language_reason', '')}",
            f"Всего передач: {channel.get('programme_total', 0)}",
            f"Русский текст: {channel.get('programme_russian_text', 0)}",
            ""
        ])

    atomic_write(
        FILES["epg_all"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Отдельный отчёт по языковой классификации.
    # ------------------------------------------------------------------------

    lines = [
        "АНАЛИЗ ЯЗЫКА КАНАЛОВ EPG",
        "=" * 70,
        ""
    ]

    for channel_id, channel in sorted(all_epg.items()):

        lines.extend([
            f"ID: {channel_id}",
            f"Названия: {' | '.join(channel['names'])}",
            f"Статус: {channel.get('language_classification', 'UNKNOWN')}",
            f"Причина: {channel.get('language_reason', '')}",
            f"Всего передач: {channel.get('programme_total', 0)}",
            f"Явных русских меток: {channel.get('programme_russian_explicit', 0)}",
            f"Русскоязычных текстов: {channel.get('programme_russian_text', 0)}",
            ""
        ])

    atomic_write(
        FILES["epg_language"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Потоки без EPG.
    # ------------------------------------------------------------------------

    without_epg = [
        item for item in found
        if item["url"] not in matches
    ]

    lines = [
        "ПОТОКИ БЕЗ EPG",
        "=" * 70,
        ""
    ]

    for record in without_epg:

        lines.extend([
            make_name(record),
            f"Сервер: {record['server']}",
            f"Источник: {record['discovery']}",
            f"URL: {record['url']}",
            ""
        ])

    atomic_write(
        FILES["unmatched"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # EPG без потока.
    # ------------------------------------------------------------------------

    matched_ids = {
        item["id"]
        for item in matches.values()
    }

    unmatched_epg = {
        channel_id: channel
        for channel_id, channel in all_epg.items()
        if channel_id not in matched_ids
    }

    lines = [
        "EPG БЕЗ НАЙДЕННОГО ПОТОКА",
        "=" * 70,
        ""
    ]

    for channel_id, channel in sorted(unmatched_epg.items()):

        lines.extend([
            f"ID: {channel_id}",
            f"Названия: {' | '.join(channel['names'])}",
            f"Язык: {channel.get('language_classification', 'UNKNOWN')}",
            f"Причина: {channel.get('language_reason', '')}",
            ""
        ])

    atomic_write(
        FILES["without_stream"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Неоднозначные совпадения.
    # ------------------------------------------------------------------------

    lines = [
        "НЕОДНОЗНАЧНЫЕ СОВПАДЕНИЯ EPG",
        "=" * 70,
        ""
    ]

    for url, item in ambiguous.items():

        lines.extend([
            f"Поток: {make_name(item['stream'])}",
            f"URL: {url}",
            (
                f"Первый кандидат: {item['first_id']} "
                f"({item['first_score']:.3f})"
            ),
            (
                f"Второй кандидат: {item['second_id']} "
                f"({item['second_score']:.3f})"
            ),
            ""
        ])

    atomic_write(
        FILES["ambiguous"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Источники обнаружения.
    # ------------------------------------------------------------------------

    lines = [
        "ИСТОЧНИКИ ОБНАРУЖЕНИЯ ПОТОКОВ",
        "=" * 70,
        ""
    ]

    for record in found:

        lines.append(
            f"{record['server']} | "
            f"{record['discovery']} | "
            f"{record['display_name']} | "
            f"{record['url']}"
        )

    atomic_write(
        FILES["candidates"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Принудительные проверки.
    # ------------------------------------------------------------------------

    found_urls = {
        item["url"]: item
        for item in found
    }

    lines = [
        "ОТЧЁТ ПРИНУДИТЕЛЬНЫХ ПРОВЕРОК",
        "=" * 70,
        ""
    ]

    for forced in FORCE_CHECK_URLS:

        url = forced["url"]

        lines.extend([
            f"Канал: {forced['display_name']}",
            f"URL: {url}",
        ])

        if url in found_urls:

            lines.extend([
                "Результат: РАБОЧИЙ",
                "Статус: ПРИНУДИТЕЛЬНАЯ ПРОВЕРКА",
            ])

            if url in matches:

                lines.extend([
                    f"EPG ID: {matches[url]['id']}",
                    f"Название в программе передач: {matches[url]['name']}",
                ])

            else:
                lines.append("EPG: совпадение не найдено")

        else:
            lines.append(
                "Результат: НЕ НАЙДЕН В РАБОЧИХ ПОТОКАХ"
            )

        lines.append("")

    atomic_write(
        FILES["forced"],
        "\n".join(lines) + "\n"
    )

    # ------------------------------------------------------------------------
    # Статус.
    # ------------------------------------------------------------------------

    completed_count = connection.execute(
        "SELECT COUNT(*) FROM checks"
    ).fetchone()[0]

    status_lines = [
        "СОСТОЯНИЕ FINDER",
        "=" * 65,
        f"Дата: {datetime.now()}",
        f"Записей в контрольной базе: {completed_count}",
        f"Проверено: {stats['checked']}",
        f"Найдено потоков: {len(found)}",
        f"Ошибок: {stats['errors']}",
        f"Некорректных: {stats['bad']}",
        f"Всего каналов EPG: {len(all_epg)}",
        f"Русскоязычных каналов EPG: {len(russian_epg)}",
        f"Совпадений EPG: {len(matches)}",
        f"Поиск завершён: {'ДА' if scan_complete else 'НЕТ'}",
        f"SQLite: {DATABASE_FILE}",
        f"Результаты: {RESULT_DIR}",
    ]

    atomic_write(
        FILES["status"],
        "\n".join(status_lines) + "\n"
    )

    log.info("=" * 70)
    log.info("РЕЗУЛЬТАТЫ СОХРАНЕНЫ В %s", RESULT_DIR)
    log.info("Рабочих потоков: %d", len(found))
    log.info("Совпадений EPG: %d", len(matches))
    log.info("Без EPG: %d", len(without_epg))
    log.info("EPG без потока: %d", len(unmatched_epg))


# ============================================================================
# ПУБЛИКАЦИЯ РЕЗУЛЬТАТОВ В GITHUB
# ============================================================================

def publish_to_github():

    if not AUTO_GIT_COMMIT:

        log.info(
            "Автоматический Git push отключён. "
            "Файлы находятся в Finder_result."
        )

        return

    try:

        subprocess.run(
            ["git", "add", "Finder_result"],
            cwd=BASE_DIR,
            check=True,
            capture_output=True,
            text=True
        )

        result = subprocess.run(
            [
                "git",
                "diff",
                "--cached",
                "--quiet"
            ],
            cwd=BASE_DIR,
            capture_output=True
        )

        if result.returncode == 0:
            log.info("Новых изменений для Git нет.")
            return

        subprocess.run(
            [
                "git",
                "config",
                "user.name",
                "github-actions[bot]"
            ],
            cwd=BASE_DIR,
            check=True
        )

        subprocess.run(
            [
                "git",
                "config",
                "user.email",
                "41898282+github-actions[bot]@users.noreply.github.com"
            ],
            cwd=BASE_DIR,
            check=True
        )

        subprocess.run(
            [
                "git",
                "commit",
                "-m",
                "Update IPTV Finder results"
            ],
            cwd=BASE_DIR,
            check=True
        )

        subprocess.run(
            ["git", "push"],
            cwd=BASE_DIR,
            check=True
        )

        log.info("Результаты отправлены в GitHub.")

    except subprocess.CalledProcessError as error:

        log.error(
            "Git публикация не удалась: %s",
            error
        )

        if error.stderr:
            log.error(error.stderr)


# ============================================================================
# ГЛАВНАЯ ФУНКЦИЯ
# ============================================================================


# ============================================================================
# РАСШИРЕННЫЙ КОНТРОЛЬ ОЧЕРЕДИ, ПРИНУДИТЕЛЬНЫХ URL И РЕЗУЛЬТАТОВ
# ============================================================================
# Этот блок не заменяет старые функции Finder. Он добавляет независимый
# контрольный слой поверх существующей очереди, SQLite и генерации M3U.
# Назначение слоя — обнаруживать потерянные записи, неверные статусы,
# неполные принудительные проверки и расхождения между базой и файлами.


def runtime_configuration_snapshot():
    """Вернуть полный снимок важных настроек текущего прохода."""
    return {
        "scan_id": CURRENT_SCAN_ID,
        "max_workers": MAX_WORKERS,
        "max_workers_per_host": MAX_WORKERS_PER_HOST,
        "process_count": PROCESS_COUNT,
        "initial_threads_per_process": INITIAL_THREADS_PER_PROCESS,
        "max_threads_per_process": MAX_THREADS_PER_PROCESS,
        "other_servers": configured_other_servers(),
        "request_delay": REQUEST_DELAY,
        "timeout": TIMEOUT,
        "batch_size": BATCH_SIZE,
        "checkpoint_first": CHECKPOINT_FIRST,
        "checkpoint_interval": CHECKPOINT_INTERVAL,
        "retry_previous_errors": RETRY_PREVIOUS_ERRORS,
        "force_new_scan": FORCE_NEW_SCAN,
        "reset_checkpoint": RESET_CHECKPOINT,
        "use_recovery_seed": USE_RECOVERY_SEED,
        "server_1": SERVER_1_IP,
        "server_2": SERVER_2_IP,
        "forced_url_count": len(FORCE_CHECK_URLS),
        "result_dir": str(RESULT_DIR),
        "database_file": str(DATABASE_FILE),
    }


def validate_runtime_configuration():
    """Проверить настройки до загрузки очереди и запуска HTTP-пула."""
    problems = []
    warnings = []

    if not isinstance(MAX_WORKERS, int) or MAX_WORKERS < 1:
        problems.append("MAX_WORKERS должен быть положительным целым числом")

    if MAX_WORKERS > 48:
        problems.append("MAX_WORKERS превышает установленный предел 48")

    if not isinstance(MAX_WORKERS_PER_HOST, int):
        problems.append("MAX_WORKERS_PER_HOST должен быть целым числом")
    elif MAX_WORKERS_PER_HOST < 1:
        problems.append("MAX_WORKERS_PER_HOST должен быть не меньше 1")
    elif MAX_WORKERS_PER_HOST > MAX_THREADS_PER_PROCESS:
        warnings.append(
            "Лимит узла больше общего пула; фактический предел задаёт общий пул"
        )

    if TIMEOUT <= 0:
        problems.append("TIMEOUT должен быть положительным")

    if REQUEST_DELAY < 0:
        problems.append("REQUEST_DELAY не может быть отрицательным")

    if BATCH_SIZE < 1:
        problems.append("BATCH_SIZE должен быть не меньше 1")

    if CHECKPOINT_INTERVAL < 1:
        problems.append("CHECKPOINT_INTERVAL должен быть не меньше 1")

    if CHECKPOINT_FIRST < 1:
        problems.append("CHECKPOINT_FIRST должен быть не меньше 1")

    if SERVER_1_IP == SERVER_2_IP:
        warnings.append("Оба логических сервера используют один hostname")

    if not FORCE_CHECK_URLS:
        warnings.append("Список принудительных URL пуст")

    for warning in warnings:
        log.warning("ПРОВЕРКА НАСТРОЕК: %s", warning)

    if problems:
        for problem in problems:
            log.error("ОШИБКА НАСТРОЕК: %s", problem)
        raise ValueError(
            "Некорректная конфигурация Finder: " + "; ".join(problems)
        )

    log.info(
        "Конфигурация проверена: общий пул=%d, лимит узла=%d, batch=%d",
        MAX_WORKERS,
        MAX_WORKERS_PER_HOST,
        BATCH_SIZE,
    )
    return True


def normalize_url_for_audit(url):
    """Нормализовать URL только для аудита, не меняя исходный URL проверки."""
    value = str(url or "").strip()
    if not value:
        return ""

    try:
        parsed = urlparse(value)
        port = parsed.port
    except ValueError:
        return value

    if parsed.scheme.lower() not in ("http", "https"):
        return value
    if not parsed.hostname:
        return value

    scheme = parsed.scheme.lower()
    host = parsed.hostname.lower()
    path = parsed.path or "/"
    query = parsed.query

    default_port = (
        (scheme == "http" and port == 80)
        or (scheme == "https" and port == 443)
    )
    authority = host if port is None or default_port else f"{host}:{port}"
    suffix = f"?{query}" if query else ""
    return f"{scheme}://{authority}{path}{suffix}"


def classify_url_server(url):
    """Определить логический сервер по hostname из URL."""
    try:
        host = (urlparse(str(url)).hostname or "").lower()
    except ValueError:
        return "UNKNOWN"

    return server_name_for_host(host)


def classify_record_server(record):
    """Определить сервер записи, предпочитая проверяемый URL метаданным."""
    detected = classify_url_server(record.get("url", ""))
    declared = str(record.get("server", "")).upper()

    if detected != "UNKNOWN":
        return detected
    if declared in {"SERVER_1", "SERVER_2", *[item["name"] for item in configured_other_servers()]}:
        return declared
    return "UNKNOWN"


def audit_queue_integrity(queue, strict=True):
    """Проверить полноту очереди, уникальность URL и включение FORCE_CHECK."""
    by_url = {}
    duplicate_urls = []
    missing_url_records = []
    server_counts = defaultdict(int)
    discovery_counts = defaultdict(int)

    for index, record in enumerate(queue):
        if not isinstance(record, dict):
            missing_url_records.append((index, "record_not_dict"))
            continue

        url = str(record.get("url", "")).strip()
        if not url:
            missing_url_records.append((index, "empty_url"))
            continue

        if url in by_url:
            duplicate_urls.append(url)
        else:
            by_url[url] = record

        server_counts[classify_record_server(record)] += 1
        discovery_counts[str(record.get("discovery", "UNKNOWN"))] += 1

    expected_forced = {
        normalize_url_for_audit(item.get("url"))
        for item in FORCE_CHECK_URLS
        if item.get("url")
    }
    actual_forced = {
        normalize_url_for_audit(record.get("url"))
        for record in queue
        if isinstance(record, dict)
        and record.get("discovery") == "FORCED"
        and record.get("url")
    }
    actual_all = {
        normalize_url_for_audit(record.get("url"))
        for record in queue
        if isinstance(record, dict) and record.get("url")
    }

    missing_forced = sorted(expected_forced - actual_all)
    unmarked_forced = sorted((expected_forced & actual_all) - actual_forced)

    report = {
        "queue_size": len(queue),
        "unique_urls": len(by_url),
        "duplicate_urls": sorted(set(duplicate_urls)),
        "invalid_records": missing_url_records,
        "server_counts": dict(server_counts),
        "discovery_counts": dict(discovery_counts),
        "forced_expected": len(expected_forced),
        "forced_marked": len(actual_forced),
        "forced_missing": missing_forced,
        "forced_unmarked": unmarked_forced,
    }

    log.info(
        "АУДИТ ОЧЕРЕДИ | всего=%d | уникальных=%d | дубликатов=%d | "
        "сервер 1=%d | сервер 2=%d | неизвестных=%d",
        report["queue_size"],
        report["unique_urls"],
        len(report["duplicate_urls"]),
        server_counts.get("SERVER_1", 0),
        server_counts.get("SERVER_2", 0),
        server_counts.get("UNKNOWN", 0),
    )
    log.info(
        "АУДИТ FORCED | в списке=%d | помечено=%d | отсутствует=%d | "
        "есть без метки=%d",
        report["forced_expected"],
        report["forced_marked"],
        len(missing_forced),
        len(unmarked_forced),
    )

    if duplicate_urls:
        log.warning("В очереди обнаружены повторяющиеся URL: %d", len(duplicate_urls))
    if missing_url_records:
        log.error("В очереди обнаружены некорректные записи: %d", len(missing_url_records))
    if unmarked_forced:
        log.error("Часть принудительных URL присутствует без метки FORCED")
    if missing_forced:
        log.error("Часть принудительных URL отсутствует в очереди")

    if strict and (missing_url_records or missing_forced or unmarked_forced):
        raise RuntimeError(
            "Аудит очереди не пройден: проверьте принудительные адреса и записи"
        )

    return report


def fetch_check_row(connection, url):
    """Прочитать сохранённый результат одного URL из SQLite."""
    row = connection.execute(
        "SELECT status, record_json, error, checked_at FROM checks WHERE url=?",
        (url,),
    ).fetchone()

    if row is None:
        return None

    status, record_json, error, checked_at = row
    try:
        record = json.loads(record_json)
    except (TypeError, ValueError):
        record = {}

    return {
        "status": status,
        "record": record,
        "error": error or "",
        "checked_at": checked_at or "",
    }


def write_forced_audit_report(connection, queue=None):
    """Сформировать поштучный отчёт по каждому встроенному FORCE URL."""
    queue_by_url = {}
    if queue:
        queue_by_url = {
            normalize_url_for_audit(record.get("url")): record
            for record in queue
            if isinstance(record, dict) and record.get("url")
        }

    lines = [
        "ОТЧЁТ ПРИНУДИТЕЛЬНЫХ ПРОВЕРОК",
        "=" * 78,
        f"Дата формирования: {datetime.now().isoformat()}",
        f"Всего адресов в исходном списке: {len(FORCE_CHECK_URLS)}",
        "Статусы: РАБОЧИЙ / НЕКОРРЕКТНЫЙ / ОШИБКА / ЕЩЁ НЕ ПРОВЕРЕН",
        "",
    ]

    counts = defaultdict(int)
    for number, item in enumerate(FORCE_CHECK_URLS, 1):
        url = item.get("url", "")
        result = fetch_check_row(connection, url)
        queue_record = queue_by_url.get(normalize_url_for_audit(url), {})

        if result is None:
            status_label = "ЕЩЁ НЕ ПРОВЕРЕН"
            status = "pending"
            error = ""
            checked_at = ""
        else:
            status = result["status"]
            error = result["error"]
            checked_at = result["checked_at"]
            status_label = {
                "ok": "РАБОЧИЙ",
                "bad": "НЕКОРРЕКТНЫЙ",
                "error": "ОШИБКА — НУЖЕН ПОВТОР",
            }.get(status, f"НЕИЗВЕСТНЫЙ СТАТУС: {status}")

        counts[status] += 1
        lines.extend([
            f"[{number:02d}] {status_label}",
            f"Канал: {item.get('display_name', 'Без названия')}",
            f"Сервер: {item.get('server', classify_url_server(url))}",
            f"Метка в очереди: {queue_record.get('discovery', 'НЕТ В ОЧЕРЕДИ')}",
            f"Время проверки: {checked_at or '—'}",
            f"URL: {url}",
        ])
        if error:
            lines.append(f"Ошибка: {error[:500]}")
        lines.append("")

    lines.extend([
        "ИТОГО",
        "-" * 78,
        f"Рабочих: {counts.get('ok', 0)}",
        f"Некорректных: {counts.get('bad', 0)}",
        f"Сетевых ошибок / повторить: {counts.get('error', 0)}",
        f"Не проверено: {counts.get('pending', 0)}",
    ])

    atomic_write(FILES["forced"], "\n".join(lines) + "\n")
    log.info(
        "Отчёт FORCE_CHECK сохранён: %s | рабочие=%d | ошибки=%d | "
        "некорректные=%d | ожидают=%d",
        FILES["forced"],
        counts.get("ok", 0),
        counts.get("error", 0),
        counts.get("bad", 0),
        counts.get("pending", 0),
    )
    return dict(counts)


def extract_m3u_urls(content):
    """Извлечь URL-строки из M3U, пропуская директивы и пустые строки."""
    urls = []
    for raw_line in str(content or "").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith(("http://", "https://")):
            urls.append(line)
    return urls


def validate_m3u_content(content, expected_urls=None):
    """Проверить структуру M3U и наличие ожидаемых рабочих URL."""
    text_content = str(content or "")
    lines = text_content.splitlines()
    urls = extract_m3u_urls(text_content)
    normalized = [normalize_url_for_audit(url) for url in urls]
    normalized_counts = Counter(normalized)
    duplicates = sorted(url for url, count in normalized_counts.items() if count > 1)
    malformed = []

    if not lines:
        malformed.append("файл пуст")
    elif not lines[0].strip().startswith("#EXTM3U"):
        malformed.append("первая строка не содержит #EXTM3U")

    for index, line in enumerate(lines):
        stripped = line.strip()
        if stripped.startswith("http") and not stripped.startswith(("http://", "https://")):
            malformed.append(f"строка {index + 1}: неизвестная HTTP-схема")
        if stripped.startswith(("http://", "https://")):
            parsed = urlparse(stripped)
            if not parsed.hostname:
                malformed.append(f"строка {index + 1}: отсутствует hostname")

    expected = {
        normalize_url_for_audit(url)
        for url in (expected_urls or [])
        if url
    }
    present = set(normalized)
    missing_expected = sorted(expected - present)

    return {
        "line_count": len(lines),
        "url_count": len(urls),
        "unique_url_count": len(present),
        "duplicate_urls": duplicates,
        "malformed": malformed,
        "missing_expected": missing_expected,
        "valid": not malformed and not duplicates and not missing_expected,
    }


def validate_generated_playlists(found):
    """Проверить промежуточный и финальный плейлисты после записи."""
    expected_urls = [item.get("url", "") for item in found]
    reports = {}

    for key in ("playlist", "working"):
        path = FILES[key]
        if not path.exists():
            reports[key] = {
                "valid": False,
                "error": "файл отсутствует",
            }
            log.error("Проверка результата: файл отсутствует: %s", path)
            continue

        try:
            content = path.read_text(encoding="utf-8")
        except OSError as error:
            reports[key] = {
                "valid": False,
                "error": str(error),
            }
            log.exception("Не удалось прочитать результат %s", path)
            continue

        if key == "playlist":
            report = validate_m3u_content(content, expected_urls)
        else:
            lines = [line.strip() for line in content.splitlines() if line.strip()]
            present = {normalize_url_for_audit(line) for line in lines}
            expected = {normalize_url_for_audit(url) for url in expected_urls if url}
            report = {
                "line_count": len(content.splitlines()),
                "url_count": len(lines),
                "unique_url_count": len(present),
                "duplicate_urls": sorted(
                    line for line, count in Counter(lines).items() if count > 1
                ),
                "malformed": [],
                "missing_expected": sorted(expected - present),
                "valid": expected.issubset(present) and len(lines) == len(present),
            }

        reports[key] = report
        if report.get("valid"):
            log.info(
                "Проверка %s пройдена: URL=%d, уникальных=%d",
                path.name,
                report.get("url_count", 0),
                report.get("unique_url_count", 0),
            )
        else:
            log.error(
                "Проверка %s выявила проблему: дубликаты=%d, отсутствуют=%d",
                path.name,
                len(report.get("duplicate_urls", [])),
                len(report.get("missing_expected", [])),
            )

    return reports


def check_database_integrity(connection):
    """Выполнить штатную проверку целостности SQLite после прохода."""
    integrity_rows = [row[0] for row in connection.execute("PRAGMA integrity_check")]
    foreign_key_rows = list(connection.execute("PRAGMA foreign_key_check"))
    result = {
        "integrity": integrity_rows,
        "foreign_key_errors": len(foreign_key_rows),
        "ok": integrity_rows == ["ok"] and not foreign_key_rows,
    }

    if result["ok"]:
        log.info("SQLite integrity_check: OK")
    else:
        log.error(
            "SQLite integrity_check выявил проблему: %s; foreign_key_errors=%d",
            integrity_rows,
            len(foreign_key_rows),
        )

    return result


def summarize_retryable_errors(connection, limit=100):
    """Собрать сетевые ошибки, которые не должны считаться окончательным отказом."""
    rows = connection.execute(
        """
        SELECT url, record_json, error, checked_at
        FROM checks
        WHERE status='error'
        ORDER BY checked_at DESC
        LIMIT ?
        """,
        (max(1, int(limit)),),
    ).fetchall()

    result = []
    for url, record_json, error, checked_at in rows:
        try:
            record = json.loads(record_json)
        except (TypeError, ValueError):
            record = {}
        result.append({
            "url": url,
            "server": classify_record_server(record) if record else classify_url_server(url),
            "name": make_name(record) if record else "Неизвестный канал",
            "error": error or "",
            "checked_at": checked_at or "",
            "discovery": record.get("discovery", "UNKNOWN"),
        })

    return result


def write_retryable_error_report(connection):
    """Сохранить отдельный перечень ошибок для последующих повторных проверок."""
    items = summarize_retryable_errors(connection, limit=1000000)
    lines = [
        "СЕТЕВЫЕ ОШИБКИ — АДРЕСА ДЛЯ ПОВТОРНОЙ ПРОВЕРКИ",
        "=" * 78,
        f"Всего ошибок: {len(items)}",
        "Ошибка соединения не является доказательством, что поток не существует.",
        "",
    ]

    by_server = defaultdict(int)
    for item in items:
        by_server[item["server"]] += 1
        lines.extend([
            f"Сервер: {item['server']}",
            f"Канал: {item['name']}",
            f"Источник: {item['discovery']}",
            f"Время: {item['checked_at'] or '—'}",
            f"URL: {item['url']}",
            f"Ошибка: {item['error'][:1000]}",
            "",
        ])

    lines.extend([
        "СВОДКА ПО СЕРВЕРАМ",
        "-" * 78,
    ])
    for server in ("SERVER_1", "SERVER_2", "UNKNOWN"):
        lines.append(f"{server}: {by_server.get(server, 0)}")

    path = RESULT_DIR / "finder_retryable_errors.txt"
    atomic_write(path, "\n".join(lines) + "\n")
    log.info("Отчёт повторных проверок сохранён: %s", path)
    return path


def build_run_diagnostics(connection, queue, found, elapsed_seconds):
    """Собрать машинно-читаемую сводку без изменения базы проверки."""
    stats = load_previous_statistics(connection)
    detailed = load_detailed_statistics(connection)
    forced_counts = write_forced_audit_report(connection, queue)
    database_report = check_database_integrity(connection)

    queue_report = audit_queue_integrity(queue, strict=False)
    playlist_report = validate_generated_playlists(found)

    return {
        "generated_at": datetime.now().isoformat(),
        "scan_id": CURRENT_SCAN_ID,
        "elapsed_seconds": round(float(elapsed_seconds), 3),
        "elapsed_human": format_elapsed(elapsed_seconds),
        "queue": queue_report,
        "statistics": stats,
        "servers": detailed,
        "forced": forced_counts,
        "found_count": len(found),
        "database": database_report,
        "playlists": playlist_report,
        "configuration": runtime_configuration_snapshot(),
    }


def write_run_diagnostics(connection, queue, found, elapsed_seconds):
    """Записать JSON-сводку текущего прохода и текстовый отчёт повторов."""
    diagnostics = build_run_diagnostics(
        connection,
        queue,
        found,
        elapsed_seconds,
    )
    diagnostics_path = RESULT_DIR / "finder_run_diagnostics.json"
    atomic_write(
        diagnostics_path,
        json.dumps(diagnostics, ensure_ascii=False, indent=2) + "\n",
    )
    write_retryable_error_report(connection)

    log.info("Диагностика текущего прохода сохранена: %s", diagnostics_path)
    return diagnostics


def verify_forced_results_are_in_found(connection, found):
    """Проверить, что каждый статус ok из FORCED попал в общий набор найденных."""
    found_urls = {
        normalize_url_for_audit(item.get("url"))
        for item in found
        if item.get("url")
    }
    missing = []

    for item in FORCE_CHECK_URLS:
        url = item.get("url", "")
        result = fetch_check_row(connection, url)
        if result and result["status"] == "ok":
            normalized = normalize_url_for_audit(url)
            if normalized not in found_urls:
                missing.append(url)

    if missing:
        log.error(
            "НАЙДЕННЫЕ FORCED URL НЕ ПОПАЛИ В ОБЩИЙ НАБОР: %d",
            len(missing),
        )
    else:
        log.info("Все рабочие принудительные URL присутствуют в общем наборе найденных")

    return missing


def create_local_validation_records():
    """Подготовить небольшие искусственные записи для локальной проверки логики."""
    return [
        {
            "url": "http://193.30.239.250:16065/test-one/index.m3u8",
            "server": "SERVER_1",
            "host": SERVER_1_IP,
            "port": 16065,
            "technical_name": "test-one",
            "display_name": "Тестовый канал один",
            "group": "Локальный тест",
            "discovery": "FORCED",
        },
        {
            "url": "http://217.113.17.129:80/test-two/index.m3u8",
            "server": "SERVER_2",
            "host": SERVER_2_IP,
            "port": 80,
            "technical_name": "test-two",
            "display_name": "Тестовый канал два",
            "group": "Локальный тест",
            "discovery": "EPG",
        },
    ]


def run_local_validation_suite():
    """Проверить чистые функции без сетевых запросов и без изменения базы."""
    sample_records = create_local_validation_records()
    sample_playlist = build_m3u(sample_records)
    playlist_report = validate_m3u_content(
        sample_playlist,
        [item["url"] for item in sample_records],
    )

    assertions = {
        "server_1_classification": (
            classify_record_server(sample_records[0]) == "SERVER_1"
        ),
        "server_2_classification": (
            classify_record_server(sample_records[1]) == "SERVER_2"
        ),
        "forced_marker_preserved": (
            sample_records[0].get("discovery") == "FORCED"
        ),
        "m3u_header_valid": playlist_report["valid"],
        "m3u_contains_both_urls": playlist_report["url_count"] == 2,
        "url_normalization_stable": (
            normalize_url_for_audit(sample_records[0]["url"])
            == normalize_url_for_audit(sample_records[0]["url"])
        ),
    }

    failed = [name for name, passed in assertions.items() if not passed]
    for name, passed in assertions.items():
        if passed:
            log.info("ЛОКАЛЬНЫЙ ТЕСТ: PASS: %s", name)
        else:
            log.error("ЛОКАЛЬНЫЙ ТЕСТ: FAIL: %s", name)

    if failed:
        raise AssertionError(
            "Локальная проверка Finder не пройдена: " + ", ".join(failed)
        )

    log.info(
        "Локальные проверки пройдены: %d/%d; сетевые запросы не выполнялись",
        len(assertions) - len(failed),
        len(assertions),
    )
    return assertions


def log_server_distribution(queue):
    """Вывести распределение кандидатов по серверам и типам обнаружения."""
    server_counts = defaultdict(int)
    discovery_counts = defaultdict(int)
    port_counts = defaultdict(int)

    for record in queue:
        server_counts[classify_record_server(record)] += 1
        discovery_counts[str(record.get("discovery", "UNKNOWN"))] += 1
        port_counts[str(record.get("port") or "без порта")] += 1

    log.info("РАСПРЕДЕЛЕНИЕ ОЧЕРЕДИ ПО СЕРВЕРАМ")
    for server in ("SERVER_1", "SERVER_2", "UNKNOWN"):
        log.info("%s: %d URL", server, server_counts.get(server, 0))

    log.info("РАСПРЕДЕЛЕНИЕ ПО ИСТОЧНИКАМ")
    for source, count in sorted(discovery_counts.items()):
        log.info("%s: %d URL", source, count)

    log.info("РАСПРЕДЕЛЕНИЕ ПО ПОРТАМ")
    for port, count in sorted(port_counts.items()):
        log.info("Порт %s: %d URL", port, count)

    return {
        "servers": dict(server_counts),
        "discovery": dict(discovery_counts),
        "ports": dict(port_counts),
    }


def ensure_forced_records_are_prioritized(queue):
    """Убедиться, что совпавшие с EPG URL сохраняют источник FORCED."""
    expected = {
        normalize_url_for_audit(item.get("url"))
        for item in FORCE_CHECK_URLS
        if item.get("url")
    }
    records = {
        normalize_url_for_audit(record.get("url")): record
        for record in queue
        if isinstance(record, dict) and record.get("url")
    }

    changed = 0
    missing = 0
    for normalized_url in expected:
        record = records.get(normalized_url)
        if record is None:
            missing += 1
            continue
        if record.get("discovery") != "FORCED":
            record["discovery"] = "FORCED"
            changed += 1

    if changed:
        log.warning(
            "Восстановлена метка FORCED для совпавших URL: %d",
            changed,
        )
    if missing:
        log.error("Принудительных URL не найдено при восстановлении меток: %d", missing)

    return {"restored": changed, "missing": missing}


def write_queue_audit_file(queue, audit_report=None):
    """Сохранить список очереди с сервером и источником каждого кандидата."""
    audit_report = audit_report or audit_queue_integrity(queue, strict=False)
    lines = [
        "АУДИТ ОЧЕРЕДИ IPTV FINDER",
        "=" * 78,
        f"Дата: {datetime.now().isoformat()}",
        f"Всего записей: {audit_report['queue_size']}",
        f"Уникальных URL: {audit_report['unique_urls']}",
        f"Принудительных в исходном списке: {audit_report['forced_expected']}",
        f"Принудительных с меткой: {audit_report['forced_marked']}",
        "",
    ]

    for index, record in enumerate(queue, 1):
        lines.append(
            f"{index:06d} | {classify_record_server(record)} | "
            f"{record.get('discovery', 'UNKNOWN')} | "
            f"{make_name(record)} | {record.get('url', '')}"
        )

    path = RESULT_DIR / "finder_queue_audit.txt"
    atomic_write(path, "\n".join(lines) + "\n")
    log.info("Полный аудит очереди сохранён: %s", path)
    return path


def write_server_statistics_report(connection):
    """Сохранить отдельную подробную статистику для каждого узла."""
    detailed = load_detailed_statistics(connection)
    lines = [
        "СТАТИСТИКА ПРОВЕРКИ ПО УЗЛАМ",
        "=" * 78,
        f"Дата: {datetime.now().isoformat()}",
        "",
    ]

    for server in ("SERVER_1", "SERVER_2", "FORCED"):
        item = detailed[server]
        lines.extend([
            server,
            "-" * 60,
            f"Всего получило результат: {item['checked']}",
            f"Рабочих: {item['ok']}",
            f"Некорректных: {item['bad']}",
            f"Сетевых ошибок: {item['errors']}",
            "",
        ])

    path = RESULT_DIR / "finder_server_statistics.txt"
    atomic_write(path, "\n".join(lines) + "\n")
    return path


def count_lines_on_disk(path):
    """Подсчитать строки файла потоковым чтением без загрузки в память."""
    path = Path(path)
    if not path.exists():
        return 0

    count = 0
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            count += chunk.count(b"\n")

    if path.stat().st_size:
        with path.open("rb") as source:
            source.seek(-1, os.SEEK_END)
            if source.read(1) != b"\n":
                count += 1
    return count


def write_completion_manifest(queue, found, elapsed_seconds):
    """Создать manifest файлов и счётчиков, пригодный для CI-артефакта."""
    manifest = {
        "created_at": datetime.now().isoformat(),
        "scan_id": CURRENT_SCAN_ID,
        "queue_count": len(queue),
        "found_count": len(found),
        "elapsed_seconds": round(float(elapsed_seconds), 3),
        "files": {},
    }

    for key, path in FILES.items():
        if path.exists() and path.is_file():
            manifest["files"][key] = {
                "path": str(path),
                "size_bytes": path.stat().st_size,
                "line_count": count_lines_on_disk(path),
            }

    manifest_path = RESULT_DIR / "finder_completion_manifest.json"
    atomic_write(
        manifest_path,
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
    )
    log.info("Manifest результатов сохранён: %s", manifest_path)
    return manifest_path


def verify_result_directory_writable():
    """Проверить возможность атомарной записи в каталог результатов."""
    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    probe = RESULT_DIR / ".finder_write_test.tmp"

    try:
        atomic_write(probe, "finder-write-test\n")
        valid = probe.read_text(encoding="utf-8").strip() == "finder-write-test"
        probe.unlink(missing_ok=True)
    except OSError as error:
        log.exception("Каталог результатов недоступен для записи: %s", RESULT_DIR)
        raise RuntimeError(
            f"Невозможно записывать результаты в {RESULT_DIR}: {error}"
        ) from error

    if not valid:
        raise RuntimeError("Контрольная запись в каталог результатов не прошла")

    return True


def log_final_audit_summary(queue, found, connection, elapsed_seconds):
    """Вывести единый итог расширенного аудита в лог выполнения."""
    stats = load_previous_statistics(connection)
    detailed = load_detailed_statistics(connection)
    forced = write_forced_audit_report(connection, queue)
    forced_missing_from_found = verify_forced_results_are_in_found(connection, found)

    log.info("=" * 78)
    log.info("ИТОГ РАСШИРЕННОГО АУДИТА")
    log.info("Очередь: %d URL", len(queue))
    log.info("Рабочие потоки: %d", len(found))
    log.info("Проверено с результатом: %d", stats["checked"])
    log.info("Ошибок для повтора: %d", stats["errors"])
    log.info("Некорректных ответов: %d", stats["bad"])
    log.info("Сервер 1: %s", detailed["SERVER_1"])
    log.info("Сервер 2: %s", detailed["SERVER_2"])
    for _name in detailed:
        if _name not in ("SERVER_1", "SERVER_2", "FORCED"):
            log.info("%s: %s", _name, detailed[_name])
    log.info("Принудительные адреса: %s", forced)
    log.info("Рабочих FORCED не попало в found: %d", len(forced_missing_from_found))
    log.info("Полное время прохода: %s", format_elapsed(elapsed_seconds))
    log.info("=" * 78)

    return {
        "statistics": stats,
        "servers": detailed,
        "forced": forced,
        "forced_missing_from_found": forced_missing_from_found,
    }


# ============================================================================
# КОНЕЦ ДОПОЛНИТЕЛЬНОГО КОНТРОЛЬНОГО СЛОЯ
# ============================================================================


# ============================================================================
# РАСШИРЕННЫЙ ЛОКАЛЬНЫЙ QA-КОМПЛЕКС
# ============================================================================
# Все тесты этого раздела работают только с искусственными записями,
# in-memory SQLite и временными файлами. HTTP-клиент здесь не вызывается.
def _qa_assert(name, condition, details=""):
    """Единый формат результата локальной проверки."""
    if condition:
        log.info("QA PASS | %s", name)
        return True
    log.error("QA FAIL | %s | %s", name, details)
    return False
def _qa_forced_fixture():
    """Построить тестовую очередь из полного встроенного списка FORCE URL."""
    records = []
    for index, item in enumerate(FORCE_CHECK_URLS, 1):
        url = str(item.get("url", "")).strip()
        if not url:
            continue
        parsed = urlparse(url)
        records.append({
            "url": url,
            "server": item.get("server") or classify_url_server(url),
            "host": parsed.hostname or "",
            "port": parsed.port,
            "technical_name": item.get("technical_name", f"forced-{index}"),
            "display_name": item.get("display_name", f"FORCED {index}"),
            "group": item.get("group", "Локальная QA-проверка"),
            "discovery": "FORCED",
        })
    return records
def _qa_sqlite_fixture():
    """Создать изолированную SQLite-схему, идентичную рабочей таблице checks."""
    connection = sqlite3.connect(":memory:")
    connection.execute("""
        CREATE TABLE checks (
            url TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            record_json TEXT NOT NULL,
            error TEXT,
            checked_at TEXT
        )
    """)
    connection.execute("CREATE INDEX idx_checks_status ON checks(status)")
    return connection
def _qa_test_forced_queue():
    """Проверить присутствие и уникальность всех принудительных URL."""
    fixture = _qa_forced_fixture()
    report = audit_queue_integrity(fixture, strict=False)
    expected = len({normalize_url_for_audit(x.get("url"))
                    for x in FORCE_CHECK_URLS if x.get("url")})
    return (
        len(fixture) == expected
        and report["forced_expected"] == expected
        and not report["forced_missing"]
        and not report["forced_unmarked"]
        and not report["duplicate_urls"]
    )
def _qa_test_forced_marker_recovery():
    """Проверить восстановление FORCED при совпадении с другой записью."""
    fixture = _qa_forced_fixture()
    if not fixture:
        return not FORCE_CHECK_URLS
    fixture[0]["discovery"] = "EPG"
    result = ensure_forced_records_are_prioritized(fixture)
    first_url = normalize_url_for_audit(fixture[0]["url"])
    expected = {
        normalize_url_for_audit(item.get("url"))
        for item in FORCE_CHECK_URLS if item.get("url")
    }
    restored = next((record for record in fixture
                     if normalize_url_for_audit(record["url"]) == first_url), None)
    return (
        first_url in expected
        and restored is not None
        and restored.get("discovery") == "FORCED"
        and result["missing"] == 0
    )
def _qa_test_url_normalization():
    """Проверить нормализацию схемы, регистра hostname и стандартного порта."""
    pairs = [
        ("HTTP://EXAMPLE.COM:80/live/index.m3u8",
         "http://example.com/live/index.m3u8"),
        ("HTTPS://EXAMPLE.COM:443/live/index.m3u8",
         "https://example.com/live/index.m3u8"),
        ("http://example.com:8080/live/index.m3u8",
         "http://example.com:8080/live/index.m3u8"),
    ]
    return all(normalize_url_for_audit(left) == right
               for left, right in pairs)

def _qa_test_playlist_validation():
    """Проверить корректный M3U, отсутствие URL и обнаружение дубликатов."""
    sample = create_local_validation_records()
    valid_content = build_m3u(sample)
    valid_report = validate_m3u_content(
        valid_content, [record["url"] for record in sample]
    )
    duplicate_content = "\n".join([
        "#EXTM3U",
        "#EXTINF:-1,One",
        sample[0]["url"],
        "#EXTINF:-1,One duplicate",
        sample[0]["url"],
    ])
    duplicate_report = validate_m3u_content(duplicate_content)
    bad_header_report = validate_m3u_content("#EXTINF:-1,No header\\nhttp://x/y")
    return (
        valid_report["valid"]
        and valid_report["url_count"] == len(sample)
        and bool(duplicate_report["duplicate_urls"])
        and not duplicate_report["valid"]
        and not bad_header_report["valid"]
    )


def _qa_test_database_accounting():
    """Проверить подсчёт ok/bad/error отдельно для серверов и FORCED."""
    connection = _qa_sqlite_fixture()
    records = [
        ("http://" + SERVER_1_IP + ":16060/a.m3u8", "SERVER_1", "FORCED", "ok"),
        ("http://" + SERVER_1_IP + ":16060/b.m3u8", "SERVER_1", "EPG", "error"),
        ("http://" + SERVER_2_IP + ":80/c.m3u8", "SERVER_2", "FORCED", "bad"),
    ]
    try:
        for url, server, discovery, status in records:
            item = {
                "url": url,
                "server": server,
                "discovery": discovery,
                "display_name": "QA channel",
            }
            connection.execute(
                "INSERT INTO checks VALUES (?, ?, ?, ?, ?)",
                (url, status, json.dumps(item),
                 "simulated timeout" if status == "error" else "", "qa"),
            )
        connection.commit()
        stats = load_detailed_statistics(connection)
        return (
            stats["SERVER_1"]["checked"] == 2
            and stats["SERVER_1"]["ok"] == 1
            and stats["SERVER_1"]["errors"] == 1
            and stats["SERVER_2"]["bad"] == 1
            and stats["FORCED"]["checked"] == 2
            and stats["FORCED"]["ok"] == 1
            and stats["FORCED"]["bad"] == 1
        )
    finally:
        connection.close()


def _qa_test_retryable_errors():
    """Убедиться, что сетевой error остаётся отдельной повторяемой категорией."""
    connection = _qa_sqlite_fixture()
    url = f"http://{SERVER_1_IP}:16060/retry/index.m3u8"
    item = {
        "url": url,
        "server": "SERVER_1",
        "discovery": "FORCED",
        "display_name": "Retry QA",
    }
    try:
        connection.execute(
            "INSERT INTO checks VALUES (?, ?, ?, ?, ?)",
            (url, "error", json.dumps(item), "simulated timeout", "qa"),
        )
        connection.commit()
        result = fetch_check_row(connection, url)
        retry_items = summarize_retryable_errors(connection)
        completed = load_completed_urls(connection)
        return (
            result is not None
            and result["status"] == "error"
            and len(retry_items) == 1
            and retry_items[0]["discovery"] == "FORCED"
            and url not in completed
        )
    finally:
        connection.close()


def run_extended_local_validation_suite():
    """Выполнить расширенные локальные тесты без единого HTTP-запроса."""
    tests = [
        ("all_forced_urls_are_in_fixture", _qa_test_forced_queue),
        ("forced_marker_recovery", _qa_test_forced_marker_recovery),
        ("url_normalization", _qa_test_url_normalization),
        ("playlist_validation_edge_cases", _qa_test_playlist_validation),
        ("sqlite_server_and_forced_accounting", _qa_test_database_accounting),
        ("retryable_error_is_not_completed", _qa_test_retryable_errors),
    ]
    results = {}
    failures = []

    for name, test_function in tests:
        try:
            passed = bool(test_function())
        except Exception as error:
            passed = False
            log.exception("QA EXCEPTION | %s", name)
            results[name] = {"passed": False, "error": repr(error)}
        else:
            results[name] = {"passed": passed}

        _qa_assert(name, passed)
        if not passed:
            failures.append(name)

    summary = {
        "total": len(tests),
        "passed": len(tests) - len(failures),
        "failed": len(failures),
        "failures": failures,
        "tests": results,
        "network_requests": 0,
        "generated_at": datetime.now().isoformat(),
    }
    log.info(
        "РАСШИРЕННЫЙ QA: %d/%d пройдено; ошибок=%d; HTTP-запросов=0",
        summary["passed"], summary["total"], summary["failed"],
    )
    if failures:
        raise AssertionError(
            "Расширенный локальный QA не пройден: " + ", ".join(failures)
        )
    return summary

# ============================================================================
# КОНЕЦ РАСШИРЕННОГО ЛОКАЛЬНОГО QA-КОМПЛЕКСА
# ============================================================================

def main():
    started = time.time()
    validate_runtime_configuration()
    verify_result_directory_writable()
    run_local_validation_suite()
    run_extended_local_validation_suite()

    log.info("")
    log.info("=" * 75)
    log.info(
        "IPTV FINDER — MULTISERVER + ПОЛНАЯ ПРОГРАММА ПЕРЕДАЧ + КОНТРОЛЬНЫЕ ТОЧКИ"
    )
    log.info("=" * 75)
    log.info("Каталог результатов: %s", RESULT_DIR)
    log.info("SQLite checkpoint: %s", DATABASE_FILE)
    log.info("Использование списка восстановления включено: %s", USE_RECOVERY_SEED)
    if RECOVERY_SEED_FILE is not None:
        log.info("Путь к списку восстановления: %s", RECOVERY_SEED_FILE)

    connection = open_database()

    try:

        # Этап 1. Загрузка полного EPG.

        all_epg = load_epg()

        if not all_epg:
            log.warning(
                "EPG не загружен. "
                "Поиск продолжится без EPG-кандидатов."
            )

        russian_epg = filter_russian_epg(all_epg)

        # Этап 2. Очередь.

        queue = build_queue(all_epg)
        queue = merge_recovery_seed(queue)

        if not queue:
            raise RuntimeError("Очередь проверки пуста: нет ни обычных, ни recovery-кандидатов.")

        # Этап 2а. Архивируем прежние находки и подготавливаем новый проход.
        # Исторические URL не исключаются из очереди: каждый проверяется заново.
        prepare_fresh_scan(connection, queue)
        queue = merge_history_urls_into_queue(queue)

        # Дополнительный контроль: совпавшие адреса обязаны сохранить FORCED.
        ensure_forced_records_are_prioritized(queue)
        queue_audit = audit_queue_integrity(queue, strict=True)
        log_server_distribution(queue)
        write_queue_audit_file(queue, queue_audit)

        # Этап 3. Сканирование.

        found = scan_queue(
            queue,
            connection
        )

        # Поштучный отчёт по всем принудительным адресам после общего пула.
        write_forced_audit_report(connection, queue)
        verify_forced_results_are_in_found(connection, found)

        completed_after_scan = load_completed_urls(connection).intersection(
            {item["url"] for item in queue}
        )
        scan_complete_for_comparison = (
            not STOP_REQUESTED and len(completed_after_scan) >= len(queue)
        )
        write_history_comparison(
            connection, found, scan_complete_for_comparison
        )

        # Этап 4. EPG-сопоставление.

        matches, ambiguous = match_epg(
            found,
            all_epg
        )

        # Этап 5. Проверка завершённости.

        completed_urls = load_completed_urls(connection)

        queue_urls = {
            item["url"]
            for item in queue
        }

        completed_current = completed_urls.intersection(
            queue_urls
        )

        scan_complete = (
            not STOP_REQUESTED
            and len(completed_current) >= len(queue)
        )

        # Этап 6. Отчёты и плейлисты.

        save_results(
            found,
            matches,
            ambiguous,
            all_epg,
            russian_epg,
            connection,
            scan_complete
        )

        # Контроль готовых файлов, SQLite, ошибок для повтора и статистики узлов.
        validate_generated_playlists(found)
        write_server_statistics_report(connection)
        write_run_diagnostics(
            connection,
            queue,
            found,
            time.time() - started,
        )
        log_final_audit_summary(
            queue,
            found,
            connection,
            time.time() - started,
        )
        write_completion_manifest(
            queue,
            found,
            time.time() - started,
        )

        stats = load_previous_statistics(connection)
        detailed = load_detailed_statistics(connection)

        elapsed = time.time() - started

        log.info("")
        log.info("=" * 75)
        log.info("ИТОГОВАЯ СТАТИСТИКА")
        log.info("=" * 75)

        log.info("Кандидатов в очереди: %d", len(queue))
        log.info("Проверено URL: %d", stats["checked"])
        log.info("Рабочих потоков: %d", len(found))
        log.info("Всего каналов EPG: %d", len(all_epg))
        log.info("Русскоязычных каналов EPG: %d", len(russian_epg))
        log.info("Совпадений EPG: %d", len(matches))
        log.info("Неоднозначных совпадений: %d", len(ambiguous))
        log.info("Ошибок: %d", stats["errors"])
        log.info("Некорректных: %d", stats["bad"])
        log.info(
            "СЕРВЕР 1 | проверено=%d | рабочих=%d | ошибок=%d | некорректных=%d",
            detailed["SERVER_1"]["checked"], detailed["SERVER_1"]["ok"],
            detailed["SERVER_1"]["errors"], detailed["SERVER_1"]["bad"]
        )
        log.info(
            "СЕРВЕР 2 | проверено=%d | рабочих=%d | ошибок=%d | некорректных=%d",
            detailed["SERVER_2"]["checked"], detailed["SERVER_2"]["ok"],
            detailed["SERVER_2"]["errors"], detailed["SERVER_2"]["bad"]
        )
        log.info(
            "FORCED | проверено=%d/%d | рабочих=%d | ошибок=%d | некорректных=%d",
            detailed["FORCED"]["checked"], len(FORCE_CHECK_URLS),
            detailed["FORCED"]["ok"], detailed["FORCED"]["errors"],
            detailed["FORCED"]["bad"]
        )
        log.info("Время этого запуска: %s (%0.1f сек.)", format_elapsed(elapsed), elapsed)
        log.info("Исторический словарь: %s", HISTORY_JSON_FILE)
        log.info("Сравнение с историей: %s", HISTORY_COMPARISON_FILE)

        if STOP_REQUESTED:

            log.warning(
                "Поиск приостановлен. "
                "Можно продолжить следующим запуском."
            )

        elif scan_complete:

            log.info("ВСЯ ОЧЕРЕДЬ ПРОВЕРЕНА.")

        else:

            log.warning("Очередь проверена не полностью.")

        log.info("Результаты: %s", RESULT_DIR)
        log.info("=" * 75)

    finally:

        connection.commit()
        connection.close()

    publish_to_github()


# ============================================================================
# ЗАПУСК
# ============================================================================

if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:

        log.warning(
            "Работа остановлена пользователем. "
            "Последние сохранённые результаты находятся в Finder_result."
        )

    except Exception:

        log.exception(
            "Критическая ошибка. "
            "Проверьте файл контрольной базы Finder_result/finder_checkpoint.sqlite3."
        )
        sys.exit(1)
