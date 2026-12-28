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

from pathlib import Path
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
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

TIMEOUT = 12
MAX_WORKERS = 24
REQUEST_DELAY = 0.05

BATCH_SIZE = 250
CHECKPOINT_INTERVAL = 1000

RETRY_PREVIOUS_ERRORS = env_flag("FINDER_RETRY_PREVIOUS_ERRORS", True)
RESET_CHECKPOINT = env_flag("FINDER_RESET_CHECKPOINT", False)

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

FORCE_CHECK_URLS = [
    {
        "url": (
            "http://193.30.239.250:16065/"
            "streams/media/hollywood_720x576/index.m3u8"
        ),
        "server": "SERVER_1",
        "technical_name": "hollywood_720x576",
        "display_name": "Голливуд",
        "group": "Кино и Развлечения",
        "discovery": "FORCED",
    },
]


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


def get_session():
    if not hasattr(thread_local, "session"):

        session = requests.Session()
        session.headers.update(HEADERS)

        adapter = HTTPAdapter(
            pool_connections=24,
            pool_maxsize=24,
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
    if RESET_CHECKPOINT and DATABASE_FILE.exists():
        for suffix in ("", "-wal", "-shm"):
            target = Path(str(DATABASE_FILE) + suffix)

            if target.exists():
                target.unlink()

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
    "FORCED": 4,
}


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

    for server in ("SERVER_1", "SERVER_2"):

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

        if host not in {SERVER_1_IP.lower(), SERVER_2_IP.lower()}:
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

        if host == SERVER_1_IP.lower():
            server = "SERVER_1"
            port = parsed.port
            group = PORT_MAP.get(port, {}).get("title", "Восстановленные адреса")
        else:
            server = "SERVER_2"
            port = parsed.port or 80
            group = "Каналы второго узла"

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
    try:

        response = get_session().get(
            record["url"],
            timeout=TIMEOUT,
            allow_redirects=True
        )

        try:
            valid = is_valid_m3u8(response)
        finally:
            response.close()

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
        "#PLAYLIST:Общий плейлист двух серверов",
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

    return " | ".join(lines) + "\n"


# ============================================================================
# ПРОМЕЖУТОЧНОЕ СОХРАНЕНИЕ
# ============================================================================

def save_intermediate_results(
    found,
    connection,
    total_candidates,
    scan_complete=False,
    completed_current=None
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
        f"Некорректных ответов: {stats['bad']}",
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
        "рабочих потоков: %d | проверено: %d",
        len(found),
        stats["checked"]
    )


# ============================================================================
# МОНИТОРИНГ С ВОЗОБНОВЛЕНИЕМ
# ============================================================================

def scan_queue(queue, connection):
    global STOP_REQUESTED

    total = len(queue)

    queue_urls = {
        record["url"]
        for record in queue
    }

    completed_urls = load_completed_urls(connection)

    completed_current = completed_urls.intersection(
        queue_urls
    )

    found = load_found_from_database(connection)

    log.info("=" * 70)
    log.info("ВОЗОБНОВЛЯЕМЫЙ МОНИТОРИНГ")
    log.info("Всего URL: %d", total)
    log.info("Потоков: %d", MAX_WORKERS)
    log.info("Размер партии: %d", BATCH_SIZE)
    log.info(
        "Уже завершено в текущей очереди: %d",
        len(completed_current)
    )
    log.info("Ранее найдено рабочих потоков: %d", len(found))

    pending = [
        record for record in queue
        if record["url"] not in completed_current
    ]

    log.info(
        "Осталось проверить в этом запуске: %d",
        len(pending)
    )

    if not pending:

        log.info("Все адреса уже проверены.")

        save_intermediate_results(
            found,
            connection,
            total,
            scan_complete=True,
            completed_current=total
        )

        return found

    started = time.time()
    processed_this_run = 0

    executor = ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    )

    try:

        for offset in range(0, len(pending), BATCH_SIZE):

            if STOP_REQUESTED:
                break

            batch = pending[
                offset:offset + BATCH_SIZE
            ]

            futures = {
                executor.submit(check_url, record): record
                for record in batch
            }

            batch_results = []

            for future in as_completed(futures):

                try:
                    record, status, error = future.result()

                except Exception as exception:
                    record = futures[future]
                    status = "error"
                    error = repr(exception)

                batch_results.append(
                    (record, status, error)
                )

            # Сначала SQLite, затем файлы.
            save_batch_to_database(
                connection,
                batch_results
            )

            processed_this_run += len(batch_results)

            # Сетевые ошибки остаются незавершёнными: они будут повторены
            # при следующем запуске, поэтому не уменьшают счётчик остатка.
            completed_current.update(
                record["url"]
                for record, status, _ in batch_results
                if status in ("ok", "bad")
            )

            for record, status, error in batch_results:

                if status == "ok":

                    log.info(
                        "[FOUND] [%s] [%s] %s | %s",
                        record["discovery"],
                        record["server"],
                        record["display_name"],
                        record["url"]
                    )

            found = load_found_from_database(connection)

            save_intermediate_results(
                found,
                connection,
                total,
                scan_complete=False,
                completed_current=len(completed_current)
            )

            stats = load_previous_statistics(connection)

            done = len(completed_current)
            remaining = max(0, total - done)

            elapsed = time.time() - started

            speed = (
                processed_this_run / elapsed
                if elapsed > 0 else 0
            )

            log.info(
                "Прогресс: %d/%d | найдено: %d | "
                "ошибок: %d | некорректных: %d | "
                "осталось: %d | скорость: %.1f URL/с",
                done,
                total,
                stats["ok"],
                stats["errors"],
                stats["bad"],
                remaining,
                speed
            )

            if (
                CHECKPOINT_INTERVAL > 0
                and done > 0
                and done % CHECKPOINT_INTERVAL < len(batch_results)
            ):
                log.info(
                    "Контрольная точка: %d URL",
                    done
                )

            if STOP_REQUESTED:
                break

    finally:

        executor.shutdown(
            wait=True,
            cancel_futures=True
        )

        connection.commit()

    found = load_found_from_database(connection)

    stats = load_previous_statistics(connection)

    scan_complete = (
        not STOP_REQUESTED
        and len(completed_current) >= total
    )

    save_intermediate_results(
        found,
        connection,
        total,
        scan_complete=scan_complete,
        completed_current=len(completed_current)
    )

    log.info("=" * 70)

    if STOP_REQUESTED:
        log.warning("МОНИТОРИНГ ПРИОСТАНОВЛЕН.")
        log.warning(
            "Checkpoint сохранён. Продолжение — следующим запуском."
        )

    elif scan_complete:
        log.info("МОНИТОРИНГ ЗАВЕРШЁН.")

    else:
        log.warning("МОНИТОРИНГ НЕ ЗАВЕРШЁН.")

    log.info("Проверено: %d", stats["checked"])
    log.info("Найдено: %d", len(found))
    log.info("Ошибок: %d", stats["errors"])
    log.info("Некорректных: %d", stats["bad"])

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

def main():
    started = time.time()

    log.info("")
    log.info("=" * 75)
    log.info(
        "IPTV FINDER — ДВА СЕРВЕРА + ПОЛНАЯ ПРОГРАММА ПЕРЕДАЧ + КОНТРОЛЬНЫЕ ТОЧКИ"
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

        # Этап 3. Сканирование.

        found = scan_queue(
            queue,
            connection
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

        stats = load_previous_statistics(connection)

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
        log.info("Время этого запуска: %.1f сек.", elapsed)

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