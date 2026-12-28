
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

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
from datetime import datetime
from difflib import SequenceMatcher
from urllib.parse import urlparse


# ============================================================================
# НАСТРОЙКИ
# ============================================================================

EPG_URL = "http://epg.one/epg2.xml.gz"

SERVER_1_IP = "193.30.239.250"
SERVER_2_IP = "217.113.17.129"

TIMEOUT = 12
MAX_WORKERS = 4
REQUEST_DELAY = 0.05

# Сколько заданий одновременно передавать исполнителю.
# Не создаём сотни тысяч Future сразу.
BATCH_SIZE = 250

# Период сохранения результатов.
CHECKPOINT_INTERVAL = 1000

# SQLite-файл с результатами и состоянием поиска.
DATABASE_FILE = "finder_checkpoint.sqlite3"

# Повторно проверять адреса, завершившиеся сетевой ошибкой.
RETRY_PREVIOUS_ERRORS = True

# Не удалять существующую базу при запуске.
RESET_CHECKPOINT = False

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

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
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
# ПРИНУДИТЕЛЬНАЯ ПРОВЕРКА
# ============================================================================

FORCE_CHECK_URLS = [
    {
        "url": (
            "http://193.30.239.250:16065/"
            "streams/media/hollywood_720x576/index.m3u8"
        ),
        "server": "SERVER_1",
        "technical_name": "hollywood_720x576",
        "display_name": "Hollywood",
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
# ЛОГИРОВАНИЕ
# ============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            "finder.log",
            encoding="utf-8",
            mode="a"
        )
    ]
)

log = logging.getLogger("finder")


# ============================================================================
# ОСТАНОВКА ПО СИГНАЛУ
# ============================================================================

STOP_REQUESTED = False


def request_stop(signum, frame):
    global STOP_REQUESTED

    STOP_REQUESTED = True

    log.warning(
        "Получен сигнал остановки. "
        "Завершаем текущую партию и сохраняем checkpoint."
    )


signal.signal(signal.SIGINT, request_stop)

if hasattr(signal, "SIGTERM"):
    signal.signal(signal.SIGTERM, request_stop)


# ============================================================================
# HTTP SESSION
# ============================================================================

thread_local = threading.local()


def get_session():

    if not hasattr(thread_local, "session"):

        session = requests.Session()
        session.headers.update(HEADERS)

        adapter = HTTPAdapter(
            pool_connections=4,
            pool_maxsize=4,
            max_retries=Retry(
                total=1,
                connect=1,
                read=0,
                status=1,
                backoff_factor=0.25,
                status_forcelist=[
                    429, 500, 502, 503, 504
                ],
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

    if RESET_CHECKPOINT and os.path.exists(DATABASE_FILE):

        os.remove(DATABASE_FILE)

    connection = sqlite3.connect(
        DATABASE_FILE,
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

    log.info(
        "SQLite checkpoint: %s",
        DATABASE_FILE
    )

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

    return {
        row[0]
        for row in connection.execute(query)
    }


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
        result["ok"]
        + result["bad"]
        + result["errors"]
    )

    return result


def load_found_from_database(connection):

    found = []

    for row in connection.execute(
        "SELECT record_json FROM checks WHERE status='ok'"
    ):

        try:
            found.append(json.loads(row[0]))

        except Exception:
            log.warning("Не удалось прочитать запись из checkpoint.")

    unique = {}

    for item in found:
        unique[item["url"]] = item

    return list(unique.values())


def save_batch_to_database(connection, results):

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
                json.dumps(
                    record,
                    ensure_ascii=False
                ),
                error,
                datetime.now().isoformat()
            )
            for record, status, error in results
        ]
    )

    connection.commit()


# ============================================================================
# НОРМАЛИЗАЦИЯ
# ============================================================================

def normalize_name(value):

    value = unicodedata.normalize(
        "NFKC",
        value or ""
    )

    value = value.lower().strip()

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
        for char in value.lower()
    )


def make_aliases(name):

    aliases = set()

    normalized = normalize_name(name)

    if not normalized:
        return aliases

    latin = normalize_name(
        transliterate(normalized)
    )

    for value in (normalized, latin):

        if not value:
            continue

        aliases.add(value)
        aliases.add(value.replace(" ", ""))
        aliases.add(value.replace(" ", "-"))
        aliases.add(value.replace(" ", "_"))

    return aliases


def make_slug_candidates(name):

    normalized = normalize_name(name)

    if not normalized:
        return []

    latin = normalize_name(
        transliterate(normalized)
    )

    result = []

    for value in (normalized, latin):

        if not value:
            continue

        candidates = [
            re.sub(r"[^a-z0-9]+", "", value),
            re.sub(r"[^a-z0-9]+", "-", value).strip("-"),
            re.sub(r"[^a-z0-9]+", "_", value).strip("_"),
        ]

        for candidate in candidates:

            if (
                MIN_SLUG_LENGTH <= len(candidate)
                <= MAX_SLUG_LENGTH
                and candidate not in result
            ):
                result.append(candidate)

    return result[:EPG_MAX_SLUGS_PER_CHANNEL]


# ============================================================================
# ИЗВЕСТНЫЕ АЛИАСЫ
# ============================================================================

KNOWN_ALIASES = set()

for port_data in PORT_MAP.values():

    for channel_name in port_data["channels"]:
        KNOWN_ALIASES.update(
            make_aliases(channel_name)
        )

for _, display_name, _ in SERVER_2_CHANNELS:

    KNOWN_ALIASES.update(
        make_aliases(display_name)
    )


# ============================================================================
# ЗАГРУЗКА EPG
# ============================================================================

def load_epg():

    log.info("=" * 70)
    log.info("ЗАГРУЗКА ПОЛНОГО EPG")
    log.info("Источник: %s", EPG_URL)

    channels = {}

    try:

        response = requests.get(
            EPG_URL,
            headers=HEADERS,
            timeout=TIMEOUT
        )

        response.raise_for_status()

        content = response.content

        if content[:2] == b"\x1f\x8b":
            content = gzip.decompress(content)

        context = ET.iterparse(
            io.BytesIO(content),
            events=("end",)
        )

        for event, element in context:

            tag = element.tag.split("}")[-1]

            if tag == "channel":

                channel_id = element.attrib.get(
                    "id",
                    ""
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

                            lang = (
                                child.attrib.get("lang")
                                or child.attrib.get(
                                    "{http://www.w3.org/XML/1998/namespace}lang"
                                )
                                or ""
                            )

                            languages.append(lang.lower())

                    elif child_tag == "icon":

                        logo = child.attrib.get(
                            "src",
                            ""
                        ).strip()

                if channel_id and names:

                    names = list(dict.fromkeys(names))

                    aliases = set()

                    for name in names:
                        aliases.update(
                            make_aliases(name)
                        )

                    channels[channel_id] = {
                        "id": channel_id,
                        "names": names,
                        "languages": languages,
                        "aliases": aliases,
                        "logo": logo,
                    }

                element.clear()

            elif tag == "programme":

                element.clear()

        log.info(
            "Всего записей EPG: %d",
            len(channels)
        )

        return channels

    except Exception as error:

        log.error(
            "Ошибка загрузки EPG: %s",
            error
        )

        return {}


# ============================================================================
# РУССКОЯЗЫЧНЫЕ EPG
# ============================================================================

def is_russian_channel(channel):

    for language in channel["languages"]:

        if language in ("ru", "ru-ru", "rus"):
            return True

        if language.startswith("ru-"):
            return True

    for name in channel["names"]:

        if re.search(r"[а-яё]", name.lower()):
            return True

    if channel["aliases"].intersection(KNOWN_ALIASES):
        return True

    return False


def filter_russian_epg(all_channels):

    result = {}

    for channel_id, channel in all_channels.items():

        if is_russian_channel(channel):
            result[channel_id] = channel

    log.info(
        "Русскоязычных EPG-записей: %d",
        len(result)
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

    def add_record(record):

        url = record["url"]

        old_record = records.get(url)

        if old_record is None:
            records[url] = record
            return

        old_priority = DISCOVERY_PRIORITY.get(
            old_record["discovery"],
            0
        )

        new_priority = DISCOVERY_PRIORITY.get(
            record["discovery"],
            0
        )

        if new_priority > old_priority:
            records[url] = record

    log.info("=" * 70)
    log.info("ПОСТРОЕНИЕ ОЧЕРЕДИ ПОИСКА")

    # 1. Первый сервер.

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

    # 2. Второй сервер.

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

    # 3. Принудительные адреса.

    log.info("ДОБАВЛЕНИЕ ПРИНУДИТЕЛЬНЫХ ПРОВЕРОК")

    for item in FORCE_CHECK_URLS:

        parsed = urlparse(item["url"])

        forced_record = {
            "url": item["url"],
            "server": item["server"],
            "host": parsed.hostname or "",
            "port": parsed.port,
            "technical_name": item["technical_name"],
            "display_name": item["display_name"],
            "group": item["group"],
            "discovery": "FORCED",
        }

        add_record(forced_record)

        log.info(
            "[FORCED] %s | %s",
            item["display_name"],
            item["url"]
        )

    # 4. Полный EPG.

    if SEARCH_ALL_EPG:

        log.info(
            "Дополнительный поиск по всему EPG: %d записей",
            len(epg_channels)
        )

        for channel_id, channel in epg_channels.items():

            for display_name in channel["names"]:

                slugs = make_slug_candidates(
                    display_name
                )

                for slug in slugs:

                    if EPG_SEARCH_SERVER_1:

                        for port, data in PORT_MAP.items():

                            for resolution in RESOLUTIONS:

                                url = (
                                    f"http://{SERVER_1_IP}:{port}"
                                    f"/streams/media/"
                                    f"{slug}{resolution}/index.m3u8"
                                )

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

                    if EPG_SEARCH_SERVER_2:

                        url = (
                            f"http://{SERVER_2_IP}:80/"
                            f"{slug}/index.m3u8"
                        )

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

    log.info("=" * 70)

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

    return any(
        marker in content
        for marker in markers
    )


# ============================================================================
# ПРОВЕРКА ОДНОГО URL
# ============================================================================
# Возвращает запись и статус. SQLite изменяет только главный поток.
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
# МОНИТОРИНГ С ВОЗОБНОВЛЕНИЕМ
# ============================================================================

def scan_queue(queue, connection):

    global STOP_REQUESTED

    total = len(queue)

    completed_urls = load_completed_urls(
        connection
    )

    previous_stats = load_previous_statistics(
        connection
    )

    found = load_found_from_database(
        connection
    )

    log.info("=" * 70)
    log.info("ВОЗОБНОВЛЯЕМЫЙ МОНИТОРИНГ")
    log.info("Всего URL: %d", total)
    log.info("Потоков: %d", MAX_WORKERS)
    log.info("Размер партии: %d", BATCH_SIZE)
    log.info("Уже завершено ранее: %d", len(completed_urls))
    log.info("Ранее найдено рабочих потоков: %d", len(found))

    pending = [
        record
        for record in queue
        if record["url"] not in completed_urls
    ]

    log.info(
        "Осталось проверить в этом запуске: %d",
        len(pending)
    )

    if not pending:

        log.info("Все адреса уже проверены. Используем сохранённые результаты.")
        return found

    started = time.time()

    processed_this_run = 0
    results_buffer = []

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

            # Сначала сохраняем всю партию в SQLite.
            save_batch_to_database(
                connection,
                batch_results
            )

            processed_this_run += len(batch_results)

            completed_urls.update(
                record["url"]
                for record, status, error in batch_results
            )

            # Добавляем найденные рабочие потоки.
            for record, status, error in batch_results:

                if status == "ok":

                    found.append(record)

                    log.info(
                        "[FOUND] [%s] [%s] %s | %s",
                        record["discovery"],
                        record["server"],
                        record["display_name"],
                        record["url"]
                    )

            # Периодически выводим статистику.
            if (
                processed_this_run % CHECKPOINT_INTERVAL < BATCH_SIZE
                or STOP_REQUESTED
                or processed_this_run == len(pending)
            ):

                current_stats = load_previous_statistics(
                    connection
                )

                done = len(completed_urls)

                remaining = max(
                    0,
                    total - done
                )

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
                    current_stats["ok"],
                    current_stats["errors"],
                    current_stats["bad"],
                    remaining,
                    speed
                )

                log.info(
                    "CHECKPOINT СОХРАНЁН | проверено в этом запуске: %d",
                    processed_this_run
                )

            if STOP_REQUESTED:
                break

    finally:

        executor.shutdown(
            wait=True,
            cancel_futures=True
        )

        connection.commit()

    # Перечитываем результаты из SQLite:
    # это исключает потерю результатов и повторов.
    found = load_found_from_database(
        connection
    )

    current_stats = load_previous_statistics(
        connection
    )

    elapsed = time.time() - started

    log.info("=" * 70)

    if STOP_REQUESTED:
        log.warning("МОНИТОРИНГ ПРИОСТАНОВЛЕН.")
        log.warning("Checkpoint сохранён. Продолжить можно следующим запуском.")
    else:
        log.info("МОНИТОРИНГ ЗАВЕРШЁН.")

    log.info("Всего проверено: %d", current_stats["checked"])
    log.info("Найдено: %d", len(found))
    log.info("Ошибок: %d", current_stats["errors"])
    log.info("Некорректных: %d", current_stats["bad"])
    log.info("Время текущего запуска: %.1f сек.", elapsed)

    return found


# ============================================================================
# ИМЕНА И ГРУППЫ
# ============================================================================

def make_name(record):

    return (
        record.get("display_name")
        or record.get("technical_name")
        or "Unknown"
    )


def get_port(record):

    return record.get("port")


def get_group(record):

    return record.get("group") or "Без категории"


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
            stream_aliases.update(
                make_aliases(name)
            )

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
            }

            log.info(
                "[EPG MATCH] %s -> %s | %.3f",
                make_name(record),
                best_id,
                best_score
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
# M3U
# ============================================================================

def m3u_escape(value):

    return (
        str(value or "")
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("\r", " ")
        .replace("\n", " ")
    )


# ============================================================================
# СОХРАНЕНИЕ РЕЗУЛЬТАТОВ
# ============================================================================

def save_results(
    found,
    matches,
    ambiguous,
    all_epg,
    russian_epg,
    connection
):

    log.info("=" * 70)
    log.info("СОХРАНЕНИЕ РЕЗУЛЬТАТОВ")

    current_stats = load_previous_statistics(
        connection
    )

    # 1. Рабочие URL.

    with open(
        "working_streams.txt",
        "w",
        encoding="utf-8"
    ) as file:

        for item in found:
            file.write(item["url"] + "\n")

    # 2. Единый M3U.

    with open(
        "all_streams.m3u",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("#EXTM3U\n")
        file.write("#PLAYLIST:Общий плейлист двух серверов\n")
        file.write(f"#Generated:{datetime.now()}\n\n")

        for record in sorted(
            found,
            key=lambda item: (
                item["server"],
                item["group"],
                item["display_name"]
            )
        ):

            url = record["url"]
            stream_name = make_name(record)
            group = get_group(record)

            if url in matches:

                item = matches[url]

                tvg_id = m3u_escape(item["id"])
                tvg_name = m3u_escape(item["name"])

                logo = item.get("logo", "")

                logo_attribute = ""

                if logo:
                    logo_attribute = (
                        f' tvg-logo="{m3u_escape(logo)}"'
                    )

                display_name = tvg_name

            else:

                tvg_id = ""
                tvg_name = m3u_escape(stream_name)
                logo_attribute = ""
                display_name = tvg_name

            file.write(
                f'#EXTINF:-1 '
                f'tvg-id="{tvg_id}" '
                f'tvg-name="{tvg_name}"'
                f'{logo_attribute} '
                f'group-title="{m3u_escape(group)}",'
                f'{display_name}\n'
            )

            file.write(url + "\n\n")

    # 3. Подробный отчёт.

    with open(
        "streams_report.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("=" * 75 + "\n")
        file.write("ОБЩИЙ ОТЧЁТ IPTV FINDER\n")
        file.write("=" * 75 + "\n\n")

        file.write(f"Дата: {datetime.now()}\n")
        file.write(f"Всего EPG: {len(all_epg)}\n")
        file.write(f"Русскоязычных EPG: {len(russian_epg)}\n")
        file.write(f"Проверено URL: {current_stats['checked']}\n")
        file.write(f"Рабочих потоков: {len(found)}\n")
        file.write(f"Ошибок: {current_stats['errors']}\n")
        file.write(f"Некорректных ответов: {current_stats['bad']}\n")
        file.write(f"Совпадений EPG: {len(matches)}\n")
        file.write(f"Неоднозначных совпадений: {len(ambiguous)}\n")

        for server, address in (
            ("SERVER_1", SERVER_1_IP),
            ("SERVER_2", SERVER_2_IP),
        ):

            file.write("\n" + "-" * 60 + "\n")
            file.write(f"{server}: {address}\n")

            item_stats = defaultdict(int)

            for item in found:
                if item["server"] == server:
                    item_stats["ok"] += 1

            file.write(f"Рабочих потоков: {item_stats['ok']}\n")

        for record in found:

            url = record["url"]

            file.write("\n" + "=" * 60 + "\n")
            file.write(f"Сервер: {record['server']}\n")
            file.write(f"Канал: {make_name(record)}\n")
            file.write(f"Техническое имя: {record['technical_name']}\n")
            file.write(f"Группа: {get_group(record)}\n")
            file.write(f"Источник: {record['discovery']}\n")
            file.write(f"Порт: {get_port(record)}\n")
            file.write(f"URL: {url}\n")

            if url in matches:

                item = matches[url]

                file.write(f"EPG ID: {item['id']}\n")
                file.write(f"EPG Name: {item['name']}\n")
                file.write(f"Match: {item['score']:.3f}\n")

            else:
                file.write("EPG: совпадение не найдено\n")

    # 4. Русскоязычный EPG.

    with open(
        "epg_russian_channels.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("РУССКОЯЗЫЧНЫЕ КАНАЛЫ EPG\n")
        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(russian_epg.items()):

            file.write(f"ID: {channel_id}\n")
            file.write(f"Названия: {' | '.join(channel['names'])}\n")
            file.write(f"Языки: {', '.join(channel['languages'])}\n")

            if channel.get("logo"):
                file.write(f"Логотип: {channel['logo']}\n")

            file.write("\n")

    # 5. Полный EPG.

    with open(
        "epg_all_channels.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("ПОЛНЫЙ КАТАЛОГ EPG\n")
        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(all_epg.items()):

            file.write(f"ID: {channel_id}\n")
            file.write(f"Названия: {' | '.join(channel['names'])}\n")
            file.write(f"Языки: {', '.join(channel['languages'])}\n\n")

    # 6. Потоки без EPG.

    without_epg = [
        item
        for item in found
        if item["url"] not in matches
    ]

    with open(
        "epg_unmatched.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("ПОТОКИ БЕЗ EPG\n")
        file.write("=" * 70 + "\n\n")

        for record in without_epg:

            file.write(f"{make_name(record)}\n")
            file.write(f"Сервер: {record['server']}\n")
            file.write(f"Источник: {record['discovery']}\n")
            file.write(f"URL: {record['url']}\n\n")

    # 7. EPG без потока.

    matched_ids = {
        item["id"]
        for item in matches.values()
    }

    unmatched_epg = {
        channel_id: channel
        for channel_id, channel in all_epg.items()
        if channel_id not in matched_ids
    }

    with open(
        "epg_without_stream.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("EPG БЕЗ НАЙДЕННОГО ПОТОКА\n")
        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(unmatched_epg.items()):

            file.write(f"ID: {channel_id}\n")
            file.write(f"Названия: {' | '.join(channel['names'])}\n\n")

    # 8. Неоднозначные совпадения.

    with open(
        "epg_ambiguous.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("НЕОДНОЗНАЧНЫЕ СОВПАДЕНИЯ EPG\n")
        file.write("=" * 70 + "\n\n")

        for url, item in ambiguous.items():

            file.write(f"Поток: {make_name(item['stream'])}\n")
            file.write(f"URL: {url}\n")

            file.write(
                f"Первый кандидат: {item['first_id']} "
                f"({item['first_score']:.3f})\n"
            )

            file.write(
                f"Второй кандидат: {item['second_id']} "
                f"({item['second_score']:.3f})\n\n"
            )

    # 9. Источники обнаружения.

    with open(
        "search_candidates.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("ИСТОЧНИКИ ОБНАРУЖЕНИЯ ПОТОКОВ\n")
        file.write("=" * 70 + "\n\n")

        for record in found:

            file.write(
                f"{record['server']} | "
                f"{record['discovery']} | "
                f"{record['display_name']} | "
                f"{record['url']}\n"
            )

    # 10. Принудительные проверки.

    found_urls = {
        item["url"]: item
        for item in found
    }

    with open(
        "forced_checks_report.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("ОТЧЁТ ПРИНУДИТЕЛЬНЫХ ПРОВЕРОК\n")
        file.write("=" * 70 + "\n\n")

        for forced in FORCE_CHECK_URLS:

            url = forced["url"]

            file.write(f"Канал: {forced['display_name']}\n")
            file.write(f"URL: {url}\n")

            if url in found_urls:

                file.write("Результат: РАБОЧИЙ\n")
                file.write("Статус: FORCED\n")

                if url in matches:
                    file.write(f"EPG ID: {matches[url]['id']}\n")
                    file.write(f"EPG Name: {matches[url]['name']}\n")
                else:
                    file.write("EPG: совпадение не найдено\n")

            else:
                file.write("Результат: НЕ НАЙДЕН В РАБОЧИХ ПОТОКАХ\n")

            file.write("\n")

    # 11. Состояние поиска.

    completed_count = connection.execute(
        "SELECT COUNT(*) FROM checks"
    ).fetchone()[0]

    with open(
        "finder_checkpoint_status.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("СОСТОЯНИЕ FINDER\n")
        file.write("=" * 60 + "\n")
        file.write(f"Всего кандидатов: {completed_count}\n")
        file.write(f"Найдено потоков: {len(found)}\n")
        file.write(f"Проверено: {current_stats['checked']}\n")
        file.write(f"Ошибок: {current_stats['errors']}\n")
        file.write(f"Некорректных: {current_stats['bad']}\n")

    log.info("=" * 70)
    log.info("РЕЗУЛЬТАТЫ СОХРАНЕНЫ")
    log.info("Рабочих потоков: %d", len(found))
    log.info("Совпадений EPG: %d", len(matches))
    log.info("Без EPG: %d", len(without_epg))
    log.info("EPG без потока: %d", len(unmatched_epg))


# ============================================================================
# ГЛАВНАЯ ФУНКЦИЯ
# ============================================================================

def main():

    started = time.time()

    log.info("")
    log.info("=" * 75)
    log.info("IPTV FINDER — ДВА СЕРВЕРА + ПОЛНЫЙ EPG + CHECKPOINT")
    log.info("=" * 75)

    connection = open_database()

    try:

        # Этап 1. EPG.

        all_epg = load_epg()

        if not all_epg:

            log.warning(
                "EPG не загружен. Поиск продолжится без EPG-кандидатов."
            )

        russian_epg = filter_russian_epg(
            all_epg
        )

        # Этап 2. Построение очереди.

        queue = build_queue(
            all_epg
        )

        if not queue:

            log.error("Очередь проверки пуста.")
            return

        # Этап 3. Мониторинг с восстановлением.

        found = scan_queue(
            queue,
            connection
        )

        # Этап 4. Привязка EPG.

        matches, ambiguous = match_epg(
            found,
            all_epg
        )

        # Этап 5. Сохранение даже при остановленном поиске.

        save_results(
            found,
            matches,
            ambiguous,
            all_epg,
            russian_epg,
            connection
        )

        current_stats = load_previous_statistics(
            connection
        )

        elapsed = time.time() - started

        log.info("")
        log.info("=" * 75)
        log.info("ИТОГОВАЯ СТАТИСТИКА")
        log.info("=" * 75)

        log.info(
            "Проверено URL: %d",
            current_stats["checked"]
        )

        log.info(
            "Рабочих потоков: %d",
            len(found)
        )

        log.info(
            "Совпадений EPG: %d",
            len(matches)
        )

        log.info(
            "Неоднозначных совпадений: %d",
            len(ambiguous)
        )

        log.info(
            "Ошибок: %d",
            current_stats["errors"]
        )

        log.info(
            "Некорректных: %d",
            current_stats["bad"]
        )

        log.info(
            "Время этого запуска: %.1f сек.",
            elapsed
        )

        if STOP_REQUESTED:
            log.warning("Поиск приостановлен. Можно продолжить следующим запуском.")
        else:
            log.info("ВСЯ ОЧЕРЕДЬ ПРОВЕРЕНА.")

        log.info("=" * 75)

    finally:

        connection.commit()
        connection.close()


# ============================================================================
# ЗАПУСК
# ============================================================================

if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:

        log.warning(
            "Работа остановлена пользователем. "
            "Ранее сохранённые результаты находятся в SQLite."
        )

    except Exception:

        log.exception(
            "Критическая ошибка. "
            "Проверьте finder_checkpoint.sqlite3 перед повторным запуском."
        )
