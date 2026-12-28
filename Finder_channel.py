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

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque, defaultdict
from datetime import datetime
from difflib import SequenceMatcher
from urllib.parse import urlparse


# ============================================================================
# НАСТРОЙКИ
# ============================================================================

EPG_URL = "http://epg.one/epg2.xml.gz"

TIMEOUT = 12
MAX_WORKERS = 4
REQUEST_DELAY = 0.05

RESOLUTIONS = [
    "_720x576",
    "_1920x1080",
    "_hd",
    "_fhd",
    ""
]

FUZZY_THRESHOLD = 0.93
FUZZY_MARGIN = 0.04

# Искать по всему каталогу EPG, а не только по русскоязычным записям.
SEARCH_ALL_EPG = True

# Дополнительный поиск по EPG на обоих серверах.
EPG_SEARCH_SERVER_1 = True
EPG_SEARCH_SERVER_2 = True

# Максимальное количество вариантов имени для одной EPG-записи.
EPG_MAX_SLUGS_PER_CHANNEL = 3

# Не пытаться генерировать URL из слишком коротких названий.
MIN_SLUG_LENGTH = 3
MAX_SLUG_LENGTH = 48

# Проверять только HLS-плейлисты.
REQUIRE_HLS_MARKERS = True

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}


# ============================================================================
# СЕРВЕРЫ
# ============================================================================

SERVER_1_IP = "193.30.239.250"
SERVER_2_IP = "217.113.17.129"


# ============================================================================
# КАРТА ПОРТОВ ПЕРВОГО СЕРВЕРА
# ============================================================================

PORT_MAP = {
    16065: {
        "title": "Кино и Развлечения",
        "channels": [
            "extreme", "eurokino", "kinosemya", "kinosvidanie",
            "viju-megahit", "viju", "viju-plus", "vijuplus",
            "viju-comedy", "viju-premiere", "viju-premier",
            "viju-serial", "viju-planet", "viju-novella",
            "viju-romantika", "viju-romantic", "viju-tv1000",
            "kinohit", "kinopremera", "dom-kino", "domkino",
            "russkiy-roman", "russkiy-bestseller",
            "russkiy-detektiv", "nashe-novoe-kino",
            "star-cinema", "star-family",
            "kinoujas", "horror", "scream", "ujas",
            "amedia-hit", "amedia-premium", "kineko",
            "komediya", "muzhskoe-kino", "kamedi",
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
            "match-premer", "match-strana", "match-boets",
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
            "match-strana", "match-planeta", "match-premer",
        ]
    },
}


# ============================================================================
# ИЗВЕСТНЫЕ КАНАЛЫ ВТОРОГО СЕРВЕРА
# ============================================================================

# Сохраняем регистр и точные пути!
# Mir, Mir24 и Ntvmir — разные адреса.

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
            mode="w"
        )
    ]
)

log = logging.getLogger("finder")


# ============================================================================
# ОБЩЕЕ СОСТОЯНИЕ
# ============================================================================

thread_local = threading.local()

stats = {
    "checked": 0,
    "ok": 0,
    "errors": 0,
    "bad": 0,
}

stats_lock = threading.Lock()

server_stats = defaultdict(
    lambda: {
        "checked": 0,
        "ok": 0,
        "errors": 0,
        "bad": 0,
    }
)

server_stats_lock = threading.Lock()


# ============================================================================
# HTTP SESSION
# ============================================================================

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
                status_forcelist=[429, 500, 502, 503, 504],
                allowed_methods=["GET"],
            )
        )

        session.mount("http://", adapter)
        session.mount("https://", adapter)

        thread_local.session = session

    return thread_local.session


# ============================================================================
# НОРМАЛИЗАЦИЯ
# ============================================================================

def normalize_name(value):

    value = unicodedata.normalize("NFKC", value or "")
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

    result = ""

    for char in value.lower():
        result += TRANSLIT.get(char, char)

    return result


def make_aliases(name):

    aliases = set()

    normalized = normalize_name(name)

    if not normalized:
        return aliases

    latin = normalize_name(
        transliterate(normalized)
    )

    variants = [
        normalized,
        latin,
    ]

    for value in variants:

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

        compact = re.sub(
            r"[^a-z0-9]+",
            "",
            value
        )

        hyphen = re.sub(
            r"[^a-z0-9]+",
            "-",
            value
        ).strip("-")

        underscore = re.sub(
            r"[^a-z0-9]+",
            "_",
            value
        ).strip("_")

        for candidate in (
            compact,
            hyphen,
            underscore,
        ):

            if (
                MIN_SLUG_LENGTH <= len(candidate)
                <= MAX_SLUG_LENGTH
            ):

                if candidate not in result:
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

            if element.tag.endswith("channel"):

                channel_id = element.attrib.get(
                    "id",
                    ""
                ).strip()

                names = []
                languages = []
                logo = ""

                for display in element:

                    if display.tag.endswith("display-name"):

                        name = "".join(
                            display.itertext()
                        ).strip()

                        if name:

                            names.append(name)

                            lang = (
                                display.attrib.get("lang")
                                or display.attrib.get(
                                    "{http://www.w3.org/XML/1998/namespace}lang"
                                )
                                or ""
                            )

                            languages.append(lang.lower())

                    elif display.tag.endswith("icon"):

                        logo = display.attrib.get(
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

            elif element.tag.endswith("programme"):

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
# ФИЛЬТРАЦИЯ РУССКОЯЗЫЧНЫХ EPG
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


# ============================================================================
# ПОСТРОЕНИЕ ОЧЕРЕДИ
# ============================================================================

def build_queue(epg_channels):

    records = {}
    queue = deque()

    def add_record(record):

        url = record["url"]

        if url not in records:

            records[url] = record
            queue.append(record)

        else:

            # Сохраняем более надёжную информацию
            # из известной карты, если она появилась позднее.

            if records[url]["discovery"] == "EPG":

                if record["discovery"] != "EPG":
                    records[url] = record

    log.info("=" * 70)
    log.info("ПОСТРОЕНИЕ ОЧЕРЕДИ ПОИСКА")

    # ------------------------------------------------------------------------
    # 1. СТАРАЯ КАРТА ПЕРВОГО СЕРВЕРА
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
    # 2. ИЗВЕСТНЫЕ АДРЕСА ВТОРОГО СЕРВЕРА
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
    # 3. ДОПОЛНИТЕЛЬНЫЙ ПОИСК ПО ВСЕМУ EPG
    # ------------------------------------------------------------------------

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

                    # --------------------------------------------------------
                    # Первый сервер: подтверждённый шаблон URL
                    # --------------------------------------------------------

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

                    # --------------------------------------------------------
                    # Второй сервер: подтверждённый шаблон URL
                    # --------------------------------------------------------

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

    log.info("=" * 70)
    log.info(
        "Всего уникальных URL для проверки: %d",
        len(queue)
    )

    log.info(
        "Первый сервер: %d",
        sum(
            1 for item in queue
            if item["server"] == "SERVER_1"
        )
    )

    log.info(
        "Второй сервер: %d",
        sum(
            1 for item in queue
            if item["server"] == "SERVER_2"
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

    hls_markers = (
        "#EXTINF",
        "#EXT-X-STREAM-INF",
        "#EXT-X-TARGETDURATION",
        "#EXT-X-MEDIA-SEQUENCE",
        "#EXT-X-VERSION",
        "#EXT-X-PLAYLIST-TYPE",
    )

    return any(
        marker in content
        for marker in hls_markers
    )


# ============================================================================
# ПРОВЕРКА ОДНОГО URL
# ============================================================================

def check_url(record):

    url = record["url"]
    server = record["server"]

    try:

        response = get_session().get(
            url,
            timeout=TIMEOUT,
            allow_redirects=True
        )

        time.sleep(REQUEST_DELAY)

        with stats_lock:

            stats["checked"] += 1

        with server_stats_lock:

            server_stats[server]["checked"] += 1

        if is_valid_m3u8(response):

            with stats_lock:
                stats["ok"] += 1

            with server_stats_lock:
                server_stats[server]["ok"] += 1

            return record

        with stats_lock:
            stats["bad"] += 1

        with server_stats_lock:
            server_stats[server]["bad"] += 1

        return None

    except requests.RequestException:

        with stats_lock:

            stats["checked"] += 1
            stats["errors"] += 1

        with server_stats_lock:

            server_stats[server]["checked"] += 1
            server_stats[server]["errors"] += 1

        time.sleep(REQUEST_DELAY)

        return None

    except Exception as error:

        log.debug(
            "Ошибка проверки %s: %s",
            url,
            error
        )

        return None


# ============================================================================
# МОНИТОРИНГ ОЧЕРЕДИ
# ============================================================================

def scan_queue(queue):

    total = len(queue)

    found = []

    log.info("=" * 70)
    log.info("НАЧАЛО МОНИТОРИНГА")
    log.info("Всего URL: %d", total)
    log.info("Потоков: %d", MAX_WORKERS)

    start_time = time.time()

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = [
            executor.submit(check_url, record)
            for record in queue
        ]

        for future in as_completed(futures):

            result = future.result()

            if result:

                found.append(result)

                log.info(
                    "[FOUND] %s | %s | %s",
                    result["server"],
                    result["display_name"],
                    result["url"]
                )

            with stats_lock:

                checked = stats["checked"]
                ok = stats["ok"]
                errors = stats["errors"]
                bad = stats["bad"]

            if checked and checked % 100 == 0:

                remaining = max(
                    0,
                    total - checked
                )

                log.info(
                    "Прогресс: %d/%d | найдено: %d | "
                    "ошибок: %d | некорректных: %d | осталось: %d",
                    checked,
                    total,
                    ok,
                    errors,
                    bad,
                    remaining
                )

    elapsed = time.time() - start_time

    # Убираем повторения по точному URL.

    unique = {}

    for item in found:
        unique[item["url"]] = item

    found = list(unique.values())

    log.info("=" * 70)
    log.info("МОНИТОРИНГ ЗАВЕРШЁН")
    log.info("Проверено: %d", stats["checked"])
    log.info("Найдено: %d", len(found))
    log.info("Ошибок: %d", stats["errors"])
    log.info("Некорректных ответов: %d", stats["bad"])
    log.info("Время: %.1f сек.", elapsed)

    return found


# ============================================================================
# ИМЕНА И ГРУППЫ ПОТОКОВ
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

    return (
        record.get("group")
        or "Без категории"
    )


# ============================================================================
# СОПОСТАВЛЕНИЕ EPG
# ============================================================================

def match_epg(streams, epg_channels):

    matches = {}
    ambiguous = {}

    log.info("=" * 70)
    log.info("ПОВТОРНОЕ СОПОСТАВЛЕНИЕ НАЙДЕННЫХ ПОТОКОВ С EPG")

    for record in streams:

        url = record["url"]

        possible_names = [
            record.get("display_name", ""),
            record.get("technical_name", ""),
        ]

        stream_aliases = set()

        for name in possible_names:

            stream_aliases.update(
                make_aliases(name)
            )

        candidates = {}

        # --------------------------------------------------------------------
        # 1. ТОЧНОЕ СОВПАДЕНИЕ
        # --------------------------------------------------------------------

        for channel_id, channel in epg_channels.items():

            common = stream_aliases.intersection(
                channel["aliases"]
            )

            if common:

                candidates[channel_id] = 1.0

        # --------------------------------------------------------------------
        # 2. ПРИБЛИЗИТЕЛЬНОЕ СОВПАДЕНИЕ
        # --------------------------------------------------------------------

        if not candidates:

            normalized_names = [
                normalize_name(name)
                for name in possible_names
                if normalize_name(name)
            ]

            for channel_id, channel in epg_channels.items():

                best_score = 0.0

                for stream_name in normalized_names:

                    # Не сравниваем слишком короткие имена.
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

    log.info(
        "Успешных совпадений EPG: %d",
        len(matches)
    )

    log.info(
        "Неоднозначных совпадений: %d",
        len(ambiguous)
    )

    return matches, ambiguous


# ============================================================================
# M3U ФОРМАТИРОВАНИЕ
# ============================================================================

def m3u_escape(value):

    value = str(value or "")

    return (
        value
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("\r", " ")
        .replace("\n", " ")
    )


# ============================================================================
# СОХРАНЕНИЕ ТЕКСТОВЫХ СПИСКОВ
# ============================================================================

def save_text_list(filename, lines):

    with open(
        filename,
        "w",
        encoding="utf-8"
    ) as file:

        for line in lines:
            file.write(str(line) + "\n")


# ============================================================================
# СОХРАНЕНИЕ РЕЗУЛЬТАТОВ
# ============================================================================

def save_results(
    found,
    matches,
    ambiguous,
    all_epg,
    russian_epg
):

    log.info("=" * 70)
    log.info("СОХРАНЕНИЕ РЕЗУЛЬТАТОВ")

    # ------------------------------------------------------------------------
    # 1. РАБОЧИЕ URL
    # ------------------------------------------------------------------------

    save_text_list(
        "working_streams.txt",
        [
            item["url"]
            for item in found
        ]
    )

    # ------------------------------------------------------------------------
    # 2. ЕДИНЫЙ M3U
    # ------------------------------------------------------------------------

    with open(
        "all_streams.m3u",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("#EXTM3U\n")

        file.write(
            "#PLAYLIST:Общий плейлист двух серверов\n"
        )

        file.write(
            f"#Generated:{datetime.now()}\n\n"
        )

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

                tvg_id = m3u_escape(
                    item["id"]
                )

                tvg_name = m3u_escape(
                    item["name"]
                )

                logo = item.get("logo", "")

                logo_attribute = ""

                if logo:
                    logo_attribute = (
                        f' tvg-logo="{m3u_escape(logo)}"'
                    )

                display_name = tvg_name

            else:

                tvg_id = ""

                tvg_name = m3u_escape(
                    stream_name
                )

                logo_attribute = ""

                display_name = tvg_name

            group = m3u_escape(group)

            file.write(
                f'#EXTINF:-1 '
                f'tvg-id="{tvg_id}" '
                f'tvg-name="{tvg_name}"'
                f'{logo_attribute} '
                f'group-title="{group}",'
                f'{display_name}\n'
            )

            file.write(url + "\n\n")

    # ------------------------------------------------------------------------
    # 3. ПОДРОБНЫЙ ОТЧЁТ
    # ------------------------------------------------------------------------

    with open(
        "streams_report.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("=" * 75 + "\n")
        file.write("ОБЩИЙ ОТЧЁТ ПО IPTV FINDER\n")
        file.write("=" * 75 + "\n")

        file.write(
            f"Дата: {datetime.now()}\n\n"
        )

        file.write(
            f"Всего EPG-записей: {len(all_epg)}\n"
        )

        file.write(
            f"Русскоязычных EPG-записей: {len(russian_epg)}\n"
        )

        file.write(
            f"Проверено URL: {stats['checked']}\n"
        )

        file.write(
            f"Рабочих потоков: {len(found)}\n"
        )

        file.write(
            f"Ошибок соединения: {stats['errors']}\n"
        )

        file.write(
            f"Некорректных ответов: {stats['bad']}\n"
        )

        file.write(
            f"Совпадений EPG: {len(matches)}\n"
        )

        file.write(
            f"Неоднозначных совпадений: {len(ambiguous)}\n"
        )

        for server, title in (
            ("SERVER_1", SERVER_1_IP),
            ("SERVER_2", SERVER_2_IP),
        ):

            item = server_stats[server]

            file.write("\n")
            file.write("-" * 60 + "\n")

            file.write(
                f"{server} ({title})\n"
            )

            file.write(
                f"Проверено: {item['checked']}\n"
            )

            file.write(
                f"Рабочих: {item['ok']}\n"
            )

            file.write(
                f"Ошибок: {item['errors']}\n"
            )

            file.write(
                f"Некорректных: {item['bad']}\n"
            )

        for record in found:

            url = record["url"]

            file.write("\n")
            file.write("=" * 60 + "\n")

            file.write(
                f"Сервер: {record['server']}\n"
            )

            file.write(
                f"Канал: {make_name(record)}\n"
            )

            file.write(
                f"Техническое имя: {record['technical_name']}\n"
            )

            file.write(
                f"Группа: {get_group(record)}\n"
            )

            file.write(
                f"Источник поиска: {record['discovery']}\n"
            )

            file.write(
                f"Порт: {get_port(record)}\n"
            )

            file.write(
                f"URL: {url}\n"
            )

            if url in matches:

                item = matches[url]

                file.write(
                    f"EPG ID: {item['id']}\n"
                )

                file.write(
                    f"EPG Name: {item['name']}\n"
                )

                file.write(
                    f"Match: {item['score']:.3f}\n"
                )

            else:

                file.write(
                    "EPG: совпадение не найдено\n"
                )

    # ------------------------------------------------------------------------
    # 4. КАТАЛОГ РУССКОЯЗЫЧНЫХ EPG-КАНАЛОВ
    # ------------------------------------------------------------------------

    with open(
        "epg_russian_channels.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "РУССКОЯЗЫЧНЫЕ КАНАЛЫ EPG\n"
        )

        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(
            russian_epg.items()
        ):

            file.write(
                f"ID: {channel_id}\n"
            )

            file.write(
                f"Названия: {' | '.join(channel['names'])}\n"
            )

            file.write(
                f"Языки: {', '.join(channel['languages'])}\n"
            )

            if channel.get("logo"):
                file.write(
                    f"Логотип: {channel['logo']}\n"
                )

            file.write("\n")

    # ------------------------------------------------------------------------
    # 5. ВСЕ EPG-ЗАПИСИ
    # ------------------------------------------------------------------------

    with open(
        "epg_all_channels.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "ПОЛНЫЙ КАТАЛОГ EPG\n"
        )

        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(
            all_epg.items()
        ):

            file.write(
                f"ID: {channel_id}\n"
            )

            file.write(
                f"Названия: {' | '.join(channel['names'])}\n"
            )

            file.write(
                f"Языки: {', '.join(channel['languages'])}\n"
            )

            file.write("\n")

    # ------------------------------------------------------------------------
    # 6. ПОТОКИ БЕЗ EPG
    # ------------------------------------------------------------------------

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

        file.write(
            "НАЙДЕННЫЕ ПОТОКИ БЕЗ СОВПАДЕНИЯ EPG\n"
        )

        file.write("=" * 70 + "\n\n")

        for record in without_epg:

            file.write(
                f"{make_name(record)}\n"
            )

            file.write(
                f"Сервер: {record['server']}\n"
            )

            file.write(
                f"URL: {record['url']}\n\n"
            )

    # ------------------------------------------------------------------------
    # 7. EPG БЕЗ НАЙДЕННОГО ПОТОКА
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

    with open(
        "epg_without_stream.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "EPG-ЗАПИСИ БЕЗ НАЙДЕННОГО ПОТОКА\n"
        )

        file.write("=" * 70 + "\n\n")

        for channel_id, channel in sorted(
            unmatched_epg.items()
        ):

            file.write(
                f"ID: {channel_id}\n"
            )

            file.write(
                f"Названия: {' | '.join(channel['names'])}\n\n"
            )

    # ------------------------------------------------------------------------
    # 8. НЕОДНОЗНАЧНЫЕ СОВПАДЕНИЯ
    # ------------------------------------------------------------------------

    with open(
        "epg_ambiguous.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "НЕОДНОЗНАЧНЫЕ СОВПАДЕНИЯ EPG\n"
        )

        file.write("=" * 70 + "\n\n")

        for url, item in ambiguous.items():

            file.write(
                f"Поток: {make_name(item['stream'])}\n"
            )

            file.write(
                f"URL: {url}\n"
            )

            file.write(
                f"Первый кандидат: {item['first_id']} "
                f"({item['first_score']:.3f})\n"
            )

            file.write(
                f"Второй кандидат: {item['second_id']} "
                f"({item['second_score']:.3f})\n\n"
            )

    # ------------------------------------------------------------------------
    # 9. СПИСОК КАНДИДАТОВ ПОИСКА
    # ------------------------------------------------------------------------

    with open(
        "search_candidates.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write(
            "НАЙДЕННЫЕ ПОТОКИ И ИСТОЧНИК ИХ ОБНАРУЖЕНИЯ\n"
        )

        file.write("=" * 70 + "\n\n")

        for record in found:

            file.write(
                f"{record['server']} | "
                f"{record['discovery']} | "
                f"{record['display_name']} | "
                f"{record['url']}\n"
            )

    log.info("=" * 70)
    log.info("СОХРАНЕНИЕ ЗАВЕРШЕНО")
    log.info("Рабочих потоков: %d", len(found))
    log.info("EPG-сопоставлений: %d", len(matches))
    log.info("Потоков без EPG: %d", len(without_epg))
    log.info("EPG без потока: %d", len(unmatched_epg))


# ============================================================================
# ГЛАВНАЯ ФУНКЦИЯ
# ============================================================================

def main():

    started = time.time()

    log.info("")
    log.info("=" * 75)
    log.info("IPTV FINDER — ДВА СЕРВЕРА + ПОЛНЫЙ EPG")
    log.info("=" * 75)

    # ------------------------------------------------------------------------
    # ЭТАП 1. ЗАГРУЗКА EPG ДО ПОИСКА
    # ------------------------------------------------------------------------

    all_epg = load_epg()

    if not all_epg:

        log.warning(
            "EPG не загружен. Поиск продолжится без EPG-кандидатов."
        )

    russian_epg = filter_russian_epg(
        all_epg
    )

    # ------------------------------------------------------------------------
    # ЭТАП 2. EPG И КАРТА СЕРВЕРОВ ФОРМИРУЮТ ОЧЕРЕДЬ
    # ------------------------------------------------------------------------

    queue = build_queue(
        all_epg
    )

    if not queue:

        log.error(
            "Очередь проверки пуста."
        )

        return

    # ------------------------------------------------------------------------
    # ЭТАП 3. МОНИТОРИНГ ОБОИХ СЕРВЕРОВ
    # ------------------------------------------------------------------------

    found = scan_queue(
        queue
    )

    # ------------------------------------------------------------------------
    # ЭТАП 4. ПОВТОРНАЯ ПРИВЯЗКА EPG
    # ------------------------------------------------------------------------

    matches, ambiguous = match_epg(
        found,
        all_epg
    )

    # ------------------------------------------------------------------------
    # ЭТАП 5. СОХРАНЕНИЕ
    # ------------------------------------------------------------------------

    save_results(
        found,
        matches,
        ambiguous,
        all_epg,
        russian_epg
    )

    elapsed = time.time() - started

    log.info("")
    log.info("=" * 75)
    log.info("ИТОГОВАЯ СТАТИСТИКА")
    log.info("=" * 75)

    log.info(
        "Проверено URL: %d",
        stats["checked"]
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
        "Время выполнения: %.1f сек.",
        elapsed
    )

    log.info("=" * 75)
    log.info("ГОТОВО")


# ============================================================================
# ЗАПУСК
# ============================================================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        log.warning(
            "Работа остановлена пользователем."
        )

    except Exception:

        log.exception(
            "Критическая ошибка."
        )