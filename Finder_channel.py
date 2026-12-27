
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
from collections import deque
from datetime import datetime
from difflib import SequenceMatcher
from urllib.parse import urlparse

# ==============================================================================
#                              НАСТРОЙКИ
# ==============================================================================

IP = "193.30.239.250"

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

# Порог приблизительного совпадения EPG
FUZZY_THRESHOLD = 0.93
FUZZY_MARGIN = 0.04

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}

# ==============================================================================
#                         КАРТА ПОРТОВ
# ==============================================================================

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

# ==============================================================================
#                         ТРАНСЛИТЕРАЦИЯ
# ==============================================================================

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

# ==============================================================================
#                         ЛОГИРОВАНИЕ
# ==============================================================================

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

# ==============================================================================
#                         ОБЩИЕ ДАННЫЕ
# ==============================================================================

thread_local = threading.local()

stats = {
    "checked": 0,
    "ok": 0,
    "errors": 0,
    "bad": 0,
}

stats_lock = threading.Lock()

# ==============================================================================
#                         HTTP SESSION
# ==============================================================================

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


# ==============================================================================
#                         НОРМАЛИЗАЦИЯ
# ==============================================================================

def normalize_name(value):

    value = unicodedata.normalize("NFKC", value or "")
    value = value.lower().strip()

    value = re.sub(r"\.(ru|com|tv|net)$", "", value)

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


# ==============================================================================
#                    ИЗВЕСТНЫЕ РУССКОЯЗЫЧНЫЕ КАНАЛЫ
# ==============================================================================

KNOWN_ALIASES = set()

for port_data in PORT_MAP.values():

    for channel_name in port_data["channels"]:

        KNOWN_ALIASES.update(
            make_aliases(channel_name)
        )


# ==============================================================================
#                         ЗАГРУЗКА EPG ONE
# ==============================================================================

def load_epg():

    log.info("=" * 65)
    log.info("ЗАГРУЗКА EPG ONE")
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

        # Проверяем сигнатуру gzip
        if content[:2] == b"\x1f\x8b":

            content = gzip.decompress(content)

        # Потоковый разбор XML
        context = ET.iterparse(
            io.BytesIO(content),
            events=("end",)
        )

        for event, element in context:

            if element.tag == "channel":

                channel_id = element.attrib.get(
                    "id",
                    ""
                ).strip()

                names = []
                languages = []

                for display in element.findall("display-name"):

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

                if channel_id and names:

                    channels[channel_id] = {
                        "id": channel_id,
                        "names": list(dict.fromkeys(names)),
                        "languages": languages,
                        "aliases": set(),
                    }

                    for name in names:

                        channels[channel_id]["aliases"].update(
                            make_aliases(name)
                        )

                element.clear()

            elif element.tag == "programme":

                element.clear()

        log.info(
            "Всего каналов в EPG: %d",
            len(channels)
        )

        return channels

    except Exception as error:

        log.error(
            "Ошибка загрузки EPG: %s",
            error
        )

        return {}


# ==============================================================================
#                    ФИЛЬТРАЦИЯ РУССКОЯЗЫЧНЫХ EPG
# ==============================================================================

def is_russian_channel(channel):

    names = channel["names"]
    languages = channel["languages"]
    aliases = channel["aliases"]

    # 1. Явная языковая отметка EPG
    for language in languages:

        if language in ("ru", "ru-ru", "rus"):
            return True

        if language.startswith("ru-"):
            return True

    # 2. Кириллица в названии
    for name in names:

        if re.search(r"[а-яё]", name.lower()):
            return True

    # 3. Известные каналы нашей карты,
    # даже если EPG содержит только латиницу
    if aliases.intersection(KNOWN_ALIASES):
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


# ==============================================================================
#                         ПОСТРОЕНИЕ ОЧЕРЕДИ
# ==============================================================================

def build_queue():

    queue = deque()
    queued = set()

    for port, data in PORT_MAP.items():

        log.info(
            "Порт %d | %s | каналов в карте: %d",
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
                        f"http://{IP}:{port}/streams/media/"
                        f"{variant}{resolution}/index.m3u8"
                    )

                    if url not in queued:

                        queued.add(url)
                        queue.append(url)

    return queue


# ==============================================================================
#                         ПРОВЕРКА M3U8
# ==============================================================================

def is_valid_m3u8(response):

    if response.status_code != 200:
        return False

    content = (response.text or "").strip()

    if not content.startswith("#EXTM3U"):
        return False

    # Проверяем наличие признаков HLS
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


def check_url(url):

    try:

        response = get_session().get(
            url,
            timeout=TIMEOUT,
            allow_redirects=True
        )

        time.sleep(REQUEST_DELAY)

        with stats_lock:

            stats["checked"] += 1

        if is_valid_m3u8(response):

            with stats_lock:

                stats["ok"] += 1

            return url

        with stats_lock:

            stats["bad"] += 1

        return None

    except requests.RequestException:

        with stats_lock:

            stats["checked"] += 1
            stats["errors"] += 1

        time.sleep(REQUEST_DELAY)

        return None

    except Exception:

        with stats_lock:

            stats["errors"] += 1

        return None


# ==============================================================================
#                         ИМЕНА ПОТОКОВ
# ==============================================================================

def make_name(url):

    try:

        part = url.split("/streams/media/")[-1]

        name = part.split("/")[0]

        name = name.replace(".m3u8", "")

        return name.replace(
            "_",
            " "
        ).replace(
            "-",
            " "
        ).title()

    except Exception:

        return "Unknown"


def get_port(url):

    try:

        return urlparse(url).port

    except Exception:

        return None


def get_group(url):

    port = get_port(url)

    return PORT_MAP.get(
        port,
        {}
    ).get(
        "title",
        "Без категории"
    )


# ==============================================================================
#                         СОПОСТАВЛЕНИЕ EPG
# ==============================================================================

def match_epg(streams, epg_channels):

    matches = {}

    for url in streams:

        stream_name = make_name(url)

        stream_aliases = make_aliases(
            stream_name
        )

        candidates = []

        # Сначала строгое совпадение алиасов
        for channel_id, channel in epg_channels.items():

            common = stream_aliases.intersection(
                channel["aliases"]
            )

            if common:

                candidates.append(
                    (1.0, channel_id)
                )

        # Если точного совпадения нет,
        # применяем осторожное сравнение
        if not candidates:

            stream_normalized = normalize_name(
                stream_name
            )

            for channel_id, channel in epg_channels.items():

                for alias in channel["aliases"]:

                    score = SequenceMatcher(
                        None,
                        stream_normalized,
                        alias
                    ).ratio()

                    if score >= FUZZY_THRESHOLD:

                        candidates.append(
                            (score, channel_id)
                        )

        # Убираем повторные варианты одного EPG ID
        unique_candidates = {}

        for score, channel_id in candidates:

            unique_candidates[channel_id] = max(
                score,
                unique_candidates.get(channel_id, 0)
            )

        ranked = sorted(
            (
                (score, channel_id)
                for channel_id, score in unique_candidates.items()
            ),
            reverse=True
        )

        if not ranked:
            continue

        best_score, best_id = ranked[0]

        # Не принимаем неоднозначное совпадение
        if len(ranked) > 1:

            second_score = ranked[1][0]

            if best_score - second_score < FUZZY_MARGIN:
                log.warning(
                    "[EPG AMBIGUOUS] %s",
                    stream_name
                )
                continue

        if best_score >= FUZZY_THRESHOLD:

            channel = epg_channels[best_id]

            matches[url] = {
                "id": best_id,
                "name": channel["names"][0],
                "score": best_score,
            }

            log.info(
                "[EPG MATCH] %s -> %s | %.2f",
                stream_name,
                best_id,
                best_score
            )

    return matches


# ==============================================================================
#                         M3U ФОРМАТИРОВАНИЕ
# ==============================================================================

def m3u_escape(value):

    value = str(value or "")

    return (
        value
        .replace("&", "&amp;")
        .replace('"', "&quot;")
        .replace("\r", " ")
        .replace("\n", " ")
    )


# ==============================================================================
#                         СОХРАНЕНИЕ
# ==============================================================================

def save_results(found, matches, epg_channels):

    log.info("=" * 65)
    log.info("СОХРАНЕНИЕ РЕЗУЛЬТАТОВ")

    # --------------------------------------------------------------------------
    # 1. Простой список найденных адресов
    # --------------------------------------------------------------------------

    with open(
        "working_streams.txt",
        "w",
        encoding="utf-8"
    ) as file:

        for url in found:

            file.write(url + "\n")

    # --------------------------------------------------------------------------
    # 2. ЕДИНСТВЕННЫЙ M3U ПЛЕЙЛИСТ
    # --------------------------------------------------------------------------

    with open(
        "all_streams.m3u",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("#EXTM3U\n")
        file.write(
            f"#PLAYLIST:Русские каналы с узла {IP}\n"
        )

        file.write(
            f"#Generated:{datetime.now()}\n\n"
        )

        for url in found:

            stream_name = make_name(url)
            group = get_group(url)

            if url in matches:

                item = matches[url]

                tvg_id = m3u_escape(
                    item["id"]
                )

                tvg_name = m3u_escape(
                    item["name"]
                )

                display_name = tvg_name

            else:

                tvg_id = ""
                tvg_name = m3u_escape(
                    stream_name
                )

                display_name = tvg_name

            group = m3u_escape(group)

            file.write(
                f'#EXTINF:-1 '
                f'tvg-id="{tvg_id}" '
                f'tvg-name="{tvg_name}" '
                f'group-title="{group}",'
                f'{display_name}\n'
            )

            file.write(url + "\n\n")

    # --------------------------------------------------------------------------
    # 3. ПОДРОБНЫЙ ОТЧЁТ
    # --------------------------------------------------------------------------

    with open(
        "streams_report.txt",
        "w",
        encoding="utf-8"
    ) as file:

        file.write("=" * 70 + "\n")
        file.write("ОТЧЁТ ПО НАЙДЕННЫМ ПОТОКАМ\n")
        file.write("=" * 70 + "\n")

        file.write(f"Узел: {IP}\n")
        file.write(f"Дата: {datetime.now()}\n\n")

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

        for url in found:

            file.write("\n" + "=" * 50 + "\n")

            file.write(
                f"Канал: {make_name(url)}\n"
            )

            file.write(
                f"Группа: {get_group(url)}\n"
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

    # --------------------------------------------------------------------------
    # 4. КАТАЛОГ РУССКОЯЗЫЧНЫХ EPG-КАНАЛОВ
    # --------------------------------------------------------------------------

    with open(
        "epg_russian_channels.txt",
        "w",
        encoding="utf-8"
    ) as file:

        for channel_id, channel in epg_channels.items():

            file.write("\n")
            file.write(f"ID: {channel_id}\n")

            for name in channel["names"]:

                file.write(
                    f"NAME: {name}\n"
                )

            for alias in sorted(channel["aliases"]):

                file.write(
                    f"ALIAS: {alias}\n"
                )

    # --------------------------------------------------------------------------
    # 5. EPG-КАНАЛЫ БЕЗ СОПОСТАВЛЕНИЯ
    # --------------------------------------------------------------------------

    matched_ids = {
        item["id"]
        for item in matches.values()
    }

    with open(
        "epg_unmatched.txt",
        "w",
        encoding="utf-8"
    ) as file:

        for channel_id, channel in epg_channels.items():

            if channel_id not in matched_ids:

                file.write("\n")
                file.write(
                    f"ID: {channel_id}\n"
                )

                for name in channel["names"]:

                    file.write(name + "\n")

    # --------------------------------------------------------------------------
    # 6. СТАТИСТИКА ПО ГРУППАМ
    # --------------------------------------------------------------------------

    group_stats = {}

    for url in found:

        group = get_group(url)

        group_stats[group] = (
            group_stats.get(group, 0) + 1
        )

    log.info("-" * 65)
    log.info("КАНАЛЫ ПО ГРУППАМ")

    for group, count in group_stats.items():

        log.info(
            "%s: %d",
            group,
            count
        )


# ==============================================================================
#                              MAIN
# ==============================================================================

def main():

    log.info("=" * 65)
    log.info("ПОИСК РУССКИХ КАНАЛОВ НА УЗЛЕ")
    log.info("Узел: %s", IP)
    log.info("Дата: %s", datetime.now())
    log.info("=" * 65)

    # --------------------------------------------------------------------------
    # ЭТАП 1. Загрузка EPG
    # --------------------------------------------------------------------------

    all_epg = load_epg()

    russian_epg = filter_russian_epg(
        all_epg
    )

    # --------------------------------------------------------------------------
    # ЭТАП 2. Формирование очереди
    # --------------------------------------------------------------------------

    queue = build_queue()

    log.info(
        "Всего уникальных URL в очереди: %d",
        len(queue)
    )

    log.info("Начинаем сканирование...\n")

    # --------------------------------------------------------------------------
    # ЭТАП 3. Сканирование
    # --------------------------------------------------------------------------

    found = []

    last_report = time.time()

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {}

        while queue or futures:

            while queue and len(futures) < MAX_WORKERS:

                url = queue.popleft()

                future = executor.submit(
                    check_url,
                    url
                )

                futures[future] = url

            if not futures:
                break

            completed = as_completed(
                list(futures)
            )

            for future in completed:

                url = futures.pop(future)

                try:

                    result = future.result()

                except Exception as error:

                    log.error(
                        "Ошибка обработки %s: %s",
                        url,
                        error
                    )

                    continue

                if result:

                    log.info(
                        "[НАЙДЕН] %s",
                        result
                    )

                    found.append(result)

                # Периодический отчёт
                now = time.time()

                if now - last_report >= 12:

                    log.info(
                        "Прогресс → проверено: %d | "
                        "найдено: %d | ошибок: %d | "
                        "некорректных: %d | осталось: %d",

                        stats["checked"],
                        stats["ok"],
                        stats["errors"],
                        stats["bad"],
                        len(queue)
                    )

                    last_report = now

    # --------------------------------------------------------------------------
    # ЭТАП 4. Удаление дублей
    # --------------------------------------------------------------------------

    found[:] = list(
        dict.fromkeys(found)
    )

    # --------------------------------------------------------------------------
    # ЭТАП 5. Сопоставление EPG
    # --------------------------------------------------------------------------

    log.info("=" * 65)
    log.info("СОПОСТАВЛЕНИЕ С EPG ONE")

    matches = match_epg(
        found,
        russian_epg
    )

    # --------------------------------------------------------------------------
    # ЭТАП 6. Сохранение
    # --------------------------------------------------------------------------

    save_results(
        found,
        matches,
        russian_epg
    )

    # --------------------------------------------------------------------------
    # ИТОГ
    # --------------------------------------------------------------------------

    log.info("=" * 65)
    log.info("ИТОГОВЫЙ РЕЗУЛЬТАТ")
    log.info("-" * 65)

    log.info(
        "Проверено URL: %d",
        stats["checked"]
    )

    log.info(
        "Найдено рабочих потоков: %d",
        len(found)
    )

    log.info(
        "Ошибок соединения: %d",
        stats["errors"]
    )

    log.info(
        "Некорректных ответов: %d",
        stats["bad"]
    )

    log.info(
        "Каналов EPG: %d",
        len(russian_epg)
    )

    log.info(
        "Совпадений EPG: %d",
        len(matches)
    )

    log.info("-" * 65)

    log.info("СОЗДАННЫЕ ФАЙЛЫ:")

    log.info(
        "  all_streams.m3u — ЕДИНЫЙ ПЛЕЙЛИСТ"
    )

    log.info(
        "  working_streams.txt — адреса потоков"
    )

    log.info(
        "  streams_report.txt — подробный отчёт"
    )

    log.info(
        "  epg_russian_channels.txt — каталог EPG"
    )

    log.info(
        "  epg_unmatched.txt — несопоставленные каналы"
    )

    log.info(
        "  finder.log — журнал работы"
    )

    log.info("=" * 65)


if __name__ == "__main__":
    main()
