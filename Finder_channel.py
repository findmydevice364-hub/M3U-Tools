#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque, defaultdict
import re
import time
import gzip
import logging
from datetime import datetime
import sys

# ==============================================================================
#                              НАСТРОЙКИ
# ==============================================================================

IP = "193.30.239.250"
EPG_URL = "http://epg.one/epg2.xml.gz"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
}

TIMEOUT = 8
MAX_WORKERS = 5
REQUEST_DELAY = 0.06
MAX_CHANNELS_PER_PORT = 250          # увеличено, чтобы покрыть \~700 каналов

# ==============================================================================
#                    КАРТА: ПОРТ → ЖАНР (расширенные ключевые слова)
# ==============================================================================

PORT_RULES = {
    16065: {  # Кино / Развлечения
        "name": "Кино / Развлечения",
        "keywords": [
            "кино", "kino", "cinema", "фильм", "film", "viju", "amedia", "eurokino",
            "kinosemya", "kinosvidanie", "kinohit", "komediya", "comedy", "комедия",
            "horror", "ужас", "scream", "роман", "roman", "novella", "новелла",
            "сериал", "serial", "series", "premiere", "premier", "премьер",
            "star-cinema", "star-family", "muzhskoe", "мужское", "extreme",
            "bestseller", "бестселлер", "detektiv", "детектив", "romant", "романтик",
            "dom-kino", "domkino", "nashe", "наше", "hit", "premium"
        ]
    },
    16064: {  # Спорт
        "name": "Спорт",
        "keywords": [
            "match", "матч", "khl", "спорт", "sport", "football", "футбол",
            "hockey", "хоккей", "boks", "бокс", "arena", "premier", "premer",
            "strana", "planeta", "boets", "боец"
        ]
    },
    16063: {  # Федеральные + познавательные + общие
        "name": "Федеральные / Познавательные / Общие",
        "keywords": [
            "rossiya", "russia", "россия", "1tv", "perviy", "первый", "pervyy",
            "ntv", "нтв", "zvezda", "звезда", "мир", "mir", "karusel", "карусель",
            "planeta", "планета", "istoriya", "история", "dikiy", "дикий",
            "eda", "еда", "kuhnya", "кухня", "klyuch", "ключ", "kluch",
            "tv3", "тв3", "культура", "kultura", "domashniy", "домашний",
            "pyatnica", "пятница", "ren", "рен", "sts", "стс", "ctc",
            "tnt", "тнт", "che", "че", "super", "ю", "yu", "otv",
            "5-tv", "пять", "tvc", "твц", "cent",
            # всё остальное российское тоже сюда как fallback
            "ru", "russian", "рф"
        ]
    },
    16062: {  # Спортивные подписки
        "name": "Спорт (подписки)",
        "keywords": ["match", "матч", "boks", "бокс", "planeta", "strana", "premer", "boets"]
    },
    16061: {  # Фильмовые пакеты
        "name": "Фильмовые пакеты",
        "keywords": [
            "amedia", "kino", "кино", "hit", "premium", "kineko", "komediya",
            "muzhskoe", "star", "cinema", "family", "eurokino", "comedy"
        ]
    },
    16060: {  # Отдельные трансляции
        "name": "Отдельные трансляции",
        "keywords": ["match", "матч", "strana", "planeta", "premer"]
    },
}

RESOLUTIONS = ["_720x576", "_1920x1080", "_hd", "_fhd", ""]

# ==============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("finder.log", encoding="utf-8", mode="w")
    ]
)
log = logging.getLogger("finder")

session = requests.Session()
session.headers.update(HEADERS)
adapter = HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=Retry(total=1, backoff_factor=0.3))
session.mount("http://", adapter)

visited = set()
found_playlists = []
stats = {"checked": 0, "ok_200": 0, "m3u8_found": 0, "errors": 0}


def safe_get(url):
    try:
        r = session.get(url, timeout=TIMEOUT, allow_redirects=True)
        time.sleep(REQUEST_DELAY)
        return r
    except requests.RequestException:
        time.sleep(REQUEST_DELAY)
        return None


def check_url(url):
    if url in visited:
        return None
    visited.add(url)

    r = safe_get(url)
    stats["checked"] += 1

    if r is None:
        stats["errors"] += 1
        return None

    if r.status_code == 200:
        stats["ok_200"] += 1
        text = r.text[:100000] if r.text else ""
        if text.strip().startswith("#EXTM3U") or "m3u8" in url.lower():
            stats["m3u8_found"] += 1
            return {"url": url, "status": 200, "is_m3u8": True}
    return None


def normalize_name(name: str) -> str:
    name = name.lower().strip()
    name = re.sub(r'\s+(hd|fhd|4k|sd|orig|ua|rs|ru|tv)$', '', name, flags=re.I)
    name = re.sub(r'[+\s]+', '-', name)
    name = re.sub(r'[^a-z0-9а-яё\-]', '', name)
    name = re.sub(r'-+', '-', name).strip('-')
    return name


def load_russian_channels_from_epg():
    log.info("Скачиваем EPG: %s", EPG_URL)
    try:
        r = session.get(EPG_URL, timeout=80)
        r.raise_for_status()
        data = gzip.decompress(r.content)
        text = data.decode("utf-8", errors="ignore")
    except Exception as e:
        log.error("Не удалось скачать EPG: %s", e)
        return []

    names = set()
    for m in re.finditer(r'<display-name[^>]*>([^<]+)</display-name>', text):
        raw = m.group(1).strip()
        if raw and len(raw) > 1:
            names.add(raw)

    log.info("Всего названий в EPG: %d", len(names))

    # Более широкий фильтр российских каналов
    russian_keywords = [
        "россия", "russia", "rossiya", "рф", "russian", "ru ",
        "первый", "perviy", "1tv", "нтв", "ntv", "матч", "match",
        "стс", "sts", "ctc", "тнт", "tnt", "пятница", "pyatnica",
        "кино", "kino", "viju", "amedia", "карусель", "karusel",
        "звезда", "zvezda", "мир", "mir", "культура", "kultura",
        "еда", "eda", "ключ", "klyuch", "kluch", "тв3", "tv3",
        "история", "istoriya", "планета", "planeta", "детектив",
        "бестселлер", "роман", "сериал", "ужас", "horror",
        "домашний", "domashniy", "рен", "ren", "че", "ю", "super",
        "музыка", "muz", "детский", "detskiy", "мульти", "mult"
    ]

    russian = []
    for n in sorted(names):
        low = n.lower()
        # Берём всё, где есть русские буквы или ключевые слова
        has_cyrillic = bool(re.search(r'[а-яё]', low))
        has_keyword = any(k in low for k in russian_keywords)
        if has_cyrillic or has_keyword:
            russian.append(n)

    log.info("Отобрано российских / релевантных каналов: %d", len(russian))
    return russian


def assign_to_ports(channel_names):
    port_channels = defaultdict(set)

    for name in channel_names:
        norm = normalize_name(name)
        if not norm or len(norm) < 2:
            continue

        assigned = False
        for port, rule in PORT_RULES.items():
            if any(kw in norm for kw in rule["keywords"]):
                port_channels[port].add(norm)
                port_channels[port].add(norm.replace("-", ""))
                port_channels[port].add(norm.replace("-", "_"))
                assigned = True
                break  # один канал — в одну основную группу

        # Fallback — в федеральные
        if not assigned:
            port_channels[16063].add(norm)
            port_channels[16063].add(norm.replace("-", ""))

    # Ограничиваем
    for port in list(port_channels.keys()):
        channels = list(port_channels[port])[:MAX_CHANNELS_PER_PORT]
        port_channels[port] = channels
        log.info("Порт %d (%s): %d каналов", 
                 port, PORT_RULES.get(port, {}).get("name", "?"), len(channels))

    return port_channels


def get_channel_name(url: str) -> str:
    try:
        path = url.split("/streams/media/")[-1]
        name = path.split("/")[0].replace(".m3u8", "")
        return name.replace("_", " ").replace("-", " ").title()
    except Exception:
        return "Unknown"


def main():
    log.info("=" * 60)
    log.info("  ПОИСК \~700 РОССИЙСКИХ КАНАЛОВ ИЗ EPG")
    log.info("  IP: %s", IP)
    log.info("=" * 60)

    russian_names = load_russian_channels_from_epg()
    if not russian_names:
        log.error("Не удалось получить каналы из EPG")
        return

    port_map = assign_to_ports(russian_names)

    queue = deque()
    for port, channels in port_map.items():
        for name in channels:
            for res in RESOLUTIONS:
                url = f"http://{IP}:{port}/streams/media/{name}{res}/index.m3u8"
                queue.append(url)

    log.info("Всего URL в очереди: %d", len(queue))
    log.info("Начинаем проверку...\n")

    last_report = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {}

        while queue or futures:
            while queue and len(futures) < MAX_WORKERS:
                url = queue.popleft()
                if url in visited:
                    continue
                futures[executor.submit(check_url, url)] = url

            if not futures:
                break

            for future in as_completed(futures):
                url = futures.pop(future)
                item = future.result()
                if item:
                    log.info("[+] %s", url)
                    found_playlists.append(item)

            now = time.time()
            if now - last_report > 15:
                log.info(
                    "Прогресс: проверено %d | 200: %d | m3u8: %d | ошибок: %d | очередь: %d",
                    stats["checked"], stats["ok_200"], stats["m3u8_found"],
                    stats["errors"], len(queue)
                )
                last_report = now

    unique = {p["url"]: p for p in found_playlists}
    found_playlists = list(unique.values())

    log.info("Сохраняем результаты...")

    with open("working_streams.txt", "w", encoding="utf-8") as f:
        for p in found_playlists:
            f.write(p["url"] + "\n")

    with open("streams_report.txt", "w", encoding="utf-8") as f:
        f.write("=" * 70 + "\n")
        f.write("  ОТЧЁТ: \~700 российских каналов из EPG\n")
        f.write(f"  Дата: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"  Сервер: {IP}\n")
        f.write("=" * 70 + "\n\n")
        f.write(f"Проверено : {stats['checked']}\n")
        f.write(f"Найдено   : {len(found_playlists)}\n\n")

        by_port = defaultdict(list)
        for p in found_playlists:
            try:
                port = int(p["url"].split(":")[2].split("/")[0])
                by_port[port].append(p)
            except Exception:
                pass

        for port in sorted(by_port.keys()):
            group_name = PORT_RULES.get(port, {}).get("name", "Другое")
            f.write(f"\n=== Порт {port} — {group_name} ===\n\n")
            for i, p in enumerate(by_port[port], 1):
                name = get_channel_name(p["url"])
                f.write(f"{i:3}. {name}\n     {p['url']}\n")

    with open("all_streams.m3u", "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        f.write(f"#Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"#Source: {IP} + EPG epg.one (\~700 RU channels)\n\n")
        for p in found_playlists:
            name = get_channel_name(p["url"])
            f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
            f.write(p["url"] + "\n")

    for port, rule in PORT_RULES.items():
        port_streams = [p for p in found_playlists if f":{port}/" in p["url"]]
        if not port_streams:
            continue
        filename = f"genre_{port}_{rule['name'].replace(' ', '_').replace('/', '-')}.m3u"
        with open(filename, "w", encoding="utf-8") as f:
            f.write("#EXTM3U\n")
            f.write(f"#Genre: {rule['name']}\n#Port: {port}\n\n")
            for p in port_streams:
                name = get_channel_name(p["url"])
                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(p["url"] + "\n")
        log.info("Создан: %s (%d каналов)", filename, len(port_streams))

    log.info("=" * 60)
    log.info("Проверено : %d", stats["checked"])
    log.info("Найдено   : %d", len(found_playlists))
    log.info("Готово.")
    log.info("=" * 60)


if __name__ == "__main__":
    main()