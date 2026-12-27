#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import requests
from urllib.parse import urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import csv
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
PORTS = [16063] + list(range(16060, 16066))

EPG_URL = "http://epg.one/epg2.xml.gz"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    "Connection": "keep-alive",
}

TIMEOUT = 11
MAX_WORKERS = 12
MAX_DEPTH = 3
MAX_EPG_OTHER = 700

# ==============================================================================
#                              ЛОГИРОВАНИЕ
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

# ==============================================================================

session = requests.Session()
session.headers.update(HEADERS)

visited = set()
found_playlists = []
all_results = []
stats = {
    "checked": 0,
    "ok_200": 0,
    "errors": 0,
    "m3u8_found": 0,
}


def safe_get(url, timeout=TIMEOUT):
    try:
        r = session.get(url, timeout=timeout, allow_redirects=True)
        return r
    except requests.RequestException as e:
        return None


def check_url(url):
    if url in visited:
        return None
    visited.add(url)

    r = safe_get(url)
    stats["checked"] += 1

    if r is None:
        stats["errors"] += 1
        item = {
            "url": url,
            "status": "ERROR",
            "type": "",
            "length": "",
            "final_url": "",
            "playlist": "",
            "is_m3u8": False
        }
        all_results.append(item)
        return item

    content = ""
    is_m3u8 = False
    ctype = r.headers.get("Content-Type", "").lower()

    if r.status_code == 200:
        stats["ok_200"] += 1
        text = r.text[:450000] if r.text else ""
        if (
            "m3u8" in url.lower()
            or "mpegurl" in ctype
            or "application/vnd.apple.mpegurl" in ctype
            or text.strip().startswith("#EXTM3U")
        ):
            is_m3u8 = True
            content = text
            stats["m3u8_found"] += 1

    item = {
        "url": url,
        "status": r.status_code,
        "type": r.headers.get("Content-Type", ""),
        "length": r.headers.get("Content-Length", ""),
        "final_url": r.url,
        "playlist": content,
        "is_m3u8": is_m3u8
    }
    all_results.append(item)
    return item


def extract_from_playlist(content, base_url):
    links = set()
    for line in content.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("http"):
            links.add(line)
        else:
            links.add(urljoin(base_url, line))
    return links


def discover_directory(url):
    r = safe_get(url)
    if r is None or r.status_code != 200:
        return []

    text = r.text
    found = []

    hrefs = re.findall(r'href=["\']([^"\']+)["\']', text, re.I)
    for h in hrefs:
        if h.startswith(("?", "#")) or h in (".", "..", "../"):
            continue
        full = urljoin(url, h)
        found.append(full)

    for line in text.splitlines():
        line = line.strip()
        if line.endswith("/") or ".m3u8" in line.lower():
            full = urljoin(url, line)
            found.append(full)

    return list(set(found))


def normalize_name(name: str) -> str:
    name = name.lower().strip()
    name = re.sub(r'\s+(hd|fhd|4k|sd|orig|ua|rs|ru|tv)$', '', name, flags=re.I)
    name = re.sub(r'[+\s]+', '-', name)
    name = re.sub(r'[^a-z0-9а-яё\-]', '', name)
    name = re.sub(r'-+', '-', name).strip('-')
    return name


def load_epg_names():
    log.info("Скачиваем EPG: %s", EPG_URL)
    try:
        r = session.get(EPG_URL, timeout=90)
        r.raise_for_status()
        data = gzip.decompress(r.content)
        text = data.decode("utf-8", errors="ignore")
    except Exception as e:
        log.error("Не удалось скачать EPG: %s", e)
        return [], []

    names = set()
    for m in re.finditer(r'<display-name[^>]*>([^<]+)</display-name>', text):
        raw = m.group(1).strip()
        if raw and len(raw) > 1:
            names.add(raw)

    log.info("В EPG найдено уникальных названий: %d", len(names))

    priority_keywords = [
        "viju", "vijuplus", "viju+",
        "россия", "russia", "rossiya", "рф", "russian",
        "кино", "kino", "cinema", "фильм", "film",
        "ужас", "horror", "scream", "thriller", "триллер", "ujas", "uzhas",
        "роман", "roman", "romance", "романтик", "novella", "новелла", "novel",
        "сериал", "serial", "series",
        "премьер", "premiere", "premier",
        "детектив", "bestseller", "бестселлер",
        "настрой", "nastroy", "nastroj",
        "tv1000", "explore", "history", "nature", "planet",
        "матч", "match", "нтв", "ntv", "стс", "sts", "ctc", "тнт", "tnt",
        "пятница", "pyatnica", "friday", "первый", "perviy", "1tv", "pervyy",
        "карусель", "karusel", "детский", "detskiy", "мульти", "mult",
        "звезда", "zvezda", "мир", "mir", "культура", "kultura",
        "рен", "ren", "домашний", "domashniy", "че", "che",
        "еда", "eda", "кухня", "kuhnya", "food", "gastronom",
        "ключ", "klyuch", "kluch", "key-tv", "key tv",
        "тв3", "tv3", "tv-3", "тв-3",
    ]

    priority = []
    other = []

    for n in sorted(names):
        low = n.lower()
        if any(k in low for k in priority_keywords):
            priority.append(n)
        else:
            other.append(n)

    selected_other = other[:MAX_EPG_OTHER]
    log.info("Приоритетных из EPG: %d", len(priority))
    log.info("Остальных взято: %d", len(selected_other))
    return priority, selected_other


def get_channel_name(url: str) -> str:
    try:
        path = url.split("//")[-1]
        path = "/".join(path.split("/")[1:])
        if path.endswith("index.m3u8"):
            name = path.split("/")[-2] if "/" in path else path
        else:
            name = path.split("/")[-1]
        name = name.replace(".m3u8", "").replace("_", " ").replace("-", " ")
        return name.title() if name else "Unknown"
    except Exception:
        return "Unknown"


def crawl():
    queue = deque()

    for port in PORTS:
        base = f"http://{IP}:{port}"
        start_points = [
            base + "/",
            base + "/streams/media/",
            base + "/streams/",
            base + "/hls/",
            base + "/live/",
            base + "/channels/",
            base + "/iptv/",
            base + "/tv/",
            base + "/playlist.m3u8",
            base + "/channels.m3u8",
            base + "/index.m3u8",
        ]
        for u in start_points:
            queue.append((u, 0))

    manual_priority = [
        # Федеральные
        "rossiya-1", "rossiya-24", "rossiya-kultura", "rossiya-21",
        "russia-1", "russia-24", "rtr", "1tv", "perviy", "pervyy", "perviy-channel",
        "ntv", "ntv-hd", "5-tv", "pyatyy", "tvc", "tv-centr", "zvezda", "mir",

        # Матч
        "match-tv", "match", "matchtv",
        "match-football-1", "match-football-2", "match-football-3",
        "match-premier", "match-strana", "match-planeta", "match-boets",

        # Развлекательные
        "sts", "ctc", "ctc-hd", "tnt", "tnt-hd", "tnt4",
        "pyatnica", "friday", "pyatnica-hd",
        "domashniy", "domashniy-hd", "che", "che-tv", "super",
        "ren-tv", "rentv", "ren", "yu", "u-tv",

        # ТВ3
        "tv3", "tv-3", "tv3-hd", "tv-3-hd",
        "tv3-international", "tv3-int", "tv3-international-hd",
        "tv3-belarus", "tv3-bel", "tv3-by", "tv3-belarus-hd",
        "tv3-russia", "tv3-ru",

        # Viju
        "viju", "viju-plus", "vijuplus", "viju+",
        "viju-comedy", "viju-megahit", "viju-premiere", "viju-premier",
        "viju-serial", "viju-sport", "viju-planet",
        "viju-explore", "viju-history", "viju-nature",
        "viju-tv1000", "viju-tv1000-action", "viju-tv1000-russkoe",
        "viju-tv1000-novella", "viju-novella", "viju-novela",
        "viju-romantika", "viju-romantic", "viju-romance",

        # Кино
        "kinosemya", "kino-semya", "kinosvidanie", "kino-svidanie",
        "kinohit", "kino-hit", "kinopremera", "kinopremiera", "kino-premera",
        "dom-kino", "domkino", "dom-kino-premium", "domkino-premium",
        "nashe-novoe-kino", "nashe-kino",
        "russkiy-bestseller", "russkiy-detektiv", "russkiy-roman",
        "russkiy-roman-hd", "russian-roman", "moya-planeta", "moya-planeta-hd",

        # Ужасы
        "kinoujas", "kino-ujas", "kino-horror", "horror", "horror-hd",
        "scream", "scream-tv", "scream-hd",
        "ujas", "uzhasy", "horror-channel", "tv-1000-action",

        # Еда
        "eda", "eda-hd", "eda-tv", "kuhnya", "kuhnya-tv", "kuhnya-hd",
        "eda-premium", "gastronomiya", "food", "food-tv",

        # Ключ ТВ
        "klyuch", "kluch", "klyuch-tv", "kluch-tv", "key-tv", "key",
        "klyuch-hd", "kluch-hd", "klyuch-tv-hd", "kluch-tv-hd",

        # Настрой кино
        "nastroy-kino", "nastroj-kino", "nastroykino", "nastrojkino",
        "настрой-кино", "настройкино", "nastroy_kino",

        # Детские и прочее
        "karusel", "karusel-hd", "detskiy", "detskiy-mir", "mult", "ani",
        "ohota-i-rybalka", "usadba", "drive", "avto-plus",
        "muz-tv", "ru-tv", "bridge-tv", "europa-plus",
    ]

    epg_priority, epg_other = load_epg_names()

    all_names = set()
    for n in manual_priority:
        all_names.add(n)
        all_names.add(n.replace("-", ""))
        all_names.add(n.replace("-", "_"))

    for n in epg_priority + epg_other:
        norm = normalize_name(n)
        if norm and len(norm) > 2:
            all_names.add(norm)
            all_names.add(norm.replace("-", ""))
            all_names.add(norm.replace("-", "_"))

    resolutions = [
        "",
        "_720x576", "_1280x720", "_1920x1080",
        "_sd", "_hd", "_fhd", "_4k",
        "_576", "_720", "_1080", "_360",
        "-sd", "-hd", "-fhd", "-4k",
        "_SD", "_HD", "_FHD",
    ]

    log.info("Уникальных базовых имён для поиска: %d", len(all_names))
    log.info("Генерируем варианты URL...")

    generated = 0
    for port in PORTS:
        base = f"http://{IP}:{port}"
        media = base + "/streams/media/"

        for name in all_names:
            for res in resolutions:
                variants = [
                    f"{media}{name}{res}/index.m3u8",
                    f"{media}{name}{res}.m3u8",
                    f"{media}{name}{res}/",
                    f"{base}/streams/{name}{res}/index.m3u8",
                    f"{base}/streams/{name}{res}.m3u8",
                    f"{base}/hls/{name}{res}/index.m3u8",
                    f"{base}/live/{name}{res}/index.m3u8",
                    f"{base}/channels/{name}{res}/index.m3u8",
                ]
                for v in variants:
                    queue.append((v, 0))
                    generated += 1

    log.info("Всего URL поставлено в очередь: %d", generated)
    log.info("Начинаем проверку...\n")

    last_report = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {}

        while queue or futures:
            while queue and len(futures) < MAX_WORKERS * 2:
                url, depth = queue.popleft()
                if url in visited or depth > MAX_DEPTH:
                    continue
                futures[executor.submit(check_url, url)] = (url, depth)

            if not futures:
                break

            for future in as_completed(futures):
                url, depth = futures.pop(future)
                item = future.result()
                if item is None:
                    continue

                status = item["status"]
                mark = "✓" if status == 200 else "✗"

                if status == 200 and item["is_m3u8"]:
                    log.info("[%s %s] %s", mark, status, url)
                else:
                    # Чтобы не засорять лог — показываем только интересное + периодический прогресс
                    pass

                if status != 200:
                    continue

                if item["is_m3u8"] and item["playlist"]:
                    found_playlists.append(item)
                    links = extract_from_playlist(item["playlist"], url)
                    for link in links:
                        if link not in visited and depth + 1 <= MAX_DEPTH:
                            queue.append((link, depth + 1))

                if url.endswith("/") or "text/html" in item.get("type", ""):
                    children = discover_directory(url)
                    for child in children:
                        if child not in visited and depth + 1 <= MAX_DEPTH:
                            queue.append((child, depth + 1))

            # Периодический отчёт по шкале прогресса
            now = time.time()
            if now - last_report > 8:
                log.info(
                    "Прогресс: проверено %d | 200 OK: %d | m3u8: %d | ошибок: %d | в очереди: %d",
                    stats["checked"], stats["ok_200"], stats["m3u8_found"],
                    stats["errors"], len(queue)
                )
                last_report = now

            time.sleep(0.015)


def save_results():
    log.info("Сохраняем результаты...")

    with open("stream_full_report.csv", "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["url", "status", "type", "length", "final_url", "is_m3u8"]
        )
        writer.writeheader()
        for x in all_results:
            writer.writerow({k: x.get(k, "") for k in writer.fieldnames})

    with open("working_streams.txt", "w", encoding="utf-8") as f:
        for p in found_playlists:
            f.write(p["url"] + "\n")

    with open("streams_report.txt", "w", encoding="utf-8") as f:
        f.write("=" * 70 + "\n")
        f.write("  ОТЧЁТ ПО ПОТОКАМ\n")
        f.write("  Русские + Кино + Ужасы + Viju + Еда + Ключ + ТВ3\n")
        f.write(f"  Дата:   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"  Сервер: {IP}\n")
        f.write(f"  Порты:  {PORTS}\n")
        f.write("=" * 70 + "\n\n")

        f.write("СТАТИСТИКА:\n")
        f.write(f"  Всего проверено URL : {stats['checked']}\n")
        f.write(f"  Ответов 200 OK      : {stats['ok_200']}\n")
        f.write(f"  Найдено m3u8        : {stats['m3u8_found']}\n")
        f.write(f"  Ошибок / таймаутов  : {stats['errors']}\n\n")

        if not found_playlists:
            f.write("Рабочих потоков не найдено.\n")
            f.write("Возможные причины:\n")
            f.write("  - сервер недоступен с вашей сети\n")
            f.write("  - порты закрыты / firewall\n")
            f.write("  - требуется VPN или определённый провайдер\n")
        else:
            priority_keywords = [
                "viju", "rossiya", "russia", "kino", "horror", "scream",
                "roman", "novella", "romant", "nastroy", "ujas",
                "eda", "kuhnya", "klyuch", "kluch", "tv3", "tv-3", "match", "ntv"
            ]

            priority = []
            other = []

            for p in found_playlists:
                url_low = p["url"].lower()
                if any(k in url_low for k in priority_keywords):
                    priority.append(p)
                else:
                    other.append(p)

            f.write("=== ПРИОРИТЕТНЫЕ ===\n\n")
            if priority:
                for i, p in enumerate(priority, 1):
                    name = get_channel_name(p["url"])
                    f.write(f"{i:3}. {name}\n")
                    f.write(f"     {p['url']}\n")
                    f.write(f"     Status: {p['status']} | Type: {p['type']}\n\n")
            else:
                f.write("  (не найдено)\n\n")

            f.write("\n=== ОСТАЛЬНЫЕ НАЙДЕННЫЕ ПОТОКИ ===\n\n")
            if other:
                for i, p in enumerate(other, 1):
                    name = get_channel_name(p["url"])
                    f.write(f"{i:3}. {name}\n")
                    f.write(f"     {p['url']}\n\n")
            else:
                f.write("  (нет)\n")

    with open("all_streams.m3u", "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        f.write("#PLAYLIST:Russian + Cinema + Horror + Viju + Eda + Klyuch + TV3\n")
        f.write(f"#Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"#Source: {IP}\n\n")

        priority_keywords = [
            "viju", "rossiya", "russia", "kino", "horror", "scream",
            "roman", "novella", "romant", "nastroy", "ujas",
            "eda", "kuhnya", "klyuch", "kluch", "tv3", "tv-3"
        ]

        for p in found_playlists:
            name = get_channel_name(p["url"])
            if any(k in p["url"].lower() for k in priority_keywords):
                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(p["url"] + "\n")

        for p in found_playlists:
            name = get_channel_name(p["url"])
            if not any(k in p["url"].lower() for k in priority_keywords):
                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(p["url"] + "\n")

    log.info("=" * 60)
    log.info("Проверено URL      : %d", stats["checked"])
    log.info("Ответов 200 OK     : %d", stats["ok_200"])
    log.info("Найдено m3u8       : %d", stats["m3u8_found"])
    log.info("Ошибок             : %d", stats["errors"])
    log.info("Файлы: all_streams.m3u | streams_report.txt | working_streams.txt | stream_full_report.csv | finder.log")
    log.info("=" * 60)


if __name__ == "__main__":
    log.info("=" * 60)
    log.info("  ПОЛНЫЙ ПОИСК ПОТОКОВ")
    log.info("  Русские + Кино + Ужасы + Viju + Еда + Ключ ТВ + ТВ3")
    log.info("  IP:    %s", IP)
    log.info("  Порты: %s", PORTS)
    log.info("=" * 60)

    crawl()
    save_results()

    log.info("Готово.")