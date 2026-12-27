
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import time
import logging
from datetime import datetime
import sys

# ==============================================================================
#                              НАСТРОЙКИ
# ==============================================================================

IP = "193.30.239.250"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
}

TIMEOUT = 7
MAX_WORKERS = 4
REQUEST_DELAY = 0.05

# ==============================================================================
#                    РАБОЧАЯ КАРТА УЗЛА
# ==============================================================================

PORT_MAP = {
    16065: {
        "title": "Кино и Развлечения",
        "channels": [
            "extreme", "eurokino", "kinosemya", "kinosvidanie", "viju-megahit",
            "viju", "viju-plus", "vijuplus", "viju-comedy", "viju-premiere",
            "viju-premier", "viju-serial", "viju-planet", "viju-novella",
            "viju-romantika", "viju-romantic", "viju-tv1000",
            "kinohit", "kinopremera", "dom-kino", "domkino",
            "russkiy-roman", "russkiy-bestseller", "russkiy-detektiv",
            "nashe-novoe-kino", "star-cinema", "star-family",
            "kinoujas", "horror", "scream", "ujas",
            "amedia-hit", "amedia-premium", "kineko", "komediya", "muzhskoe-kino",
            "kamedi",
        ]
    },
    16064: {
        "title": "Спорт",
        "channels": [
            "khl", "ntv-serial", "o",
            "match-tv", "match", "match-football-1", "match-football-2",
            "match-football-3", "match-premier", "match-premer",
            "match-planeta", "match-strana", "match-boets", "boks-tv",
        ]
    },
    16063: {
        "title": "Федеральные и Познавательные",
        "channels": [
            "dom-kino-premium-hd", "dikiy", "istoriya", "karusel",
            "moya-planeta", "russkiy-bestseller", "russkiy-detektiv",
            "star-cinema", "star-family",
            "rossiya-1", "rossiya-24", "rossiya-kultura", "1tv", "perviy", "pervyy",
            "ntv", "zvezda", "mir",
            "eda", "kuhnya", "kuhnya-tv",
            "klyuch", "kluch", "klyuch-tv", "kluch-tv", "key-tv",
            "tv3", "tv-3", "tv3-international", "tv3-belarus", "tv3-int",
        ]
    },
    16062: {
        "title": "Спорт (подписки)",
        "channels": [
            "boks-tv", "kamedi", "match-planeta", "match-premer",
            "match-strana", "match-boets",
        ]
    },
    16061: {
        "title": "Фильмовые пакеты",
        "channels": [
            "amedia-hit", "amedia-premium", "kineko", "kinohit",
            "komediya", "muzhskoe-kino",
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

RESOLUTIONS = ["_720x576", "_1920x1080", "_hd", "_fhd", ""]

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

adapter = HTTPAdapter(
    pool_connections=8,
    pool_maxsize=8,
    max_retries=Retry(total=1, backoff_factor=0.25)
)

session.mount("http://", adapter)

visited = set()
found = []

stats = {
    "checked": 0,
    "ok": 0,
    "errors": 0,
}


def check_url(url: str):
    if url in visited:
        return None

    visited.add(url)

    try:
        r = session.get(url, timeout=TIMEOUT, allow_redirects=True)
        time.sleep(REQUEST_DELAY)

        stats["checked"] += 1

        if r.status_code == 200:
            text = (r.text or "")[:60000]

            if text.strip().startswith("#EXTM3U") or "m3u8" in url.lower():
                stats["ok"] += 1
                return url

        return None

    except Exception:
        stats["errors"] += 1
        time.sleep(REQUEST_DELAY)
        return None


def make_name(url: str) -> str:
    try:
        part = url.split("/streams/media/")[-1]
        name = part.split("/")[0].replace(".m3u8", "")
        return name.replace("_", " ").replace("-", " ").title()
    except Exception:
        return "Unknown"


def main():
    log.info("=" * 65)
    log.info("  ПОИСК РУССКИХ КАНАЛОВ НА УЗЛЕ")
    log.info("  Узел : %s", IP)
    log.info("  Дата : %s", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    log.info("=" * 65)

    queue = deque()

    # Формируем очередь строго по карте портов
    for port, data in PORT_MAP.items():

        log.info(
            "Порт %d | %s | каналов в карте: %d",
            port, data["title"], len(data["channels"])
        )

        for name in data["channels"]:

            variants = {
                name,
                name.replace("-", ""),
                name.replace("-", "_"),
            }

            for variant in variants:
                for res in RESOLUTIONS:

                    url = (
                        f"http://{IP}:{port}/streams/media/"
                        f"{variant}{res}/index.m3u8"
                    )

                    queue.append(url)

    total = len(queue)

    log.info("Всего URL поставлено в очередь: %d", total)
    log.info("Начинаем сканирование...\n")

    last_report = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:

        futures = {}

        while queue or futures:

            while queue and len(futures) < MAX_WORKERS:

                url = queue.popleft()

                if url not in visited:
                    futures[executor.submit(check_url, url)] = url

            if not futures:
                break

            for future in as_completed(futures):

                url = futures.pop(future)
                result = future.result()

                if result:
                    log.info("[НАЙДЕН] %s", result)
                    found.append(result)

            # Подробный прогресс
            now = time.time()

            if now - last_report >= 12:

                log.info(
                    "Прогресс → проверено: %d | найдено: %d | ошибок: %d | осталось: %d",
                    stats["checked"],
                    stats["ok"],
                    stats["errors"],
                    len(queue)
                )

                last_report = now

    # Убираем дубли, сохраняем порядок
    # ИСПРАВЛЕНО: изменяем содержимое списка, не переопределяя переменную
    found[:] = list(dict.fromkeys(found))

    # =========================================================================
    #                           СОХРАНЕНИЕ
    # =========================================================================

    log.info("\nСохраняем результаты...")

    # 1. Простой список
    with open("working_streams.txt", "w", encoding="utf-8") as f:

        for url in found:
            f.write(url + "\n")

    # 2. Подробный текстовый отчёт
    with open("streams_report.txt", "w", encoding="utf-8") as f:

        f.write("=" * 70 + "\n")
        f.write("  ОТЧЁТ ПО НАЙДЕННЫМ ПОТОКАМ\n")
        f.write(f"  Узел  : {IP}\n")
        f.write(f"  Дата  : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write("=" * 70 + "\n\n")

        f.write(f"Всего проверено URL : {stats['checked']}\n")
        f.write(f"Успешно найдено     : {len(found)}\n")
        f.write(f"Ошибок / таймаутов  : {stats['errors']}\n\n")

        if not found:

            f.write("Рабочих потоков не обнаружено.\n")

        else:

            # Группируем по портам
            by_port = {}

            for url in found:

                try:
                    port = url.split(":")[2].split("/")[0]
                    by_port.setdefault(port, []).append(url)

                except Exception:
                    by_port.setdefault("unknown", []).append(url)

            for port in sorted(by_port.keys()):

                title = (
                    PORT_MAP.get(int(port), {}).get("title", "Другое")
                    if port.isdigit()
                    else "Другое"
                )

                f.write(f"\n=== Порт {port} — {title} ===\n\n")

                for i, url in enumerate(by_port[port], 1):

                    name = make_name(url)

                    f.write(f"{i:3}. {name}\n")
                    f.write(f"     {url}\n\n")

    # 3. Основной M3U плейлист
    with open("all_streams.m3u", "w", encoding="utf-8") as f:

        f.write("#EXTM3U\n")
        f.write(f"#PLAYLIST:Русские каналы с узла {IP}\n")
        f.write(f"#Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")

        for url in found:

            name = make_name(url)

            f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
            f.write(url + "\n")

    # 4. Отдельные плейлисты по портам/жанрам
    by_port = {}

    for url in found:

        try:
            port = int(url.split(":")[2].split("/")[0])
            by_port.setdefault(port, []).append(url)

        except Exception:
            continue

    for port, urls in by_port.items():

        title = PORT_MAP.get(port, {}).get("title", f"port_{port}")

        safe_title = title.replace(" ", "_").replace("/", "-")
        filename = f"genre_{port}_{safe_title}.m3u"

        with open(filename, "w", encoding="utf-8") as f:

            f.write("#EXTM3U\n")
            f.write(f"#Genre: {title}\n")
            f.write(f"#Port: {port}\n\n")

            for url in urls:

                name = make_name(url)

                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(url + "\n")

        log.info(
            "Создан жанровый плейлист: %s (%d шт.)",
            filename, len(urls)
        )

    # =========================================================================
    log.info("=" * 65)
    log.info("ИТОГО")
    log.info("  Проверено URL : %d", stats["checked"])
    log.info("  Найдено       : %d", len(found))
    log.info("  Ошибок        : %d", stats["errors"])
    log.info("-" * 65)

    log.info("Файлы:")
    log.info("  • all_streams.m3u          — общий плейлист")
    log.info("  • streams_report.txt       — подробный отчёт")
    log.info("  • working_streams.txt      — просто список ссылок")
    log.info("  • genre_*.m3u              — плейлисты по жанрам")
    log.info("  • finder.log               — полный лог")

    log.info("=" * 65)


if __name__ == "__main__":
    main()
