import requests
from urllib.parse import urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import csv
import re
import time
import gzip
from datetime import datetime

# ====================== НАСТРОЙКИ ======================

BASE = "http://193.30.239.250:16063"
MEDIA = BASE + "/streams/media/"
EPG_URL = "http://epg.one/epg2.xml.gz"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
}

TIMEOUT = 12
MAX_WORKERS = 14
MAX_DEPTH = 4
MAX_EPG_OTHER = 900          # сколько обычных каналов из EPG брать помимо приоритетных

# =======================================================

session = requests.Session()
session.headers.update(HEADERS)

visited = set()
found_playlists = []
all_results = []


def safe_get(url, timeout=TIMEOUT):
    try:
        r = session.get(url, timeout=timeout, allow_redirects=True)
        return r
    except requests.RequestException:
        return None


def check_url(url):
    if url in visited:
        return None
    visited.add(url)

    r = safe_get(url)
    if r is None:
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
        text = r.text[:500000] if r.text else ""
        if (
            "m3u8" in url.lower()
            or "mpegurl" in ctype
            or "application/vnd.apple.mpegurl" in ctype
            or text.strip().startswith("#EXTM3U")
        ):
            is_m3u8 = True
            content = text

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
        if full.startswith(BASE):
            found.append(full)

    for line in text.splitlines():
        line = line.strip()
        if line.endswith("/") or ".m3u8" in line.lower():
            full = urljoin(url, line)
            if full.startswith(BASE):
                found.append(full)

    return list(set(found))


def normalize_name(name):
    """Превращаем название канала в варианты, подходящие для URL"""
    name = name.lower().strip()
    name = re.sub(r'\s+(hd|fhd|4k|sd|orig|ua|rs|ru)$', '', name, flags=re.I)
    name = re.sub(r'[+\s]+', '-', name)
    name = re.sub(r'[^a-z0-9а-яё\-]', '', name)
    name = re.sub(r'-+', '-', name).strip('-')
    return name


def load_epg_names():
    """Скачиваем EPG и извлекаем названия каналов"""
    print("[*] Скачиваем EPG:", EPG_URL)
    try:
        r = session.get(EPG_URL, timeout=90)
        r.raise_for_status()
        data = gzip.decompress(r.content)
        text = data.decode("utf-8", errors="ignore")
    except Exception as e:
        print(f"[!] Не удалось скачать EPG: {e}")
        return [], []

    names = set()
    for m in re.finditer(r'<display-name[^>]*>([^<]+)</display-name>', text):
        raw = m.group(1).strip()
        if raw and len(raw) > 1:
            names.add(raw)

    print(f"[*] В EPG найдено уникальных названий: {len(names)}")

    priority_keywords = [
        "viju", "vijuplus", "viju+",
        "россия 21", "russia 21", "rossiya 21", "россия-21",
        "настрой", "nastroy", "nastroj",
        "кино", "cinema", "serial", "premiere", "megahit",
        "tv1000", "explore", "history", "nature", "planet"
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
    print(f"[*] Приоритетных из EPG: {len(priority)}")
    print(f"[*] Остальных взято: {len(selected_other)}")

    return priority, selected_other


def get_channel_name(url):
    path = url.replace(MEDIA, "").replace(BASE, "").strip("/")
    if path.endswith("index.m3u8"):
        name = path.split("/")[-2] if "/" in path else path
    else:
        name = path.split("/")[-1]
    name = name.replace(".m3u8", "").replace("_", " ").replace("-", " ")
    return name.title() if name else "Unknown"


def crawl():
    queue = deque()

    # Стартовые точки
    start_points = [
        BASE + "/",
        MEDIA,
        BASE + "/streams/",
        BASE + "/hls/",
        BASE + "/live/",
        BASE + "/channels/",
        BASE + "/iptv/",
        BASE + "/tv/",
    ]
    for u in start_points:
        queue.append((u, 0))

    # === Ручные приоритеты ===
    manual_priority = [
        # Россия 21
        "rossiya-21", "russia-21", "rossiya21", "russia21",
        "россия-21", "россия21", "r21", "russia_21", "rossiya_21",

        # Viju / Viju+
        "viju", "viju-plus", "viju+", "vijuplus", "viju_plus",
        "viju-comedy", "viju-megahit", "viju-premiere", "viju-serial",
        "viju-sport", "viju-planet", "viju-explore", "viju-history",
        "viju-nature", "viju-tv1000", "viju-tv1000-action",
        "viju-tv1000-russkoe", "viju-tv1000-novella",

        # Настрой кино
        "nastroy-kino", "nastroj-kino", "nastroykino", "nastrojkino",
        "настрой-кино", "настройкино", "nastroy_kino", "nastroj_kino",
        "kino-nastroy", "nastroykino-hd", "nastroykino-fhd",
    ]

    # === Названия из EPG ===
    epg_priority, epg_other = load_epg_names()

    all_names = set()

    # Добавляем ручные
    for n in manual_priority:
        all_names.add(n)
        all_names.add(n.replace("-", ""))
        all_names.add(n.replace("-", "_"))

    # Добавляем из EPG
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

    print(f"[*] Уникальных базовых имён для поиска: {len(all_names)}")
    print("[*] Генерируем варианты URL...")

    generated = 0
    for name in all_names:
        for res in resolutions:
            variants = [
                f"{MEDIA}{name}{res}/index.m3u8",
                f"{MEDIA}{name}{res}.m3u8",
                f"{MEDIA}{name}{res}/",
                f"{BASE}/streams/{name}{res}/index.m3u8",
                f"{BASE}/streams/{name}{res}.m3u8",
                f"{BASE}/hls/{name}{res}/index.m3u8",
                f"{BASE}/live/{name}{res}/index.m3u8",
                f"{BASE}/channels/{name}{res}/index.m3u8",
            ]
            for v in variants:
                queue.append((v, 0))
                generated += 1

    print(f"[*] Всего URL поставлено в очередь: {generated}")
    print("[*] Начинаем проверку...\n")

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
                print(f"[{mark} {status}] {url}")

                if status != 200:
                    continue

                # Если нашли плейлист — разбираем вложенные ссылки
                if item["is_m3u8"] and item["playlist"]:
                    found_playlists.append(item)
                    links = extract_from_playlist(item["playlist"], url)
                    for link in links:
                        if link not in visited and depth + 1 <= MAX_DEPTH:
                            queue.append((link, depth + 1))

                # Если это директория — пытаемся листить
                if url.endswith("/") or "text/html" in item.get("type", ""):
                    children = discover_directory(url)
                    for child in children:
                        if child not in visited and depth + 1 <= MAX_DEPTH:
                            queue.append((child, depth + 1))

            time.sleep(0.015)


def save_results():
    # ----- CSV -----
    with open("stream_full_report.csv", "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["url", "status", "type", "length", "final_url", "is_m3u8"]
        )
        writer.writeheader()
        for x in all_results:
            writer.writerow({k: x.get(k, "") for k in writer.fieldnames})

    # ----- Простой список -----
    with open("working_streams.txt", "w", encoding="utf-8") as f:
        for p in found_playlists:
            f.write(p["url"] + "\n")

    # ----- Подробный TXT-отчёт -----
    with open("streams_report.txt", "w", encoding="utf-8") as f:
        f.write("=" * 70 + "\n")
        f.write(f"  ОТЧЁТ ПО ПОТОКАМ\n")
        f.write(f"  Дата:   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"  Сервер: {BASE}\n")
        f.write(f"  EPG:    {EPG_URL}\n")
        f.write("=" * 70 + "\n\n")
        f.write(f"Всего проверено URL : {len(all_results)}\n")
        f.write(f"Найдено m3u8        : {len(found_playlists)}\n\n")

        if not found_playlists:
            f.write("Рабочих потоков не найдено.\n")
            f.write("Возможные причины:\n")
            f.write("  - сервер недоступен с вашей сети (firewall / whitelist)\n")
            f.write("  - порт закрыт или сервер выключен\n")
            f.write("  - требуется VPN / определённый провайдер\n")
        else:
            priority_keywords = [
                "viju", "rossiya", "russia", "21",
                "nastroy", "nastroj", "кино", "cinema"
            ]

            priority = []
            other = []

            for p in found_playlists:
                url_low = p["url"].lower()
                if any(k in url_low for k in priority_keywords):
                    priority.append(p)
                else:
                    other.append(p)

            f.write("=== ПРИОРИТЕТНЫЕ (Viju / Россия 21 / Настрой кино и кино-каналы) ===\n\n")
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

    # ----- M3U-плейлист -----
    with open("all_streams.m3u", "w", encoding="utf-8") as f:
        f.write("#EXTM3U\n")
        f.write(f"#PLAYLIST:Streams from {BASE}\n")
        f.write(f"#EPG-source: {EPG_URL}\n")
        f.write(f"#Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n\n")

        priority_keywords = ["viju", "rossiya", "russia", "21", "nastroy", "nastroj"]

        # Сначала приоритетные
        for p in found_playlists:
            name = get_channel_name(p["url"])
            if any(k in p["url"].lower() for k in priority_keywords):
                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(p["url"] + "\n")

        # Потом остальные
        for p in found_playlists:
            name = get_channel_name(p["url"])
            if not any(k in p["url"].lower() for k in priority_keywords):
                f.write(f'#EXTINF:-1 tvg-name="{name}",{name}\n')
                f.write(p["url"] + "\n")

    print("\n" + "=" * 60)
    print(f"Проверено URL      : {len(all_results)}")
    print(f"Найдено m3u8       : {len(found_playlists)}")
    print()
    print("Созданные файлы:")
    print("  • all_streams.m3u          — готовый плейлист (VLC / IPTV)")
    print("  • streams_report.txt       — подробный текстовый отчёт")
    print("  • working_streams.txt      — только рабочие ссылки")
    print("  • stream_full_report.csv   — полный CSV-отчёт")
    print("=" * 60)


if __name__ == "__main__":
    print("=" * 60)
    print("  ПОИСК ПОТОКОВ")
    print(f"  Сервер : {BASE}")
    print(f"  EPG    : {EPG_URL}")
    print("=" * 60)
    print()
    crawl()
    save_results()
    print("\nГотово.")