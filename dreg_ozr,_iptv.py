#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ДРЕГ СЦК «СКАЛА» — оперативный монитор ОЗР относительно московской сетки (+0).

[ИЗМЕРЕНО] Технический lead HLS по PROGRAM-DATE-TIME + длительность последнего сегмента.
[РАСЧЁТ] Сводная статистика и округление.
[ТРЕБУЕТ ПОДТВЕРЖДЕНИЯ] ОЗР по содержанию/сетке вещания: PDT сам по себе не доказывает
часовой сдвиг программы. Для подтверждения сопоставьте эфир с московским контрольным источником.

Запуск:
  pip install requests
  python ozr_skala.py --out-dir OZR_SKALA --period 2 --alarm-sec 90
  python ozr_skala.py --samples 15 --once

Отчёт по вызову:
  touch OZR_SKALA/report.now

Список каналов можно изменить в CHANNELS ниже или передать --m3u playlist.m3u.
"""

import argparse
import csv
import re
import signal
import statistics
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

MSK = timezone(timedelta(hours=3))
UTC = timezone.utc
UA = {"User-Agent": "DREG-SCK-SKALA-OZR/1.0"}
FAST_PERIOD = 2.0
SLOW_PERIOD = 10.0
MAX_BACK_HISTORY_SEC = 600

CHANNELS = [
    ("Первый канал", "https://flussonic.mkpnet.ru/tv-4f9598ab5f91dca4/video.m3u8"),
    ("Россия 1", "https://flussonic.mkpnet.ru/tv-d696bdfd6a0e4373/video.m3u8"),
    ("Россия 24", "https://flussonic.mkpnet.ru/tv-6c5b49dbcf811fc6/video.m3u8"),
    ("5 Канал", "https://flussonic.mkpnet.ru/tv-a5ff8c7a86c8b951/video.m3u8"),
    ("Россия К", "https://flussonic.mkpnet.ru/tv-111deaa2142146ee/video.m3u8"),
    ("Мир24", "https://flussonic.mkpnet.ru/tv-d76fe26181666459/video.m3u8"),
    ("Мир +7", "http://hls.mirtv.cdnvideo.ru/mirtv-parampublish/mirtv7_2500/playlist.m3u8"),
    ("Мир +2", "http://hls.mirtv.cdnvideo.ru/mirtv-parampublish/mirtv2_2500/playlist.m3u8"),
    ("РБК", "https://flussonic.mkpnet.ru/tv-d76fe26181666459/video.m3u8"),
    ("RT Doc HD", "https://flussonic.mkpnet.ru/tv-501eac834b24c3cf/video.m3u8"),
    ("TPO", "https://flussonic.mkpnet.ru/tv-1a9f2076ff8cd0f3/video.m3u8"),
    ("Вместе-РФ", "https://flussonic.mkpnet.ru/tv-33b10cf41a3fb597/video.m3u8"),
    ("ТВЦ", "https://flussonic.mkpnet.ru/tv-b76bb5b80615eed6/video.m3u8"),
    ("НТВ", "https://flussonic.mkpnet.ru/tv-1bc5d712ea5ace74/video.m3u8"),
    ("ТВ-3", "https://flussonic.mkpnet.ru/tv-b9ddf7deb3d25757/video.m3u8"),
    ("Рен-ТВ", "https://flussonic.mkpnet.ru/tv-44dfec2799c5738e/video.m3u8"),
    ("СТС", "https://flussonic.mkpnet.ru/tv-9cb92ea0862cd7b0/video.m3u8"),
    ("CTC Love", "https://flussonic.mkpnet.ru/tv-b9f0884f9a81b8c6/video.m3u8"),
    ("ТНТ 4", "https://flussonic.mkpnet.ru/tv-5f6d3cfda1af8989/video.m3u8"),
    ("Че!", "https://flussonic.mkpnet.ru/tv-cf5a26a180f402ef/video.m3u8"),
    ("Ю", "https://flussonic.mkpnet.ru/tv-3b21847ece4b1c19/video.m3u8"),
    ("ОТР", "https://flussonic.mkpnet.ru/tv-22ed9087cd194d2b/video.m3u8"),
    ("Домашний", "https://flussonic.mkpnet.ru/tv-b515ccce67923f8a/video.m3u8"),
    ("Пятница!", "https://flussonic.mkpnet.ru/tv-7d5e5db805057e8f/video.m3u8"),
    ("8 Канал", "https://flussonic.mkpnet.ru/tv-a308d006109b1c1f/video.m3u8"),
    ("Красная Линия", "https://flussonic.mkpnet.ru/tv-3c6edc849aea7c07/video.m3u8"),
    ("ЛДПР ТВ", "https://flussonic.mkpnet.ru/tv-0a158c4925e60ceb/video.m3u8"),
    ("Точка ТВ", "https://flussonic.mkpnet.ru/tv-297099e2d5179304/video.m3u8"),
    ("Продвижение", "https://flussonic.mkpnet.ru/tv-86cc4bfff941b275/video.m3u8"),
    ("Суббота", "https://flussonic.mkpnet.ru/tv-2e0a7cc949958b60/video.m3u8"),
    ("Успех", "https://flussonic.mkpnet.ru/tv-324fe9acc597fbc1/video.m3u8"),
    ("Info", "http://zunotv.duckdns.org:80/play/Wdm8QBMGDX3Jvw8KU_N_-WZdkJpFbL_KVYgBPAm1_qg/m3u8"),
    ("Amedia HIT", "https://flussonic.mkpnet.ru/tv-8f04998179283ee5/video.m3u8"),
    ("Amedia 2", "https://flussonic.mkpnet.ru/tv-cad19a32f4a82824/video.m3u8"),
    ("viju TV1000", "https://flussonic.mkpnet.ru/tv-aab84159a39fbe84/video.m3u8"),
    ("viju TV1000 Action", "https://flussonic.mkpnet.ru/tv-0991ea2ac6292de8/video.m3u8"),
    ("viju TV1000 Русское", "https://flussonic.mkpnet.ru/tv-7510472b0133abb2/video.m3u8"),
    ("viju+ Comedy", "https://flussonic.mkpnet.ru/tv-c385ec3bab3a3605/video.m3u8"),
    ("viju+ megahit", "https://flussonic.mkpnet.ru/tv-3d1cedf99303d057/video.m3u8"),
    ("viju+ premiere", "https://flussonic.mkpnet.ru/tv-e107d21a90cb808f/video.m3u8"),
    ("Киносат", "https://flussonic.mkpnet.ru/tv-e055808223a74709/video.m3u8"),
    ("Киносвидание", "https://flussonic.mkpnet.ru/tv-be2ba983babad866/video.m3u8"),
    ("Кинохит", "https://flussonic.mkpnet.ru/tv-513b9c22f4277475/video.m3u8"),
    ("Русский Бестселлер", "https://flussonic.mkpnet.ru/tv-ccf8c891702508a7/video.m3u8"),
    ("Русский Детектив", "https://flussonic.mkpnet.ru/tv-2997fed720614567/video.m3u8"),
    ("Русский Роман", "https://flussonic.mkpnet.ru/tv-c90a71c34cc779ac/video.m3u8"),
    (".Black", "https://flussonic.mkpnet.ru/tv-5aad8f3268a56002/video.m3u8"),
    ("Sci Fi", "https://flussonic.mkpnet.ru/tv-e80cc885d4ae14d1/video.m3u8"),
]


def stamp():
    return datetime.now(UTC).astimezone(MSK).strftime("%Y-%m-%dT%H:%M:%S")


def parse_dt(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def safe_name(name):
    return re.sub(r"[^0-9A-Za-zА-Яа-яЁё._-]+", "_", name).strip("_") or "channel"


def read_m3u(path):
    entries, name, url = [], None, None
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if line.startswith("#EXTINF"):
                m = re.search(r",\s*(.*?)\s*$", line)
                name = m.group(1) if m else "Без имени"
            elif line and not line.startswith("#"):
                url = line
                if name:
                    entries.append((name, url))
                name, url = None, None
    return entries


def resolve_variant(session, url):
    # Указанные пользователем адреса video.m3u8 иногда media-плейлисты,
    # иногда master. Если запрос не содержит video.m3u8, добавляем его.
    base = url.rstrip("/")
    if base.endswith(".m3u8"):
        candidate = base
        r = session.get(candidate, timeout=15)
    else:
        candidate = base + "/video.m3u8"
        r = session.get(candidate, timeout=15)
    r.raise_for_status()
    text = r.text
    if "#EXT-X-STREAM-INF" not in text:
        return candidate
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.startswith("#EXT-X-STREAM-INF"):
            for nxt in lines[i + 1:]:
                nxt = nxt.strip()
                if nxt and not nxt.startswith("#") and ".m3u8" in nxt:
                    return requests.compat.urljoin(candidate, nxt)
    return candidate


def measure(session, url):
    r = session.get(url, timeout=15)
    r.raise_for_status()
    body = r.text
    pdts = re.findall(r"#EXT-X-PROGRAM-DATE-TIME:\s*(\S+)", body)
    durations = re.findall(r"#EXTINF:\s*([\d.]+)", body)
    if not pdts:
        raise RuntimeError("PDT отсутствует в media playlist")
    edge = parse_dt(pdts[-1])
    if durations:
        edge += timedelta(seconds=float(durations[-1]))
    now = datetime.now(UTC)
    lead_sec = (edge - now).total_seconds()
    return lead_sec, edge, len(durations)


class DiscreteState:
    def __init__(self):
        self.state = None

    def update(self, value):
        changed = value != self.state
        self.state = value
        return changed


def monitor_one(name, url, out_dir, period, slow_period, alarm_sec, stop_event, once=False, samples=15):
    prefix = safe_name(name)
    fast_path = out_dir / f"{prefix}_fast.csv"
    slow_path = out_dir / f"{prefix}_slow.csv"
    event_path = out_dir / f"{prefix}_events.csv"
    history_path = out_dir / f"{prefix}_predyst"
    report_flag = out_dir / "report.now"

    history = deque()
    state_link = DiscreteState()
    state_pdt = DiscreteState()
    state_alarm = DiscreteState()
    slow_values = []
    variant = None
    fast_tick = slow_tick = time.monotonic()

    with open(fast_path, "a", newline="", encoding="utf-8") as ff, \
         open(slow_path, "a", newline="", encoding="utf-8") as fs, \
         open(event_path, "a", newline="", encoding="utf-8") as fe:
        wf, ws, we = csv.writer(ff), csv.writer(fs), csv.writer(fe)
        if ff.tell() == 0:
            wf.writerow(["msk", "lead_sec", "edge_msk", "segments", "ozr_status"])
        if fs.tell() == 0:
            ws.writerow(["msk", "mean_window_sec", "min_window_sec", "max_window_sec"])
        if fe.tell() == 0:
            we.writerow(["msk", "channel", "state", "lead_sec", "classification"])

        with requests.Session() as s:
            s.headers.update(UA)
            iteration = 0
            while not stop_event.is_set():
                iteration += 1
                try:
                    if variant is None:
                        variant = resolve_variant(s, url)
                    lead, edge, nseg = measure(s, variant)
                    if state_link.update("норма"):
                        we.writerow([stamp(), "связь", "восстановлена", f"{lead:.3f}", ""])
                        fe.flush()
                    if state_pdt.update("есть"):
                        we.writerow([stamp(), "PDT", "доступен", f"{lead:.3f}", ""])
                        fe.flush()
                except Exception as exc:
                    variant = None
                    if state_link.update(f"ошибка: {exc}"):
                        we.writerow([stamp(), "связь", f"ошибка: {exc}", "", ""])
                        fe.flush()
                    print(f"[{stamp()} МСК] [ОШИБКА] {name}: {exc}", flush=True)
                    if once and iteration >= samples:
                        break
                    stop_event.wait(period)
                    continue

                now = datetime.now(UTC)
                now_s = stamp()
                history.append((now, lead))
                while history and (now - history[0][0]).total_seconds() > MAX_BACK_HISTORY_SEC:
                    history.popleft()

                if time.monotonic() - fast_tick >= period:
                    fast_tick = time.monotonic()
                    wf.writerow([now_s, f"{lead:.3f}", edge.astimezone(MSK).isoformat(),
                                 nseg, "PDT lead; ОЗР по сетке требует подтверждения"])
                    ff.flush()

                slow_values.append(lead)
                if time.monotonic() - slow_tick >= slow_period:
                    slow_tick = time.monotonic()
                    ws.writerow([now_s, f"{statistics.mean(slow_values):.3f}",
                                 f"{min(slow_values):.3f}", f"{max(slow_values):.3f}"])
                    fs.flush()
                    slow_values.clear()

                alarm = abs(lead) > alarm_sec
                alarm_state = "тревога" if alarm else "норма"
                if state_alarm.update(alarm_state):
                    we.writerow([now_s, "отклонение_PDT", alarm_state, f"{lead:.3f}",
                                 "техническое отклонение PDT, не подтверждённое ОЗР сетки"])
                    fe.flush()
                    if alarm:
                        out = history_path / f"{prefix}_{now.strftime('%Y%m%d_%H%M%S')}.csv"
                        with open(out, "w", newline="", encoding="utf-8") as fh:
                            wh = csv.writer(fh)
                            wh.writerow(["utc", "msk", "lead_sec"])
                            for t, val in history:
                                wh.writerow([t.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                             t.astimezone(MSK).strftime("%H:%M:%S"),
                                             f"{val:.3f}"])
                        print(f"[{now_s} МСК] ДРЕГ: тревога PDT; предыстория -> {out.name}", flush=True)

                print(f"[{now_s} МСК] [ИЗМЕРЕНО] {name}: PDT lead={lead:+.3f} c; "
                      f"край={edge.astimezone(MSK):%H:%M:%S}; сегментов={nseg} "
                      f"[ОЗР сетки: требует сопоставления]", flush=True)

                if report_flag.exists():
                    try:
                        report_flag.unlink()
                    except OSError:
                        pass
                    report = out_dir / f"report_{prefix}_{now.strftime('%Y%m%d_%H%M%S')}.txt"
                    vals = [v for _, v in history]
                    with open(report, "w", encoding="utf-8") as fr:
                        fr.write("ДРЕГ СЦК «СКАЛА» — ОПЕРАТИВНЫЙ ОТЧЁТ ОЗР\n")
                        fr.write(f"Канал: {name}\n")
                        fr.write(f"Контрольная сетка: Москва (+0)\n")
                        fr.write(f"Время отчёта: {now_s} МСК\n\n")
                        fr.write("[ИЗМЕРЕНО] Технический lead по PDT\n")
                        fr.write(f"Текущее значение: {lead:+.3f} с\n")
                        if vals:
                            fr.write(f"Среднее за предысторию: {statistics.mean(vals):+.3f} с\n")
                            fr.write(f"Минимум / максимум: {min(vals):+.3f} / {max(vals):+.3f} с\n")
                        fr.write("\n[ТРЕБУЕТ ПОДТВЕРЖДЕНИЯ]\n")
                        fr.write("ОЗР по сетке вещания не выводится только из PDT.\n")
                        fr.write("Подтвердите временной сдвиг сопоставлением одинакового контента "
                                "с московским контрольным эфиром (+0).\n")
                        fr.write(f"Состояние технической тревоги: {alarm_state}\n")
                    print(f"[{now_s} МСК] отчёт по вызову -> {report.name}", flush=True)

                if once and iteration >= samples:
                    break
                stop_event.wait(max(0.0, period - (time.monotonic() - fast_tick)))

    print(f"[ЗАВЕРШЕНО] {name}: журналы в {out_dir}", flush=True)


def main():
    ap = argparse.ArgumentParser(description="ДРЕГ СЦК «СКАЛА» — монитор ОЗР HLS / Москва (+0)")
    ap.add_argument("--out-dir", default="OZR_SKALA")
    ap.add_argument("--period", type=float, default=FAST_PERIOD)
    ap.add_argument("--slow-period", type=float, default=SLOW_PERIOD)
    ap.add_argument("--alarm-sec", type=float, default=90.0,
                    help="уставка тревоги технического PDT lead, секунды")
    ap.add_argument("--m3u", help="путь к M3U со списком каналов; при отсутствии используется встроенный список")
    ap.add_argument("--once", action="store_true", help="сделать ограниченную серию замеров и завершиться")
    ap.add_argument("--samples", type=int, default=15, help="число замеров в режиме --once")
    ap.add_argument("--channel", help="обрабатывать только канал с точным названием")
    args = ap.parse_args()

    if args.period <= 0 or args.slow_period <= 0 or args.samples <= 0:
        ap.error("period, slow-period и samples должны быть > 0")
    channels = read_m3u(args.m3u) if args.m3u else CHANNELS
    if args.channel:
        channels = [(n, u) for n, u in channels if n == args.channel]
    if not channels:
        ap.error("список каналов пуст или канал не найден")

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "report.now").touch(exist_ok=True)
    # Remove initial report trigger: it is only a signal when operator touches it later.
    try:
        (out_dir / "report.now").unlink()
    except OSError:
        pass

    print("ДРЕГ СЦК «СКАЛА» — ОЗР / МОСКВА (+0)", flush=True)
    print(f"Каналов: {len(channels)} | период: {args.period:g} с | уставка: ±{args.alarm_sec:g} с", flush=True)
    print("[ПРИМЕЧАНИЕ] HLS PDT lead не тождествен ОЗР по программной сетке.", flush=True)

    stop_event = threading.Event()

    def stop_handler(*_):
        print("\\n[ОПЕРАТОР] Получен сигнал остановки. Завершаем опрос...", flush=True)
        stop_event.set()

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    # Отдельный поток на канал — параллельный оперативный опрос.
    workers = []
    for name, url in channels:
        thread = threading.Thread(
            target=monitor_one,
            args=(name, url, out_dir, args.period, args.slow_period,
                  args.alarm_sec, stop_event, args.once, args.samples),
            name=f"SKALA-{safe_name(name)}",
            daemon=False,
        )
        workers.append(thread)
        thread.start()

    for thread in workers:
        thread.join()

    print("[ЗАВЕРШЕНО] Все каналы остановлены.", flush=True)


if __name__ == "__main__":
    main()
