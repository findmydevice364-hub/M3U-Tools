#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ДРЕГ СЦК «СКАЛА» — измеритель относительного временного сдвига IPTV
по двум московским эталонам Первого канала (+0).

[ИЗМЕРЕНО] Разница временных PDT-edge исследуемого потока и эталонного потока.
[КОНТРОЛЬ] Согласованность двух эталонов.
[ОЦЕНКА] Медианный общий сдвиг группы IPTV-потоков.
PDT сравнивает временные шкалы HLS. Это не распознавание названия передачи
и не абсолютное доказательство сдвига программной сетки.
Разработчик: Phoenix 89S lab.
"""

import argparse
import csv
import re
import signal
import statistics
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

UTC = timezone.utc
MSK = timezone(timedelta(hours=3))
UA = {
    "User-Agent": "WINK/1.40.1 (AndroidTV/9) HlsWinkPlayer",
    "Accept": "*/*",
    "Connection": "keep-alive",
}
TIMEOUT = 15
FAST_PERIOD = 2.0
SLOW_PERIOD = 10.0
ALARM_SEC = 90.0

# Два эталонных потока предоставлены оператором.
REFERENCES = [
    ("Первый канал (+0) [ЭТАЛОН]", "https://zabava-htlive.cdn.ngenix.net/hls/CH_1TVSD/variant.m3u8",
     "WINK/1.40.1 (AndroidTV/9) HlsWinkPlayer"),
    ("Первый канал (Москва) [КОНТРОЛЬ]", "http://rt-mos-htlive.cdn.ngenix.net/hls/CH_R03_1TV/variant.m3u8?version=2",
     "WINK/1.28.2 (AndroidTV/9) HlsWinkPlayer"),
]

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

def safe_name(name):
    return re.sub(r"[^0-9A-Za-zА-Яа-яЁё._-]+", "_", name).strip("_") or "channel"

def parse_dt(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)

def pdt_timezone_info(value):
    """Extract source-declared timezone offset from PDT (Z, +03:00, etc.)."""
    raw = value.strip()
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    offset = dt.utcoffset()
    if offset is None:
        return raw, "naive/unspecified", None
    total = int(offset.total_seconds())
    sign = "+" if total >= 0 else "-"
    total = abs(total)
    hours, remainder = divmod(total, 3600)
    minutes = remainder // 60
    return raw, f"UTC{sign}{hours:02d}:{minutes:02d}", int(offset.total_seconds())

def read_m3u(path):
    entries, name = [], None
    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()
            if line.startswith("#EXTINF"):
                name = line.rsplit(",", 1)[-1].strip() if "," in line else "Без имени"
            elif line and not line.startswith("#"):
                if name:
                    entries.append((name, line))
                name = None
    return entries

def resolve_variant(session, url):
    candidate = url.strip()
    response = session.get(candidate, timeout=TIMEOUT)
    response.raise_for_status()
    body = response.text
    if "#EXT-X-STREAM-INF" not in body:
        if "#EXTINF:" not in body:
            raise RuntimeError("HLS-ответ без EXTINF/STREAM-INF")
        return candidate
    lines = body.splitlines()
    for i, line in enumerate(lines):
        if line.startswith("#EXT-X-STREAM-INF"):
            for nxt in lines[i + 1:]:
                nxt = nxt.strip()
                if nxt and not nxt.startswith("#") and ".m3u8" in nxt:
                    return requests.compat.urljoin(candidate, nxt)
    raise RuntimeError("В master playlist не найден media playlist")

def measure_edge(session, url):
    """Получает PDT последнего сегмента + EXTINF; учитывает время HTTP-опроса."""
    started = datetime.now(UTC)
    response = session.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    finished = datetime.now(UTC)
    body = response.text
    pdts = re.findall(r"#EXT-X-PROGRAM-DATE-TIME:\s*(\S+)", body)
    durations = re.findall(r"#EXTINF:\s*([\d.]+)", body)
    if not pdts:
        raise RuntimeError("PDT отсутствует в media playlist")
    edge = parse_dt(pdts[-1])
    pdt_raw, pdt_timezone, pdt_offset_sec = pdt_timezone_info(pdts[-1])
    if durations:
        edge += timedelta(seconds=float(durations[-1]))
    midpoint = started + (finished - started) / 2
    age_sec = (midpoint - edge).total_seconds()
    return edge, age_sec, len(durations), (finished - started).total_seconds(), pdt_raw, pdt_timezone, pdt_offset_sec

def probe(name, url, user_agent=None):
    with requests.Session() as session:
        session.headers.update(UA)
        if user_agent:
            session.headers["User-Agent"] = user_agent
        resolved = resolve_variant(session, url)
        edge, age, segments, request_sec, pdt_raw, pdt_timezone, pdt_offset_sec = measure_edge(session, resolved)
        return {"name": name, "url": url, "edge": edge, "age": age,
                "segments": segments, "request_sec": request_sec,
                "pdt_raw": pdt_raw, "pdt_timezone": pdt_timezone,
                "pdt_offset_sec": pdt_offset_sec}

def compare_measurements(target, ref):
    # Positive seconds: target stream timeline is ahead of reference timeline.
    return (target["edge"] - ref["edge"]).total_seconds()

def classify(delta, threshold):
    if delta >= threshold:
        return "ОПЕРЕЖЕНИЕ"
    if delta <= -threshold:
        return "ОТСТАВАНИЕ"
    return "В ПРЕДЕЛАХ УСТАВКИ"

def write_headers(writer, file_obj, columns):
    if file_obj.tell() == 0:
        writer.writerow(columns)
        file_obj.flush()

def run_monitor(out_dir, period, slow_period, alarm_sec, stop_event, once=False, samples=15, selected=None):
    out_dir.mkdir(parents=True, exist_ok=True)
    fast_file = out_dir / "relative_shift_fast.csv"
    slow_file = out_dir / "relative_shift_slow.csv"
    event_file = out_dir / "relative_shift_events.csv"
    group_file = out_dir / "common_server_shift.csv"
    channels = [(n, u) for n, u in CHANNELS if selected is None or n == selected]
    history = []
    iteration = 0
    last_alarm = {}

    with open(fast_file, "a", newline="", encoding="utf-8") as ff, \
         open(slow_file, "a", newline="", encoding="utf-8") as fs, \
         open(event_file, "a", newline="", encoding="utf-8") as fe, \
         open(group_file, "a", newline="", encoding="utf-8") as fg:
        wf, ws, we, wg = csv.writer(ff), csv.writer(fs), csv.writer(fe), csv.writer(fg)
        write_headers(wf, ff, ["msk", "channel", "ref_primary_delta_sec", "ref_control_delta_sec",
                               "ref_disagreement_sec", "median_delta_sec", "classification",
                               "pdt_edge_msk", "source_pdt_timezone", "source_pdt_raw"])
        write_headers(ws, fs, ["msk", "channel", "mean_delta_sec", "min_delta_sec", "max_delta_sec", "samples"])
        write_headers(we, fe, ["msk", "channel", "event", "delta_sec", "classification", "note"])
        write_headers(wg, fg, ["msk", "channels_measured", "common_median_shift_sec", "common_mean_shift_sec",
                               "common_min_sec", "common_max_sec", "consensus_note"])

        next_fast = time.monotonic()
        next_slow = time.monotonic()
        per_channel_values = {name: [] for name, _ in channels}

        while not stop_event.is_set():
            iteration += 1
            now_s = stamp()
            try:
                # Сначала замеряются оба эталона; каждый цикл независимо проверяет их.
                refs = [probe(n, u, agent) for n, u, agent in REFERENCES]
                ref_disagreement = compare_measurements(refs[0], refs[1])
                ref_ok = abs(ref_disagreement) <= alarm_sec
                print(f"[{now_s} МСК] [КОНТРОЛЬ ЭТАЛОНОВ] "
                      f"Первый(+0) PDT-TZ={refs[0]['pdt_timezone']} ({refs[0]['pdt_raw']}); "
                      f"Москва PDT-TZ={refs[1]['pdt_timezone']} ({refs[1]['pdt_raw']}); "
                      f"разница edge={ref_disagreement:+.3f} с; "
                      f"{'СОГЛАСОВАНЫ' if ref_ok else 'РАСХОЖДЕНИЕ'}", flush=True)
            except Exception as exc:
                print(f"[{now_s} МСК] [ОШИБКА ЭТАЛОНА] {exc}; цикл без измерений каналов", flush=True)
                if once and iteration >= samples:
                    break
                stop_event.wait(period)
                continue

            deltas_for_group = []
            successful = 0
            for name, url in channels:
                if stop_event.is_set():
                    break
                try:
                    target = probe(name, url)
                    d_primary = compare_measurements(target, refs[0])
                    d_control = compare_measurements(target, refs[1])
                    median_delta = statistics.median([d_primary, d_control])
                    status = classify(median_delta, alarm_sec)
                    disagreement = abs(d_primary - d_control)
                    successful += 1
                    deltas_for_group.append(median_delta)
                    per_channel_values[name].append(median_delta)

                    if status != last_alarm.get(name, "норма"):
                        we.writerow([now_s, name, status, f"{median_delta:+.3f}",
                                     status, f"межэталонное расхождение={disagreement:.3f} с"])
                        fe.flush()
                        last_alarm[name] = status

                    print(f"[{now_s} МСК] [ИЗМЕРЕНО] {name}: "
                          f"относительно Первого(+0)={d_primary:+.3f} с; "
                          f"относительно Москвы={d_control:+.3f} с; "
                          f"медиана={median_delta:+.3f} с ({status}); "
                          f"край={target['edge'].astimezone(MSK):%H:%M:%S} МСК; "
                          f"PDT-TZ={target['pdt_timezone']} ({target['pdt_raw']}); "
                          f"сегментов={target['segments']}; "
                          f"эталоны={'согласованы' if ref_ok else 'расходятся'}", flush=True)

                    if time.monotonic() >= next_fast:
                        wf.writerow([now_s, name, f"{d_primary:+.3f}", f"{d_control:+.3f}",
                                     f"{disagreement:.3f}", f"{median_delta:+.3f}", status,
                                     target["edge"].astimezone(MSK).isoformat(),
                                     target["pdt_timezone"], target["pdt_raw"]])
                        ff.flush()
                except Exception as exc:
                    print(f"[{now_s} МСК] [ОШИБКА] {name}: {exc}", flush=True)

            if deltas_for_group:
                common_median = statistics.median(deltas_for_group)
                common_mean = statistics.mean(deltas_for_group)
                note = ("кандидат общего сдвига; PDT сравнение" if ref_ok
                        else "низкая достоверность: эталоны не согласованы")
                wg.writerow([now_s, successful, f"{common_median:+.3f}", f"{common_mean:+.3f}",
                             f"{min(deltas_for_group):+.3f}", f"{max(deltas_for_group):+.3f}", note])
                fg.flush()
                print(f"[{now_s} МСК] [ОЦЕНКА ГРУППЫ] каналов={successful}; "
                      f"общая медиана={common_median:+.3f} с; "
                      f"разброс={min(deltas_for_group):+.3f}..{max(deltas_for_group):+.3f} с; {note}",
                      flush=True)

            if time.monotonic() >= next_slow:
                for name, vals in per_channel_values.items():
                    if vals:
                        ws.writerow([now_s, name, f"{statistics.mean(vals):+.3f}",
                                     f"{min(vals):+.3f}", f"{max(vals):+.3f}", len(vals)])
                fs.flush()
                next_slow = time.monotonic() + slow_period
            next_fast = time.monotonic() + period

            if once and iteration >= samples:
                break
            stop_event.wait(period)

    print(f"[ЗАВЕРШЕНО] Журналы записаны в {out_dir}", flush=True)

def main():
    parser = argparse.ArgumentParser(description="ДРЕГ СЦК «СКАЛА» — относительное сравнение IPTV с московскими эталонами")
    parser.add_argument("--out-dir", default="OZR_SKALA")
    parser.add_argument("--period", type=float, default=FAST_PERIOD)
    parser.add_argument("--slow-period", type=float, default=SLOW_PERIOD)
    parser.add_argument("--alarm-sec", type=float, default=ALARM_SEC,
                        help="порог классификации относительного смещения, секунды")
    parser.add_argument("--m3u", help="внешний M3U вместо встроенного набора каналов")
    parser.add_argument("--once", action="store_true", help="ограниченная серия замеров")
    parser.add_argument("--samples", type=int, default=15)
    parser.add_argument("--channel", help="точное имя одного канала")
    args = parser.parse_args()
    if args.period <= 0 or args.slow_period <= 0 or args.samples <= 0 or args.alarm_sec < 0:
        parser.error("period/slow-period/samples должны быть > 0; alarm-sec >= 0")

    global CHANNELS
    if args.m3u:
        CHANNELS = read_m3u(args.m3u)
    if args.channel:
        CHANNELS = [(n, u) for n, u in CHANNELS if n == args.channel]
    if not CHANNELS:
        parser.error("список каналов пуст или имя канала не найдено")

    print("ДРЕГ СЦК «СКАЛА» — ОЗР / МОСКВА (+0) / ОТНОСИТЕЛЬНЫЙ ИЗМЕРИТЕЛЬ", flush=True)
    print(f"Каналов: {len(CHANNELS)}; эталонов: {len(REFERENCES)}; "
          f"опрос={args.period:g} с; порог={args.alarm_sec:g} с", flush=True)
    print("[ПРИНЦИП] Дельта = PDT edge исследуемого канала − PDT edge эталона. "
          "PDT-TZ извлекается непосредственно из PROGRAM-DATE-TIME. "
          "Положительное значение означает опережение временной шкалы потока.", flush=True)
    print("[ОГРАНИЧЕНИЕ] PDT дает относительное сравнение HLS timeline; "
          "программу по названию не распознаёт.", flush=True)

    stop_event = threading.Event()
    def stop_handler(*_):
        print("\n[ОПЕРАТОР] Сигнал остановки; завершаем монитор.", flush=True)
        stop_event.set()
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    run_monitor(Path(args.out_dir), args.period, args.slow_period, args.alarm_sec,
                stop_event, args.once, args.samples, args.channel)

if __name__ == "__main__":
    main()
