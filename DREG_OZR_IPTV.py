#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ДРЕГ СЦК «СКАЛА» — Flussonic lead logger относительно эталонного московского эфира Ростелеком Wink.

Схема:
  1) отдельный поток регулярно снимает PDT-edge двух эталонов Ростелеком Wink;
     для каждого применяется строго заданный Wink User-Agent;
  2) отдельный worker на каждый Flussonic/IPTV канал снимает PDT-edge потока;
  3) lead = edge Flussonic (UTC) - edge эталона (UTC), а не разница с локальными часами;
  4) логирование FAST/SLOW, событий состояния, кольцевой предыстории и report.now
     сохраняет принцип ДРЕГ СЦК «СКАЛА».

Уточнение: PDT-edge сравнивает временные шкалы HLS. Это техническая оценка
относительного временного смещения, не распознавание программной сетки.
Разработчик: Phoenix 89S lab.
"""
import argparse
import csv
import re
import signal
import statistics
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

UTC = timezone.utc
MSK = timezone(timedelta(hours=3))
CHANNEL_UA = {"User-Agent": "dreg-logger/1.0", "Accept": "*/*", "Connection": "keep-alive"}
TIMEOUT = 15
FAST_PERIOD = 2.0
SLOW_PERIOD = 10.0
MAX_BACK_HISTORY_SEC = 600
ALARM_SEC = 90.0
REFERENCE_REFRESH = 2.0
REFERENCE_TOLERANCE_SEC = 10.0  # допустимое расхождение двух эталонных PDT-edge
REFERENCE_MAX_AGE_MULTIPLIER = 3.0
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

def stamp(dt=None):
    dt = dt or datetime.now(UTC)
    return dt.astimezone(MSK).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]

def safe_name(name):
    return re.sub(r"[^0-9A-Za-zА-Яа-яЁё._-]+", "_", name).strip("_") or "channel"

def parse_dt(value):
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)

def pdt_timezone_info(value):
    raw = value.strip()
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    off = dt.utcoffset()
    if off is None:
        return raw, "naive/unspecified", None
    sec = int(off.total_seconds())
    sign = "+" if sec >= 0 else "-"
    sec = abs(sec)
    hh, rem = divmod(sec, 3600)
    mm = rem // 60
    return raw, f"UTC{sign}{hh:02d}:{mm:02d}", int(off.total_seconds())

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
    response = session.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    body = response.text
    if "#EXT-X-STREAM-INF" not in body:
        if "#EXTINF:" not in body:
            raise RuntimeError("HLS-ответ без EXTINF/STREAM-INF")
        return url
    lines = body.splitlines()
    for i, line in enumerate(lines):
        if line.startswith("#EXT-X-STREAM-INF"):
            for nxt in lines[i + 1:]:
                nxt = nxt.strip()
                if nxt and not nxt.startswith("#") and ".m3u8" in nxt:
                    return requests.compat.urljoin(url, nxt)
    raise RuntimeError("В master playlist не найден media playlist")

def measure_edge(session, url):
    started = datetime.now(UTC)
    response = session.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    finished = datetime.now(UTC)
    body = response.text
    pdts = re.findall(r"#EXT-X-PROGRAM-DATE-TIME:\s*(\S+)", body)
    durations = re.findall(r"#EXTINF:\s*([\d.]+)", body)
    if not pdts:
        raise RuntimeError("сервер не отдаёт PROGRAM-DATE-TIME")
    edge = parse_dt(pdts[-1])
    pdt_raw, pdt_tz, pdt_offset = pdt_timezone_info(pdts[-1])
    if durations:
        edge += timedelta(seconds=float(durations[-1]))
    midpoint = started + (finished - started) / 2
    return {"edge": edge, "age": (midpoint-edge).total_seconds(),
            "segments": len(durations), "request_sec": (finished-started).total_seconds(),
            "pdt_raw": pdt_raw, "pdt_timezone": pdt_tz, "pdt_offset_sec": pdt_offset,
            "sample_utc": midpoint}

def probe(name, url, user_agent=None, session=None, variant_cache=None):
    """Снять PDT-edge; session/cache переиспользуются в долгоживущем worker."""
    owns_session = session is None
    if owns_session:
        session = requests.Session()
        session.headers.update(CHANNEL_UA)
    if user_agent:
        session.headers["User-Agent"] = user_agent
    cache_key = url
    try:
        if variant_cache is not None and cache_key in variant_cache:
            variant = variant_cache[cache_key]
        else:
            variant = resolve_variant(session, url)
            if variant_cache is not None:
                variant_cache[cache_key] = variant
        result = measure_edge(session, variant)
        result.update(name=name, url=url, variant=variant)
        return result
    except Exception:
        if variant_cache is not None:
            variant_cache.pop(cache_key, None)
        raise
    finally:
        if owns_session:
            session.close()

def delta_sec(target, reference):
    return (target["edge"] - reference["edge"]).total_seconds()

def classify(value, threshold):
    if value > threshold:
        return "ОПЕРЕЖАЕТ"
    if value < -threshold:
        return "ОТСТАЁТ"
    return "В ПРЕДЕЛАХ УСТАВКИ"

class DiscreteState:
    def __init__(self):
        self.state = None
    def update(self, new_state):
        changed = new_state != self.state
        self.state = new_state
        return changed

class ReferenceMonitor:
    """Отдельный worker эталонного Wink с persistent sessions и freshness timestamp."""
    def __init__(self, refresh, stop_event, tolerance_sec=REFERENCE_TOLERANCE_SEC):
        self.refresh = refresh
        self.stop_event = stop_event
        self.tolerance_sec = tolerance_sec
        self.lock = threading.Lock()
        self.snapshot = None
        self.last_error = None
        self.thread = threading.Thread(target=self._run, name="WINK-reference", daemon=True)

    def start(self):
        self.thread.start()

    def get(self):
        with self.lock:
            return self.snapshot, self.last_error

    def _run(self):
        sessions, caches = {}, {}
        try:
            for name, url, agent in REFERENCES:
                sess = requests.Session()
                sess.headers.update(CHANNEL_UA)
                sess.headers["User-Agent"] = agent
                sessions[name] = sess
                caches[name] = {}
            while not self.stop_event.is_set():
                try:
                    refs = [probe(name, url, agent, session=sessions[name],
                                  variant_cache=caches[name])
                            for name, url, agent in REFERENCES]
                    disagreement = abs(delta_sec(refs[0], refs[1]))
                    completed = datetime.now(UTC)
                    snap = {"refs": refs, "disagreement": disagreement,
                            "consistent": disagreement <= self.tolerance_sec,
                            "sample_utc": completed,
                            "tolerance_sec": self.tolerance_sec}
                    with self.lock:
                        self.snapshot, self.last_error = snap, None
                    print(f"[{stamp(completed)} МСК] [ЭТАЛОН WINK] +0 PDT={refs[0]['pdt_raw']} "
                          f"({refs[0]['pdt_timezone']}); Москва PDT={refs[1]['pdt_raw']} "
                          f"({refs[1]['pdt_timezone']}); расхождение={disagreement:.3f} с; "
                          f"допуск={self.tolerance_sec:.1f} с; "
                          f"{'СОГЛАСОВАНЫ' if snap['consistent'] else 'РАСХОЖДЕНИЕ'}", flush=True)
                except Exception as exc:
                    with self.lock:
                        self.last_error = str(exc)
                    print(f"[{stamp()} МСК] [ОШИБКА ЭТАЛОНА WINK] {exc}", flush=True)
                self.stop_event.wait(self.refresh)
        finally:
            for sess in sessions.values():
                sess.close()

def channel_worker(name, url, out_dir, ref_monitor, period, slow_period, alarm_sec,
                   stop_event, report_flag, once_samples=0):
    tag = safe_name(name)
    fast_path = out_dir / f"{tag}_fast.csv"
    slow_path = out_dir / f"{tag}_slow.csv"
    event_path = out_dir / f"{tag}_events.csv"
    history = deque(maxlen=20000)
    slow_values = []
    link_state, pdt_state, alarm_state, ref_state = (DiscreteState() for _ in range(4))
    fast_elapsed = slow_elapsed = 0.0
    successful_samples = 0
    report_seen_mtime = None
    session = requests.Session()
    session.headers.update(CHANNEL_UA)
    variant_cache = {}
    with open(fast_path, "a", newline="", encoding="utf-8") as ffast, \
         open(slow_path, "a", newline="", encoding="utf-8") as fslow, \
         open(event_path, "a", newline="", encoding="utf-8") as fevent:
        wf, ws, we = csv.writer(ffast), csv.writer(fslow), csv.writer(fevent)
        if ffast.tell() == 0:
            wf.writerow(["msk", "utc", "channel", "lead_sec", "reference_disagreement_sec", "classification", "target_edge_utc", "target_pdt_timezone", "target_pdt_raw", "reference_edge_utc", "reference_pdt_timezone", "reference_pdt_raw", "wink_ua_reference"])
        if fslow.tell() == 0:
            ws.writerow(["msk", "channel", "mean_lead_sec", "min_lead_sec", "max_lead_sec", "samples"])
        if fevent.tell() == 0:
            we.writerow(["msk", "channel", "event", "state", "lead_sec", "note"])
        next_fast = time.monotonic()
        next_slow = time.monotonic() + slow_period
        iteration = 0
        while not stop_event.is_set():
            iteration += 1
            now_msk = stamp()
            snap, ref_error = ref_monitor.get()
            max_ref_age = max(REFERENCE_MAX_AGE_MULTIPLIER * ref_monitor.refresh, 5.0)
            ref_age = ((datetime.now(UTC) - snap["sample_utc"]).total_seconds()
                       if snap is not None else float("inf"))
            if snap is None or ref_age > max_ref_age:
                state = (f"нет эталона: {ref_error or 'ожидание первого замера'}" if snap is None
                         else f"эталон устарел: age={ref_age:.1f} с")
                if link_state.update(state):
                    we.writerow([now_msk, name, "эталон", state, "",
                                 "измерение заблокировано; delta не подменяется нулём"]); fevent.flush()
                stop_event.wait(period)
                continue
            if not snap["consistent"]:
                state = (f"эталоны расходятся {snap['disagreement']:.3f} с "
                         f"(допуск {snap['tolerance_sec']:.1f} с)")
                if ref_state.update(state):
                    we.writerow([now_msk, name, "контроль эталонов", state, "",
                                 "измерение заблокировано до согласования Wink PDT"]); fevent.flush()
                stop_event.wait(period)
                continue
            if ref_state.update("согласованы"):
                we.writerow([now_msk, name, "контроль эталонов", "согласованы", "",
                             f"пара Wink; расхождение {snap['disagreement']:.3f} с"]); fevent.flush()
            try:
                target = probe(name, url, session=session, variant_cache=variant_cache)
                refs = snap["refs"]
                d0 = delta_sec(target, refs[0])
                d1 = delta_sec(target, refs[1])
                lead = statistics.median([d0, d1])
                classification = classify(lead, alarm_sec)
                now_utc = datetime.now(UTC)
                if link_state.update("норма"):
                    we.writerow([now_msk, name, "связь", "восстановлена", f"{lead:+.3f}", "измерение Flussonic восстановлено"]); fevent.flush()
                if pdt_state.update("PDT есть"):
                    we.writerow([now_msk, name, "PDT", "восстановлен", f"{lead:+.3f}", target["pdt_raw"]]); fevent.flush()
                new_alarm = "тревога" if abs(lead) > alarm_sec else "норма"
                if alarm_state.update(new_alarm):
                    we.writerow([now_msk, name, "тревога_уставка", new_alarm, f"{lead:+.3f}", f"порог ±{alarm_sec:g} с; {classification}"]); fevent.flush()
                    if new_alarm == "тревога":
                        pred = out_dir / f"{tag}_predyst_{now_utc.astimezone(MSK):%Y%m%d_%H%M%S}.csv"
                        with open(pred, "w", newline="", encoding="utf-8") as fp:
                            wp = csv.writer(fp)
                            wp.writerow(["utc", "msk", "lead_sec", "classification"])
                            for t, val, cls in history:
                                wp.writerow([t.strftime("%Y-%m-%dT%H:%M:%SZ"), t.astimezone(MSK).strftime("%H:%M:%S.%f")[:-3], f"{val:.3f}", cls])
                        print(f"[{now_msk} МСК] ДРЕГ: тревога; предыстория {MAX_BACK_HISTORY_SEC} с -> {pred.name}", flush=True)
                if time.monotonic() >= next_fast:
                    wf.writerow([now_msk, now_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), name, f"{lead:+.3f}", f"{snap['disagreement']:.3f}", classification,
                                 target["edge"].strftime("%Y-%m-%dT%H:%M:%S.%fZ"), target["pdt_timezone"], target["pdt_raw"],
                                 statistics.median([r["edge"] for r in refs]).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                                 refs[0]["pdt_timezone"], refs[0]["pdt_raw"], REFERENCES[0][2]])
                    ffast.flush()
                    history.append((now_utc, lead, classification))
                    history = deque(((t, v, c) for t, v, c in history if (now_utc-t).total_seconds() <= MAX_BACK_HISTORY_SEC), maxlen=20000)
                    next_fast = time.monotonic() + period
                slow_values.append(lead)
                if time.monotonic() >= next_slow:
                    if slow_values:
                        ws.writerow([now_msk, name, f"{statistics.mean(slow_values):+.3f}", f"{min(slow_values):+.3f}", f"{max(slow_values):+.3f}", len(slow_values)])
                        fslow.flush()
                    slow_values = []
                    next_slow = time.monotonic() + slow_period
                if report_flag.exists():
                    try:
                        flag_mtime = report_flag.stat().st_mtime_ns
                    except OSError:
                        flag_mtime = None
                    if flag_mtime is not None and flag_mtime != report_seen_mtime:
                        report_seen_mtime = flag_mtime
                        pts = list(history)
                        report = out_dir / f"{tag}_report_{now_utc.astimezone(MSK):%Y%m%d_%H%M%S}.txt"
                        with open(report, "w", encoding="utf-8") as fr:
                            fr.write(f"Отчёт ДРЕГ СЦК СКАЛА — {name}\nна {now_msk} МСК\n\n")
                            fr.write(f"Эталон: Rostelecom Wink Первый канал (+0), UA={REFERENCES[0][2]}\n")
                            fr.write(f"Контроль: Первый канал Москва, UA={REFERENCES[1][2]}\n")
                            fr.write(f"Расхождение эталонов: {snap['disagreement']:.3f} с; статус: {'согласованы' if snap['consistent'] else 'расходятся'}\n")
                            if pts:
                                vals = [v for _, v, _ in pts]
                                fr.write(f"Точек предыстории: {len(vals)}\nТекущий lead: {lead:+.3f} с\nСредний lead: {statistics.mean(vals):+.3f} с\nMin/Max: {min(vals):+.3f} / {max(vals):+.3f} с\nСостояние: {classification}\n")
                        print(f"[{now_msk} МСК] отчёт по вызову -> {report.name}", flush=True)
                print(f"[{now_msk} МСК] [ИЗМЕРЕНО] {name}: lead={lead:+.3f} с; {classification}; "
                      f"край Flussonic={target['edge'].astimezone(MSK):%H:%M:%S.%f} МСК; "
                      f"край Wink={statistics.median([r['edge'] for r in refs]).astimezone(MSK):%H:%M:%S.%f} МСК; "
                      f"эталонное расхождение={snap['disagreement']:.3f} с; PDT-TZ={target['pdt_timezone']}", flush=True)
                successful_samples += 1
                if once_samples and successful_samples >= once_samples:
                    break
            except Exception as exc:
                if link_state.update(f"ошибка измерения: {exc}"):
                    we.writerow([now_msk, name, "связь", "ошибка измерения", "", str(exc)]); fevent.flush()
                if pdt_state.update("PDT отсутствует"):
                    we.writerow([now_msk, name, "PDT", "отсутствует", "", str(exc)]); fevent.flush()
                print(f"[{now_msk} МСК] [ОШИБКА] {name}: {exc}", flush=True)
            stop_event.wait(period)
    session.close()

def main():
    ap = argparse.ArgumentParser(description="ДРЕГ СЦК СКАЛА: Flussonic относительно эталона Rostelecom Wink")
    ap.add_argument("--out-dir", default="OZR_SKALA")
    ap.add_argument("--period", type=float, default=FAST_PERIOD)
    ap.add_argument("--slow-period", type=float, default=SLOW_PERIOD)
    ap.add_argument("--alarm-sec", type=float, default=ALARM_SEC)
    ap.add_argument("--reference-period", type=float, default=REFERENCE_REFRESH)
    ap.add_argument("--reference-tolerance", type=float, default=REFERENCE_TOLERANCE_SEC,
                    help="допустимое расхождение PDT-edge двух Wink эталонов, с")
    ap.add_argument("--m3u", help="M3U список каналов вместо встроенного набора")
    ap.add_argument("--channel", help="точное имя одного канала")
    ap.add_argument("--once", action="store_true", help="ограниченный замер (по умолчанию 5 выборок на канал)")
    ap.add_argument("--samples", type=int, default=5)
    args = ap.parse_args()
    if min(args.period, args.slow_period, args.reference_period, args.samples) <= 0 or args.alarm_sec < 0 or args.reference_tolerance < 0:
        ap.error("period/slow-period/reference-period/samples должны быть > 0; alarm-sec/reference-tolerance >= 0")
    channels = read_m3u(args.m3u) if args.m3u else list(CHANNELS)
    if args.channel:
        channels = [(n, u) for n, u in channels if n == args.channel]
    if not channels:
        ap.error("список каналов пуст или имя канала не найдено")
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    print("ДРЕГ СЦК «СКАЛА» — ОЗР / ЭТАЛОН ROSTELECOM WINK / FLUSSONIC", flush=True)
    print(f"Каналов: {len(channels)}; эталонов: {len(REFERENCES)}; FAST={args.period:g} с; SLOW={args.slow_period:g} с; уставка=±{args.alarm_sec:g} с; допуск Wink={args.reference_tolerance:g} с", flush=True)
    print("[ПРИНЦИП] lead = PDT-edge Flussonic − PDT-edge Wink reference; обе временные метки нормализуются в UTC.", flush=True)
    stop_event = threading.Event()
    def stop_handler(*_):
        print("\n[ОПЕРАТОР] Сигнал остановки; завершаем монитор.", flush=True)
        stop_event.set()
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)
    ref_monitor = ReferenceMonitor(args.reference_period, stop_event, args.reference_tolerance)
    ref_monitor.start()
    report_flag = out_dir / "report.now"
    threads = []
    for name, url in channels:
        t = threading.Thread(target=channel_worker,
            args=(name, url, out_dir, ref_monitor, args.period, args.slow_period, args.alarm_sec,
                  stop_event, report_flag, args.samples if args.once else 0),
            name=f"DREG-{safe_name(name)}", daemon=True)
        threads.append(t)
        t.start()
    try:
        while any(t.is_alive() for t in threads) and not stop_event.is_set():
            time.sleep(0.5)
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=3)
        ref_monitor.thread.join(timeout=3)
    print(f"[ЗАВЕРШЕНО] Журналы записаны в {out_dir}", flush=True)

if __name__ == "__main__":
    main()
