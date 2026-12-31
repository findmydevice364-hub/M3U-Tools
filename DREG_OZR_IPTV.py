#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
ДРЕГ СЦК «СКАЛА» — оперативный монитор ОЗР относительно московской сетки (+0).

[ИЗМЕРЕНО]
    Технический lead HLS по PROGRAM-DATE-TIME + длительность последнего сегмента.

[РАСЧЁТ]
    Сводная статистика, среднее, минимум, максимум, округление и контроль уставки.

[ТРЕБУЕТ ПОДТВЕРЖДЕНИЯ]
    ОЗР по содержанию/сетке вещания: PDT сам по себе не доказывает
    часовой сдвиг программы. Для подтверждения сопоставьте эфир
    с московским контрольным источником.

Запуск:
    pip install requests

    python -u "dreg_ozr,_iptv.py" \
        --out-dir OZR_SKALA \
        --period 2 \
        --slow-period 10 \
        --alarm-sec 90

Однократная серия:
    python "dreg_ozr,_iptv.py" --samples 15 --once

Один канал:
    python "dreg_ozr,_iptv.py" --channel "Первый канал" --once

M3U:
    python "dreg_ozr,_iptv.py" --m3u playlist.m3u

Отчёт по вызову:
    touch OZR_SKALA/report.now

Файл report.now не удаляется монитором.
При изменении времени его модификации формируется отчёт.

Журналы:
    *_fast.csv       — оперативные измерения
    *_slow.csv       — интервальная статистика
    *_events.csv     — дискретные события
    *_predyst/       — предыстория тревог
    report_*.txt     — отчёты оператора

Разработчик:
    Phoenix 89S lab.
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


# ============================================================
# КОНСТАНТЫ СИСТЕМЫ
# ============================================================

MSK = timezone(timedelta(hours=3))
UTC = timezone.utc

UA = {
    "User-Agent": "DREG-SCK-SKALA-OZR/1.1",
    "Accept": "*/*",
    "Connection": "keep-alive",
}

FAST_PERIOD = 2.0
SLOW_PERIOD = 10.0

MAX_BACK_HISTORY_SEC = 600

REQUEST_TIMEOUT = 15

# ============================================================
# ВСТРОЕННЫЙ СПИСОК КАНАЛОВ
# ============================================================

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


# ============================================================
# СЛУЖЕБНЫЕ ФУНКЦИИ
# ============================================================

def stamp():
    """Текущее время по Москве."""
    return datetime.now(UTC).astimezone(MSK).strftime(
        "%Y-%m-%dT%H:%M:%S"
    )


def parse_dt(value):
    """Разбор PROGRAM-DATE-TIME с нормализацией часового пояса."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)

    return dt.astimezone(UTC)


def safe_name(name):
    """Безопасное имя файла для канала."""
    return (
        re.sub(
            r"[^0-9A-Za-zА-Яа-яЁё._-]+",
            "_",
            name,
        ).strip("_")
        or "channel"
    )


def read_m3u(path):
    """Чтение M3U: сопоставление EXTINF с последующим URL."""
    entries = []
    name = None

    with open(path, encoding="utf-8-sig") as f:
        for line in f:
            line = line.strip()

            if line.startswith("#EXTINF"):
                # Название канала берём после последней запятой.
                # Это устойчивее к атрибутам EXTINF с запятыми.
                if "," in line:
                    name = line.rsplit(",", 1)[1].strip()
                else:
                    name = "Без имени"

            elif line and not line.startswith("#"):
                url = line

                if name:
                    entries.append((name, url))

                name = None

    return entries


def resolve_variant(session, url):
    """
    Определение media playlist.

    Если адрес master playlist — выбирается первый найденный
    вариант media playlist.
    """
    candidate = url.strip()

    if not candidate.endswith(".m3u8"):
        candidate = candidate.rstrip("/") + "/video.m3u8"

    response = session.get(
        candidate,
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()

    body = response.text

    if "#EXT-X-STREAM-INF" not in body:
        if "#EXTINF:" not in body:
            raise RuntimeError(
                "Получен HLS-плейлист без EXTINF и STREAM-INF"
            )

        return candidate

    lines = body.splitlines()

    for i, line in enumerate(lines):
        if line.startswith("#EXT-X-STREAM-INF"):
            for nxt in lines[i + 1:]:
                nxt = nxt.strip()

                if nxt and not nxt.startswith("#"):
                    if ".m3u8" in nxt:
                        return requests.compat.urljoin(
                            candidate,
                            nxt,
                        )

    raise RuntimeError(
        "Master playlist содержит STREAM-INF, "
        "но media playlist не найден"
    )


def measure(session, url):
    """
    [ИЗМЕРЕНО]
    Технический lead по PDT и длительности последнего сегмента.

    Возвращает:
        lead_sec
        edge
        number_of_segments
    """
    response = session.get(
        url,
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()

    body = response.text

    pdts = re.findall(
        r"#EXT-X-PROGRAM-DATE-TIME:\s*(\S+)",
        body,
    )

    durations = re.findall(
        r"#EXTINF:\s*([\d.]+)",
        body,
    )

    if not pdts:
        raise RuntimeError(
            "PDT отсутствует в media playlist"
        )

    edge = parse_dt(pdts[-1])

    if durations:
        edge += timedelta(
            seconds=float(durations[-1])
        )

    now = datetime.now(UTC)

    lead_sec = (
        edge - now
    ).total_seconds()

    return lead_sec, edge, len(durations)


# ============================================================
# ДИСКРЕТНЫЕ СОСТОЯНИЯ
# ============================================================

class DiscreteState:
    """Регистрация только изменений состояния."""

    def __init__(self):
        self.state = None

    def update(self, value):
        changed = value != self.state
        self.state = value
        return changed


# ============================================================
# МОНИТОР ОДНОГО КАНАЛА
# ============================================================

def monitor_one(
    name,
    url,
    out_dir,
    period,
    slow_period,
    alarm_sec,
    stop_event,
    once=False,
    samples=15,
):
    prefix = safe_name(name)

    fast_path = out_dir / f"{prefix}_fast.csv"
    slow_path = out_dir / f"{prefix}_slow.csv"
    event_path = out_dir / f"{prefix}_events.csv"

    history_path = out_dir / f"{prefix}_predyst"
    history_path.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_flag = out_dir / "report.now"

    history = deque()

    state_link = DiscreteState()
    state_pdt = DiscreteState()
    state_alarm = DiscreteState()

    slow_values = []

    variant = None

    iteration = 0

    # Периодические дедлайны.
    next_fast = time.monotonic()
    next_slow = time.monotonic()

    # Отслеживание операторского report.now.
    # Если файл существует до запуска — не создаём отчёт автоматически.
    try:
        last_report_mtime_ns = (
            report_flag.stat().st_mtime_ns
            if report_flag.exists()
            else None
        )
    except OSError:
        last_report_mtime_ns = None

    with open(
        fast_path,
        "a",
        newline="",
        encoding="utf-8",
    ) as ff, open(
        slow_path,
        "a",
        newline="",
        encoding="utf-8",
    ) as fs, open(
        event_path,
        "a",
        newline="",
        encoding="utf-8",
    ) as fe:

        wf = csv.writer(ff)
        ws = csv.writer(fs)
        we = csv.writer(fe)

        if ff.tell() == 0:
            wf.writerow([
                "msk",
                "lead_sec",
                "edge_msk",
                "segments",
                "ozr_status",
            ])

        if fs.tell() == 0:
            ws.writerow([
                "msk",
                "mean_window_sec",
                "min_window_sec",
                "max_window_sec",
            ])

        if fe.tell() == 0:
            we.writerow([
                "msk",
                "channel",
                "state",
                "lead_sec",
                "classification",
            ])

        ff.flush()
        fs.flush()
        fe.flush()

        with requests.Session() as session:

            session.headers.update(UA)

            while not stop_event.is_set():

                iteration += 1

                # ------------------------------------------------
                # ИЗМЕРЕНИЕ PDT
                # ------------------------------------------------

                try:
                    if variant is None:
                        variant = resolve_variant(
                            session,
                            url,
                        )

                    lead, edge, nseg = measure(
                        session,
                        variant,
                    )

                    if state_link.update("норма"):
                        we.writerow([
                            stamp(),
                            "связь",
                            "восстановлена",
                            f"{lead:.3f}",
                            "",
                        ])
                        fe.flush()

                    if state_pdt.update("есть"):
                        we.writerow([
                            stamp(),
                            "PDT",
                            "доступен",
                            f"{lead:.3f}",
                            "",
                        ])
                        fe.flush()

                except Exception as exc:

                    variant = None

                    error_state = f"ошибка: {exc}"

                    if state_link.update(error_state):
                        we.writerow([
                            stamp(),
                            "связь",
                            error_state,
                            "",
                            "",
                        ])
                        fe.flush()

                    if state_pdt.update("нет"):
                        we.writerow([
                            stamp(),
                            "PDT",
                            "недоступен",
                            "",
                            "PDT отсутствует или запрос не выполнен",
                        ])
                        fe.flush()

                    print(
                        f"[{stamp()} МСК] [ОШИБКА] "
                        f"{name}: {exc}",
                        flush=True,
                    )

                    if once and iteration >= samples:
                        break

                    stop_event.wait(period)
                    continue

                # ------------------------------------------------
                # ВРЕМЕННЫЕ МЕТКИ
                # ------------------------------------------------

                now = datetime.now(UTC)
                now_s = stamp()
                monotonic_now = time.monotonic()

                # ------------------------------------------------
                # КРУГОВАЯ ПРЕДЫСТОРИЯ
                # ------------------------------------------------

                history.append(
                    (now, lead)
                )

                while history and (
                    now - history[0][0]
                ).total_seconds() > MAX_BACK_HISTORY_SEC:

                    history.popleft()

                # ------------------------------------------------
                # FAST LOG
                # ------------------------------------------------

                if monotonic_now >= next_fast:

                    wf.writerow([
                        now_s,
                        f"{lead:.3f}",
                        edge.astimezone(MSK).isoformat(),
                        nseg,
                        "PDT lead; ОЗР по сетке требует подтверждения",
                    ])

                    ff.flush()

                    next_fast = (
                        monotonic_now + period
                    )

                # ------------------------------------------------
                # SLOW LOG
                # ------------------------------------------------

                slow_values.append(lead)

                if monotonic_now >= next_slow:

                    if slow_values:

                        ws.writerow([
                            now_s,
                            f"{statistics.mean(slow_values):.3f}",
                            f"{min(slow_values):.3f}",
                            f"{max(slow_values):.3f}",
                        ])

                        fs.flush()

                        slow_values.clear()

                    next_slow = (
                        monotonic_now + slow_period
                    )

                # ------------------------------------------------
                # ТЕХНИЧЕСКАЯ ТРЕВОГА PDT
                # ------------------------------------------------

                alarm = abs(lead) > alarm_sec

                alarm_state = (
                    "тревога"
                    if alarm
                    else "норма"
                )

                if state_alarm.update(alarm_state):

                    we.writerow([
                        now_s,
                        "отклонение_PDT",
                        alarm_state,
                        f"{lead:.3f}",
                        "техническое отклонение PDT, "
                        "не подтверждённое ОЗР сетки",
                    ])

                    fe.flush()

                    if alarm:

                        history_file = (
                            history_path
                            / f"{prefix}_{now.strftime('%Y%m%d_%H%M%S')}.csv"
                        )

                        with open(
                            history_file,
                            "w",
                            newline="",
                            encoding="utf-8",
                        ) as fh:

                            wh = csv.writer(fh)

                            wh.writerow([
                                "utc",
                                "msk",
                                "lead_sec",
                            ])

                            for t, val in history:

                                wh.writerow([
                                    t.strftime(
                                        "%Y-%m-%dT%H:%M:%SZ"
                                    ),
                                    t.astimezone(
                                        MSK
                                    ).strftime(
                                        "%H:%M:%S"
                                    ),
                                    f"{val:.3f}",
                                ])

                        print(
                            f"[{now_s} МСК] ДРЕГ: "
                            f"тревога PDT; "
                            f"предыстория -> "
                            f"{history_file.name}",
                            flush=True,
                        )

                # ------------------------------------------------
                # ОПЕРАТИВНЫЙ ВЫВОД
                # ------------------------------------------------

                print(
                    f"[{now_s} МСК] [ИЗМЕРЕНО] {name}: "
                    f"PDT lead={lead:+.3f} с; "
                    f"край={edge.astimezone(MSK):%H:%M:%S}; "
                    f"сегментов={nseg} "
                    f"[ОЗР сетки: требует сопоставления]",
                    flush=True,
                )

                # ------------------------------------------------
                # ОПЕРАТОРСКИЙ ОТЧЁТ report.now
                # ------------------------------------------------

                try:
                    report_mtime_ns = (
                        report_flag.stat().st_mtime_ns
                        if report_flag.exists()
                        else None
                    )
                except OSError:
                    report_mtime_ns = None

                if (
                    report_mtime_ns is not None
                    and report_mtime_ns != last_report_mtime_ns
                ):

                    last_report_mtime_ns = (
                        report_mtime_ns
                    )

                    report = (
                        out_dir
                        / f"report_{prefix}_{now.strftime('%Y%m%d_%H%M%S')}.txt"
                    )

                    vals = [
                        value
                        for _, value in history
                    ]

                    with open(
                        report,
                        "w",
                        encoding="utf-8",
                    ) as fr:

                        fr.write(
                            "ДРЕГ СЦК «СКАЛА» — "
                            "ОПЕРАТИВНЫЙ ОТЧЁТ ОЗР\n"
                        )

                        fr.write(
                            f"Канал: {name}\n"
                        )

                        fr.write(
                            "Контрольная сетка: Москва (+0)\n"
                        )

                        fr.write(
                            f"Время отчёта: {now_s} МСК\n\n"
                        )

                        fr.write(
                            "[ИЗМЕРЕНО] "
                            "Технический lead по PDT\n"
                        )

                        fr.write(
                            f"Текущее значение: "
                            f"{lead:+.3f} с\n"
                        )

                        if vals:

                            fr.write(
                                f"Среднее за предысторию: "
                                f"{statistics.mean(vals):+.3f} с\n"
                            )

                            fr.write(
                                f"Минимум / максимум: "
                                f"{min(vals):+.3f} / "
                                f"{max(vals):+.3f} с\n"
                            )

                        fr.write(
                            "\n[ТРЕБУЕТ ПОДТВЕРЖДЕНИЯ]\n"
                        )

                        fr.write(
                            "ОЗР по сетке вещания "
                            "не выводится только из PDT.\n"
                        )

                        fr.write(
                            "Подтвердите временной сдвиг "
                            "сопоставлением одинакового контента "
                            "с московским контрольным эфиром (+0).\n"
                        )

                        fr.write(
                            f"Состояние технической тревоги: "
                            f"{alarm_state}\n"
                        )

                    print(
                        f"[{now_s} МСК] "
                        f"отчёт по вызову -> "
                        f"{report.name}",
                        flush=True,
                    )

                # ------------------------------------------------
                # ОДНОРАЗОВЫЙ РЕЖИМ
                # ------------------------------------------------

                if once and iteration >= samples:
                    break

                # ------------------------------------------------
                # ОЖИДАНИЕ ДО СЛЕДУЮЩЕГО ЦИКЛА
                # ------------------------------------------------

                remaining = (
                    next_fast - time.monotonic()
                )

                stop_event.wait(
                    max(0.0, remaining)
                )

    print(
        f"[ЗАВЕРШЕНО] {name}: журналы в {out_dir}",
        flush=True,
    )


# ============================================================
# ГЛАВНАЯ ФУНКЦИЯ
# ============================================================

def main():

    ap = argparse.ArgumentParser(
        description=(
            "ДРЕГ СЦК «СКАЛА» — "
            "монитор ОЗР HLS / Москва (+0)"
        )
    )

    ap.add_argument(
        "--out-dir",
        default="OZR_SKALA",
        help="каталог журналов",
    )

    ap.add_argument(
        "--period",
        type=float,
        default=FAST_PERIOD,
        help="период оперативного опроса в секундах",
    )

    ap.add_argument(
        "--slow-period",
        type=float,
        default=SLOW_PERIOD,
        help="период сводной статистики в секундах",
    )

    ap.add_argument(
        "--alarm-sec",
        type=float,
        default=90.0,
        help="уставка тревоги технического PDT lead, секунды",
    )

    ap.add_argument(
        "--m3u",
        help=(
            "путь к M3U со списком каналов; "
            "при отсутствии используется встроенный список"
        ),
    )

    ap.add_argument(
        "--once",
        action="store_true",
        help="сделать ограниченную серию замеров и завершиться",
    )

    ap.add_argument(
        "--samples",
        type=int,
        default=15,
        help="число замеров в режиме --once",
    )

    ap.add_argument(
        "--channel",
        help="обрабатывать только канал с точным названием",
    )

    args = ap.parse_args()

    # ------------------------------------------------------------
    # ПРОВЕРКА ПАРАМЕТРОВ
    # ------------------------------------------------------------

    if (
        args.period <= 0
        or args.slow_period <= 0
        or args.samples <= 0
        or args.alarm_sec < 0
    ):

        ap.error(
            "period, slow-period и samples должны быть > 0; "
            "alarm-sec должен быть >= 0"
        )

    # ------------------------------------------------------------
    # ЗАГРУЗКА КАНАЛОВ
    # ------------------------------------------------------------

    channels = (
        read_m3u(args.m3u)
        if args.m3u
        else CHANNELS
    )

    if args.channel:

        channels = [
            (name, url)
            for name, url in channels
            if name == args.channel
        ]

    if not channels:

        ap.error(
            "список каналов пуст или канал не найден"
        )

    # ------------------------------------------------------------
    # КАТАЛОГ ВЫХОДНЫХ ДАННЫХ
    # ------------------------------------------------------------

    out_dir = Path(args.out_dir)

    out_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    # report.now не создаём и не удаляем автоматически.
    # Оператор сам создаёт/обновляет файл для запроса отчёта.

    # ------------------------------------------------------------
    # ИНИЦИАЛИЗАЦИЯ
    # ------------------------------------------------------------

    print(
        "ДРЕГ СЦК «СКАЛА» — ОЗР / МОСКВА (+0)",
        flush=True,
    )

    print(
        f"Каналов: {len(channels)} | "
        f"период: {args.period:g} с | "
        f"уставка: ±{args.alarm_sec:g} с",
        flush=True,
    )

    print(
        "[ПРИМЕЧАНИЕ] HLS PDT lead не тождествен "
        "ОЗР по программной сетке.",
        flush=True,
    )

    print(
        f"[СИСТЕМА] Каталог журналов: {out_dir.resolve()}",
        flush=True,
    )

    # ------------------------------------------------------------
    # ОБЩИЙ СИГНАЛ ОСТАНОВКИ
    # ------------------------------------------------------------

    stop_event = threading.Event()

    def stop_handler(*_):

        print(
            "\n[ОПЕРАТОР] Получен сигнал остановки. "
            "Завершаем опрос...",
            flush=True,
        )

        stop_event.set()

    signal.signal(
        signal.SIGINT,
        stop_handler,
    )

    signal.signal(
        signal.SIGTERM,
        stop_handler,
    )

    # ------------------------------------------------------------
    # ПАРАЛЛЕЛЬНЫЙ ОПРОС КАНАЛОВ
    # ------------------------------------------------------------

    workers = []

    for name, url in channels:

        thread = threading.Thread(
            target=monitor_one,
            args=(
                name,
                url,
                out_dir,
                args.period,
                args.slow_period,
                args.alarm_sec,
                stop_event,
                args.once,
                args.samples,
            ),
            name=f"SKALA-{safe_name(name)}",
            daemon=False,
        )

        workers.append(thread)

        thread.start()

    # ------------------------------------------------------------
    # ОЖИДАНИЕ ПОТОКОВ
    # ------------------------------------------------------------

    try:

        for thread in workers:
            thread.join()

    except KeyboardInterrupt:

        print(
            "\n[ОПЕРАТОР] Ctrl+C. "
            "Передаём сигнал остановки потокам...",
            flush=True,
        )

        stop_event.set()

        for thread in workers:
            thread.join()

    print(
        "[ЗАВЕРШЕНО] Все каналы остановлены.",
        flush=True,
    )


# ============================================================
# ТОЧКА ВХОДА
# ============================================================

if __name__ == "__main__":
    main()