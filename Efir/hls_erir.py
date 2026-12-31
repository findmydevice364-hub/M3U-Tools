#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
NEWYEAR — Phoenix 89S lab.
Живой новогодний HLS-эфир по московскому времени.

Функции:
  - Full HD 1920x1080, 25 FPS.
  - Русский обратный отсчёт: дни, часы, минуты, секунды.
  - Поздравление первые CELEBRATE_MINUTES минут после полуночи.
  - HLS MPEG-TS: stream.m3u8 + seg*.ts.
  - HTTP-раздача /hls/stream.m3u8.
  - Автоматический перезапуск FFmpeg при сбое.
  - Логи FFmpeg в отдельном файле.
  - Ограничение количества HLS-сегментов.
  - Московское время UTC+3 независимо от системной зоны.

Запуск:
  python3 newyear.py
  python3 newyear.py --port 8080
  python3 newyear.py --no-http
"""

import os
import sys
import time
import signal
import socket
import logging
import threading
import datetime
import subprocess
import urllib.request
import urllib.error

from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from functools import partial

from PIL import Image, ImageDraw, ImageFont


# =========================== НАСТРОЙКИ ===========================

W, H = 1920, 1080
FPS = 25

MSK = datetime.timezone(datetime.timedelta(hours=3))

MAX_YEAR = 2099
CELEBRATE_MINUTES = 10

VIDEO_BITRATE = "5000k"
HLS_SEGMENT_SECONDS = 2
HLS_LIST_SIZE = 6

REPO_BASE = (
    "https://raw.githubusercontent.com/"
    "findmydevice364-hub/M3U-Tools/main"
)

BG_DIR = "Efir"
BG_NAME = "file_0000000039849210863f469f7c2716b1.png"

OUT_DIR = "hls"
DEFAULT_HTTP_PORT = 8080

FFMPEG_BIN = os.environ.get("FFMPEG_BIN", "ffmpeg")

FFMPEG_LOG = "ffmpeg-newyear.log"

RESTART_DELAY = 3
MAX_RESTARTS = 100

# ================================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
MSK_TZ = MSK

STOP = threading.Event()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

log = logging.getLogger("NEWYEAR")


# ============================= CLI ===============================

def parse_args():
    port = DEFAULT_HTTP_PORT
    no_http = False

    argv = sys.argv[1:]
    i = 0

    while i < len(argv):
        arg = argv[i]

        if arg == "--no-http":
            no_http = True

        elif arg == "--port":
            i += 1
            if i >= len(argv):
                raise SystemExit("--port требует номер порта")

            try:
                port = int(argv[i])
            except ValueError:
                raise SystemExit("Некорректный номер порта")

        else:
            log.warning("Неизвестный аргумент: %s", arg)

        i += 1

    if not 1 <= port <= 65535:
        raise SystemExit("Порт должен быть в диапазоне 1–65535")

    return no_http, port


# ============================ FFMPEG =============================

def check_ffmpeg():
    try:
        result = subprocess.run(
            [FFMPEG_BIN, "-version"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=10,
        )

        if result.returncode != 0:
            log.error("FFmpeg не прошёл проверку")
            return False

        first_line = result.stdout.decode(
            "utf-8", "replace"
        ).splitlines()[0]

        log.info("FFmpeg: %s", first_line)
        return True

    except FileNotFoundError:
        log.error("FFmpeg не найден: %s", FFMPEG_BIN)
        return False

    except subprocess.TimeoutExpired:
        log.error("FFmpeg не отвечает на проверку")
        return False


def start_ffmpeg(out_dir):
    """
    Запуск кодировщика.
    Номер сегмента привязан к Unix-времени,
    чтобы сегменты после перезапуска не перезаписывались.
    """

    playlist = os.path.join(out_dir, "stream.m3u8")
    segment_pattern = os.path.join(out_dir, "seg_%d.ts")

    cmd = [
        FFMPEG_BIN,

        "-hide_banner",
        "-loglevel", "warning",
        "-y",

        # RAW VIDEO
        "-f", "rawvideo",
        "-pixel_format", "bgr24",
        "-video_size", f"{W}x{H}",
        "-framerate", str(FPS),
        "-i", "pipe:0",

        # VIDEO
        "-an",
        "-c:v", "libx264",
        "-preset", "veryfast",
        "-tune", "zerolatency",
        "-pix_fmt", "yuv420p",

        "-b:v", VIDEO_BITRATE,
        "-maxrate", VIDEO_BITRATE,
        "-bufsize", "10000k",

        # GOP: ключевой кадр каждые 2 секунды
        "-g", str(FPS * HLS_SEGMENT_SECONDS),
        "-keyint_min", str(FPS * HLS_SEGMENT_SECONDS),
        "-sc_threshold", "0",

        # HLS
        "-f", "hls",
        "-hls_time", str(HLS_SEGMENT_SECONDS),
        "-hls_list_size", str(HLS_LIST_SIZE),

        "-hls_start_number_source", "epoch",

        "-hls_flags",
        "delete_segments+append_list+independent_segments",

        "-hls_segment_filename", segment_pattern,

        playlist,
    ]

    log.info("Запускаю FFmpeg")

    log_path = os.path.join(BASE_DIR, FFMPEG_LOG)
    stderr_file = open(log_path, "ab", buffering=0)

    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=stderr_file,
            bufsize=0,
        )
    except Exception:
        stderr_file.close()
        raise

    # Сохраняем ссылку на файл журнала, чтобы закрыть его при остановке.
    proc._newyear_stderr_file = stderr_file

    time.sleep(1)

    if proc.poll() is not None:
        log.error(
            "FFmpeg завершился при запуске. Код: %s",
            proc.returncode,
        )
        return proc

    log.info("FFmpeg запущен, PID=%s", proc.pid)

    return proc


def stop_ffmpeg(proc):
    if proc is None:
        return

    try:
        if proc.stdin and not proc.stdin.closed:
            proc.stdin.close()
    except Exception:
        pass

    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        log.warning("FFmpeg не завершился — отправляю kill")
        proc.kill()

        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass

    try:
        log_file = getattr(proc, "_newyear_stderr_file", None)
        if log_file:
            log_file.close()
    except Exception:
        pass


# =========================== HTTP SERVER =========================

class QuietHandler(SimpleHTTPRequestHandler):

    def log_message(self, fmt, *args):
        # Обычные запросы зрителей не раздувают лог.
        return


class ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def start_http_server(port):
    handler = partial(
        QuietHandler,
        directory=BASE_DIR,
    )

    try:
        server = ReusableHTTPServer(
            ("0.0.0.0", port),
            handler,
        )

    except OSError as exc:
        log.error("HTTP-сервер не стартовал: %s", exc)
        return None

    thread = threading.Thread(
        target=server.serve_forever,
        daemon=True,
    )

    thread.start()

    log.info("HTTP-сервер слушает порт %d", port)
    log.info(
        "Локальный HLS: http://127.0.0.1:%d/hls/stream.m3u8",
        port,
    )

    return server


# ============================= ФОН ===============================

def find_font():
    candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
        "C:/Windows/Fonts/segoeuib.ttf",
        "/Library/Fonts/Arial Bold.ttf",
        "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    ]

    for path in candidates:
        if os.path.isfile(path):
            log.info("Используется шрифт: %s", path)
            return path

    raise SystemExit(
        "Не найден шрифт с кириллицей. "
        "Установи fonts-dejavu-core."
    )


def load_background():
    candidates = [
        os.path.join(BASE_DIR, BG_DIR, BG_NAME),
        os.path.join(BASE_DIR, BG_NAME),
    ]

    bg_path = next(
        (path for path in candidates if os.path.isfile(path)),
        None,
    )

    if bg_path is None:
        bg_path = os.path.join(BASE_DIR, BG_DIR, BG_NAME)
        os.makedirs(os.path.dirname(bg_path), exist_ok=True)

        url = f"{REPO_BASE}/{BG_DIR}/{BG_NAME}"

        log.info("Скачиваю фон: %s", url)

        last_error = None

        for attempt in range(1, 4):
            try:
                request = urllib.request.Request(
                    url,
                    headers={"User-Agent": "Phoenix89S-NewYear/1.0"},
                )

                with urllib.request.urlopen(
                    request,
                    timeout=30,
                ) as response:
                    data = response.read()

                with open(bg_path, "wb") as file:
                    file.write(data)

                last_error = None
                break

            except (
                urllib.error.URLError,
                urllib.error.HTTPError,
                OSError,
            ) as exc:
                last_error = exc
                log.warning(
                    "Попытка скачивания %d/3: %s",
                    attempt,
                    exc,
                )
                time.sleep(3)

        if last_error:
            raise SystemExit(
                f"Не удалось скачать фон: {last_error}"
            )

    # Сохраняем пропорции изображения, кадрируем по центру.
    bg = Image.open(bg_path).convert("RGB")

    source_w, source_h = bg.size
    scale = max(W / source_w, H / source_h)

    resized_w = int(source_w * scale)
    resized_h = int(source_h * scale)

    bg = bg.resize(
        (resized_w, resized_h),
        Image.Resampling.LANCZOS,
    )

    left = (resized_w - W) // 2
    top = (resized_h - H) // 2

    bg = bg.crop((left, top, left + W, top + H))

    log.info("Фон загружен: %s", bg_path)

    return bg


# ============================ ШРИФТЫ =============================

FONT_HEAD = None
FONT_NUM = None
FONT_CAP = None
FONT_CONGR = None


def init_fonts():
    global FONT_HEAD, FONT_NUM, FONT_CAP, FONT_CONGR

    path = find_font()

    FONT_HEAD = ImageFont.truetype(path, 84)
    FONT_NUM = ImageFont.truetype(path, 170)
    FONT_CAP = ImageFont.truetype(path, 52)
    FONT_CONGR = ImageFont.truetype(path, 130)


# ========================== СКЛОНЕНИЯ ============================

def plural(n, one, few, many):
    if n % 100 in (11, 12, 13, 14):
        return many

    if n % 10 == 1:
        return one

    if n % 10 in (2, 3, 4):
        return few

    return many


def human_days(n):
    return plural(n, "день", "дня", "дней")


def human_hours(n):
    return plural(n, "час", "часа", "часов")


def human_minutes(n):
    return plural(n, "минута", "минуты", "минут")


def human_seconds(n):
    return plural(n, "секунда", "секунды", "секунд")


# ============================ РИСОВАНИЕ ==========================

def center(draw, text, font, y, fill):
    box = draw.textbbox((0, 0), text, font=font)
    x = (W - (box[2] - box[0])) / 2

    draw.text(
        (x + 6, y + 6),
        text,
        font=font,
        fill=(0, 0, 0),
    )

    draw.text(
        (x, y),
        text,
        font=font,
        fill=fill,
    )


def make_frame(heading, days, hours, minutes, seconds, background):
    img = background.copy()
    draw = ImageDraw.Draw(img)

    center(
        draw,
        heading,
        FONT_HEAD,
        120,
        (255, 255, 255),
    )

    blocks = [
        (f"{days:04d}", human_days(days)),
        (f"{hours:02d}", human_hours(hours)),
        (f"{minutes:02d}", human_minutes(minutes)),
        (f"{seconds:02d}", human_seconds(seconds)),
    ]

    col_w = W / 4

    for i, (number, caption) in enumerate(blocks):
        x = col_w * i + col_w / 2

        number_box = draw.textbbox(
            (0, 0),
            number,
            font=FONT_NUM,
        )

        nx = x - (number_box[2] - number_box[0]) / 2

        color = (
            (255, 240, 90)
            if i == 0
            else (255, 255, 255)
        )

        draw.text(
            (nx + 5, 385),
            number,
            font=FONT_NUM,
            fill=(0, 0, 0),
        )

        draw.text(
            (nx, 380),
            number,
            font=FONT_NUM,
            fill=color,
        )

        caption_box = draw.textbbox(
            (0, 0),
            caption,
            font=FONT_CAP,
        )

        cx = x - (caption_box[2] - caption_box[0]) / 2

        draw.text(
            (cx + 3, 605),
            caption,
            font=FONT_CAP,
            fill=(0, 0, 0),
        )

        draw.text(
            (cx, 600),
            caption,
            font=FONT_CAP,
            fill=(180, 220, 255),
        )

    return img


def make_congr_frame(year, background):
    img = background.copy()
    draw = ImageDraw.Draw(img)

    center(
        draw,
        f"С НОВЫМ {year} ГОДОМ!",
        FONT_CONGR,
        420,
        (255, 240, 90),
    )

    center(
        draw,
        "Ура! Ура! Ура!",
        FONT_HEAD,
        640,
        (255, 255, 255),
    )

    return img


# ======================== ВРЕМЯ МОСКВЫ ===========================

def get_broadcast_state(now_msk):
    """
    Возвращает:
      mode: countdown / celebrate / finished
      year: целевой год
      target: datetime цели
    """

    current_year = now_msk.year

    if current_year >= MAX_YEAR:
        current_jan1 = datetime.datetime(
            current_year,
            1,
            1,
            tzinfo=MSK_TZ,
        )

        celebrate_end = current_jan1 + datetime.timedelta(
            minutes=CELEBRATE_MINUTES
        )

        if current_jan1 <= now_msk < celebrate_end:
            return "celebrate", current_year, current_jan1

        if now_msk >= celebrate_end:
            return "finished", current_year, current_jan1

    jan1_current = datetime.datetime(
        current_year,
        1,
        1,
        tzinfo=MSK_TZ,
    )

    celebrate_end = jan1_current + datetime.timedelta(
        minutes=CELEBRATE_MINUTES
    )

    # Поздравление после наступления Нового года.
    if jan1_current <= now_msk < celebrate_end:
        return "celebrate", current_year, jan1_current

    target_year = min(current_year + 1, MAX_YEAR)

    target = datetime.datetime(
        target_year,
        1,
        1,
        0,
        0,
        0,
        tzinfo=MSK_TZ,
    )

    if now_msk >= target:
        return "finished", target_year, target

    return "countdown", target_year, target


# ========================== СИГНАЛЫ ==============================

def handle_signal(signum, frame):
    try:
        signal_name = signal.Signals(signum).name
    except Exception:
        signal_name = str(signum)

    log.info("Получен сигнал %s", signal_name)
    STOP.set()


# =========================== MAIN ================================

def main():
    no_http, port = parse_args()

    if not check_ffmpeg():
        raise SystemExit("FFmpeg не найден.")

    init_fonts()
    background = load_background()

    out_dir = os.path.join(BASE_DIR, OUT_DIR)
    os.makedirs(out_dir, exist_ok=True)

    httpd = None

    if not no_http:
        httpd = start_http_server(port)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    proc = None
    restarts = 0

    frame_dt = 1.0 / FPS
    next_frame_time = time.monotonic()

    log.info("NEWYEAR эфир запущен")

    try:
        proc = start_ffmpeg(out_dir)

        while not STOP.is_set():

            if proc is None or proc.poll() is not None:
                if proc is not None:
                    log.error(
                        "FFmpeg остановился с кодом %s",
                        proc.returncode,
                    )
                    stop_ffmpeg(proc)

                restarts += 1

                if restarts > MAX_RESTARTS:
                    log.error("Превышен лимит перезапусков FFmpeg")
                    break

                log.warning(
                    "Перезапуск FFmpeg %d/%d",
                    restarts,
                    MAX_RESTARTS,
                )

                STOP.wait(RESTART_DELAY)

                if STOP.is_set():
                    break

                proc = start_ffmpeg(out_dir)
                next_frame_time = time.monotonic()

                continue

            delay = next_frame_time - time.monotonic()

            if delay > 0:
                STOP.wait(delay)

            if STOP.is_set():
                break

            now_msk = datetime.datetime.now(MSK_TZ)

            mode, year, target = get_broadcast_state(now_msk)

            if mode == "finished":
                log.info(
                    "Достигнут предел MAX_YEAR=%d. Завершение.",
                    MAX_YEAR,
                )
                break

            if mode == "celebrate":
                frame = make_congr_frame(year, background)

            else:
                left = target - now_msk

                total_seconds = max(
                    0,
                    int(left.total_seconds()),
                )

                days, rem = divmod(total_seconds, 86400)
                hours, rem = divmod(rem, 3600)
                minutes, seconds = divmod(rem, 60)

                frame = make_frame(
                    f"До {year} года осталось:",
                    days,
                    hours,
                    minutes,
                    seconds,
                    background,
                )

            try:
                proc.stdin.write(frame.tobytes())

            except (BrokenPipeError, OSError, ValueError) as exc:
                log.error("Ошибка передачи кадров FFmpeg: %s", exc)

                stop_ffmpeg(proc)
                proc = None
                continue

            next_frame_time += frame_dt

            # Не пытаемся догонять эфир, если система перегружена.
            if time.monotonic() - next_frame_time > 2:
                next_frame_time = time.monotonic()

    finally:
        log.info("Завершение эфира")

        stop_ffmpeg(proc)

        if httpd:
            httpd.shutdown()
            httpd.server_close()

        log.info("NEWYEAR остановлен")


if __name__ == "__main__":
    main()