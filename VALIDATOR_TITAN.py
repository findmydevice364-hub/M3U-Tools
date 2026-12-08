#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U MULTI-SOURCE VALIDATOR TITAN
Version 5.0 FULL — IMAGE-URL DETECTION + VERIFIED STREAM RECOVERY

Python >= 3.10

Seven independent logical queues:
    DOWNLOAD       45
    PARSING        45
    ANALYSIS       45
    HTTP_GET       55
    HTTP_HEAD      55
    FFPROBE        75
    STREAM_RECOVERY 45

Base worker budget: 365
On-demand reserve: 85
Maximum physical workers: 450

Important behavior:
* Every source record is retained in the recovery index before URL deduplication.
* Image URLs in the actual stream field are detected separately from tvg-logo.
* Recovery only uses a candidate which passes HTTP/media checks and FFprobe video detection.
* Matching is metadata-driven; a similar channel name alone is not enough.
* Only the stream URL is replaced. EXTINF attributes, tvg-logo and metadata lines remain intact.
* Unresolved or ambiguous image entries are preserved unchanged and reported.
* The validator never bypasses 401/403, geo restrictions, tokens, or provider access controls.
"""

import csv
import hashlib
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import subprocess
import sys
import sysconfig
import threading
import time

from collections import Counter, defaultdict, deque
from concurrent.futures import Future
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit

import requests


# =====================================================================
# CONFIGURATION
# =====================================================================

VERSION = "5.0 TITAN FULL"

OUTPUT_DIR = Path("results")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

LIVE_FILE = OUTPUT_DIR / "live.m3u"
DEAD_FILE = OUTPUT_DIR / "dead.m3u"
UNKNOWN_FILE = OUTPUT_DIR / "unknown.m3u"
DEGRADED_FILE = OUTPUT_DIR / "degraded.m3u"
UNSTABLE_FILE = OUTPUT_DIR / "unstable.m3u"
FINAL_PLAYLIST = OUTPUT_DIR / "FINAL_PLAYLIST.m3u"

RECOVERED_FILE = OUTPUT_DIR / "RECOVERED_STREAMS.m3u"
UNRESOLVED_FILE = OUTPUT_DIR / "UNRESOLVED_IMAGE_ENTRIES.m3u"

REPORT_FILE = OUTPUT_DIR / "report.csv"
SOURCES_REPORT = OUTPUT_DIR / "sources_report.csv"
SUMMARY_FILE = OUTPUT_DIR / "summary.txt"
TITAN_REPORT = OUTPUT_DIR / "TITAN_REPORT.txt"
IMAGE_REPORT = OUTPUT_DIR / "IMAGE_DETECTION_REPORT.csv"
RECOVERY_REPORT = OUTPUT_DIR / "STREAM_RECOVERY_REPORT.csv"
RECOVERY_AUDIT = OUTPUT_DIR / "RECOVERY_AUDIT.log"

POOL_CONFIG = {
    "DOWNLOAD": 45,
    "PARSING": 45,
    "ANALYSIS": 45,
    "HTTP_GET": 55,
    "HTTP_HEAD": 55,
    "FFPROBE": 75,
    "STREAM_RECOVERY": 45,
}

BASE_WORKER_BUDGET = sum(POOL_CONFIG.values())
RESERVE_WORKERS = 85
MAX_WORKERS = BASE_WORKER_BUDGET + RESERVE_WORKERS
DYNAMIC_BORROWING = True

SOURCE_TIMEOUT = 30
CONNECT_TIMEOUT = 8
READ_TIMEOUT = 12
MAX_SOURCE_SIZE = 20 * 1024 * 1024
MAX_PLAYLIST_SIZE = 1024 * 1024
DIRECT_MEDIA_SAMPLE_SIZE = 64 * 1024
SEGMENT_RANGE_SIZE = 2048
RETRIES = 1

GET_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 Chrome/120.0 Safari/537.36"
)

HOST_REWRITES = {
    "stream8.cinerama.uz": "stream1.cinerama.uz",
}

PLAYBACK_TEST_ENABLED = True
PLAYBACK_TEST_SECONDS = 5
PLAYBACK_TIMEOUT = 25

STABILITY_CHECK_ENABLED = True
STABILITY_PASSES = 2
STABILITY_INTERVAL = 3

FFPROBE_TIMEOUT = 25
FFPROBE_ANALYZE_DURATION = "3000000"
FFPROBE_PROBE_SIZE = "1000000"
FFPROBE_READ_SECONDS = 5

IMAGE_RECOVERY_ENABLED = True
RECOVERY_MIN_SCORE = 75
RECOVERY_MIN_MARGIN = 15
RECOVERY_MAX_CANDIDATES_PER_ENTRY = 30
RECOVERY_REQUIRE_VIDEO = True

DEFINITIVE_DEAD_CODES = {404, 410}
AUTH_CODES = {401, 403}
IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp",
    ".tif", ".tiff", ".svg", ".avif", ".ico",
}
IMAGE_CONTENT_TYPES = (
    "image/",
)
IMAGE_FORMAT_NAMES = {
    "png_pipe", "jpeg_pipe", "webp_pipe", "gif", "bmp_pipe",
    "svg_pipe", "tiff_pipe", "ico",
}
VIDEO_FORMAT_HINTS = {
    ".m3u8", ".mpd", ".ts", ".m2ts", ".mp4", ".m4v",
    ".mkv", ".avi", ".flv", ".mov", ".webm", ".mpg",
    ".mpeg", ".3gp", ".wmv",
}
AUDIO_FORMAT_HINTS = {
    ".mp3", ".aac", ".m4a", ".ogg", ".opus", ".flac", ".wav",
}

SOURCES = [
    "https://gist.githubusercontent.com/ageresz/a1b1790b4febbf219df31ba32094e3bf/raw/76a3d1b67274410099fd7b665ba82380c22b4aec/4_List.m3u",
    "https://gist.githubusercontent.com/Coroner1st/b5ef1380c724bbeda71133666fde0b91/raw/c132e067e4095a7e937c5e57537fca65a2ff2760/rutv.m3u",
    "https://gist.githubusercontent.com/dzhafar777-ai/2bc403291f95dbee9bb29a4a41735312/raw/91ff2f904b3c25325790aa798cf6f4e4363d0c8c/playlist.m3u",
    "https://gist.githubusercontent.com/GrayBouncyBear/e8f725bb85daba0c7382a266af461d35/raw/46f3bf63907079b65dc36f00323fc999e64c0fcf/gistfile1.m3u",
    "https://gist.githubusercontent.com/abdurehmanofff/4ce50591129586c727f08e3494a3540a/raw/16c6ea1231295a88c4b61d128d712dc13aebc808/all.m3u",
    "https://gist.githubusercontent.com/Vitaleksi/15d57d137d997135d3993a9024a04856/raw/2ad64c1f0264578f0335f68fa14f8063b32cfd55/Miks.m3u8",
    "https://gist.githubusercontent.com/vitaliyvarchenko93/45c162236b2ec2aa62c972a13f8b62d5/raw/23640fb4f70959e0886951d97c89b81521755156/iptv.m3u",
    "https://gist.githubusercontent.com/Fladdislav/ece3ca104a5331d6229a40b4ece0f13f/raw/98c27da49500b20ede87334bb94e4a62badb9b34/ru_epg.m3u",
    "https://gist.githubusercontent.com/vladbondarenko97/b5d664837bd8ae6c74bc1196895ab1e2/raw/67e3bcfbae04849d2cbee41d2196a5ce5a0a0215/all.m3u",
    "https://gist.githubusercontent.com/halfnother/13180f5acbaa212b220f87cccfc79ceb/raw/d643c01aeb7dfd7cfc0c41338f26530c28db8649/ABCKT_Base.m3u",
    "https://gist.githubusercontent.com/adikturmys-netizen/b2999005513116fc35db21d2e6288593/raw/622c7d766a3aa3dd922e2d708cf6d1c1e936a356/aitek_astana",
    "https://gist.githubusercontent.com/adikturmys-netizen/3f6a418b9ec1c522678bf545310447e3/raw/fd982dab35d9f2fd9e7eb02918b3e6d65b449b62/aitek_channels.m3u",
    "https://gist.githubusercontent.com/SergeySorokin/18fc87c93de1edb45634c6767de6468a/raw/a2d93609a7b7ab12b79a35bec0d5d837de7199ac/iptv.m3u8",
    "https://gist.githubusercontent.com/Kurochka270/f3964ebe7318f887fd7265077dad8c13/raw/fe9028e0050ec55dacf41e365965939b806827d1/gistfile1.m3u",
    "https://iptv-org.github.io/iptv/countries/ru.m3u",
    "https://ngrch.github.io/iptv/ru.m3u",
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/mn_skygo.m3u",
    "https://aidoseg.github.io/qazaqiptv/playlist.m3u8",
    "https://iptv-org.github.io/iptv/countries/kz.m3u",
    "https://atlet99.github.io/iptv_channels/lgiptv.m3u8",
]


# =====================================================================
# LOGGING AND THREAD-LOCAL HTTP
# =====================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-7s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("M3U_TITAN")
thread_local = threading.local()


def get_session():
    if not hasattr(thread_local, "session"):
        session = requests.Session()
        session.headers.update({
            "User-Agent": GET_USER_AGENT,
            "Accept": "*/*",
            "Connection": "keep-alive",
        })
        thread_local.session = session
    return thread_local.session


# =====================================================================
# SHARED TITAN RESOURCE MANAGER
# =====================================================================

class PoolTask:
    def __init__(self, future, function, args, kwargs, pool):
        self.future = future
        self.function = function
        self.args = args
        self.kwargs = kwargs
        self.pool = pool


class DynamicPoolManager:
    """
    Independent logical queues, shared worker budget.
    Starts with the 365 base workers. Up to 85 additional workers
    are created only when queued demand cannot be served by current workers.
    Capacity is borrowed across queues without moving running tasks.
    """

    def __init__(self, pool_config):
        self.pool_config = dict(pool_config)
        self.base_workers = sum(pool_config.values())
        self.max_workers = self.base_workers + RESERVE_WORKERS
        self.condition = threading.Condition()
        self.queues = {name: deque() for name in pool_config}
        self.active = {name: 0 for name in pool_config}
        self.completed = {name: 0 for name in pool_config}
        self.failed = {name: 0 for name in pool_config}
        self.cancelled = {name: 0 for name in pool_config}
        self.borrowed_peak = {name: 0 for name in pool_config}
        self.running = True
        self.threads = []
        self.worker_count = 0
        self.reserve_spawned = 0
        self._spawn_workers(self.base_workers)
        log.info(
            "TITAN RESOURCE MANAGER: base=%d reserve=%d max=%d pools=%d",
            self.base_workers, RESERVE_WORKERS, self.max_workers,
            len(self.pool_config),
        )

    def _spawn_workers(self, count):
        for _ in range(count):
            if self.worker_count >= self.max_workers:
                break
            self.worker_count += 1
            if self.worker_count > self.base_workers:
                self.reserve_spawned += 1
            thread = threading.Thread(
                target=self._worker_loop,
                name=f"TITAN-WORKER-{self.worker_count:03d}",
                daemon=True,
            )
            self.threads.append(thread)
            thread.start()

    def submit(self, pool_name, function, *args, **kwargs):
        if pool_name not in self.queues:
            raise ValueError(f"Unknown pool: {pool_name}")
        future = Future()
        task = PoolTask(future, function, args, kwargs, pool_name)
        with self.condition:
            if not self.running:
                raise RuntimeError("Pool manager is shutting down")
            self.queues[pool_name].append(task)
            self._maybe_expand_workers()
            self.condition.notify_all()
        return future

    def _demand(self):
        return {
            name: self.active[name] + len(self.queues[name])
            for name in self.pool_config
        }

    def _calculate_allocations(self):
        demand = self._demand()
        allocation = {
            name: min(self.pool_config[name], demand[name])
            for name in self.pool_config
        }
        remaining = max(0, self.base_workers - sum(allocation.values()))
        if DYNAMIC_BORROWING:
            names = list(self.pool_config)
            while remaining:
                changed = False
                for name in names:
                    if remaining <= 0:
                        break
                    if allocation[name] < demand[name]:
                        allocation[name] += 1
                        remaining -= 1
                        changed = True
                        self.borrowed_peak[name] = max(
                            self.borrowed_peak[name],
                            allocation[name] - self.pool_config[name],
                        )
                if not changed:
                    break
        reserve_left = max(0, self.max_workers - self.base_workers)
        extra_demand = sum(
            max(0, demand[n] - allocation[n]) for n in self.pool_config
        )
        reserve_to_allocate = min(reserve_left, extra_demand)
        while reserve_to_allocate:
            changed = False
            for name in self.pool_config:
                if reserve_to_allocate <= 0:
                    break
                if allocation[name] < demand[name]:
                    allocation[name] += 1
                    reserve_to_allocate -= 1
                    changed = True
                    self.borrowed_peak[name] = max(
                        self.borrowed_peak[name],
                        allocation[name] - self.pool_config[name],
                    )
            if not changed:
                break
        return allocation

    def _maybe_expand_workers(self):
        if self.worker_count >= self.max_workers:
            return
        queued = sum(len(q) for q in self.queues.values())
        idle_capacity = max(0, self.worker_count - sum(self.active.values()))
        if queued > idle_capacity:
            needed = min(
                self.max_workers - self.worker_count,
                queued - idle_capacity,
                10,
            )
            if needed > 0:
                self._spawn_workers(needed)

    def _next_task(self):
        allocations = self._calculate_allocations()
        candidates = []
        for name, queue in self.queues.items():
            if not queue or self.active[name] >= allocations[name]:
                continue
            pressure = len(queue) / max(1, self.pool_config[name])
            candidates.append((pressure, len(queue), name))
        if not candidates:
            return None
        candidates.sort(reverse=True)
        selected = candidates[0][2]
        task = self.queues[selected].popleft()
        self.active[selected] += 1
        return task

    def _worker_loop(self):
        while True:
            with self.condition:
                task = self._next_task()
                while self.running and task is None:
                    self.condition.wait(timeout=0.5)
                    task = self._next_task()
                if not self.running and task is None:
                    return
            if task is None:
                continue
            if not task.future.set_running_or_notify_cancel():
                with self.condition:
                    self.active[task.pool] -= 1
                    self.cancelled[task.pool] += 1
                    self.condition.notify_all()
                continue
            try:
                result = task.function(*task.args, **task.kwargs)
                task.future.set_result(result)
                with self.condition:
                    self.completed[task.pool] += 1
            except BaseException as exc:
                task.future.set_exception(exc)
                with self.condition:
                    self.failed[task.pool] += 1
            finally:
                with self.condition:
                    self.active[task.pool] -= 1
                    self._maybe_expand_workers()
                    self.condition.notify_all()

    def snapshot(self):
        with self.condition:
            allocations = self._calculate_allocations()
            snapshot = {}
            for name, base in self.pool_config.items():
                snapshot[name] = {
                    "base": base,
                    "active": self.active[name],
                    "queued": len(self.queues[name]),
                    "allocation": allocations[name],
                    "borrowed": max(0, allocations[name] - base),
                    "borrowed_peak": self.borrowed_peak[name],
                    "completed": self.completed[name],
                    "failed": self.failed[name],
                    "cancelled": self.cancelled[name],
                }
            snapshot["_MANAGER"] = {
                "base_workers": self.base_workers,
                "reserve_workers": RESERVE_WORKERS,
                "reserve_spawned": self.reserve_spawned,
                "physical_workers": self.worker_count,
                "max_workers": self.max_workers,
            }
            return snapshot

    def shutdown(self, wait=True):
        with self.condition:
            self.running = False
            self.condition.notify_all()
        if wait:
            for thread in self.threads:
                thread.join()


POOL_MANAGER = None


def run_pool(pool_name, function, items):
    futures = [(POOL_MANAGER.submit(pool_name, function, item), item)
               for item in items]
    results = []
    for future, original in futures:
        try:
            results.append(future.result())
        except Exception as exc:
            log.exception("%s task failed: %s", pool_name, exc)
            results.append({"task_error": str(exc), "original": original})
    return results


# =====================================================================
# URL SAFETY / NORMALIZATION
# =====================================================================

URL_PATTERN = re.compile(r'https?://[^\s<>"\']+', re.IGNORECASE)


def clean_url(value):
    value = value.strip().strip('"').strip("'").rstrip(",;")
    return value if value.startswith(("http://", "https://")) else None


def get_url_from_text(value):
    match = URL_PATTERN.search(value)
    return clean_url(match.group(0)) if match else None


def valid_http_url(url):
    try:
        parsed = urlsplit(url)
        return (
            parsed.scheme.lower() in ("http", "https")
            and bool(parsed.hostname)
            and parsed.username is None
            and parsed.password is None
        )
    except Exception:
        return False


def rewrite_url(url):
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        if not hostname:
            return url, False
        replacement = HOST_REWRITES.get(hostname.lower())
        if not replacement:
            return url, False
        netloc = replacement
        if parsed.port:
            netloc += f":{parsed.port}"
        rewritten = urlunsplit((
            parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment
        ))
        return rewritten, True
    except Exception:
        return url, False


def default_channel_name(url):
    parsed = urlsplit(url)
    return Path(parsed.path).name or parsed.netloc


def public_destination_check(url):
    """Conservative public-address validation; no private/local destinations."""
    try:
        parsed = urlsplit(url)
        if parsed.scheme.lower() not in ("http", "https"):
            return False, "UNSUPPORTED_SCHEME"
        if not parsed.hostname:
            return False, "NO_HOSTNAME"
        if parsed.username or parsed.password:
            return False, "URL_CREDENTIALS_REJECTED"
        try:
            address = ipaddress.ip_address(parsed.hostname)
            return (True, "") if address.is_global else (False, "NON_PUBLIC_IP")
        except ValueError:
            pass
        records = socket.getaddrinfo(
            parsed.hostname,
            parsed.port or (443 if parsed.scheme == "https" else 80),
            type=socket.SOCK_STREAM,
        )
        if not records:
            return False, "DNS_NO_ADDRESS"
        for record in records:
            address = ipaddress.ip_address(record[4][0])
            if not address.is_global:
                return False, "DNS_NON_PUBLIC_ADDRESS"
        return True, ""
    except socket.gaierror:
        return False, "DNS_ERROR"
    except Exception as exc:
        return False, str(exc)


def normalize_text(value):
    value = (value or "").casefold()
    value = re.sub(r"\[[^\]]*\]|\([^)]*\)", " ", value)
    value = re.sub(r"\b(hd|fhd|uhd|4k|8k|sd|live|online)\b", " ", value)
    value = re.sub(r"[^a-zа-яё0-9]+", " ", value)
    return " ".join(value.split())


# =====================================================================
# M3U PARSER — ATTRIBUTES ARE NOT STREAM URLS
# =====================================================================

EXTINF_ATTRIBUTE_RE = re.compile(r'([A-Za-z0-9_-]+)\s*=\s*"([^"]*)"')
TVG_ID_RE = re.compile(r'\btvg-id\s*=\s*"([^"]*)"', re.IGNORECASE)
TVG_NAME_RE = re.compile(r'\btvg-name\s*=\s*"([^"]*)"', re.IGNORECASE)
GROUP_RE = re.compile(r'\bgroup-title\s*=\s*"([^"]*)"', re.IGNORECASE)
LOGO_RE = re.compile(r'\btvg-logo\s*=\s*"([^"]*)"', re.IGNORECASE)


def parse_extinf_metadata(extinf):
    attrs = {key.lower(): value for key, value in EXTINF_ATTRIBUTE_RE.findall(extinf)}
    _, separator, label = extinf.partition(",")
    return {
        "tvg_id": attrs.get("tvg-id", "").strip(),
        "tvg_name": attrs.get("tvg-name", "").strip(),
        "tvg_logo": attrs.get("tvg-logo", "").strip(),
        "group": attrs.get("group-title", "").strip(),
        "label": label.strip() if separator else "",
        "attributes": attrs,
    }


def parse_m3u(content, source_index=None, source_url=""):
    lines = content.lstrip("\ufeff").splitlines()
    channels = []
    current_extinf = None
    current_metadata = []
    for raw in lines:
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#EXTINF:"):
            current_extinf = line
            current_metadata = []
            # Do NOT extract URLs from EXTINF: tvg-logo is artwork, not stream.
            continue
        if line.startswith("#"):
            if current_extinf is not None:
                current_metadata.append(line)
            continue
        stream_url = clean_url(line)
        if not stream_url:
            continue
        if current_extinf is None:
            name = default_channel_name(stream_url)
            extinf = f"#EXTINF:-1,{name}"
            metadata = []
        else:
            meta = parse_extinf_metadata(current_extinf)
            name = meta["label"] or meta["tvg_name"] or default_channel_name(stream_url)
            if not name or name.isdigit():
                name = default_channel_name(stream_url)
            extinf = current_extinf
            metadata = list(current_metadata)
        meta = parse_extinf_metadata(extinf)
        channels.append({
            "name": name,
            "url": stream_url,
            "original_url": stream_url,
            "extinf": extinf,
            "metadata": metadata,
            "tvg_id": meta["tvg_id"],
            "tvg_name": meta["tvg_name"],
            "tvg_logo": meta["tvg_logo"],
            "group": meta["group"],
            "label": meta["label"],
            "source_index": source_index,
            "source_url": source_url,
        })
        current_extinf = None
        current_metadata = []
    return channels


# =====================================================================
# MEDIA BINARY DISCOVERY
# =====================================================================

def locate_binary(name):
    found = shutil.which(name)
    if found:
        return found
    if os.name == "nt":
        return shutil.which(name + ".exe")
    return None


def ensure_media_binaries():
    ffmpeg_path = locate_binary("ffmpeg")
    ffprobe_path = locate_binary("ffprobe")
    if ffmpeg_path and ffprobe_path:
        log.info("FFmpeg found: %s", ffmpeg_path)
        log.info("FFprobe found: %s", ffprobe_path)
        return ffmpeg_path, ffprobe_path
    log.warning("FFmpeg/FFprobe not both available; trying ffmpeg-downloader.")
    try:
        import ffmpeg_downloader  # noqa: F401
    except ImportError:
        subprocess.run(
            [sys.executable, "-m", "pip", "install",
             "--disable-pip-version-check", "ffmpeg-downloader"],
            check=True, timeout=300,
        )
        import importlib
        importlib.invalidate_caches()
        import ffmpeg_downloader  # noqa: F401
    scripts_dir = Path(sysconfig.get_path("scripts"))
    cli = scripts_dir / ("ffdl.exe" if os.name == "nt" else "ffdl")
    if not cli.exists():
        found = shutil.which("ffdl")
        if found:
            cli = Path(found)
    if cli.exists():
        subprocess.run([str(cli), "install"], check=True, timeout=600)
    ffmpeg_path = locate_binary("ffmpeg")
    ffprobe_path = locate_binary("ffprobe")
    if not ffmpeg_path or not ffprobe_path:
        raise RuntimeError("FFmpeg/FFprobe missing after installation; add both to PATH.")
    for binary in (ffmpeg_path, ffprobe_path):
        check = subprocess.run(
            [binary, "-version"], capture_output=True, text=True, timeout=20
        )
        if check.returncode:
            raise RuntimeError(f"Binary verification failed: {binary}")
    return ffmpeg_path, ffprobe_path


# =====================================================================
# DOWNLOAD AND PARSING
# =====================================================================

def download_one_source(item):
    index, source = item
    try:
        response = get_session().get(
            source, timeout=SOURCE_TIMEOUT, stream=True, allow_redirects=True
        )
        try:
            response.raise_for_status()
            data = bytearray()
            for chunk in response.iter_content(16384):
                if chunk:
                    data.extend(chunk)
                    if len(data) > MAX_SOURCE_SIZE:
                        raise ValueError("SOURCE_SIZE_LIMIT")
            content = bytes(data).decode("utf-8-sig", errors="replace")
        finally:
            response.close()
        return {
            "index": index, "source": source, "status": "DOWNLOADED",
            "content": content, "error": "",
        }
    except Exception as exc:
        return {
            "index": index, "source": source, "status": "DOWNLOAD_ERROR",
            "content": "", "error": str(exc),
        }


def download_all_sources():
    log.info("STAGE 1: DOWNLOAD")
    results = run_pool("DOWNLOAD", download_one_source, list(enumerate(SOURCES, 1)))
    return sorted(results, key=lambda x: x.get("index", 0))


def parse_one_source(download_result):
    if download_result.get("status") != "DOWNLOADED":
        return {
            **download_result, "channels": [], "parsed_count": 0,
            "status": "PARSE_SKIPPED",
        }
    try:
        channels = parse_m3u(
            download_result["content"],
            download_result.get("index"),
            download_result.get("source", ""),
        )
        return {
            **download_result, "channels": channels,
            "parsed_count": len(channels), "status": "PARSED",
        }
    except Exception as exc:
        return {
            **download_result, "channels": [], "parsed_count": 0,
            "status": "PARSE_ERROR", "error": str(exc),
        }


def parse_all_sources(downloaded):
    log.info("STAGE 2: PARSING")
    results = run_pool("PARSING", parse_one_source, downloaded)
    return sorted(results, key=lambda x: x.get("index", 0))


# =====================================================================
# IMAGE URL DETECTION AND CHANNEL IDENTITY
# =========================================================================

def url_extension(url):
    try:
        return Path(urlsplit(url).path.lower()).suffix
    except Exception:
        return ""


def image_magic(data):
    if not data:
        return ""
    sample = data[:32]
    if sample.startswith(b"\xff\xd8\xff"):
        return "JPEG"
    if sample.startswith(b"\x89PNG\r\n\x1a\n"):
        return "PNG"
    if sample.startswith((b"GIF87a", b"GIF89a")):
        return "GIF"
    if sample.startswith(b"RIFF") and sample[8:12] == b"WEBP":
        return "WEBP"
    if sample.startswith(b"BM"):
        return "BMP"
    if sample.lstrip().startswith(b"<svg") or b"<svg" in sample[:256]:
        return "SVG"
    return ""


def is_probable_image_url(url):
    if not url:
        return False
    parsed = urlsplit(url)
    extension = Path(parsed.path.lower()).suffix
    if extension in IMAGE_EXTENSIONS:
        return True
    return False


def inspect_image_response(channel, get_result):
    url = channel.get("url", "")
    content_type = (get_result.get("get_content_type") or "").lower()
    sample = get_result.get("sample_prefix", b"")
    magic = image_magic(sample)
    if is_probable_image_url(url):
        return True, "IMAGE_URL_EXTENSION", magic or content_type
    if any(content_type.startswith(item) for item in IMAGE_CONTENT_TYPES):
        return True, "IMAGE_CONTENT_TYPE", magic or content_type
    if magic:
        return True, "IMAGE_MAGIC_BYTES", magic
    fmt = (get_result.get("ffprobe_format") or "").lower()
    if fmt in IMAGE_FORMAT_NAMES:
        return True, "IMAGE_FFPROBE_FORMAT", fmt
    return False, "", ""


def channel_identity(channel):
    return {
        "tvg_id": normalize_text(channel.get("tvg_id", "")),
        "tvg_name": normalize_text(channel.get("tvg_name", "")),
        "name": normalize_text(channel.get("name", "")),
        "group": normalize_text(channel.get("group", "")),
        "country": normalize_text(channel.get("country", "")),
        "language": normalize_text(channel.get("language", "")),
    }


def extract_country_language(channel):
    text = " ".join([
        channel.get("name", ""),
        channel.get("tvg_name", ""),
        channel.get("group", ""),
        channel.get("tvg_id", ""),
    ]).casefold()
    countries = {
        "russia": ("russia", "россия", "russian"),
        "kazakhstan": ("kazakhstan", "казахстан", "kazakh"),
        "mongolia": ("mongolia", "монголия", "mongolian"),
        "ukraine": ("ukraine", "украина", "ukrainian"),
        "belarus": ("belarus", "беларусь"),
        "italy": ("italy", "италия", "italian"),
    }
    languages = {
        "ru": ("russian", "русский", "рус"),
        "kk": ("kazakh", "казах"),
        "mn": ("mongolian", "монгол"),
        "uk": ("ukrainian", "украин"),
        "en": ("english", "англий"),
    }
    country = ""
    language = ""
    for key, words in countries.items():
        if any(re.search(rf"(?<!\w){re.escape(word)}(?!\w)", text) for word in words):
            country = key
            break
    for key, words in languages.items():
        if any(re.search(rf"(?<!\w){re.escape(word)}(?!\w)", text) for word in words):
            language = key
            break
    return country, language


def token_set(value):
    return set(normalize_text(value).split())


def metadata_match_score(target, candidate):
    """
    Return (score, rationale). A channel name alone cannot qualify.
    Exact tvg-id is strongest. At least one non-name metadata signal
    is required, or two independent identity signals plus a strong name match.
    """
    t = channel_identity(target)
    c = channel_identity(candidate)
    score = 0
    reasons = []
    strong_identity = False

    if t["tvg_id"] and c["tvg_id"]:
        if t["tvg_id"] == c["tvg_id"]:
            score += 100
            reasons.append("EXACT_TVG_ID")
            strong_identity = True
        else:
            return 0, "TVG_ID_CONFLICT"

    if t["tvg_name"] and c["tvg_name"]:
        if t["tvg_name"] == c["tvg_name"]:
            score += 45
            reasons.append("EXACT_TVG_NAME")
            strong_identity = True
        else:
            overlap = len(token_set(t["tvg_name"]) & token_set(c["tvg_name"]))
            union = len(token_set(t["tvg_name"]) | token_set(c["tvg_name"]))
            ratio = overlap / union if union else 0
            if ratio >= 0.8:
                score += 25
                reasons.append("TVG_NAME_SIMILAR")

    if t["name"] and c["name"]:
        if t["name"] == c["name"]:
            score += 35
            reasons.append("EXACT_CHANNEL_NAME")
        else:
            overlap = len(token_set(t["name"]) & token_set(c["name"]))
            union = len(token_set(t["name"]) | token_set(c["name"]))
            ratio = overlap / union if union else 0
            if ratio >= 0.8:
                score += 20
                reasons.append("CHANNEL_NAME_SIMILAR")

    target_country, target_language = extract_country_language(target)
    candidate_country, candidate_language = extract_country_language(candidate)
    if target_country and candidate_country:
        if target_country == candidate_country:
            score += 15
            reasons.append("COUNTRY_MATCH")
        else:
            return 0, "COUNTRY_CONFLICT"
    if target_language and candidate_language:
        if target_language == candidate_language:
            score += 10
            reasons.append("LANGUAGE_MATCH")
        else:
            score -= 15
            reasons.append("LANGUAGE_CONFLICT")
    if t["group"] and c["group"]:
        if t["group"] == c["group"]:
            score += 8
            reasons.append("GROUP_MATCH")
    if not strong_identity and not (
        "EXACT_CHANNEL_NAME" in reasons and
        ("COUNTRY_MATCH" in reasons or "LANGUAGE_MATCH" in reasons or "GROUP_MATCH" in reasons)
    ):
        return 0, "INSUFFICIENT_IDENTITY_METADATA"
    return max(0, min(100, score)), "+".join(reasons) or "NO_MATCH"


# =====================================================================
# COLLECT ALL SOURCE RECORDS, THEN DEDUPLICATE FOR PRIMARY VALIDATION
# =====================================================================

def collect_channels(parsed):
    all_records = []
    source_stats = []
    unique_channels = []
    seen = set()

    for source in parsed:
        source_stats.append({
            "index": source.get("index"),
            "source": source.get("source"),
            "status": source.get("status"),
            "channels": source.get("parsed_count", 0),
            "error": source.get("error", ""),
        })
        for channel in source.get("channels", []):
            original_url = channel["url"].strip()
            effective_url, rewritten = rewrite_url(original_url)
            item = dict(channel)
            item["original_url"] = original_url
            item["url"] = effective_url
            item["url_rewritten"] = rewritten
            item["rewrite_note"] = "FORCED_HOST_REWRITE" if rewritten else ""
            all_records.append(item)
            key = effective_url.casefold()
            if key in seen:
                continue
            seen.add(key)
            unique_channels.append(item)
            if rewritten:
                log.info("[FORCED REWRITE] %s -> %s", original_url, effective_url)

    return unique_channels, all_records, source_stats


# =====================================================================
# STAGE 3 — URL ANALYSIS
# =====================================================================

def analyze_channel(channel):
    url = channel["url"]
    if not valid_http_url(url):
        return {
            **channel, "analysis": "INVALID_URL", "kind": "INVALID",
            "analysis_error": "INVALID_HTTP_URL",
        }
    allowed, reason = public_destination_check(url)
    if not allowed:
        return {
            **channel, "analysis": "REJECTED", "kind": "INVALID",
            "analysis_error": reason,
        }
    path = urlsplit(url).path.lower()
    if path.endswith(".m3u8"):
        kind = "HLS"
    elif path.endswith(".mpd"):
        kind = "DASH"
    elif Path(path).suffix in VIDEO_FORMAT_HINTS | AUDIO_FORMAT_HINTS:
        kind = "DIRECT_MEDIA"
    else:
        kind = "UNKNOWN_MEDIA"
    return {
        **channel, "analysis": "URL_VALID", "kind": kind,
        "analysis_error": "",
    }


def analyze_all(channels):
    log.info("STAGE 3: ANALYSIS")
    results = run_pool("ANALYSIS", analyze_channel, channels)
    return results


# =====================================================================
# HTTP RESPONSE SAMPLING
# =====================================================================

def read_response_sample(response):
    data = bytearray()
    iterator = response.iter_content(16384)
    first = True
    for chunk in iterator:
        if not chunk:
            continue
        data.extend(chunk)
        if first:
            first = False
            prefix = bytes(data[:4096]).lstrip()
            is_playlist = prefix.startswith(b"#EXTM3U")
            if not is_playlist:
                return bytes(data[:DIRECT_MEDIA_SAMPLE_SIZE]), False, False
        if len(data) > MAX_PLAYLIST_SIZE:
            return bytes(data[:MAX_PLAYLIST_SIZE]), True, True
    body = bytes(data)
    is_playlist = body.lstrip().startswith(b"#EXTM3U")
    return body, is_playlist, False


def fetch_resource(session, url, headers=None, range_header=None):
    request_headers = dict(headers or {})
    if range_header:
        request_headers["Range"] = range_header
    response = session.get(
        url, headers=request_headers,
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
        stream=True, allow_redirects=True,
    )
    try:
        code = response.status_code
        final_url = response.url
        content_type = response.headers.get("Content-Type", "")
        if code not in (200, 206):
            return {
                "ok": False, "code": code, "url": final_url,
                "body": b"", "is_playlist": False, "truncated": False,
                "content_type": content_type,
            }
        body, is_playlist, truncated = read_response_sample(response)
        return {
            "ok": bool(body), "code": code, "url": final_url,
            "body": body, "is_playlist": is_playlist,
            "truncated": truncated, "content_type": content_type,
        }
    finally:
        response.close()


# =====================================================================
# STAGE 4 — HTTP HEAD
# =====================================================================

def head_check(channel):
    url = channel["url"]
    if channel.get("analysis") != "URL_VALID":
        return {
            "head_status": "HEAD_SKIPPED", "head_code": "",
            "head_final_url": url,
            "head_error": channel.get("analysis_error", ""),
        }
    for attempt in range(RETRIES + 1):
        try:
            response = get_session().head(
                url, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
                allow_redirects=True,
            )
            try:
                code = response.status_code
                if 200 <= code < 400:
                    status = "HEAD_OK"
                elif code in (405, 501):
                    status = "HEAD_UNSUPPORTED"
                else:
                    status = "HEAD_HTTP_ERROR"
                return {
                    "head_status": status, "head_code": code,
                    "head_final_url": response.url, "head_error": "",
                }
            finally:
                response.close()
        except requests.Timeout:
            if attempt >= RETRIES:
                return {
                    "head_status": "HEAD_TIMEOUT", "head_code": "",
                    "head_final_url": url, "head_error": "TIMEOUT",
                }
        except requests.RequestException as exc:
            if attempt >= RETRIES:
                return {
                    "head_status": "HEAD_ERROR", "head_code": "",
                    "head_final_url": url, "head_error": str(exc),
                }
    return {
        "head_status": "HEAD_UNKNOWN", "head_code": "",
        "head_final_url": url, "head_error": "RETRIES_EXHAUSTED",
    }


def run_head_stage(channels):
    log.info("STAGE 4: HTTP HEAD")
    results = run_pool("HTTP_HEAD", head_check, channels)
    return {item["url"]: result for item, result in zip(channels, results)}


# =====================================================================
# HLS INSPECTION AND HTTP GET
# =====================================================================

def inspect_playlist_text(playlist_url, body):
    lines = [line.strip() for line in body.splitlines() if line.strip()]
    if not lines or not lines[0].startswith("#EXTM3U"):
        return {
            "type": "NOT_HLS", "variant": None, "segment": None,
            "map_uri": None, "key_uri": None, "part_uri": None,
        }
    variant = segment = map_uri = key_uri = part_uri = None
    expect_variant = False
    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF"):
            expect_variant = True
            continue
        if line.startswith(("#EXT-X-MAP:", "#EXT-X-KEY:", "#EXT-X-PART:")):
            match = re.search(r'URI="([^"]+)"', line)
            if match:
                absolute = urljoin(playlist_url, match.group(1))
                if line.startswith("#EXT-X-MAP:") and map_uri is None:
                    map_uri = absolute
                elif line.startswith("#EXT-X-KEY:") and key_uri is None:
                    key_uri = absolute
                elif line.startswith("#EXT-X-PART:") and part_uri is None:
                    part_uri = absolute
            continue
        if line.startswith("#"):
            continue
        absolute = urljoin(playlist_url, line)
        if expect_variant and variant is None:
            variant = absolute
            expect_variant = False
        elif segment is None:
            segment = absolute
    if variant:
        kind = "MASTER"
    else:
        kind = "MEDIA"
    return {
        "type": kind, "variant": variant, "segment": segment or part_uri,
        "map_uri": map_uri, "key_uri": key_uri, "part_uri": part_uri,
    }


def get_check(channel):
    url = channel["url"]
    if channel.get("analysis") != "URL_VALID":
        return {
            "get_status": "GET_SKIPPED", "get_code": "",
            "get_final_url": url, "get_type": "INVALID",
            "get_error": channel.get("analysis_error", ""),
            "hls_variant": "", "first_segment": "", "hls_map": "",
            "hls_key": "", "get_content_type": "", "get_sample_bytes": 0,
            "sample_prefix": b"",
        }
    last_error = ""
    for attempt in range(RETRIES + 1):
        try:
            response = fetch_resource(get_session(), url)
            if not response["ok"]:
                last_error = f"HTTP_{response['code']}"
                if attempt < RETRIES:
                    continue
                return {
                    "get_status": "GET_HTTP_ERROR", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "UNKNOWN",
                    "get_error": last_error, "hls_variant": "",
                    "first_segment": "", "hls_map": "", "hls_key": "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": 0, "sample_prefix": b"",
                }
            body = response["body"]
            if not response["is_playlist"]:
                return {
                    "get_status": "GET_OK", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "DIRECT_MEDIA",
                    "get_error": "", "hls_variant": "", "first_segment": "",
                    "hls_map": "", "hls_key": "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": len(body), "sample_prefix": body[:4096],
                }
            if response["truncated"]:
                return {
                    "get_status": "PLAYLIST_TOO_LARGE", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "HLS",
                    "get_error": "PLAYLIST_SIZE_LIMIT", "hls_variant": "",
                    "first_segment": "", "hls_map": "", "hls_key": "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": len(body), "sample_prefix": body[:4096],
                }
            info = inspect_playlist_text(
                response["url"], body.decode("utf-8-sig", errors="replace")
            )
            variant_url = info["variant"] or ""
            playlist_url = response["url"]
            if info["type"] == "MASTER":
                variant_response = fetch_resource(get_session(), info["variant"])
                if not variant_response["ok"] or not variant_response["is_playlist"]:
                    return {
                        "get_status": "VARIANT_ERROR", "get_code": variant_response["code"],
                        "get_final_url": response["url"], "get_type": "MASTER",
                        "get_error": "VARIANT_HTTP_OR_FORMAT_ERROR",
                        "hls_variant": variant_url, "first_segment": "",
                        "hls_map": "", "hls_key": "",
                        "get_content_type": response["content_type"],
                        "get_sample_bytes": len(body), "sample_prefix": body[:4096],
                    }
                playlist_url = variant_response["url"]
                info = inspect_playlist_text(
                    playlist_url,
                    variant_response["body"].decode("utf-8-sig", errors="replace"),
                )
            segment = info["segment"]
            if not segment:
                return {
                    "get_status": "NO_SEGMENTS", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": info["type"],
                    "get_error": "NO_MEDIA_SEGMENT", "hls_variant": variant_url,
                    "first_segment": "", "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": len(body), "sample_prefix": body[:4096],
                }
            segment_response = fetch_resource(
                get_session(), segment,
                range_header=f"bytes=0-{SEGMENT_RANGE_SIZE - 1}",
            )
            if not segment_response["ok"] or not segment_response["body"]:
                return {
                    "get_status": "SEGMENT_ERROR", "get_code": segment_response["code"],
                    "get_final_url": response["url"], "get_type": info["type"],
                    "get_error": "SEGMENT_HTTP_OR_EMPTY_ERROR",
                    "hls_variant": variant_url, "first_segment": segment,
                    "hls_map": info["map_uri"] or "", "hls_key": info["key_uri"] or "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": len(body), "sample_prefix": body[:4096],
                }
            return {
                "get_status": "GET_OK", "get_code": response["code"],
                "get_final_url": response["url"], "get_type": info["type"],
                "get_error": "", "hls_variant": variant_url,
                "first_segment": segment, "hls_map": info["map_uri"] or "",
                "hls_key": info["key_uri"] or "",
                "get_content_type": response["content_type"],
                "get_sample_bytes": len(body), "sample_prefix": body[:4096],
            }
        except requests.Timeout:
            last_error = "TIMEOUT"
        except requests.RequestException as exc:
            last_error = str(exc)
        except Exception as exc:
            last_error = str(exc)
        if attempt < RETRIES:
            time.sleep(0.5)
    return {
        "get_status": "GET_ERROR", "get_code": "",
        "get_final_url": url, "get_type": "UNKNOWN",
        "get_error": last_error, "hls_variant": "",
        "first_segment": "", "hls_map": "", "hls_key": "",
        "get_content_type": "", "get_sample_bytes": 0, "sample_prefix": b"",
    }


def run_get_stage(channels):
    log.info("STAGE 5: HTTP GET")
    results = run_pool("HTTP_GET", get_check, channels)
    return {item["url"]: result for item, result in zip(channels, results)}


# =====================================================================
# FFPROBE AND PLAYBACK
# =====================================================================

def ffprobe_check(channel, ffprobe_path, target_url=None):
    url = target_url or channel["url"]
    command = [
        ffprobe_path, "-v", "error", "-rw_timeout", "15000000",
        "-headers", f"User-Agent: {GET_USER_AGENT}\r\n",
        "-analyzeduration", FFPROBE_ANALYZE_DURATION,
        "-probesize", FFPROBE_PROBE_SIZE,
        "-read_intervals", f"%+{FFPROBE_READ_SECONDS}",
        "-show_entries",
        "stream=codec_type,codec_name,width,height,sample_rate,channels:"
        "format=format_name,duration",
        "-of", "json", url,
    ]
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=FFPROBE_TIMEOUT
        )
        if result.returncode:
            return {
                "ffprobe_status": "FFPROBE_ERROR",
                "ffprobe_error": result.stderr.strip()[:1000],
                "ffprobe_streams": 0, "ffprobe_video_streams": 0,
                "ffprobe_audio_streams": 0, "ffprobe_format": "",
                "ffprobe_codecs": "", "ffprobe_resolution": "",
            }
        data = json.loads(result.stdout or "{}")
        streams = data.get("streams", [])
        fmt = data.get("format", {})
        video = [s for s in streams if s.get("codec_type") == "video"]
        audio = [s for s in streams if s.get("codec_type") == "audio"]
        codecs = sorted({s.get("codec_name", "") for s in streams if s.get("codec_name")})
        resolutions = sorted({
            f'{s.get("width")}x{s.get("height")}'
            for s in video if s.get("width") and s.get("height")
        })
        return {
            "ffprobe_status": "FFPROBE_OK" if streams else "NO_STREAMS",
            "ffprobe_error": "" if streams else "NO_MEDIA_STREAMS",
            "ffprobe_streams": len(streams),
            "ffprobe_video_streams": len(video),
            "ffprobe_audio_streams": len(audio),
            "ffprobe_format": fmt.get("format_name", ""),
            "ffprobe_codecs": ",".join(codecs),
            "ffprobe_resolution": ",".join(resolutions),
        }
    except subprocess.TimeoutExpired:
        error = "TIMEOUT"
    except Exception as exc:
        error = str(exc)
    return {
        "ffprobe_status": "FFPROBE_TIMEOUT" if error == "TIMEOUT" else "FFPROBE_ERROR",
        "ffprobe_error": error, "ffprobe_streams": 0,
        "ffprobe_video_streams": 0, "ffprobe_audio_streams": 0,
        "ffprobe_format": "", "ffprobe_codecs": "", "ffprobe_resolution": "",
    }


def playback_test(channel, ffmpeg_path, target_url=None):
    url = target_url or channel["url"]
    command = [
        ffmpeg_path, "-nostdin", "-hide_banner", "-v", "error",
        "-headers", f"User-Agent: {GET_USER_AGENT}\r\n",
        "-i", url, "-t", str(PLAYBACK_TEST_SECONDS),
        "-map", "0:v:0?", "-map", "0:a:0?", "-f", "null", "-",
    ]
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=PLAYBACK_TIMEOUT
        )
        if result.returncode == 0:
            return {"playback_status": "PLAYBACK_OK", "playback_error": "",
                    "playback_target": url}
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": (result.stderr.strip()[-1500:] or "FFMPEG_DECODE_FAILED"),
            "playback_target": url,
        }
    except subprocess.TimeoutExpired:
        return {"playback_status": "PLAYBACK_TIMEOUT",
                "playback_error": "TIMEOUT", "playback_target": url}
    except Exception as exc:
        return {"playback_status": "PLAYBACK_ERROR",
                "playback_error": str(exc), "playback_target": url}


def make_probe_tasks(channels, get_results, ffprobe_path):
    tasks = []
    for channel in channels:
        get_result = get_results.get(channel["url"], {})
        target = get_result.get("get_final_url") or channel["url"]
        tasks.append((channel, ffprobe_path, target))
    return tasks


def ffprobe_task(item):
    channel, ffprobe_path, target = item
    return ffprobe_check(channel, ffprobe_path, target)


def playback_task(item):
    channel, ffmpeg_path, target = item
    return playback_test(channel, ffmpeg_path, target)


def run_ffprobe_stage(channels, get_results, ffprobe_path):
    log.info("STAGE 6: FFPROBE")
    tasks = make_probe_tasks(channels, get_results, ffprobe_path)
    results = run_pool("FFPROBE", ffprobe_task, tasks)
    return {channel["url"]: result for (channel, _, _), result in zip(tasks, results)}


def run_playback_stage(channels, get_results, ffmpeg_path):
    log.info("STAGE 7: PLAYBACK TEST")
    tasks = []
    for channel in channels:
        target = get_results.get(channel["url"], {}).get("get_final_url") or channel["url"]
        tasks.append((channel, ffmpeg_path, target))
    results = run_pool("FFPROBE", playback_task, tasks)
    return {channel["url"]: result for (channel, _, _), result in zip(tasks, results)}


# =====================================================================
# STABILITY
# =====================================================================

def stability_task(item):
    channel, ffprobe_path, ffmpeg_path, get_result = item
    time.sleep(STABILITY_INTERVAL)
    target = get_result.get("get_final_url") or channel["url"]
    try:
        response = fetch_resource(get_session(), target)
        if not response["ok"]:
            return {
                "stability_status": "STABILITY_FAILED",
                "stability_http_code": response["code"],
                "stability_error": "SECOND_HTTP_CHECK_FAILED",
            }
        probe = ffprobe_check(channel, ffprobe_path, target)
        if probe["ffprobe_status"] != "FFPROBE_OK":
            return {
                "stability_status": "STABILITY_UNKNOWN",
                "stability_http_code": response["code"],
                "stability_error": probe["ffprobe_status"],
            }
        playback = playback_test(channel, ffmpeg_path, target)
        if playback["playback_status"] == "PLAYBACK_OK":
            return {
                "stability_status": "STABLE",
                "stability_http_code": response["code"],
                "stability_error": "",
            }
        return {
            "stability_status": "UNSTABLE",
            "stability_http_code": response["code"],
            "stability_error": playback["playback_error"],
        }
    except Exception as exc:
        return {
            "stability_status": "STABILITY_UNKNOWN",
            "stability_http_code": "",
            "stability_error": str(exc),
        }


def run_stability_stage(channels, get_results, ffprobe_path, ffmpeg_path):
    if not STABILITY_CHECK_ENABLED or STABILITY_PASSES < 2:
        return {
            channel["url"]: {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "", "stability_error": "",
            } for channel in channels
        }
    log.info("STAGE 8: STABILITY CHECK")
    tasks = [
        (channel, ffprobe_path, ffmpeg_path, get_results.get(channel["url"], {}))
        for channel in channels
    ]
    results = run_pool("FFPROBE", stability_task, tasks)
    return {channel["url"]: result for (channel, *_), result in zip(tasks, results)}


# =====================================================================
# STATUS CLASSIFICATION
# =====================================================================

def classify_channel(item):
    # A static image is never a LIVE television stream, even if FFmpeg can
    # decode it as a one-frame video source.
    if item.get("is_image_stream"):
        item["status"] = "UNKNOWN"
        item["result"] = (
            "STREAM_URL_IS_IMAGE:"
            + str(item.get("image_detection_reason", "IMAGE_DETECTED"))
        )
        return item

    get_status = item.get("get_status", "")
    probe_status = item.get("ffprobe_status", "")
    playback_status = item.get("playback_status", "")
    stability_status = item.get("stability_status", "")
    get_code = item.get("get_code")

    if get_code in AUTH_CODES:
        item["status"] = "UNKNOWN"
        item["result"] = f"AUTH_REQUIRED_HTTP_{get_code}"
        return item

    if (
        get_status == "GET_OK"
        and probe_status == "FFPROBE_OK"
        and playback_status == "PLAYBACK_OK"
        and stability_status in ("STABLE", "NOT_CHECKED")
        and item.get("ffprobe_video_streams", 0) + item.get("ffprobe_audio_streams", 0) > 0
    ):
        item["status"] = "LIVE"
        item["result"] = "HTTP_OK + FFPROBE_OK + PLAYBACK_OK + STABLE"
        return item

    if (
        get_status == "GET_OK" and probe_status == "FFPROBE_OK"
        and playback_status == "PLAYBACK_OK"
        and stability_status == "STABILITY_UNKNOWN"
    ):
        item["status"] = "DEGRADED"
        item["result"] = "MEDIA_ACCESSIBLE_BUT_STABILITY_INCOMPLETE"
        return item

    if playback_status in ("PLAYBACK_ERROR", "PLAYBACK_TIMEOUT") or stability_status == "UNSTABLE":
        item["status"] = "UNSTABLE"
        item["result"] = "PLAYBACK_OR_STABILITY_FAILURE"
        return item

    if get_status == "GET_HTTP_ERROR" and get_code in DEFINITIVE_DEAD_CODES:
        item["status"] = "DEAD"
        item["result"] = f"CONFIRMED_HTTP_{get_code}"
        return item

    if item.get("analysis") in ("INVALID_URL", "REJECTED"):
        item["status"] = "UNKNOWN"
        item["result"] = item.get("analysis_error", "URL_REJECTED")
        return item

    item["status"] = "UNKNOWN"
    item["result"] = (
        f"GET={get_status}; FFPROBE={probe_status}; "
        f"PLAYBACK={playback_status}; STABILITY={stability_status}"
    )
    return item


def merge_results(channels, head_results, get_results, ffprobe_results,
                  playback_results, stability_results):
    merged = []
    for channel in channels:
        url = channel["url"]
        item = {
            **channel,
            **head_results.get(url, {}),
            **get_results.get(url, {}),
            **ffprobe_results.get(url, {}),
            **playback_results.get(url, {}),
            **stability_results.get(url, {}),
        }
        # Detect a static image in the actual stream URL before classification.
        # This is deliberately separate from tvg-logo metadata.
        image_flag, image_reason, image_evidence = inspect_image_response(item, item)
        item["is_image_stream"] = bool(image_flag)
        item["image_detection_reason"] = image_reason
        item["image_detection_evidence"] = image_evidence
        # Internal byte samples are not written into CSV/report.
        item.pop("sample_prefix", None)
        merged.append(classify_channel(item))
    return merged


# =====================================================================
# VERIFIED STREAM RECOVERY
# =====================================================================

def candidate_is_verified_video(channel, result):
    if result.get("status") != "LIVE":
        return False
    if result.get("ffprobe_status") != "FFPROBE_OK":
        return False
    if result.get("ffprobe_video_streams", 0) < 1:
        return False
    if result.get("playback_status") != "PLAYBACK_OK":
        return False
    if result.get("stability_status") not in ("STABLE", "NOT_CHECKED"):
        return False
    if result.get("get_code") in AUTH_CODES:
        return False
    fmt = (result.get("ffprobe_format") or "").lower()
    if any(image_format in fmt.split(",") for image_format in IMAGE_FORMAT_NAMES):
        return False
    return True


def recovery_candidate_score(target, candidate):
    score, rationale = metadata_match_score(target, candidate)
    if score < RECOVERY_MIN_SCORE:
        return score, rationale
    return score, rationale


def recover_one_image_entry(task):
    """Resolve one image-backed channel using only verified video candidates."""
    target, candidate_records = task
    scored = []
    for candidate in candidate_records:
        if candidate["url"] == target["url"]:
            continue
        score, rationale = recovery_candidate_score(target, candidate)
        if score >= RECOVERY_MIN_SCORE:
            scored.append((score, rationale, candidate))
    scored.sort(key=lambda row: row[0], reverse=True)

    selected = None
    reason = ""
    if not scored:
        reason = "NO_VERIFIED_METADATA_MATCH"
    else:
        best_score, rationale, best = scored[0]
        target_id = normalize_text(target.get("tvg_id", ""))
        second = scored[1] if len(scored) > 1 else None
        same_exact_identity = bool(
            target_id
            and normalize_text(second[2].get("tvg_id", "")) == target_id
        ) if second else False
        if (
            second
            and best_score - second[0] < RECOVERY_MIN_MARGIN
            and not same_exact_identity
        ):
            reason = "AMBIGUOUS_MATCH_MARGIN"
        else:
            # Alternate URLs carrying the same exact tvg-id are
            # equivalent channel candidates, not an identity conflict.
            selected = (best_score, rationale, best)

    if selected:
        score, rationale, candidate = selected
        replacement = dict(target)
        old_url = target["url"]
        replacement["url"] = candidate["url"]
        replacement["original_url"] = target.get("original_url", old_url)
        replacement["recovered"] = True
        replacement["recovery_original_url"] = old_url
        replacement["recovery_replacement_url"] = candidate["url"]
        replacement["recovery_source"] = candidate.get("source_url", "")
        replacement["recovery_score"] = score
        replacement["recovery_rationale"] = rationale
        replacement["recovery_validation"] = "LIVE + VIDEO + PLAYBACK + STABILITY"
        audit = (
            f"{time.strftime('%Y-%m-%d %H:%M:%S')} | RECOVERED | "
            f"{target.get('name','')} | {old_url} -> {candidate['url']} | "
            f"source={candidate.get('source_url','')} | score={score} | {rationale}"
        )
        return replacement, None, audit

    unchanged = dict(target)
    unchanged["recovered"] = False
    unchanged["recovery_reason"] = reason
    audit = (
        f"{time.strftime('%Y-%m-%d %H:%M:%S')} | UNRESOLVED | "
        f"{target.get('name','')} | {target['url']} | {reason}"
    )
    return None, unchanged, audit


def recover_image_streams(all_records, validated_results):
    if not IMAGE_RECOVERY_ENABLED:
        return [], [], [], []

    result_by_url = {item["url"]: item for item in validated_results}
    image_entries = []
    candidate_records = []
    image_detection_rows = []

    for record in all_records:
        result = result_by_url.get(record["url"], {})
        image, reason, evidence = inspect_image_response(record, result)
        # Extension-based detection works even when HTTP/FFprobe cannot decode image.
        if not image and is_probable_image_url(record["url"]):
            image, reason, evidence = True, "IMAGE_URL_EXTENSION", ""
        if image:
            image_entries.append(record)
            image_detection_rows.append({
                "name": record.get("name", ""),
                "url": record.get("url", ""),
                "source_index": record.get("source_index", ""),
                "source_url": record.get("source_url", ""),
                "detection": reason,
                "evidence": evidence,
                "tvg_id": record.get("tvg_id", ""),
                "tvg_name": record.get("tvg_name", ""),
                "tvg_logo": record.get("tvg_logo", ""),
            })

    # Build candidate pool from every source record, not only deduplicated
    # primary channels. A candidate URL is included only if the corresponding
    # deduplicated validation record is verified as real video.
    seen_candidate_urls = set()
    for record in all_records:
        url = record["url"]
        if url in seen_candidate_urls or is_probable_image_url(url):
            continue
        result = result_by_url.get(url)
        if not result or not candidate_is_verified_video(record, result):
            continue
        seen_candidate_urls.add(url)
        candidate_records.append(record)

    # Use the dedicated STREAM_RECOVERY queue. Recovery matching is kept
    # independent from DOWNLOAD/PARSING/HTTP/FFPROBE logical workloads.
    log.info(
        "STREAM RECOVERY: image_entries=%d verified_video_candidates=%d",
        len(image_entries), len(candidate_records),
    )
    tasks = [(target, candidate_records) for target in image_entries]
    outcomes = run_pool("STREAM_RECOVERY", recover_one_image_entry, tasks)

    recovered = []
    unresolved = []
    audit_lines = []
    for outcome in outcomes:
        if not isinstance(outcome, tuple) or len(outcome) != 3:
            continue
        replacement, unchanged, audit = outcome
        if replacement is not None:
            recovered.append(replacement)
        if unchanged is not None:
            unresolved.append(unchanged)
        audit_lines.append(audit)

    return recovered, unresolved, image_detection_rows, audit_lines


# =====================================================================
# OUTPUT PLAYLISTS — KEEP EXTINF AND LOGO UNCHANGED
# =====================================================================

def write_playlist(path, channels):
    with path.open("w", encoding="utf-8", newline="\n") as file:
        file.write("#EXTM3U\n")
        for channel in channels:
            file.write(channel["extinf"] + "\n")
            for metadata in channel.get("metadata", []):
                file.write(metadata + "\n")
            file.write(channel["url"] + "\n")


def write_recovery_playlists(recovered, unresolved):
    write_playlist(RECOVERED_FILE, recovered)
    write_playlist(UNRESOLVED_FILE, unresolved)


# =====================================================================
# CSV REPORTS
# =====================================================================

REPORT_FIELDS = [
    "name", "tvg_id", "tvg_name", "tvg_logo", "group",
    "original_url", "url", "url_rewritten", "rewrite_note",
    "source_index", "source_url", "kind", "analysis", "analysis_error",
    "head_status", "head_code", "head_final_url", "head_error",
    "get_status", "get_code", "get_final_url", "get_type", "get_error",
    "get_content_type", "get_sample_bytes", "hls_variant", "first_segment",
    "hls_map", "hls_key", "ffprobe_status", "ffprobe_streams",
    "ffprobe_video_streams", "ffprobe_audio_streams", "ffprobe_format",
    "ffprobe_codecs", "ffprobe_resolution", "ffprobe_error",
    "playback_status", "playback_error", "playback_target",
    "stability_status", "stability_http_code", "stability_error",
    "status", "result",
]


def write_csv(path, fields, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_report(results):
    write_csv(REPORT_FILE, REPORT_FIELDS, results)


def write_sources_report(source_stats):
    write_csv(
        SOURCES_REPORT,
        ["index", "source", "status", "channels", "error"],
        source_stats,
    )


def write_image_report(rows):
    fields = [
        "name", "url", "source_index", "source_url",
        "detection", "evidence", "tvg_id", "tvg_name", "tvg_logo",
    ]
    write_csv(IMAGE_REPORT, fields, rows)


def write_recovery_report(recovered, unresolved):
    rows = []
    for item in recovered:
        rows.append({
            "status": "RECOVERED",
            "name": item.get("name", ""),
            "original_url": item.get("recovery_original_url", ""),
            "replacement_url": item.get("recovery_replacement_url", ""),
            "source": item.get("recovery_source", ""),
            "score": item.get("recovery_score", ""),
            "rationale": item.get("recovery_rationale", ""),
            "validation": item.get("recovery_validation", ""),
            "reason": "",
            "tvg_id": item.get("tvg_id", ""),
            "tvg_name": item.get("tvg_name", ""),
            "tvg_logo": item.get("tvg_logo", ""),
        })
    for item in unresolved:
        rows.append({
            "status": "UNRESOLVED",
            "name": item.get("name", ""),
            "original_url": item.get("url", ""),
            "replacement_url": "",
            "source": "",
            "score": "",
            "rationale": "",
            "validation": "",
            "reason": item.get("recovery_reason", ""),
            "tvg_id": item.get("tvg_id", ""),
            "tvg_name": item.get("tvg_name", ""),
            "tvg_logo": item.get("tvg_logo", ""),
        })
    write_csv(
        RECOVERY_REPORT,
        [
            "status", "name", "original_url", "replacement_url", "source",
            "score", "rationale", "validation", "reason",
            "tvg_id", "tvg_name", "tvg_logo",
        ],
        rows,
    )


def append_recovery_audit(lines):
    with RECOVERY_AUDIT.open("a", encoding="utf-8") as file:
        for line in lines:
            file.write(line + "\n")


# =====================================================================
# TITAN REPORT AND SUMMARY
# =====================================================================

def status_counts(results):
    return Counter(item.get("status", "UNKNOWN") for item in results)


def write_summary(results, source_stats, elapsed, ffmpeg_path, ffprobe_path,
                  recovered, unresolved, pool_snapshot):
    counts = status_counts(results)
    source_ok = sum(1 for row in source_stats if row["status"] == "PARSED")
    manager = pool_snapshot.get("_MANAGER", {})
    lines = [
        f"M3U MULTI-SOURCE VALIDATOR {VERSION}",
        "=" * 78,
        f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Elapsed seconds: {elapsed:.2f}",
        "",
        f"Configured sources: {len(SOURCES)}",
        f"Parsed sources: {source_ok}",
        f"Failed sources: {len(source_stats) - source_ok}",
        f"Unique validated URLs: {len(results)}",
        "",
        f"LIVE: {counts.get('LIVE', 0)}",
        f"DEGRADED: {counts.get('DEGRADED', 0)}",
        f"UNSTABLE: {counts.get('UNSTABLE', 0)}",
        f"DEAD: {counts.get('DEAD', 0)}",
        f"UNKNOWN: {counts.get('UNKNOWN', 0)}",
        "",
        f"Image entries detected: {len(recovered) + len(unresolved)}",
        f"Recovered image entries: {len(recovered)}",
        f"Unresolved image entries: {len(unresolved)}",
        "",
        f"Base worker budget: {BASE_WORKER_BUDGET}",
        f"Reserve worker capacity: {RESERVE_WORKERS}",
        f"Maximum worker capacity: {MAX_WORKERS}",
        f"Physical workers created: {manager.get('physical_workers', 0)}",
        f"Reserve workers activated: {manager.get('reserve_spawned', 0)}",
        "",
        f"FFmpeg: {ffmpeg_path}",
        f"FFprobe: {ffprobe_path}",
        "",
        "OUTPUT FILES",
        f"LIVE: {LIVE_FILE}",
        f"DEGRADED: {DEGRADED_FILE}",
        f"UNSTABLE: {UNSTABLE_FILE}",
        f"DEAD: {DEAD_FILE}",
        f"UNKNOWN: {UNKNOWN_FILE}",
        f"FINAL PLAYLIST: {FINAL_PLAYLIST}",
        f"RECOVERED STREAMS: {RECOVERED_FILE}",
        f"UNRESOLVED IMAGE ENTRIES: {UNRESOLVED_FILE}",
        f"MAIN CSV: {REPORT_FILE}",
        f"IMAGE REPORT: {IMAGE_REPORT}",
        f"RECOVERY REPORT: {RECOVERY_REPORT}",
        f"RECOVERY AUDIT: {RECOVERY_AUDIT}",
        f"SOURCES REPORT: {SOURCES_REPORT}",
        f"TITAN REPORT: {TITAN_REPORT}",
    ]
    SUMMARY_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return lines


def write_titan_report(results, source_stats, elapsed, ffmpeg_path,
                       ffprobe_path, pool_snapshot, recovered, unresolved):
    counts = status_counts(results)
    lines = [
        f"M3U MULTI-SOURCE VALIDATOR {VERSION}",
        "=" * 78,
        f"Generated: {time.strftime('%Y-%m-%d %H:%M:%S')}",
        f"Elapsed seconds: {elapsed:.2f}",
        "",
        "SOURCE SUMMARY",
        "-" * 78,
        f"Configured sources: {len(SOURCES)}",
        f"Parsed sources: {sum(1 for x in source_stats if x['status'] == 'PARSED')}",
        f"Failed sources: {sum(1 for x in source_stats if x['status'] != 'PARSED')}",
        f"Unique validated URLs: {len(results)}",
        "",
        "CHANNEL STATUS",
        "-" * 78,
    ]
    for status in ("LIVE", "DEGRADED", "UNSTABLE", "DEAD", "UNKNOWN"):
        lines.append(f"{status}: {counts.get(status, 0)}")
    lines.extend([
        "",
        "IMAGE URL DETECTION AND STREAM RECOVERY",
        "-" * 78,
        f"Detected image entries: {len(recovered) + len(unresolved)}",
        f"Recovered: {len(recovered)}",
        f"Unresolved: {len(unresolved)}",
        "Replacement policy: stream URL only; EXTINF/tvg-logo/metadata preserved",
        "Recovery eligibility: verified LIVE video + FFprobe video + playback",
        "Name-only replacement: prohibited",
        "",
        "FORCED URL REWRITES",
        "-" * 78,
    ])
    rewritten = [item for item in results if item.get("url_rewritten")]
    if rewritten:
        for item in rewritten:
            lines.append(f"{item['original_url']} -> {item['url']} [{item.get('status')}]")
    else:
        lines.append("No URL rewrites were required.")
    lines.extend(["", "WORKER POOLS", "-" * 78])
    for name, stats in pool_snapshot.items():
        if name == "_MANAGER":
            continue
        lines.append(
            f"{name}: base={stats['base']} active={stats['active']} "
            f"queued={stats['queued']} allocation={stats['allocation']} "
            f"borrowed={stats['borrowed']} borrowed_peak={stats['borrowed_peak']} "
            f"completed={stats['completed']} failed={stats['failed']}"
        )
    manager = pool_snapshot.get("_MANAGER", {})
    lines.extend([
        "",
        "RESOURCE MANAGER",
        "-" * 78,
        f"Base workers: {manager.get('base_workers', 0)}",
        f"Reserve workers: {manager.get('reserve_workers', 0)}",
        f"Reserve workers activated: {manager.get('reserve_spawned', 0)}",
        f"Physical workers: {manager.get('physical_workers', 0)}",
        f"Maximum workers: {manager.get('max_workers', 0)}",
        "",
        "MEDIA BINARIES",
        "-" * 78,
        f"FFmpeg: {ffmpeg_path}",
        f"FFprobe: {ffprobe_path}",
        "",
        "CHANNEL DETAILS",
        "-" * 78,
    ])
    for item in results:
        lines.extend([
            "",
            f"CHANNEL: {item.get('name', '')}",
            f"STATUS: {item.get('status', '')}",
            f"ORIGINAL URL: {item.get('original_url', '')}",
            f"EFFECTIVE URL: {item.get('url', '')}",
            f"REWRITE: {item.get('rewrite_note', '')}",
            f"SOURCE: {item.get('source_url', '')}",
            f"TVG-ID: {item.get('tvg_id', '')}",
            f"TVG-NAME: {item.get('tvg_name', '')}",
            f"TVG-LOGO: {item.get('tvg_logo', '')}",
            f"HEAD: {item.get('head_status', '')} / {item.get('head_code', '')}",
            f"GET: {item.get('get_status', '')} / {item.get('get_code', '')}",
            f"FFPROBE: {item.get('ffprobe_status', '')}",
            f"VIDEO STREAMS: {item.get('ffprobe_video_streams', 0)}",
            f"FORMAT: {item.get('ffprobe_format', '')}",
            f"PLAYBACK: {item.get('playback_status', '')}",
            f"STABILITY: {item.get('stability_status', '')}",
            f"RESULT: {item.get('result', '')}",
        ])
    TITAN_REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")


# =====================================================================
# MAIN
# =====================================================================

def main():
    global POOL_MANAGER
    started = time.time()
    log.info("=" * 78)
    log.info("M3U MULTI-SOURCE VALIDATOR %s", VERSION)
    log.info("Sources: %d", len(SOURCES))
    log.info("Pools: %s", POOL_CONFIG)
    log.info("Base workers: %d | Reserve: %d | Maximum: %d",
             BASE_WORKER_BUDGET, RESERVE_WORKERS, MAX_WORKERS)
    log.info("=" * 78)

    POOL_MANAGER = DynamicPoolManager(POOL_CONFIG)
    try:
        ffmpeg_path, ffprobe_path = ensure_media_binaries()

        downloaded = download_all_sources()
        parsed = parse_all_sources(downloaded)

        channels, all_records, source_stats = collect_channels(parsed)
        log.info(
            "Unique validation URLs: %d | Full source records retained: %d",
            len(channels), len(all_records),
        )
        if not channels:
            raise RuntimeError("No channels collected from sources")

        analyzed = analyze_all(channels)
        head_results = run_head_stage(analyzed)
        get_results = run_get_stage(analyzed)
        ffprobe_results = run_ffprobe_stage(analyzed, get_results, ffprobe_path)

        if PLAYBACK_TEST_ENABLED:
            playback_results = run_playback_stage(analyzed, get_results, ffmpeg_path)
        else:
            playback_results = {
                item["url"]: {
                    "playback_status": "NOT_CHECKED",
                    "playback_error": "DISABLED",
                    "playback_target": item["url"],
                } for item in analyzed
            }

        stability_results = run_stability_stage(
            analyzed, get_results, ffprobe_path, ffmpeg_path
        )

        results = merge_results(
            analyzed, head_results, get_results, ffprobe_results,
            playback_results, stability_results,
        )

        # Image recovery is performed only after the validation evidence
        # is complete. It uses the original source index, including duplicates.
        log.info("STAGE 9: IMAGE DETECTION AND VERIFIED STREAM RECOVERY")
        recovered, unresolved, image_rows, audit_lines = recover_image_streams(
            all_records, results
        )

        live = [item for item in results if item["status"] == "LIVE"]
        degraded = [item for item in results if item["status"] == "DEGRADED"]
        unstable = [item for item in results if item["status"] == "UNSTABLE"]
        dead = [item for item in results if item["status"] == "DEAD"]
        unknown = [item for item in results if item["status"] == "UNKNOWN"]

        # Build a recovered final stream playlist by replacing only the URL
        # in the image-entry record. The original logo and EXTINF remain intact.
        final_live = list(live)
        final_seen = {
            (item.get("extinf", ""), item.get("url", ""))
            for item in final_live
        }
        for item in recovered:
            key = (item.get("extinf", ""), item.get("url", ""))
            if key not in final_seen:
                final_live.append(item)
                final_seen.add(key)

        write_playlist(FINAL_PLAYLIST, final_live)
        write_playlist(LIVE_FILE, live)
        write_playlist(DEGRADED_FILE, degraded)
        write_playlist(UNSTABLE_FILE, unstable)
        write_playlist(DEAD_FILE, dead)
        write_playlist(UNKNOWN_FILE, unknown)
        write_recovery_playlists(recovered, unresolved)

        write_report(results)
        write_sources_report(source_stats)
        write_image_report(image_rows)
        write_recovery_report(recovered, unresolved)
        append_recovery_audit(audit_lines)

        pool_snapshot = POOL_MANAGER.snapshot()
        elapsed = time.time() - started

        summary = write_summary(
            results, source_stats, elapsed, ffmpeg_path, ffprobe_path,
            recovered, unresolved, pool_snapshot,
        )
        write_titan_report(
            results, source_stats, elapsed, ffmpeg_path, ffprobe_path,
            pool_snapshot, recovered, unresolved,
        )

        log.info("=" * 78)
        for line in summary:
            log.info("%s", line)
        log.info("-" * 78)
        log.info("FINAL PLAYLIST CHANNELS: %d", len(final_live))
        log.info("RECOVERED IMAGE ENTRIES: %d", len(recovered))
        log.info("UNRESOLVED IMAGE ENTRIES: %d", len(unresolved))
        log.info("TITAN REPORT: %s", TITAN_REPORT)
        log.info("ALL STAGES FINISHED")
        log.info("=" * 78)

    finally:
        POOL_MANAGER.shutdown(wait=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.warning("Interrupted by user")
        sys.exit(130)
    except Exception:
        log.exception("FATAL ERROR")
        sys.exit(1)
