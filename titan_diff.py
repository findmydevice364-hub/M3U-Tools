#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U MULTI-SOURCE VALIDATOR TITAN
Version 5.0 FULL — SMART STREAM RECOVERY

Features:
- Multi-source M3U download and parsing
- Seven independent logical worker pools
- 365 base workers and up to 85 on-demand reserve workers
- 450 maximum concurrent worker slots
- Dynamic capacity borrowing across independent queues
- Static-image URL and response detection
- Cross-source channel identity matching
- Candidate video validation before replacement
- Safe stream URL replacement without changing EXTINF/logo/metadata
- FFmpeg/FFprobe validation, playback and stability checks
- Detailed CSV, M3U and audit reports
- Forced host rewrite support

Python >= 3.10
Dependencies: requests, FFmpeg and FFprobe
"""

import csv
import difflib
import ipaddress
import json
import logging
import mimetypes
import os
import re
import shutil
import socket
import subprocess
import sys
import sysconfig
import threading
import time
import unicodedata

from collections import deque, defaultdict
from concurrent.futures import Future
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit, urljoin

import requests


# ============================================================
# CONFIGURATION
# ============================================================

VERSION = "5.0 TITAN SMART STREAM RECOVERY"

OUTPUT_DIR = Path("results")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

LIVE_FILE = OUTPUT_DIR / "live.m3u"
DEAD_FILE = OUTPUT_DIR / "dead.m3u"
UNKNOWN_FILE = OUTPUT_DIR / "unknown.m3u"
DEGRADED_FILE = OUTPUT_DIR / "degraded.m3u"
UNSTABLE_FILE = OUTPUT_DIR / "unstable.m3u"
FINAL_PLAYLIST = OUTPUT_DIR / "FINAL_PLAYLIST.m3u"

REPORT_FILE = OUTPUT_DIR / "report.csv"
SOURCES_REPORT = OUTPUT_DIR / "sources_report.csv"
SUMMARY_FILE = OUTPUT_DIR / "summary.txt"
TITAN_REPORT = OUTPUT_DIR / "TITAN_REPORT.txt"

IMAGE_DETECTION_REPORT = OUTPUT_DIR / "IMAGE_DETECTION_REPORT.csv"
STREAM_RECOVERY_REPORT = OUTPUT_DIR / "STREAM_RECOVERY_REPORT.csv"
RECOVERED_STREAMS = OUTPUT_DIR / "RECOVERED_STREAMS.m3u"
UNRESOLVED_IMAGE_ENTRIES = OUTPUT_DIR / "UNRESOLVED_IMAGE_ENTRIES.m3u"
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
RESERVE_SCALE_THRESHOLD = 1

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

# Recovery policy:
# tvg-id is the strongest identifier. Name-only matches require a
# high similarity score and must not conflict on known region/language.
RECOVERY_MIN_SCORE = 0.88
RECOVERY_MIN_SCORE_WITHOUT_ID = 0.94
RECOVERY_MIN_MARGIN = 0.08
RECOVERY_REQUIRE_VIDEO = True
RECOVERY_ALLOW_AUDIO_ONLY = False

IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp",
    ".tif", ".tiff", ".svg", ".avif", ".ico",
}
IMAGE_MIME_PREFIXES = ("image/",)
IMAGE_SIGNATURES = (
    b"\xff\xd8\xff", b"\x89PNG\r\n\x1a\n", b"GIF87a",
    b"GIF89a", b"BM", b"RIFF",
)
DEFINITIVE_DEAD_CODES = {404, 410}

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
    "https://gist.githubusercontent.com/halfnother/13180f5acbaa212b220f87cccfc79ceb/raw/d643c01aebdfd7cfc0c41338f26530c28db8649/ABCKT_Base.m3u",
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


# ============================================================
# LOGGING AND HTTP SESSIONS
# ============================================================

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


# ============================================================
# RESOURCE MANAGER — 365 BASE + 85 ON-DEMAND RESERVE
# ============================================================

class PoolTask:
    def __init__(self, future, function, args, kwargs, pool):
        self.future = future
        self.function = function
        self.args = args
        self.kwargs = kwargs
        self.pool = pool


class DynamicPoolManager:
    """
    Keeps independent logical queues and pool accounting.
    Starts the 365 configured base workers. Reserve workers are
    created only when queued demand cannot be served by current slots.
    Reserve threads are retained for the rest of the run to avoid
    thread churn. The hard ceiling is 450 workers.
    """

    def __init__(self, pool_config):
        self.pool_config = dict(pool_config)
        self.total_workers = sum(self.pool_config.values())
        self.base_workers = self.total_workers
        self.max_workers = MAX_WORKERS
        self.condition = threading.Condition()
        self.queues = {name: deque() for name in self.pool_config}
        self.active = {name: 0 for name in self.pool_config}
        self.completed = {name: 0 for name in self.pool_config}
        self.failed = {name: 0 for name in self.pool_config}
        self.borrowed_peak = {name: 0 for name in self.pool_config}
        self.running = True
        self.threads = []
        self.reserve_active = 0
        self.reserve_peak = 0
        self.reserve_activations = 0
        self._start_workers(self.base_workers, reserve=False)
        log.info(
            "TITAN RESOURCE MANAGER: base=%d reserve=%d max=%d pools=%d",
            self.base_workers, RESERVE_WORKERS, self.max_workers,
            len(self.pool_config),
        )

    def _start_workers(self, count, reserve):
        for _ in range(count):
            index = len(self.threads) + 1
            worker = threading.Thread(
                target=self._worker_loop,
                name=f"TITAN-{'RESERVE-' if reserve else ''}WORKER-{index}",
                daemon=True,
            )
            worker.start()
            self.threads.append(worker)
            if reserve:
                self.reserve_active += 1
        self.total_workers = len(self.threads)
        self.reserve_peak = max(self.reserve_peak, self.reserve_active)

    def _spawn_reserve_if_needed(self):
        if not self.running or self.total_workers >= self.max_workers:
            return
        queued = sum(len(queue) for queue in self.queues.values())
        idle_capacity = max(0, self.total_workers - sum(self.active.values()))
        needed = max(0, queued - idle_capacity)
        if needed <= 0:
            return
        amount = min(needed, self.max_workers - self.total_workers)
        if amount:
            self._start_workers(amount, reserve=True)
            self.reserve_activations += amount
            log.info(
                "[RESERVE ACTIVE] added=%d active_reserve=%d total_workers=%d/%d",
                amount, self.reserve_active, self.total_workers, self.max_workers,
            )

    def submit(self, pool_name, function, *args, **kwargs):
        if pool_name not in self.queues:
            raise ValueError(f"Unknown pool: {pool_name}")
        future = Future()
        task = PoolTask(future, function, args, kwargs, pool_name)
        with self.condition:
            if not self.running:
                raise RuntimeError("Pool manager is shutting down")
            self.queues[pool_name].append(task)
            self._spawn_reserve_if_needed()
            self.condition.notify_all()
        return future

    def _calculate_allocations(self):
        demand = {
            name: self.active[name] + len(self.queues[name])
            for name in self.pool_config
        }
        allocation = {
            name: min(base, demand[name])
            for name, base in self.pool_config.items()
        }
        spare = max(0, self.total_workers - sum(allocation.values()))
        if not DYNAMIC_BORROWING:
            return allocation
        names = list(self.pool_config)
        while spare:
            changed = False
            for name in names:
                if spare <= 0:
                    break
                if allocation[name] < demand[name]:
                    allocation[name] += 1
                    spare -= 1
                    changed = True
                    borrowed = max(0, allocation[name] - self.pool_config[name])
                    self.borrowed_peak[name] = max(self.borrowed_peak[name], borrowed)
            if not changed:
                break
        return allocation

    def _next_task(self):
        allocation = self._calculate_allocations()
        candidates = []
        for name in self.pool_config:
            if not self.queues[name] or self.active[name] >= allocation[name]:
                continue
            pressure = len(self.queues[name]) / max(1, self.pool_config[name])
            candidates.append((pressure, name))
        if not candidates:
            return None
        candidates.sort(reverse=True)
        selected = candidates[0][1]
        task = self.queues[selected].popleft()
        self.active[selected] += 1
        return task

    def _worker_loop(self):
        while True:
            with self.condition:
                task = None
                while self.running:
                    task = self._next_task()
                    if task is not None:
                        break
                    self.condition.wait(timeout=0.5)
                if not self.running and task is None:
                    return
            if task is None:
                continue
            if not task.future.set_running_or_notify_cancel():
                with self.condition:
                    self.active[task.pool] -= 1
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
                    self.condition.notify_all()

    def snapshot(self):
        with self.condition:
            allocations = self._calculate_allocations()
            result = {}
            for name in self.pool_config:
                base = self.pool_config[name]
                result[name] = {
                    "base": base,
                    "active": self.active[name],
                    "queued": len(self.queues[name]),
                    "allocation": allocations[name],
                    "borrowed": max(0, allocations[name] - base),
                    "borrowed_peak": self.borrowed_peak[name],
                    "completed": self.completed[name],
                    "failed": self.failed[name],
                }
            result["_RESOURCE_MANAGER"] = {
                "base_workers": self.base_workers,
                "reserve_active": self.reserve_active,
                "reserve_peak": self.reserve_peak,
                "reserve_activations": self.reserve_activations,
                "total_workers": self.total_workers,
                "max_workers": self.max_workers,
                "queue_backlog": sum(len(q) for q in self.queues.values()),
            }
            return result

    def shutdown(self, wait=True):
        with self.condition:
            self.running = False
            self.condition.notify_all()
        if wait:
            for worker in self.threads:
                worker.join()


POOL_MANAGER = None


def run_pool(pool_name, function, items):
    futures = [
        (POOL_MANAGER.submit(pool_name, function, item), item)
        for item in items
    ]
    results = []
    for future, original in futures:
        try:
            results.append(future.result())
        except Exception as exc:
            log.exception("%s task failed: %s", pool_name, exc)
            results.append({"task_error": str(exc), "original": original})
    return results


# ============================================================
# URL AND NETWORK SAFETY HELPERS
# ============================================================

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
        return urlunsplit((
            parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment
        )), True
    except Exception:
        return url, False


def default_channel_name(url):
    parsed = urlsplit(url)
    return Path(parsed.path).name or parsed.netloc


def public_destination_check(url):
    try:
        parsed = urlsplit(url)
        if parsed.scheme.lower() not in ("http", "https"):
            return False, "UNSUPPORTED_SCHEME"
        if not parsed.hostname:
            return False, "NO_HOSTNAME"
        if parsed.username or parsed.password:
            return False, "URL_CREDENTIALS_REJECTED"
        try:
            ip = ipaddress.ip_address(parsed.hostname)
            return (True, "") if ip.is_global else (False, "NON_PUBLIC_IP")
        except ValueError:
            pass
        addresses = socket.getaddrinfo(
            parsed.hostname,
            parsed.port or (443 if parsed.scheme == "https" else 80),
            type=socket.SOCK_STREAM,
        )
        if not addresses:
            return False, "DNS_NO_ADDRESS"
        for address in addresses:
            ip = ipaddress.ip_address(address[4][0])
            if not ip.is_global:
                return False, "DNS_NON_PUBLIC_ADDRESS"
        return True, ""
    except socket.gaierror:
        return False, "DNS_ERROR"
    except Exception as exc:
        return False, str(exc)


# ============================================================
# M3U METADATA PARSING — EXTINF IS PRESERVED VERBATIM
# ============================================================

ATTRIBUTE_PATTERN = re.compile(
    r'([A-Za-z0-9_-]+)\s*=\s*"([^"]*)"|([A-Za-z0-9_-]+)\s*=\s*([^,\s]+)'
)


def parse_extinf_attributes(extinf):
    attributes = {}
    for match in ATTRIBUTE_PATTERN.finditer(extinf or ""):
        key = (match.group(1) or match.group(3) or "").lower()
        value = match.group(2) if match.group(1) else match.group(4)
        if key:
            attributes[key] = value.strip()
    return attributes


def parse_m3u(content):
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
            # EXTINF attributes can contain URLs (especially tvg-logo).
            # Only inspect the display-label portion after the first comma
            # for a legacy inline stream URL; never mistake tvg-logo for media.
            prefix, separator, label = line.partition(",")
            inline_url = get_url_from_text(label) if separator else None
            if inline_url:
                name = URL_PATTERN.sub("", label).strip(" ,;\t")
                if not name or name.isdigit():
                    name = default_channel_name(inline_url)
                preserved_extinf = prefix + "," + name
                channels.append({
                    "name": name,
                    "url": inline_url,
                    "extinf": preserved_extinf,
                    "metadata": [],
                    "attributes": parse_extinf_attributes(preserved_extinf),
                })
                current_extinf = None
                current_metadata = []
            continue
        if line.startswith("#"):
            if current_extinf is not None:
                current_metadata.append(line)
            continue
        url = clean_url(line)
        if not url:
            continue
        if current_extinf is not None:
            prefix, _, label = current_extinf.partition(",")
            name = label.strip()
            if not name or name.isdigit():
                name = default_channel_name(url)
            preserved_extinf = prefix + "," + name
            channels.append({
                "name": name,
                "url": url,
                "extinf": preserved_extinf,
                "metadata": list(current_metadata),
                "attributes": parse_extinf_attributes(preserved_extinf),
            })
            current_extinf = None
            current_metadata = []
        else:
            name = default_channel_name(url)
            extinf = "#EXTINF:-1," + name
            channels.append({
                "name": name,
                "url": url,
                "extinf": extinf,
                "metadata": [],
                "attributes": {},
            })
    return channels


def channel_attributes(channel):
    attrs = channel.get("attributes")
    if not attrs:
        attrs = parse_extinf_attributes(channel.get("extinf", ""))
    return attrs


# ============================================================
# FFmpeg / FFprobe INSTALLATION
# ============================================================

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

    log.warning("FFmpeg/FFprobe missing; attempting ffmpeg-downloader installation")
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
        raise RuntimeError(
            "FFmpeg/FFprobe not found after installation. Install them and add to PATH."
        )
    for binary in (ffmpeg_path, ffprobe_path):
        result = subprocess.run(
            [binary, "-version"], capture_output=True, text=True, timeout=20
        )
        if result.returncode != 0:
            raise RuntimeError(f"Binary verification failed: {binary}")
    return ffmpeg_path, ffprobe_path


# ============================================================
# STAGE 1 — SOURCE DOWNLOAD
# ============================================================

def download_one_source(item):
    index, source = item
    session = get_session()
    try:
        response = session.get(
            source, timeout=SOURCE_TIMEOUT, stream=True, allow_redirects=True
        )
        try:
            response.raise_for_status()
            data = bytearray()
            for chunk in response.iter_content(16384):
                if not chunk:
                    continue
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
    return sorted(results, key=lambda item: item.get("index", 0))


# ============================================================
# STAGE 2 — M3U PARSING
# ============================================================

def parse_one_source(download_result):
    if download_result.get("status") != "DOWNLOADED":
        return {
            **download_result, "channels": [], "parsed_count": 0,
            "status": "PARSE_SKIPPED",
        }
    try:
        channels = parse_m3u(download_result["content"])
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
    return sorted(results, key=lambda item: item.get("index", 0))


# ============================================================
# SOURCE INDEX — PRESERVE DUPLICATES FOR RECOVERY MATCHING
# ============================================================

def flatten_source_channels(parsed):
    flattened = []
    source_stats = []
    for source in parsed:
        source_stats.append({
            "index": source.get("index"),
            "source": source.get("source"),
            "status": source.get("status"),
            "channels": source.get("parsed_count", 0),
            "error": source.get("error", ""),
        })
        for channel in source.get("channels", []):
            item = dict(channel)
            item["source_index"] = source.get("index")
            item["source_url"] = source.get("source")
            item["original_url"] = channel["url"].strip()
            item["url"], item["url_rewritten"] = rewrite_url(item["original_url"])
            item["rewrite_note"] = (
                "FORCED_HOST_REWRITE" if item["url_rewritten"] else ""
            )
            item["attributes"] = channel_attributes(item)
            flattened.append(item)
    return flattened, source_stats


def collect_channels(parsed):
    flattened, source_stats = flatten_source_channels(parsed)
    channels = []
    seen = set()
    for item in flattened:
        key = item["url"].lower()
        if key in seen:
            continue
        seen.add(key)
        channels.append(item)
        if item.get("url_rewritten"):
            log.info("[FORCED REWRITE] %s -> %s", item["original_url"], item["url"])
    return channels, source_stats, flattened


# ============================================================
# IMAGE DETECTION
# ============================================================

def image_url_extension(url):
    try:
        return Path(urlsplit(url).path.lower()).suffix
    except Exception:
        return ""


def has_image_signature(data):
    if not data:
        return False
    if data.startswith(IMAGE_SIGNATURES[:5]):
        return True
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP":
        return True
    if data.lstrip().startswith(b"<svg"):
        return True
    if data.lstrip().startswith(b"<?xml") and b"<svg" in data[:2048].lower():
        return True
    return False


def image_detection_task(channel):
    url = channel["url"]
    extension = image_url_extension(url)
    if extension in IMAGE_EXTENSIONS:
        return {
            "image_detected": True,
            "image_detection_method": "URL_EXTENSION",
            "image_content_type": "",
            "image_reason": f"IMAGE_EXTENSION:{extension}",
            "image_probe_code": "",
        }
    try:
        response = get_session().get(
            url, headers={"Range": "bytes=0-4095"},
            timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
            stream=True, allow_redirects=True,
        )
        try:
            content_type = response.headers.get("Content-Type", "").lower()
            sample = next(response.iter_content(4096), b"")
            if content_type.startswith(IMAGE_MIME_PREFIXES):
                return {
                    "image_detected": True,
                    "image_detection_method": "CONTENT_TYPE",
                    "image_content_type": content_type,
                    "image_reason": "HTTP_IMAGE_CONTENT_TYPE",
                    "image_probe_code": response.status_code,
                }
            if has_image_signature(sample):
                return {
                    "image_detected": True,
                    "image_detection_method": "MAGIC_BYTES",
                    "image_content_type": content_type,
                    "image_reason": "IMAGE_FILE_SIGNATURE",
                    "image_probe_code": response.status_code,
                }
            return {
                "image_detected": False,
                "image_detection_method": "HTTP_SAMPLE",
                "image_content_type": content_type,
                "image_reason": "",
                "image_probe_code": response.status_code,
            }
        finally:
            response.close()
    except Exception as exc:
        return {
            "image_detected": False,
            "image_detection_method": "DETECTION_ERROR",
            "image_content_type": "",
            "image_reason": str(exc),
            "image_probe_code": "",
        }


def run_image_detection(channels):
    log.info("IMAGE DETECTION: checking %d unique URLs", len(channels))
    results = run_pool("HTTP_GET", image_detection_task, channels)
    return {
        channel["url"]: result
        for channel, result in zip(channels, results)
    }


# ============================================================
# CHANNEL IDENTITY AND MATCH SCORING
# ============================================================

def normalize_identity(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    value = "".join(ch for ch in value if not unicodedata.combining(ch))
    value = value.lower().replace("&", " and ")
    value = re.sub(r"\b(hd|fhd|uhd|4k|sd|live|tv)\b", " ", value)
    value = re.sub(r"[^a-z0-9а-яё]+", " ", value)
    return " ".join(value.split())


def identity_fields(channel):
    attrs = channel_attributes(channel)
    return {
        "id": (attrs.get("tvg-id") or "").strip().lower(),
        "name": normalize_identity(channel.get("name", "")),
        "tvg_name": normalize_identity(attrs.get("tvg-name", "")),
        "country": normalize_identity(
            attrs.get("tvg-country") or attrs.get("country") or ""
        ),
        "language": normalize_identity(
            attrs.get("tvg-language") or attrs.get("language") or ""
        ),
        "group": normalize_identity(attrs.get("group-title", "")),
    }


def similarity(left, right):
    if not left or not right:
        return 0.0
    return difflib.SequenceMatcher(None, left, right).ratio()


def score_channel_match(image_channel, candidate):
    left = identity_fields(image_channel)
    right = identity_fields(candidate)

    # Conflicting explicit IDs are a hard rejection.
    if left["id"] and right["id"]:
        if left["id"] != right["id"]:
            return 0.0, "TVG_ID_CONFLICT"
        score = 1.0
        rationale = ["EXACT_TVG_ID"]
    else:
        name_score = max(
            similarity(left["name"], right["name"]),
            similarity(left["tvg_name"], right["tvg_name"]),
            similarity(left["name"], right["tvg_name"]),
            similarity(left["tvg_name"], right["name"]),
        )
        if name_score < RECOVERY_MIN_SCORE_WITHOUT_ID:
            return name_score, "NAME_MATCH_BELOW_THRESHOLD"
        score = name_score * 0.88
        rationale = [f"NAME_SIMILARITY:{name_score:.3f}"]

    if left["country"] and right["country"]:
        if left["country"] != right["country"]:
            return 0.0, "COUNTRY_CONFLICT"
        score = min(1.0, score + 0.04)
        rationale.append("COUNTRY_MATCH")
    if left["language"] and right["language"]:
        if left["language"] != right["language"]:
            return 0.0, "LANGUAGE_CONFLICT"
        score = min(1.0, score + 0.02)
        rationale.append("LANGUAGE_MATCH")

    # Exact canonical display name gives a small corroborating bonus.
    if left["name"] and left["name"] == right["name"]:
        score = min(1.0, score + 0.02)
        rationale.append("EXACT_CHANNEL_NAME")

    return score, ";".join(rationale)


def candidate_match_task(item):
    image_channel, candidate = item
    score, rationale = score_channel_match(image_channel, candidate)
    return {
        "image_url": image_channel["url"],
        "candidate_url": candidate["url"],
        "candidate_name": candidate.get("name", ""),
        "candidate_source_index": candidate.get("source_index", ""),
        "candidate_source_url": candidate.get("source_url", ""),
        "score": score,
        "rationale": rationale,
        "candidate": candidate,
    }


def find_recovery_candidates(image_channels, all_channels, validated_by_url):
    jobs = []
    image_urls = {item["url"] for item in image_channels}
    for image_channel in image_channels:
        for candidate in all_channels:
            if candidate["url"] == image_channel["url"]:
                continue
            if candidate["url"] in image_urls:
                continue
            # Do not let unvalidated or image-only records compete with
            # confirmed video candidates during identity matching.
            validation = validated_by_url.get(candidate["url"])
            if validation is None or not is_verified_video_result(validation):
                continue
            jobs.append((image_channel, candidate))

    log.info(
        "STREAM RECOVERY: matching %d image entries against %d source records",
        len(image_channels), len(all_channels),
    )
    scored = run_pool("STREAM_RECOVERY", candidate_match_task, jobs)
    by_image = defaultdict(list)
    for result in scored:
        if result.get("score", 0) > 0:
            by_image[result["image_url"]].append(result)

    selected = {}
    image_by_url = {item["url"]: item for item in image_channels}
    for image_url, matches in by_image.items():
        matches.sort(
            key=lambda item: (
                item["score"],
                item["candidate_source_index"] or 0,
            ),
            reverse=True,
        )
        best = matches[0]
        second_score = matches[1]["score"] if len(matches) > 1 else 0.0
        has_id = bool(identity_fields(image_by_url[image_url])["id"])
        threshold = RECOVERY_MIN_SCORE if has_id else RECOVERY_MIN_SCORE_WITHOUT_ID

        # Multiple URLs carrying the same exact tvg-id are not an identity
        # ambiguity: they are alternate source copies of the same channel.
        exact_id_matches = (
            has_id
            and all(
                identity_fields(item["candidate"])["id"]
                == identity_fields(image_by_url[image_url])["id"]
                for item in matches
            )
        )
        if best["score"] < threshold:
            selected[image_url] = {
                "match_status": "NO_CONFIDENT_MATCH",
                "best": best,
                "matches": matches[:5],
            }
        elif (
            len(matches) > 1
            and (best["score"] - second_score) < RECOVERY_MIN_MARGIN
            and not exact_id_matches
        ):
            selected[image_url] = {
                "match_status": "AMBIGUOUS_MATCH",
                "best": best,
                "matches": matches[:5],
            }
        else:
            selected[image_url] = {
                "match_status": "MATCH_FOUND",
                "best": best,
                "matches": matches[:5],
            }
    for image_channel in image_channels:
        selected.setdefault(image_channel["url"], {
            "match_status": "NO_MATCH",
            "best": None,
            "matches": [],
        })
    return selected


# ============================================================
# STAGE 3 — URL ANALYSIS
# ============================================================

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
    if ".m3u8" in path:
        kind = "HLS"
    elif ".mpd" in path:
        kind = "DASH"
    elif path.endswith((".ts", ".mp4", ".m4v", ".mkv", ".mp3", ".aac", ".flv")):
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
    order = {item["url"]: index for index, item in enumerate(channels)}
    return sorted(results, key=lambda item: order.get(item.get("url"), 999999))


# ============================================================
# HTTP RESOURCE HELPERS
# ============================================================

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
            if not prefix.startswith(b"#EXTM3U"):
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
                "ok": False, "code": code, "url": final_url, "body": b"",
                "is_playlist": False, "truncated": False,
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


# ============================================================
# STAGE 4 — HTTP HEAD
# ============================================================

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


# ============================================================
# HLS INSPECTION
# ============================================================

def inspect_playlist_text(playlist_url, body):
    lines = [line.strip() for line in body.splitlines() if line.strip()]
    if not lines or not lines[0].startswith("#EXTM3U"):
        return {
            "type": "NOT_HLS", "variant": None, "segment": None,
            "map_uri": None, "key_uri": None, "part_uri": None,
            "is_live": None,
        }
    variant = segment = map_uri = key_uri = part_uri = None
    expect_variant = False
    is_endlist = any(line == "#EXT-X-ENDLIST" for line in lines)
    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF"):
            expect_variant = True
            continue
        if line.startswith(("#EXT-X-MAP:", "#EXT-X-KEY:", "#EXT-X-PART:")):
            match = re.search(r'URI="([^"]+)"', line)
            if match:
                value = urljoin(playlist_url, match.group(1))
                if line.startswith("#EXT-X-MAP:"):
                    map_uri = value
                elif line.startswith("#EXT-X-KEY:"):
                    key_uri = value
                elif part_uri is None:
                    part_uri = value
            continue
        if line.startswith("#"):
            continue
        absolute = urljoin(playlist_url, line)
        if expect_variant and variant is None:
            variant = absolute
            expect_variant = False
        elif segment is None:
            segment = absolute
    common = {
        "map_uri": map_uri, "key_uri": key_uri, "part_uri": part_uri,
        "is_live": not is_endlist,
    }
    if variant:
        return {"type": "MASTER", "variant": variant, "segment": None, **common}
    return {
        "type": "MEDIA", "variant": None,
        "segment": segment or part_uri, **common,
    }


# ============================================================
# STAGE 5 — HTTP GET
# ============================================================

def get_check(channel):
    url = channel["url"]
    if channel.get("analysis") != "URL_VALID":
        return {
            "get_status": "GET_SKIPPED", "get_code": "",
            "get_final_url": url, "get_type": "INVALID",
            "get_error": channel.get("analysis_error", ""),
            "hls_variant": "", "first_segment": "",
            "hls_map": "", "hls_key": "", "get_content_type": "",
            "get_sample_bytes": 0, "hls_is_live": "",
        }
    last_error = ""
    for attempt in range(RETRIES + 1):
        try:
            response = fetch_resource(get_session(), url)
            if not response["ok"]:
                last_error = "HTTP_" + str(response["code"])
                if attempt < RETRIES:
                    continue
                return {
                    "get_status": "GET_HTTP_ERROR", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "UNKNOWN",
                    "get_error": last_error, "hls_variant": "",
                    "first_segment": "", "hls_map": "", "hls_key": "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": 0, "hls_is_live": "",
                }

            body = response["body"]
            content_type = response["content_type"].lower()

            # Image detection by actual response, not URL extension alone.
            if content_type.startswith("image/") or has_image_signature(body):
                return {
                    "get_status": "IMAGE_DETECTED", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "IMAGE",
                    "get_error": "STATIC_IMAGE_RESPONSE",
                    "hls_variant": "", "first_segment": "",
                    "hls_map": "", "hls_key": "",
                    "get_content_type": content_type,
                    "get_sample_bytes": len(body), "hls_is_live": "",
                }

            if not response["is_playlist"]:
                return {
                    "get_status": "GET_OK", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "DIRECT_MEDIA",
                    "get_error": "", "hls_variant": "", "first_segment": "",
                    "hls_map": "", "hls_key": "",
                    "get_content_type": content_type,
                    "get_sample_bytes": len(body), "hls_is_live": "",
                }

            if response["truncated"]:
                return {
                    "get_status": "PLAYLIST_TOO_LARGE", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": "HLS",
                    "get_error": "PLAYLIST_SIZE_LIMIT", "hls_variant": "",
                    "first_segment": "", "hls_map": "", "hls_key": "",
                    "get_content_type": content_type,
                    "get_sample_bytes": len(body), "hls_is_live": "",
                }

            text = body.decode("utf-8-sig", errors="replace")
            info = inspect_playlist_text(response["url"], text)
            playlist_url = response["url"]
            if info["type"] == "MASTER":
                variant_response = fetch_resource(get_session(), info["variant"])
                if not variant_response["ok"] or not variant_response["is_playlist"]:
                    return {
                        "get_status": "VARIANT_ERROR",
                        "get_code": variant_response["code"],
                        "get_final_url": response["url"], "get_type": "MASTER",
                        "get_error": "VARIANT_HTTP_OR_FORMAT_ERROR",
                        "hls_variant": info["variant"], "first_segment": "",
                        "hls_map": "", "hls_key": "",
                        "get_content_type": content_type,
                        "get_sample_bytes": len(body), "hls_is_live": "",
                    }
                playlist_url = variant_response["url"]
                info = inspect_playlist_text(
                    playlist_url,
                    variant_response["body"].decode("utf-8-sig", errors="replace"),
                )
            if not info["segment"]:
                return {
                    "get_status": "NO_SEGMENTS", "get_code": response["code"],
                    "get_final_url": response["url"], "get_type": info["type"],
                    "get_error": "NO_MEDIA_SEGMENT",
                    "hls_variant": info["variant"] or "",
                    "first_segment": "", "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",
                    "get_content_type": content_type,
                    "get_sample_bytes": len(body),
                    "hls_is_live": info.get("is_live"),
                }
            segment_response = fetch_resource(
                get_session(), info["segment"],
                range_header=f"bytes=0-{SEGMENT_RANGE_SIZE - 1}",
            )
            if not segment_response["ok"] or not segment_response["body"]:
                return {
                    "get_status": "SEGMENT_ERROR",
                    "get_code": segment_response["code"],
                    "get_final_url": response["url"], "get_type": info["type"],
                    "get_error": "SEGMENT_HTTP_OR_EMPTY_ERROR",
                    "hls_variant": info["variant"] or "",
                    "first_segment": info["segment"],
                    "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",
                    "get_content_type": content_type,
                    "get_sample_bytes": len(body),
                    "hls_is_live": info.get("is_live"),
                }
            return {
                "get_status": "GET_OK", "get_code": response["code"],
                "get_final_url": response["url"], "get_type": info["type"],
                "get_error": "", "hls_variant": info["variant"] or "",
                "first_segment": info["segment"],
                "hls_map": info["map_uri"] or "",
                "hls_key": info["key_uri"] or "",
                "get_content_type": content_type,
                "get_sample_bytes": len(body),
                "hls_is_live": info.get("is_live"),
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
        "get_content_type": "", "get_sample_bytes": 0,
        "hls_is_live": "",
    }


def run_get_stage(channels):
    log.info("STAGE 5: HTTP GET")
    results = run_pool("HTTP_GET", get_check, channels)
    return {item["url"]: result for item, result in zip(channels, results)}


# ============================================================
# STAGE 6 — FFPROBE
# ============================================================

def ffprobe_check(channel, ffprobe_path, target_url=None):
    url = target_url or channel["url"]
    headers = f"User-Agent: {GET_USER_AGENT}\r\n"
    command = [
        ffprobe_path, "-v", "error", "-rw_timeout", "15000000",
        "-headers", headers, "-analyzeduration", FFPROBE_ANALYZE_DURATION,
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
        if result.returncode != 0:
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
        if not streams:
            status = "NO_STREAMS"
        else:
            # General validation permits legitimate audio-only radio streams.
            # Stream recovery independently requires at least one video stream.
            status = "FFPROBE_OK"
        codecs = sorted({s.get("codec_name", "") for s in streams if s.get("codec_name")})
        resolutions = sorted({
            f'{s.get("width")}x{s.get("height")}'
            for s in video if s.get("width") and s.get("height")
        })
        return {
            "ffprobe_status": status,
            "ffprobe_error": "" if status == "FFPROBE_OK" else status,
            "ffprobe_streams": len(streams),
            "ffprobe_video_streams": len(video),
            "ffprobe_audio_streams": len(audio),
            "ffprobe_format": fmt.get("format_name", ""),
            "ffprobe_codecs": ",".join(codecs),
            "ffprobe_resolution": ",".join(resolutions),
        }
    except subprocess.TimeoutExpired:
        return {
            "ffprobe_status": "FFPROBE_TIMEOUT", "ffprobe_error": "TIMEOUT",
            "ffprobe_streams": 0, "ffprobe_video_streams": 0,
            "ffprobe_audio_streams": 0, "ffprobe_format": "",
            "ffprobe_codecs": "", "ffprobe_resolution": "",
        }
    except Exception as exc:
        return {
            "ffprobe_status": "FFPROBE_ERROR", "ffprobe_error": str(exc),
            "ffprobe_streams": 0, "ffprobe_video_streams": 0,
            "ffprobe_audio_streams": 0, "ffprobe_format": "",
            "ffprobe_codecs": "", "ffprobe_resolution": "",
        }


def run_ffprobe_task(item):
    channel, ffprobe_path, target_url = item
    return ffprobe_check(channel, ffprobe_path, target_url)


def run_ffprobe_stage(channels, get_results, ffprobe_path):
    log.info("STAGE 6: FFPROBE")
    tasks = []
    for channel in channels:
        get_result = get_results.get(channel["url"], {})
        target_url = get_result.get("get_final_url") or channel["url"]
        tasks.append((channel, ffprobe_path, target_url))
    results = run_pool("FFPROBE", run_ffprobe_task, tasks)
    return {channel["url"]: result for channel, result in zip(channels, results)}


# ============================================================
# STAGE 7 — REAL PLAYBACK DECODE
# ============================================================

def playback_test(channel, ffmpeg_path, target_url=None):
    url = target_url or channel["url"]
    headers = f"User-Agent: {GET_USER_AGENT}\r\n"
    command = [
        ffmpeg_path, "-nostdin", "-hide_banner", "-v", "error",
        "-headers", headers, "-i", url,
        "-t", str(PLAYBACK_TEST_SECONDS),
        "-map", "0:v:0?", "-map", "0:a:0?",
        "-f", "null", "-",
    ]
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=PLAYBACK_TIMEOUT
        )
        if result.returncode == 0:
            return {
                "playback_status": "PLAYBACK_OK",
                "playback_error": "", "playback_target": url,
            }
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": result.stderr.strip()[-1500:] or "FFMPEG_DECODE_FAILED",
            "playback_target": url,
        }
    except subprocess.TimeoutExpired:
        return {
            "playback_status": "PLAYBACK_TIMEOUT",
            "playback_error": "PLAYBACK_TIMEOUT", "playback_target": url,
        }
    except Exception as exc:
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": str(exc), "playback_target": url,
        }


def playback_task(item):
    channel, ffmpeg_path, target_url = item
    return playback_test(channel, ffmpeg_path, target_url)


def run_playback_stage(channels, get_results, ffmpeg_path):
    log.info("STAGE 7: PLAYBACK TEST")
    tasks = []
    for channel in channels:
        get_result = get_results.get(channel["url"], {})
        target_url = get_result.get("get_final_url") or channel["url"]
        tasks.append((channel, ffmpeg_path, target_url))
    results = run_pool("FFPROBE", playback_task, tasks)
    return {channel["url"]: result for channel, result in zip(channels, results)}


# ============================================================
# STAGE 8 — STABILITY
# ============================================================

def stability_task(item):
    channel, ffprobe_path, ffmpeg_path, get_result = item
    time.sleep(STABILITY_INTERVAL)
    target_url = get_result.get("get_final_url") or channel["url"]
    try:
        response = fetch_resource(get_session(), target_url)
        if not response["ok"]:
            return {
                "stability_status": "STABILITY_FAILED",
                "stability_http_code": response["code"],
                "stability_error": "SECOND_HTTP_CHECK_FAILED",
            }
        if response["content_type"].lower().startswith("image/") or has_image_signature(response["body"]):
            return {
                "stability_status": "UNSTABLE",
                "stability_http_code": response["code"],
                "stability_error": "IMAGE_RESPONSE_ON_REPEAT_CHECK",
            }
        probe = ffprobe_check(channel, ffprobe_path, target_url)
        if probe["ffprobe_status"] != "FFPROBE_OK":
            return {
                "stability_status": "STABILITY_UNKNOWN",
                "stability_http_code": response["code"],
                "stability_error": probe["ffprobe_status"],
            }
        playback = playback_test(channel, ffmpeg_path, target_url)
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
            "stability_http_code": "", "stability_error": str(exc),
        }


def run_stability_stage(channels, get_results, ffprobe_path, ffmpeg_path):
    if not STABILITY_CHECK_ENABLED or STABILITY_PASSES < 2:
        return {
            channel["url"]: {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "", "stability_error": "",
            }
            for channel in channels
        }
    log.info("STAGE 8: STABILITY CHECK")
    tasks = []
    for channel in channels:
        tasks.append((
            channel, ffprobe_path, ffmpeg_path,
            get_results.get(channel["url"], {}),
        ))
    results = run_pool("FFPROBE", stability_task, tasks)
    return {channel["url"]: result for channel, result in zip(channels, results)}


# ============================================================
# CLASSIFICATION AND MERGE
# ============================================================

def classify_channel(item):
    get_status = item.get("get_status", "")
    probe_status = item.get("ffprobe_status", "")
    playback_status = item.get("playback_status", "")
    stability_status = item.get("stability_status", "")
    get_code = item.get("get_code")

    if get_status == "IMAGE_DETECTED":
        item["status"] = "UNKNOWN"
        item["result"] = "STATIC_IMAGE_OR_NO_VIDEO_STREAM"
        return item

    if (
        get_status == "GET_OK"
        and probe_status == "FFPROBE_OK"
        and item.get("ffprobe_video_streams", 0) > 0
        and playback_status == "PLAYBACK_OK"
        and stability_status in ("STABLE", "NOT_CHECKED")
    ):
        item["status"] = "LIVE"
        item["result"] = "HTTP_OK + VIDEO_FFPROBE_OK + PLAYBACK_OK + STABLE"
        return item

    if (
        get_status == "GET_OK"
        and probe_status == "FFPROBE_OK"
        and item.get("ffprobe_video_streams", 0) > 0
        and playback_status == "PLAYBACK_OK"
        and stability_status == "STABILITY_UNKNOWN"
    ):
        item["status"] = "DEGRADED"
        item["result"] = "VIDEO_ACCESSIBLE_BUT_STABILITY_INCOMPLETE"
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


def merge_results(
    channels, head_results, get_results, ffprobe_results,
    playback_results, stability_results,
):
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
        merged.append(classify_channel(item))
    return merged


# ============================================================
# SMART STREAM RECOVERY — VERIFIED CROSS-SOURCE REPLACEMENT
# ============================================================

def is_verified_video_result(result):
    return (
        result.get("status") in ("LIVE", "DEGRADED")
        and result.get("get_status") == "GET_OK"
        and result.get("ffprobe_status") == "FFPROBE_OK"
        and int(result.get("ffprobe_video_streams") or 0) > 0
        and result.get("playback_status") == "PLAYBACK_OK"
    )


def recovery_audit_write(event):
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    with RECOVERY_AUDIT.open("a", encoding="utf-8") as file:
        file.write(f"[{timestamp}] {event}\n")


def perform_stream_recovery(
    image_channels, all_source_channels, match_results,
    validated_by_url, image_detection_results,
):
    recovered = []
    unresolved = []
    report_rows = []

    for image_channel in image_channels:
        image_url = image_channel["url"]
        detection = image_detection_results.get(image_url, {})
        match = match_results.get(image_url, {})
        match_status = match.get("match_status", "NO_MATCH")
        best = match.get("best")
        reason = match_status
        replacement_url = ""
        candidate_result = None

        if best:
            candidate_url = best["candidate_url"]
            candidate_result = validated_by_url.get(candidate_url)
            if candidate_result and is_verified_video_result(candidate_result):
                reason = "VERIFIED_VIDEO_CANDIDATE"
                replacement_url = candidate_url
            else:
                reason = "CANDIDATE_NOT_VERIFIED_AS_VIDEO"

        row = {
            "channel_name": image_channel.get("name", ""),
            "tvg_id": channel_attributes(image_channel).get("tvg-id", ""),
            "image_url": image_url,
            "image_detection_method": detection.get("image_detection_method", ""),
            "image_reason": detection.get("image_reason", ""),
            "match_status": match_status,
            "match_score": best.get("score", "") if best else "",
            "match_rationale": best.get("rationale", "") if best else "",
            "candidate_name": best.get("candidate_name", "") if best else "",
            "candidate_url": best.get("candidate_url", "") if best else "",
            "candidate_source_index": best.get("candidate_source_index", "") if best else "",
            "replacement_url": replacement_url,
            "recovery_status": "RECOVERED" if replacement_url else "UNRESOLVED",
            "recovery_reason": reason,
        }
        report_rows.append(row)

        if replacement_url:
            # Copy the verified candidate's validation evidence but preserve
            # the image-entry metadata and its exact EXTINF/logo line.
            recovered_item = dict(candidate_result)
            recovered_item["name"] = image_channel.get("name", candidate_result.get("name", ""))
            recovered_item["extinf"] = image_channel["extinf"]
            recovered_item["metadata"] = list(image_channel.get("metadata", []))
            recovered_item["attributes"] = dict(channel_attributes(image_channel))
            recovered_item["original_url"] = image_url
            recovered_item["url"] = replacement_url
            recovered_item["url_rewritten"] = False
            recovered_item["source_index"] = image_channel.get("source_index")
            recovered_item["source_url"] = image_channel.get("source_url")
            recovered_item["recovery_status"] = "RECOVERED"
            recovered_item["recovery_original_url"] = image_url
            recovered_item["recovery_candidate_url"] = replacement_url
            recovered_item["recovery_candidate_source"] = (
                best.get("candidate_source_url", "") if best else ""
            )
            recovered_item["recovery_match_score"] = best.get("score", 0.0)
            recovered_item["recovery_match_rationale"] = best.get("rationale", "")
            # Only the URL is changed. EXTINF, tvg-logo and metadata remain.
            recovered.append(recovered_item)
            recovery_audit_write(
                f"URL_REPLACED channel={image_channel.get('name')} "
                f"old={image_url} new={replacement_url} "
                f"score={best.get('score', 0):.3f} "
                f"reason={best.get('rationale', '')}"
            )
        else:
            unresolved.append(image_channel)
            recovery_audit_write(
                f"RECOVERY_FAILED channel={image_channel.get('name')} "
                f"url={image_url} reason={reason}"
            )

    return recovered, unresolved, report_rows


# ============================================================
# OUTPUT PLAYLISTS — PRESERVE EXTINF AND LOGOS
# ============================================================

def write_playlist(path, channels):
    with path.open("w", encoding="utf-8", newline="\n") as file:
        file.write("#EXTM3U\n")
        for channel in channels:
            file.write(channel["extinf"] + "\n")
            for metadata in channel.get("metadata", []):
                file.write(metadata + "\n")
            file.write(channel["url"] + "\n")


# ============================================================
# CSV REPORTS
# ============================================================

REPORT_FIELDS = [
    "name", "original_url", "url", "url_rewritten", "rewrite_note",
    "source_index", "source_url", "kind", "analysis", "analysis_error",
    "head_status", "head_code", "head_final_url", "head_error",
    "get_status", "get_code", "get_final_url", "get_type", "get_error",
    "get_content_type", "get_sample_bytes", "hls_variant", "first_segment",
    "hls_map", "hls_key", "hls_is_live",
    "ffprobe_status", "ffprobe_streams", "ffprobe_video_streams",
    "ffprobe_audio_streams", "ffprobe_format", "ffprobe_codecs",
    "ffprobe_resolution", "ffprobe_error",
    "playback_status", "playback_error", "playback_target",
    "stability_status", "stability_http_code", "stability_error",
    "recovery_status", "recovery_original_url", "recovery_candidate_url",
    "recovery_candidate_source", "recovery_match_score",
    "recovery_match_rationale", "status", "result",
]


def write_report(results):
    with REPORT_FILE.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=REPORT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(results)


def write_sources_report(source_stats):
    with SOURCES_REPORT.open("w", encoding="utf-8-sig", newline="") as file:
        fields = ["index", "source", "status", "channels", "error"]
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(source_stats)


def write_image_detection_report(image_channels, detection_results):
    fields = [
        "channel_name", "image_url", "image_detected",
        "image_detection_method", "image_content_type",
        "image_reason", "image_probe_code",
    ]
    with IMAGE_DETECTION_REPORT.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        for channel in image_channels:
            result = detection_results.get(channel["url"], {})
            writer.writerow({
                "channel_name": channel.get("name", ""),
                "image_url": channel["url"],
                **result,
            })


def write_recovery_report(rows):
    if not rows:
        fields = [
            "channel_name", "tvg_id", "image_url", "image_detection_method",
            "image_reason", "match_status", "match_score", "match_rationale",
            "candidate_name", "candidate_url", "candidate_source_index",
            "replacement_url", "recovery_status", "recovery_reason",
        ]
    else:
        fields = list(rows[0].keys())
    with STREAM_RECOVERY_REPORT.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


# ============================================================
# TITAN REPORT AND SUMMARY
# ============================================================

def status_counts(results):
    statuses = ("LIVE", "DEGRADED", "UNSTABLE", "DEAD", "UNKNOWN")
    return {
        status: sum(1 for item in results if item.get("status") == status)
        for status in statuses
    }


def write_titan_report(
    results, source_stats, elapsed, ffmpeg_path, ffprobe_path,
    pool_snapshot, image_count, recovered_count, unresolved_count,
):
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
        f"Unique final records: {len(results)}",
        "",
        "CHANNEL STATUS",
        "-" * 78,
        f"LIVE:      {counts['LIVE']}",
        f"DEGRADED:  {counts['DEGRADED']}",
        f"UNSTABLE:  {counts['UNSTABLE']}",
        f"DEAD:      {counts['DEAD']}",
        f"UNKNOWN:   {counts['UNKNOWN']}",
        "",
        "SMART STREAM RECOVERY",
        "-" * 78,
        f"Image entries detected: {image_count}",
        f"Streams recovered: {recovered_count}",
        f"Unresolved image entries: {unresolved_count}",
        f"Recovery report: {STREAM_RECOVERY_REPORT}",
        f"Recovery audit: {RECOVERY_AUDIT}",
        "",
        "VALIDATION COUNTS",
        "-" * 78,
        f"HTTP GET successful: {sum(1 for x in results if x.get('get_status') == 'GET_OK')}",
        f"HTTP HEAD successful: {sum(1 for x in results if x.get('head_status') == 'HEAD_OK')}",
        f"FFprobe successful: {sum(1 for x in results if x.get('ffprobe_status') == 'FFPROBE_OK')}",
        f"Video streams detected: {sum(1 for x in results if int(x.get('ffprobe_video_streams') or 0) > 0)}",
        f"Playback successful: {sum(1 for x in results if x.get('playback_status') == 'PLAYBACK_OK')}",
        f"Stable on repeat: {sum(1 for x in results if x.get('stability_status') == 'STABLE')}",
        "",
        "WORKER POOLS",
        "-" * 78,
    ]
    for name, stats in pool_snapshot.items():
        if name == "_RESOURCE_MANAGER":
            lines.append(
                "RESOURCE MANAGER: "
                f"base={stats['base_workers']} "
                f"reserve_active={stats['reserve_active']} "
                f"reserve_peak={stats['reserve_peak']} "
                f"reserve_activations={stats['reserve_activations']} "
                f"total={stats['total_workers']}/{stats['max_workers']} "
                f"backlog={stats['queue_backlog']}"
            )
            continue
        lines.append(
            f"{name}: base={stats['base']} active={stats['active']} "
            f"queued={stats['queued']} allocation={stats['allocation']} "
            f"borrowed={stats['borrowed']} borrowed_peak={stats['borrowed_peak']} "
            f"completed={stats['completed']} failed={stats['failed']}"
        )
    lines.extend([
        "",
        "MEDIA BINARIES",
        "-" * 78,
        f"FFmpeg: {ffmpeg_path}",
        f"FFprobe: {ffprobe_path}",
        "",
        "OUTPUT FILES",
        "-" * 78,
        f"FINAL PLAYLIST: {FINAL_PLAYLIST}",
        f"LIVE: {LIVE_FILE}",
        f"DEGRADED: {DEGRADED_FILE}",
        f"UNSTABLE: {UNSTABLE_FILE}",
        f"DEAD: {DEAD_FILE}",
        f"UNKNOWN: {UNKNOWN_FILE}",
        f"CSV report: {REPORT_FILE}",
        f"Sources report: {SOURCES_REPORT}",
        f"Image detection: {IMAGE_DETECTION_REPORT}",
        f"Recovery report: {STREAM_RECOVERY_REPORT}",
        f"Recovered streams: {RECOVERED_STREAMS}",
        f"Unresolved images: {UNRESOLVED_IMAGE_ENTRIES}",
        f"Recovery audit: {RECOVERY_AUDIT}",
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
            f"SOURCE INDEX: {item.get('source_index', '')}",
            f"ANALYSIS: {item.get('analysis', '')}",
            f"GET: {item.get('get_status', '')} / {item.get('get_code', '')}",
            f"FFPROBE: {item.get('ffprobe_status', '')}",
            f"VIDEO STREAMS: {item.get('ffprobe_video_streams', '')}",
            f"CODECS: {item.get('ffprobe_codecs', '')}",
            f"RESOLUTION: {item.get('ffprobe_resolution', '')}",
            f"PLAYBACK: {item.get('playback_status', '')}",
            f"STABILITY: {item.get('stability_status', '')}",
            f"RECOVERY: {item.get('recovery_status', '')}",
            f"RESULT: {item.get('result', '')}",
        ])
    TITAN_REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return lines


def write_summary(results, source_stats, elapsed, ffprobe_path, ffmpeg_path,
                  image_count, recovered_count, unresolved_count, pool_snapshot):
    counts = status_counts(results)
    source_ok = sum(1 for item in source_stats if item["status"] == "PARSED")
    resource = pool_snapshot.get("_RESOURCE_MANAGER", {})
    lines = [
        f"M3U VALIDATOR {VERSION}",
        "=" * 70,
        f"Sources configured: {len(SOURCES)}",
        f"Sources parsed: {source_ok}",
        f"Sources failed: {len(source_stats) - source_ok}",
        f"Final records: {len(results)}",
        "",
        f"LIVE: {counts['LIVE']}",
        f"DEGRADED: {counts['DEGRADED']}",
        f"UNSTABLE: {counts['UNSTABLE']}",
        f"DEAD: {counts['DEAD']}",
        f"UNKNOWN: {counts['UNKNOWN']}",
        "",
        f"IMAGE_DETECTED: {image_count}",
        f"STREAM_RECOVERED: {recovered_count}",
        f"RECOVERY_UNRESOLVED: {unresolved_count}",
        "",
        f"Workers base: {resource.get('base_workers', BASE_WORKER_BUDGET)}",
        f"Workers reserve active: {resource.get('reserve_active', 0)}",
        f"Workers total/max: {resource.get('total_workers', BASE_WORKER_BUDGET)}/{MAX_WORKERS}",
        f"Queue backlog at report: {resource.get('queue_backlog', 0)}",
        "",
        f"Elapsed: {elapsed:.2f} seconds",
        f"FFmpeg: {ffmpeg_path}",
        f"FFprobe: {ffprobe_path}",
        f"Final playlist: {FINAL_PLAYLIST}",
        f"Titan report: {TITAN_REPORT}",
    ]
    SUMMARY_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return lines


# ============================================================
# MAIN PIPELINE
# ============================================================

def main():
    global POOL_MANAGER
    started = time.time()

    log.info("=" * 78)
    log.info("M3U MULTI-SOURCE VALIDATOR %s", VERSION)
    log.info("Sources configured: %d", len(SOURCES))
    log.info("Pool configuration: %s", POOL_CONFIG)
    log.info(
        "Worker capacity: base=%d reserve=%d maximum=%d",
        BASE_WORKER_BUDGET, RESERVE_WORKERS, MAX_WORKERS,
    )
    log.info("=" * 78)

    POOL_MANAGER = DynamicPoolManager(POOL_CONFIG)

    try:
        ffmpeg_path, ffprobe_path = ensure_media_binaries()

        downloaded = download_all_sources()
        parsed = parse_all_sources(downloaded)

        channels, source_stats, all_source_channels = collect_channels(parsed)
        log.info(
            "Parsed source records: %d; unique URLs: %d",
            len(all_source_channels), len(channels),
        )
        if not channels:
            raise RuntimeError("No channels collected from sources")

        # Detect image URLs and actual image HTTP responses before media probing.
        image_detection_results = run_image_detection(channels)
        image_channels = []
        media_channels = []
        for channel in channels:
            detection = image_detection_results.get(channel["url"], {})
            if detection.get("image_detected"):
                image_channels.append(channel)
            else:
                media_channels.append(channel)

        log.info(
            "[IMAGE DETECTION] images=%d media_candidates=%d",
            len(image_channels), len(media_channels),
        )

        # Only non-image URLs enter the regular video validation pipeline.
        analyzed = analyze_all(media_channels)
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
                }
                for item in analyzed
            }

        stability_results = run_stability_stage(
            analyzed, get_results, ffprobe_path, ffmpeg_path
        )

        validated_results = merge_results(
            analyzed, head_results, get_results, ffprobe_results,
            playback_results, stability_results,
        )
        validated_by_url = {item["url"]: item for item in validated_results}

        # Search across every parsed source record, including duplicate URLs.
        match_results = find_recovery_candidates(
            image_channels, all_source_channels, validated_by_url
        )

        recovered, unresolved, recovery_rows = perform_stream_recovery(
            image_channels, all_source_channels, match_results,
            validated_by_url, image_detection_results,
        )

        # Keep ordinary non-image records, and add only verified replacements.
        final_records = list(validated_results) + recovered

        # URL deduplication after recovery prevents duplicate output entries.
        final_unique = []
        final_seen = set()
        for item in final_records:
            key = item["url"].lower()
            if key in final_seen:
                continue
            final_seen.add(key)
            final_unique.append(item)

        # Preserve source order as far as possible.
        source_order = {}
        for index, channel in enumerate(channels):
            source_order.setdefault(channel["url"], index)
        final_unique.sort(
            key=lambda item: source_order.get(
                item.get("recovery_original_url", item["url"]), 10**9
            )
        )

        # The recovered entry uses the image channel's EXTINF line and metadata.
        live = [item for item in final_unique if item.get("status") == "LIVE"]
        degraded = [item for item in final_unique if item.get("status") == "DEGRADED"]
        unstable = [item for item in final_unique if item.get("status") == "UNSTABLE"]
        dead = [item for item in final_unique if item.get("status") == "DEAD"]
        unknown = [item for item in final_unique if item.get("status") == "UNKNOWN"]

        # FINAL_PLAYLIST contains only confirmed LIVE video channels.
        write_playlist(FINAL_PLAYLIST, live)
        write_playlist(LIVE_FILE, live)
        write_playlist(DEGRADED_FILE, degraded)
        write_playlist(UNSTABLE_FILE, unstable)
        write_playlist(DEAD_FILE, dead)
        write_playlist(UNKNOWN_FILE, unknown)
        write_playlist(RECOVERED_STREAMS, recovered)
        write_playlist(UNRESOLVED_IMAGE_ENTRIES, unresolved)

        write_report(final_unique)
        write_sources_report(source_stats)
        write_image_detection_report(image_channels, image_detection_results)
        write_recovery_report(recovery_rows)

        pool_snapshot = POOL_MANAGER.snapshot()
        elapsed = time.time() - started

        summary = write_summary(
            final_unique, source_stats, elapsed, ffprobe_path, ffmpeg_path,
            len(image_channels), len(recovered), len(unresolved), pool_snapshot,
        )
        write_titan_report(
            final_unique, source_stats, elapsed, ffmpeg_path, ffprobe_path,
            pool_snapshot, len(image_channels), len(recovered), len(unresolved),
        )

        log.info("=" * 78)
        for line in summary:
            log.info("%s", line)
        log.info("-" * 78)
        log.info("FINAL PLAYLIST LIVE VIDEO CHANNELS: %d", len(live))
        log.info("RECOVERED STREAMS: %d", len(recovered))
        log.info("UNRESOLVED IMAGE ENTRIES: %d", len(unresolved))
        log.info("TITAN REPORT: %s", TITAN_REPORT)
        log.info("ALL STAGES FINISHED")
        log.info("=" * 78)

    finally:
        POOL_MANAGER.shutdown(wait=True)


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.warning("Interrupted by user")
        sys.exit(130)
    except Exception:
        log.exception("FATAL ERROR")
        sys.exit(1)
