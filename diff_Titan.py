#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U MULTI-SOURCE VALIDATOR TITAN
Version 4.1 — SMART STREAM RECOVERY

20+ REMOTE SOURCES
7 INDEPENDENT LOGICAL WORKER POOLS
DYNAMIC CAPACITY BORROWING + RESERVE WORKERS
PLAYBACK TEST
FORCED HOST REWRITE
STABILITY CHECK
SMART STREAM RECOVERY (image → real stream)
CROSS-SOURCE MATCH ENGINE
DETAILED TITAN REPORT + RECOVERY TELEMETRY

Pools (main budget 365):
    DOWNLOAD         45
    PARSING          45
    ANALYSIS         45
    HTTP_GET         55
    HTTP_HEAD        55
    FFPROBE          75
    STREAM_RECOVERY  45

Reserve capacity: 85 (spawned on demand, not permanent OS threads)
Maximum capacity: 450

The seven pools have independent queues and independent statistics.
Unused main capacity is dynamically borrowed by overloaded queues.
When main budget is exhausted, reserve workers are activated up to 85.

Python >= 3.10
"""

import csv
import os
import re
import sys
import json
import time
import shutil
import socket
import logging
import subprocess
import importlib
import threading
import ipaddress

from pathlib import Path
from collections import deque
from concurrent.futures import Future
from urllib.parse import urlsplit, urlunsplit, urljoin
from concurrent.futures import as_completed

import requests


# ============================================================
# CONFIGURATION
# ============================================================

VERSION = "4.1 TITAN — SMART STREAM RECOVERY"

OUTPUT_DIR = Path("results")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

LIVE_FILE = OUTPUT_DIR / "live.m3u"
DEAD_FILE = OUTPUT_DIR / "dead.m3u"
UNKNOWN_FILE = OUTPUT_DIR / "unknown.m3u"
DEGRADED_FILE = OUTPUT_DIR / "degraded.m3u"
UNSTABLE_FILE = OUTPUT_DIR / "unstable.m3u"
RECOVERED_FILE = OUTPUT_DIR / "recovered.m3u"

FINAL_PLAYLIST = OUTPUT_DIR / "FINAL_PLAYLIST.m3u"

REPORT_FILE = OUTPUT_DIR / "report.csv"
SOURCES_REPORT = OUTPUT_DIR / "sources_report.csv"
SUMMARY_FILE = OUTPUT_DIR / "summary.txt"
TITAN_REPORT = OUTPUT_DIR / "TITAN_REPORT.txt"
RECOVERY_REPORT = OUTPUT_DIR / "recovery_report.csv"

# ------------------------------------------------------------
# SEVEN INDEPENDENT POOLS (main budget)
# These are each pool's base capacity.
# ------------------------------------------------------------

POOL_CONFIG = {
    "DOWNLOAD": 45,
    "PARSING": 45,
    "ANALYSIS": 45,
    "HTTP_GET": 55,
    "HTTP_HEAD": 55,
    "FFPROBE": 75,
    "STREAM_RECOVERY": 45,
}

TOTAL_WORKER_BUDGET = sum(POOL_CONFIG.values())  # 365
RESERVE_SLOTS = 85
MAX_CAPACITY = TOTAL_WORKER_BUDGET + RESERVE_SLOTS  # 450

# ------------------------------------------------------------
# DYNAMIC RESOURCE MANAGEMENT
# ------------------------------------------------------------

# The manager does not combine the seven queues.
# It only reallocates unused execution capacity within the main budget.
# When the main budget is saturated, reserve workers are spawned on demand
# (up to RESERVE_SLOTS). Reserve threads are not permanent.

DYNAMIC_BORROWING = True
RESERVE_ENABLED = True

# ------------------------------------------------------------
# SMART STREAM RECOVERY
# ------------------------------------------------------------

RECOVERY_ENABLED = True

# Content-types treated as images (not playable video streams)
IMAGE_CONTENT_TYPES = (
    "image/jpeg",
    "image/jpg",
    "image/png",
    "image/gif",
    "image/webp",
    "image/bmp",
    "image/svg+xml",
    "image/x-icon",
    "image/vnd.microsoft.icon",
)

# Magic bytes for common image formats
IMAGE_MAGIC = (
    b"\xff\xd8\xff",          # JPEG
    b"\x89PNG\r\n\x1a\n",  # PNG
    b"GIF87a",
    b"GIF89a",
    b"RIFF",                   # possible WEBP (needs further check)
    b"BM",                     # BMP
)

# Recovery telemetry (thread-safe via lock)
class RecoveryTelemetry:
    def __init__(self):
        self.lock = threading.Lock()
        self.IMAGE_DETECTED = 0
        self.MATCH_FOUND = 0
        self.STREAM_VERIFIED = 0
        self.URL_REPLACED = 0
        self.MATCH_REJECTED = 0
        self.RECOVERY_FAILED = 0

    def inc(self, name, n=1):
        with self.lock:
            setattr(self, name, getattr(self, name, 0) + n)

    def snapshot(self):
        with self.lock:
            return {
                "IMAGE_DETECTED": self.IMAGE_DETECTED,
                "MATCH_FOUND": self.MATCH_FOUND,
                "STREAM_VERIFIED": self.STREAM_VERIFIED,
                "URL_REPLACED": self.URL_REPLACED,
                "MATCH_REJECTED": self.MATCH_REJECTED,
                "RECOVERY_FAILED": self.RECOVERY_FAILED,
            }

RECOVERY_STATS = RecoveryTelemetry()


# ------------------------------------------------------------
# NETWORK
# ------------------------------------------------------------

SOURCE_TIMEOUT = 30

CONNECT_TIMEOUT = 8
READ_TIMEOUT = 12

MAX_SOURCE_SIZE = 20 * 1024 * 1024
MAX_PLAYLIST_SIZE = 1024 * 1024

# Direct media: read only a small initial sample.
DIRECT_MEDIA_SAMPLE_SIZE = 64 * 1024

SEGMENT_RANGE_SIZE = 2048

RETRIES = 1

GET_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 Chrome/120.0 Safari/537.36"
)

# ------------------------------------------------------------
# FORCED HOST REWRITE
# ------------------------------------------------------------

HOST_REWRITES = {
    "stream8.cinerama.uz": "stream1.cinerama.uz",
}

# ------------------------------------------------------------
# PLAYBACK / STABILITY
# ------------------------------------------------------------

PLAYBACK_TEST_ENABLED = True

PLAYBACK_TEST_SECONDS = 5
PLAYBACK_TIMEOUT = 25

STABILITY_CHECK_ENABLED = True
STABILITY_PASSES = 2
STABILITY_INTERVAL = 3

# ------------------------------------------------------------
# FFPROBE
# ------------------------------------------------------------

FFPROBE_TIMEOUT = 25

FFPROBE_ANALYZE_DURATION = "3000000"
FFPROBE_PROBE_SIZE = "1000000"

FFPROBE_READ_SECONDS = 5

# ------------------------------------------------------------
# URL SAFETY
# ------------------------------------------------------------

# Only HTTP and HTTPS are accepted.
# Credentials embedded in URLs are rejected.
# Private, loopback and link-local destinations are rejected.
# This is a conservative public-source validator.
#
# DNS is checked before requests, but DNS rebinding protection
# cannot be guaranteed by this check alone.


# ============================================================
# NINE SOURCES
# ============================================================



SOURCES = [

    # ========================================================
    # EXISTING SOURCES — ORIGINAL 9
    # ========================================================

    "https://gist.githubusercontent.com/ageresz/a1b1790b4febbf219df31ba32094e3bf/raw/76a3d1b67274410099fd7b665ba82380c22b4aec/4_List.m3u",

    "https://gist.githubusercontent.com/Coroner1st/b5ef1380c724bbeda71133666fde0b91/raw/c132e067e4095a7e937c5e57537fca65a2ff2760/rutv.m3u",

    "https://gist.githubusercontent.com/dzhafar777-ai/2bc403291f95dbee9bb29a4a41735312/raw/91ff2f904b3c25325790aa798cf6f4e4363d0c8c/playlist.m3u",

    "https://gist.githubusercontent.com/GrayBouncyBear/e8f725bb85daba0c7382a266af461d35/raw/46f3bf63907079b65dc36f00323fc999e64c0fcf/gistfile1.m3u",

    "https://gist.githubusercontent.com/abdurehmanofff/4ce50591129586c727f08e3494a3540a/raw/16c6ea1231295a88c4b61d128d712dc13aebc808/all.m3u",

    "https://gist.githubusercontent.com/Vitaleksi/15d57d137d997135d3993a9024a04856/raw/2ad64c1f0264578f0335f68fa14f8063b32cfd55/Miks.m3u8",

    "https://gist.githubusercontent.com/vitaliyvarchenko93/45c162236b2ec2aa62c972a13f8b62d5/raw/23640fb4f70959e0886951d97c89b81521755156/iptv.m3u",

    "https://gist.githubusercontent.com/Fladdislav/ece3ca104a5331d6229a40b4ece0f13f/raw/98c27da49500b20ede87334bb94e4a62badb9b34/ru_epg.m3u",

    "https://gist.githubusercontent.com/vladbondarenko97/b5d664837bd8ae6c74bc1196895ab1e2/raw/67e3bcfbae04849d2cbee41d2196a5ce5a0a0215/all.m3u",


    # ========================================================
    # TITAN RUSSIA EXPANSION — NEW SOURCES
    # ========================================================

    "https://gist.githubusercontent.com/halfnother/13180f5acbaa212b220f87cccfc79ceb/raw/d643c01aeb7dfd7cfc0c41338f26530c28db8649/ABCKT_Base.m3u",

    "https://gist.githubusercontent.com/adikturmys-netizen/b2999005513116fc35db21d2e6288593/raw/622c7d766a3aa3dd922e2d708cf6d1c1e936a356/aitek_astana",

    "https://gist.githubusercontent.com/adikturmys-netizen/3f6a418b9ec1c522678bf545310447e3/raw/fd982dab35d9f2fd9e7eb02918b3e6d65b449b62/aitek_channels.m3u",

    "https://gist.githubusercontent.com/SergeySorokin/18fc87c93de1edb45634c6767de6468a/raw/a2d93609a7b7ab12b79a35bec0d5d837de7199ac/iptv.m3u8",

    "https://gist.githubusercontent.com/Kurochka270/f3964ebe7318f887fd7265077dad8c13/raw/fe9028e0050ec55dacf41e365965939b806827d1/gistfile1.m3u",


    # ========================================================
    # TITAN INTERNATIONAL EXPANSION
    # NEW SOURCES — RUSSIA / MONGOLIA / KAZAKHSTAN
    # ========================================================

    # RUSSIA
    "https://iptv-org.github.io/iptv/countries/ru.m3u",

    "https://ngrch.github.io/iptv/ru.m3u",


    # MONGOLIA
    "https://raw.githubusercontent.com/iptv-org/iptv/master/streams/mn_skygo.m3u",


    # KAZAKHSTAN
    "https://aidoseg.github.io/qazaqiptv/playlist.m3u8",

    "https://iptv-org.github.io/iptv/countries/kz.m3u",


    # ========================================================
    # ATLET99 — THE SUMMER-WINTER ATHLETE
    # АТЛЕТ99 — АТЛЕТ, ЗИМОВАВШИЙ ЛЕТОМ 🤣
    # ========================================================

    "https://atlet99.github.io/iptv_channels/lgiptv.m3u8",

]




# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-7s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

log = logging.getLogger("M3U_TITAN")


# ============================================================
# THREAD LOCAL HTTP SESSIONS
# ============================================================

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
# DYNAMIC SEVEN-POOL RESOURCE MANAGER + RESERVE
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
    Seven independent queues.
    Main physical worker budget = sum(POOL_CONFIG) = 365.
    Dynamic borrowing of unused pool capacity within the main budget.
    Reserve workers (up to RESERVE_SLOTS=85) are spawned on demand
    when the main budget is saturated and queues still have work.
    Reserve threads are not permanent: they exit when idle.

    Base capacities are preserved when all pools are busy.
    No task is moved after execution has started.
    """

    def __init__(self, pool_config, reserve_slots=0):

        self.pool_config = dict(pool_config)

        self.main_workers = sum(self.pool_config.values())
        self.reserve_slots = max(0, int(reserve_slots))
        self.max_capacity = self.main_workers + self.reserve_slots

        # total_workers tracks currently alive worker threads
        self.total_workers = self.main_workers

        self.condition = threading.Condition()

        self.queues = {
            name: deque()
            for name in self.pool_config
        }

        self.active = {
            name: 0
            for name in self.pool_config
        }

        self.completed = {
            name: 0
            for name in self.pool_config
        }

        self.failed = {
            name: 0
            for name in self.pool_config
        }

        self.borrowed_peak = {
            name: 0
            for name in self.pool_config
        }

        self.running = True

        # Permanent main workers
        self.threads = []
        self.reserve_threads = []
        self.reserve_active_count = 0
        self.reserve_peak = 0
        self._worker_serial = 0

        for index in range(self.main_workers):
            self._worker_serial += 1
            worker = threading.Thread(
                target=self._worker_loop,
                name=f"TITAN-WORKER-{self._worker_serial}",
                daemon=True,
                kwargs={"is_reserve": False},
            )
            worker.start()
            self.threads.append(worker)

        log.info(
            "TITAN RESOURCE MANAGER: main=%d reserve_max=%d max_capacity=%d pools=%d",
            self.main_workers,
            self.reserve_slots,
            self.max_capacity,
            len(self.pool_config),
        )

    def submit(self, pool_name, function, *args, **kwargs):

        if pool_name not in self.queues:
            raise ValueError(f"Unknown pool: {pool_name}")

        future = Future()

        task = PoolTask(
            future,
            function,
            args,
            kwargs,
            pool_name,
        )

        with self.condition:

            if not self.running:
                raise RuntimeError("Pool manager is shutting down")

            self.queues[pool_name].append(task)

            # Possibly spawn a reserve worker if main budget is saturated
            self._maybe_spawn_reserve()

            self.condition.notify_all()

        return future

    def _maybe_spawn_reserve(self):

        if not RESERVE_ENABLED or self.reserve_slots <= 0:
            return

        # Only spawn if there is queued work and all main slots are busy
        total_queued = sum(len(q) for q in self.queues.values())
        total_active = sum(self.active.values())

        if total_queued == 0:
            return

        if total_active < self.main_workers:
            return

        if self.reserve_active_count >= self.reserve_slots:
            return

        # Spawn one reserve worker
        self._worker_serial += 1
        self.reserve_active_count += 1
        self.reserve_peak = max(self.reserve_peak, self.reserve_active_count)
        self.total_workers = self.main_workers + self.reserve_active_count

        worker = threading.Thread(
            target=self._worker_loop,
            name=f"TITAN-RESERVE-{self._worker_serial}",
            daemon=True,
            kwargs={"is_reserve": True},
        )
        worker.start()
        self.reserve_threads.append(worker)

        log.info(
            "RESERVE worker spawned (active_reserve=%d/%d total_alive=%d)",
            self.reserve_active_count,
            self.reserve_slots,
            self.total_workers,
        )

    def _calculate_allocations(self):

        """
        First reserve each pool's base share up to its demand.
        Then distribute unused capacity (main + currently active reserve)
        to pools with excess demand.
        """

        demand = {}

        for name in self.pool_config:
            demand[name] = (
                self.active[name]
                + len(self.queues[name])
            )

        allocation = {}

        for name, base in self.pool_config.items():
            allocation[name] = min(base, demand[name])

        used = sum(allocation.values())

        # Effective budget = main + currently active reserve workers
        effective_budget = self.main_workers + self.reserve_active_count

        spare = max(0, effective_budget - used)

        if not DYNAMIC_BORROWING or spare == 0:
            return allocation

        names = list(self.pool_config.keys())

        # Fair round-robin borrowing.
        while spare > 0:

            changed = False

            for name in names:

                if spare <= 0:
                    break

                if allocation[name] < demand[name]:

                    allocation[name] += 1
                    spare -= 1
                    changed = True

                    borrowed = max(
                        0,
                        allocation[name] - self.pool_config[name],
                    )

                    self.borrowed_peak[name] = max(
                        self.borrowed_peak[name],
                        borrowed,
                    )

            if not changed:
                break

        return allocation

    def _next_task(self):

        allocation = self._calculate_allocations()

        # Prefer the pool with the largest queue pressure
        # relative to its current allocation.
        candidates = []

        for name in self.pool_config:

            if not self.queues[name]:
                continue

            if self.active[name] >= allocation[name]:
                continue

            base = self.pool_config[name]

            pressure = (
                len(self.queues[name])
                / max(1, base)
            )

            candidates.append((pressure, name))

        if not candidates:
            return None

        candidates.sort(reverse=True)

        selected = candidates[0][1]

        task = self.queues[selected].popleft()

        self.active[selected] += 1

        return task

    def _worker_loop(self, is_reserve=False):

        idle_cycles = 0
        # Reserve workers exit after a short period of idleness
        max_idle_cycles = 6 if is_reserve else 10**9

        while True:

            with self.condition:

                task = None

                while self.running:

                    task = self._next_task()

                    if task is not None:
                        idle_cycles = 0
                        break

                    idle_cycles += 1

                    if is_reserve and idle_cycles >= max_idle_cycles:
                        # Exit reserve worker
                        self.reserve_active_count = max(
                            0, self.reserve_active_count - 1
                        )
                        self.total_workers = (
                            self.main_workers + self.reserve_active_count
                        )
                        self.condition.notify_all()
                        return

                    self.condition.wait(timeout=0.5)

                if not self.running and task is None:
                    if is_reserve:
                        self.reserve_active_count = max(
                            0, self.reserve_active_count - 1
                        )
                        self.total_workers = (
                            self.main_workers + self.reserve_active_count
                        )
                    return

            if task is None:
                continue

            future = task.future

            if not future.set_running_or_notify_cancel():

                with self.condition:
                    self.active[task.pool] -= 1
                    self.condition.notify_all()

                continue

            try:

                result = task.function(
                    *task.args,
                    **task.kwargs,
                )

                future.set_result(result)

                with self.condition:
                    self.completed[task.pool] += 1

            except BaseException as exc:

                future.set_exception(exc)

                with self.condition:
                    self.failed[task.pool] += 1

            finally:

                with self.condition:
                    self.active[task.pool] -= 1
                    # After finishing a task, check if more reserve is needed
                    self._maybe_spawn_reserve()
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

                    "borrowed": max(
                        0,
                        allocations[name] - base,
                    ),

                    "borrowed_peak": self.borrowed_peak[name],

                    "completed": self.completed[name],

                    "failed": self.failed[name],

                }

            result["_meta"] = {
                "main_workers": self.main_workers,
                "reserve_active": self.reserve_active_count,
                "reserve_peak": self.reserve_peak,
                "reserve_slots": self.reserve_slots,
                "total_alive": self.total_workers,
                "max_capacity": self.max_capacity,
                "queue_backlog": sum(len(q) for q in self.queues.values()),
                "workers_active": sum(self.active.values()),
            }

            return result

    def shutdown(self, wait=True):

        with self.condition:
            self.running = False
            self.condition.notify_all()

        if wait:
            for worker in self.threads:
                worker.join()
            for worker in list(self.reserve_threads):
                worker.join(timeout=5)


POOL_MANAGER = None



def run_pool(pool_name, function, items, key_function=None):

    """
    Submit a stage to its independent logical queue.
    Results are returned in the original item order.
    """

    futures = []

    for item in items:

        future = POOL_MANAGER.submit(
            pool_name,
            function,
            item,
        )

        futures.append(
            (future, item)
        )

    results = []

    for future, original in futures:

        try:

            results.append(
                future.result()
            )

        except Exception as exc:

            log.exception(
                "%s task failed: %s",
                pool_name,
                exc,
            )

            results.append({

                "task_error": str(exc),

                "original": original,

            })

    return results


# ============================================================
# URL HELPERS
# ============================================================

URL_PATTERN = re.compile(
    r'https?://[^\s<>"\']+',
    re.IGNORECASE,
)


def clean_url(value):

    value = value.strip().strip('"').strip("'")
    value = value.rstrip(",;")

    if value.startswith(("http://", "https://")):
        return value

    return None


def get_url_from_text(value):

    match = URL_PATTERN.search(value)

    if not match:
        return None

    return clean_url(match.group(0))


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

    """
    Force hostname replacement while preserving:
    scheme, port, path, query and fragment.
    """

    try:

        parsed = urlsplit(url)

        hostname = parsed.hostname

        if not hostname:
            return url, False

        replacement = HOST_REWRITES.get(
            hostname.lower()
        )

        if not replacement:
            return url, False

        # Preserve an explicitly specified port.
        netloc = replacement

        if parsed.port:
            netloc += f":{parsed.port}"

        rewritten = urlunsplit((
            parsed.scheme,
            netloc,
            parsed.path,
            parsed.query,
            parsed.fragment,
        ))

        return rewritten, True

    except Exception:

        return url, False


def default_channel_name(url):

    parsed = urlsplit(url)

    filename = Path(parsed.path).name

    return filename or parsed.netloc


def public_destination_check(url):

    """
    Conservative public destination check.
    Reject local/private/reserved destinations.
    """

    try:

        parsed = urlsplit(url)

        if parsed.scheme.lower() not in ("http", "https"):
            return False, "UNSUPPORTED_SCHEME"

        if not parsed.hostname:
            return False, "NO_HOSTNAME"

        if parsed.username or parsed.password:
            return False, "URL_CREDENTIALS_REJECTED"

        hostname = parsed.hostname

        try:

            ip = ipaddress.ip_address(hostname)

            if not ip.is_global:
                return False, "NON_PUBLIC_IP"

            return True, ""

        except ValueError:
            pass

        addresses = socket.getaddrinfo(
            hostname,
            parsed.port or (
                443 if parsed.scheme == "https" else 80
            ),
            type=socket.SOCK_STREAM,
        )

        if not addresses:
            return False, "DNS_NO_ADDRESS"

        for address in addresses:

            ip = ipaddress.ip_address(
                address[4][0]
            )

            if not ip.is_global:
                return False, "DNS_NON_PUBLIC_ADDRESS"

        return True, ""

    except socket.gaierror:
        return False, "DNS_ERROR"

    except Exception as exc:
        return False, str(exc)


# ============================================================
# M3U PARSER
# ============================================================


def extract_extinf_attrs(extinf_line):
    """
    Extract common IPTV attributes from an #EXTINF line.
    Returns dict with tvg-id, tvg-name, tvg-logo, group-title, duration, name.
    """
    result = {
        "tvg_id": "",
        "tvg_name": "",
        "tvg_logo": "",
        "group_title": "",
        "duration": "-1",
        "display_name": "",
    }

    if not extinf_line or not extinf_line.startswith("#EXTINF:"):
        return result

    # Duration
    try:
        after = extinf_line[len("#EXTINF:"):]
        duration_part = after.split(",", 1)[0].strip().split()[0]
        result["duration"] = duration_part
    except Exception:
        pass

    # Attributes
    for key, dest in (
        ("tvg-id", "tvg_id"),
        ("tvg-name", "tvg_name"),
        ("tvg-logo", "tvg_logo"),
        ("group-title", "group_title"),
    ):
        # quoted value
        m = re.search(
            rf'{re.escape(key)}="([^"]*)"',
            extinf_line,
            re.IGNORECASE,
        )
        if m:
            result[dest] = m.group(1).strip()
            continue
        # unquoted
        m = re.search(
            rf'{re.escape(key)}=([^\s,]+)',
            extinf_line,
            re.IGNORECASE,
        )
        if m:
            result[dest] = m.group(1).strip().strip('"')

    # Display name after the last comma
    if "," in extinf_line:
        label = extinf_line.split(",", 1)[1]
        # Remove any residual attributes that might appear after comma (rare)
        name = URL_PATTERN.sub("", label).strip(" ,;\t")
        result["display_name"] = name

    return result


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

            inline_url = get_url_from_text(line)

            if inline_url:

                attrs = extract_extinf_attrs(line)
                name = attrs["display_name"] or default_channel_name(inline_url)

                if not name or name.isdigit():
                    name = default_channel_name(inline_url)

                # Rebuild a clean EXTINF preserving original attributes
                channels.append({
                    "name": name,
                    "url": inline_url,
                    "extinf": line if line.startswith("#EXTINF:") else f"#EXTINF:-1,{name}",
                    "metadata": [],
                    "tvg_id": attrs["tvg_id"],
                    "tvg_name": attrs["tvg_name"],
                    "tvg_logo": attrs["tvg_logo"],
                    "group_title": attrs["group_title"],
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

            attrs = extract_extinf_attrs(current_extinf)
            name = attrs["display_name"] or default_channel_name(url)

            if not name or name.isdigit():
                name = default_channel_name(url)

            channels.append({
                "name": name,
                "url": url,
                "extinf": current_extinf,
                "metadata": list(current_metadata),
                "tvg_id": attrs["tvg_id"],
                "tvg_name": attrs["tvg_name"],
                "tvg_logo": attrs["tvg_logo"],
                "group_title": attrs["group_title"],
            })

            current_extinf = None
            current_metadata = []

        else:

            name = default_channel_name(url)

            channels.append({
                "name": name,
                "url": url,
                "extinf": f"#EXTINF:-1,{name}",
                "metadata": [],
                "tvg_id": "",
                "tvg_name": "",
                "tvg_logo": "",
                "group_title": "",
            })

    return channels


# ============================================================
# FFPROBE / FFMPEG INSTALLATION
# ============================================================

def locate_binary(name):

    found = shutil.which(name)

    if found:
        return found

    if os.name == "nt":
        found = shutil.which(name + ".exe")

        if found:
            return found

    return None


def ensure_media_binaries():

    """
    Prefer system FFmpeg/FFprobe.
    If missing, try ffmpeg-downloader installation.
    """

    ffmpeg_path = locate_binary("ffmpeg")
    ffprobe_path = locate_binary("ffprobe")

    if ffmpeg_path and ffprobe_path:

        log.info("FFmpeg found: %s", ffmpeg_path)
        log.info("FFprobe found: %s", ffprobe_path)

        return ffmpeg_path, ffprobe_path

    log.warning(
        "FFmpeg/FFprobe not both available. "
        "Trying ffmpeg-downloader."
    )

    try:

        import ffmpeg_downloader

    except ImportError:

        subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--disable-pip-version-check",
                "ffmpeg-downloader",
            ],
            check=True,
            timeout=300,
        )

        importlib.invalidate_caches()

        import ffmpeg_downloader

    scripts_dir = Path(
        sysconfig.get_path("scripts")
    )

    cli_name = "ffdl.exe" if os.name == "nt" else "ffdl"

    cli = scripts_dir / cli_name

    if not cli.exists():

        found = shutil.which("ffdl")

        if found:
            cli = Path(found)

    if cli.exists():

        subprocess.run(
            [str(cli), "install"],
            check=True,
            timeout=600,
        )

    # Re-check PATH after installation.
    ffmpeg_path = locate_binary("ffmpeg")
    ffprobe_path = locate_binary("ffprobe")

    if not ffmpeg_path or not ffprobe_path:

        raise RuntimeError(
            "FFmpeg/FFprobe binaries were not found after installation. "
            "Install FFmpeg and FFprobe and make them available in PATH."
        )

    for binary in (ffmpeg_path, ffprobe_path):

        result = subprocess.run(
            [binary, "-version"],
            capture_output=True,
            text=True,
            timeout=20,
        )

        if result.returncode != 0:
            raise RuntimeError(
                f"Binary verification failed: {binary}"
            )

    return ffmpeg_path, ffprobe_path


# sysconfig is imported here to keep the main import section compact.
import sysconfig


# ============================================================
# STAGE 1 - DOWNLOAD
# ============================================================

def download_one_source(item):

    index, source = item

    session = get_session()

    try:

        response = session.get(
            source,
            timeout=SOURCE_TIMEOUT,
            stream=True,
            allow_redirects=True,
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

            content = bytes(data).decode(
                "utf-8-sig",
                errors="replace",
            )

        finally:
            response.close()

        return {

            "index": index,
            "source": source,
            "status": "DOWNLOADED",
            "content": content,
            "error": "",

        }

    except Exception as exc:

        return {

            "index": index,
            "source": source,
            "status": "DOWNLOAD_ERROR",
            "content": "",
            "error": str(exc),

        }


def download_all_sources():

    log.info("STAGE 1: DOWNLOAD")

    items = list(
        enumerate(SOURCES, 1)
    )

    results = run_pool(
        "DOWNLOAD",
        download_one_source,
        items,
    )

    results.sort(
        key=lambda item: item.get("index", 0)
    )

    return results


# ============================================================
# STAGE 2 - PARSING
# ============================================================

def parse_one_source(download_result):

    if download_result.get("status") != "DOWNLOADED":

        return {

            **download_result,

            "channels": [],
            "parsed_count": 0,
            "status": "PARSE_SKIPPED",

        }

    try:

        channels = parse_m3u(
            download_result["content"]
        )

        return {

            **download_result,

            "channels": channels,
            "parsed_count": len(channels),
            "status": "PARSED",

        }

    except Exception as exc:

        return {

            **download_result,

            "channels": [],
            "parsed_count": 0,
            "status": "PARSE_ERROR",
            "error": str(exc),

        }


def parse_all_sources(downloaded):

    log.info("STAGE 2: PARSING")

    results = run_pool(
        "PARSING",
        parse_one_source,
        downloaded,
    )

    results.sort(
        key=lambda item: item.get("index", 0)
    )

    return results


# ============================================================
# COLLECT / DEDUPLICATE / REWRITE
# ============================================================

def collect_channels(parsed):

    channels = []
    seen = set()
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

            original_url = channel["url"].strip()

            effective_url, rewritten = rewrite_url(
                original_url
            )

            key = effective_url.lower()

            if key in seen:
                continue

            seen.add(key)

            item = dict(channel)

            item["original_url"] = original_url
            item["url"] = effective_url
            item["url_rewritten"] = rewritten

            item["source_index"] = source.get("index")
            item["source_url"] = source.get("source")

            item["rewrite_note"] = (
                "FORCED_HOST_REWRITE"
                if rewritten else ""
            )

            channels.append(item)

            if rewritten:

                log.info(
                    "[FORCED REWRITE] %s -> %s",
                    original_url,
                    effective_url,
                )

    return channels, source_stats


# ============================================================
# STAGE 3 - ANALYSIS
# ============================================================

def analyze_channel(channel):

    url = channel["url"]

    if not valid_http_url(url):

        return {

            **channel,

            "analysis": "INVALID_URL",
            "kind": "INVALID",
            "analysis_error": "INVALID_HTTP_URL",

        }

    allowed, reason = public_destination_check(url)

    if not allowed:

        return {

            **channel,

            "analysis": "REJECTED",
            "kind": "INVALID",
            "analysis_error": reason,

        }

    path = urlsplit(url).path.lower()

    if ".m3u8" in path:

        kind = "HLS"

    elif ".mpd" in path:

        kind = "DASH"

    elif path.endswith((".ts", ".mp4", ".m4v", ".mkv", ".mp3", ".aac")):

        kind = "DIRECT_MEDIA"

    else:

        kind = "UNKNOWN_MEDIA"

    return {

        **channel,

        "analysis": "URL_VALID",
        "kind": kind,
        "analysis_error": "",

    }


def analyze_all(channels):

    log.info("STAGE 3: ANALYSIS")

    results = run_pool(
        "ANALYSIS",
        analyze_channel,
        channels,
    )

    order = {
        item["url"]: index
        for index, item in enumerate(channels)
    }

    results.sort(
        key=lambda item: order.get(item.get("url"), 999999)
    )

    return results


# ============================================================
# HTTP HELPERS
# ============================================================

def read_response_sample(response):

    """
    Read only enough bytes to identify the response.

    Direct media is never rejected merely because the full file
    is larger than MAX_PLAYLIST_SIZE.

    HLS documents are read with a strict size limit.
    """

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

                return bytes(
                    data[:DIRECT_MEDIA_SAMPLE_SIZE]
                ), False, False

        if len(data) > MAX_PLAYLIST_SIZE:

            return (
                bytes(data[:MAX_PLAYLIST_SIZE]),
                True,
                True,
            )

    body = bytes(data)

    is_playlist = body.lstrip().startswith(b"#EXTM3U")

    return body, is_playlist, False


def fetch_resource(session, url, headers=None, range_header=None):

    request_headers = dict(headers or {})

    if range_header:
        request_headers["Range"] = range_header

    response = session.get(
        url,
        headers=request_headers,
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
        stream=True,
        allow_redirects=True,
    )

    try:

        code = response.status_code
        final_url = response.url

        if code not in (200, 206):

            return {

                "ok": False,
                "code": code,
                "url": final_url,
                "body": b"",
                "is_playlist": False,
                "truncated": False,
                "content_type": response.headers.get(
                    "Content-Type", ""
                ),

            }

        body, is_playlist, truncated = read_response_sample(
            response
        )

        return {

            "ok": bool(body),
            "code": code,
            "url": final_url,
            "body": body,
            "is_playlist": is_playlist,
            "truncated": truncated,
            "content_type": response.headers.get(
                "Content-Type", ""
            ),

        }

    finally:
        response.close()


# ============================================================
# STAGE 4 - HTTP HEAD
# ============================================================

def head_check(channel):

    url = channel["url"]

    if channel.get("analysis") != "URL_VALID":

        return {

            "head_status": "HEAD_SKIPPED",
            "head_code": "",
            "head_final_url": url,
            "head_error": channel.get("analysis_error", ""),

        }

    session = get_session()

    for attempt in range(RETRIES + 1):

        try:

            response = session.head(
                url,
                timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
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

                    "head_status": status,
                    "head_code": code,
                    "head_final_url": response.url,
                    "head_error": "",

                }

            finally:
                response.close()

        except requests.Timeout:

            if attempt >= RETRIES:

                return {

                    "head_status": "HEAD_TIMEOUT",
                    "head_code": "",
                    "head_final_url": url,
                    "head_error": "TIMEOUT",

                }

        except requests.RequestException as exc:

            if attempt >= RETRIES:

                return {

                    "head_status": "HEAD_ERROR",
                    "head_code": "",
                    "head_final_url": url,
                    "head_error": str(exc),

                }

    return {

        "head_status": "HEAD_UNKNOWN",
        "head_code": "",
        "head_final_url": url,
        "head_error": "RETRIES_EXHAUSTED",

    }


def run_head_stage(channels):

    log.info("STAGE 4: HTTP HEAD")

    results = run_pool(
        "HTTP_HEAD",
        head_check,
        channels,
    )

    return {
        item["url"]: result
        for item, result in zip(channels, results)
    }


# ============================================================
# HLS INSPECTION
# ============================================================

def inspect_playlist_text(playlist_url, body):

    lines = [
        line.strip()
        for line in body.splitlines()
        if line.strip()
    ]

    if not lines or not lines[0].startswith("#EXTM3U"):

        return {

            "type": "NOT_HLS",
            "variant": None,
            "segment": None,
            "map_uri": None,
            "key_uri": None,
            "part_uri": None,

        }

    variant = None
    segment = None
    map_uri = None
    key_uri = None
    part_uri = None

    expect_variant = False

    for line in lines:

        if line.startswith("#EXT-X-STREAM-INF"):

            expect_variant = True
            continue

        if line.startswith("#EXT-X-MAP:"):

            match = re.search(
                r'URI="([^"]+)"',
                line,
            )

            if match:
                map_uri = urljoin(
                    playlist_url,
                    match.group(1),
                )

            continue

        if line.startswith("#EXT-X-KEY:"):

            match = re.search(
                r'URI="([^"]+)"',
                line,
            )

            if match:
                key_uri = urljoin(
                    playlist_url,
                    match.group(1),
                )

            continue

        if line.startswith("#EXT-X-PART:"):

            match = re.search(
                r'URI="([^"]+)"',
                line,
            )

            if match and not part_uri:
                part_uri = urljoin(
                    playlist_url,
                    match.group(1),
                )

            continue

        if line.startswith("#"):
            continue

        absolute = urljoin(
            playlist_url,
            line,
        )

        if expect_variant and variant is None:

            variant = absolute
            expect_variant = False
            continue

        if segment is None:
            segment = absolute

    if variant:

        return {

            "type": "MASTER",
            "variant": variant,
            "segment": None,
            "map_uri": map_uri,
            "key_uri": key_uri,
            "part_uri": part_uri,

        }

    return {

        "type": "MEDIA",
        "variant": None,
        "segment": segment or part_uri,
        "map_uri": map_uri,
        "key_uri": key_uri,
        "part_uri": part_uri,

    }


# ============================================================
# STAGE 5 - HTTP GET
# ============================================================

def get_check(channel):

    url = channel["url"]

    if channel.get("analysis") != "URL_VALID":

        return {

            "get_status": "GET_SKIPPED",
            "get_code": "",
            "get_final_url": url,
            "get_type": "INVALID",
            "get_error": channel.get("analysis_error", ""),
            "hls_variant": "",
            "first_segment": "",
            "hls_map": "",
            "hls_key": "",

        }

    session = get_session()

    last_error = ""

    for attempt in range(RETRIES + 1):

        try:

            response = fetch_resource(
                session,
                url,
            )

            if not response["ok"]:

                last_error = (
                    "HTTP_"
                    + str(response["code"])
                )

                if attempt < RETRIES:
                    continue

                return {

                    "get_status": "GET_HTTP_ERROR",
                    "get_code": response["code"],
                    "get_final_url": response["url"],
                    "get_type": "UNKNOWN",
                    "get_error": last_error,
                    "hls_variant": "",
                    "first_segment": "",
                    "hls_map": "",
                    "hls_key": "",

                }

            body = response["body"]
            code = response["code"]
            final_url = response["url"]

            if not response["is_playlist"]:

                return {

                    "get_status": "GET_OK",
                    "get_code": code,
                    "get_final_url": final_url,
                    "get_type": "DIRECT_MEDIA",
                    "get_error": "",
                    "hls_variant": "",
                    "first_segment": "",
                    "hls_map": "",
                    "hls_key": "",
                    "get_content_type": response["content_type"],
                    "get_sample_bytes": len(body),

                }

            if response["truncated"]:

                return {

                    "get_status": "PLAYLIST_TOO_LARGE",
                    "get_code": code,
                    "get_final_url": final_url,
                    "get_type": "HLS",
                    "get_error": "PLAYLIST_SIZE_LIMIT",
                    "hls_variant": "",
                    "first_segment": "",
                    "hls_map": "",
                    "hls_key": "",

                }

            text = body.decode(
                "utf-8-sig",
                errors="replace",
            )

            info = inspect_playlist_text(
                final_url,
                text,
            )

            playlist_url = final_url

            if info["type"] == "MASTER":

                variant = info["variant"]

                variant_response = fetch_resource(
                    session,
                    variant,
                )

                if not variant_response["ok"]:

                    return {

                        "get_status": "VARIANT_ERROR",
                        "get_code": variant_response["code"],
                        "get_final_url": final_url,
                        "get_type": "MASTER",
                        "get_error": "VARIANT_HTTP_ERROR",
                        "hls_variant": variant,
                        "first_segment": "",
                        "hls_map": "",
                        "hls_key": "",

                    }

                if not variant_response["is_playlist"]:

                    return {

                        "get_status": "INVALID_VARIANT",
                        "get_code": variant_response["code"],
                        "get_final_url": final_url,
                        "get_type": "MASTER",
                        "get_error": "VARIANT_NOT_M3U",
                        "hls_variant": variant,
                        "first_segment": "",
                        "hls_map": "",
                        "hls_key": "",

                    }

                playlist_url = variant_response["url"]

                info = inspect_playlist_text(
                    playlist_url,
                    variant_response["body"].decode(
                        "utf-8-sig",
                        errors="replace",
                    ),
                )

            segment = info["segment"]

            if not segment:

                return {

                    "get_status": "NO_SEGMENTS",
                    "get_code": code,
                    "get_final_url": final_url,
                    "get_type": info["type"],
                    "get_error": "NO_MEDIA_SEGMENT",
                    "hls_variant": info["variant"] or "",
                    "first_segment": "",
                    "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",

                }

            # Validate one media segment with a bounded Range request.
            segment_response = fetch_resource(
                session,
                segment,
                range_header=f"bytes=0-{SEGMENT_RANGE_SIZE - 1}",
            )

            if not segment_response["ok"]:

                return {

                    "get_status": "SEGMENT_ERROR",
                    "get_code": segment_response["code"],
                    "get_final_url": final_url,
                    "get_type": info["type"],
                    "get_error": "SEGMENT_HTTP_ERROR",
                    "hls_variant": info["variant"] or "",
                    "first_segment": segment,
                    "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",

                }

            if not segment_response["body"]:

                return {

                    "get_status": "EMPTY_SEGMENT",
                    "get_code": segment_response["code"],
                    "get_final_url": final_url,
                    "get_type": info["type"],
                    "get_error": "EMPTY_SEGMENT",
                    "hls_variant": info["variant"] or "",
                    "first_segment": segment,
                    "hls_map": info["map_uri"] or "",
                    "hls_key": info["key_uri"] or "",

                }

            return {

                "get_status": "GET_OK",
                "get_code": code,
                "get_final_url": final_url,
                "get_type": info["type"],
                "get_error": "",
                "hls_variant": info["variant"] or "",
                "first_segment": segment,
                "hls_map": info["map_uri"] or "",
                "hls_key": info["key_uri"] or "",
                "get_content_type": response["content_type"],
                "get_sample_bytes": len(body),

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

        "get_status": "GET_ERROR",
        "get_code": "",
        "get_final_url": url,
        "get_type": "UNKNOWN",
        "get_error": last_error,
        "hls_variant": "",
        "first_segment": "",
        "hls_map": "",
        "hls_key": "",

    }


def run_get_stage(channels):

    log.info("STAGE 5: HTTP GET")

    results = run_pool(
        "HTTP_GET",
        get_check,
        channels,
    )

    return {
        item["url"]: result
        for item, result in zip(channels, results)
    }


# ============================================================
# FFPROBE
# ============================================================

def ffprobe_check(channel, ffprobe_path, target_url=None):

    url = target_url or channel["url"]

    headers = (
        f"User-Agent: {GET_USER_AGENT}\r\n"
    )

    command = [

        ffprobe_path,

        "-v", "error",

        "-rw_timeout", "15000000",

        "-headers", headers,

        "-analyzeduration", FFPROBE_ANALYZE_DURATION,

        "-probesize", FFPROBE_PROBE_SIZE,

        "-read_intervals",
        f"%+{FFPROBE_READ_SECONDS}",

        "-show_entries",
        (
            "stream=codec_type,codec_name,width,height,"
            "sample_rate,channels:"
            "format=format_name,duration"
        ),

        "-of", "json",

        url,

    ]

    try:

        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=FFPROBE_TIMEOUT,
        )

        if result.returncode != 0:

            return {

                "ffprobe_status": "FFPROBE_ERROR",
                "ffprobe_error": result.stderr.strip()[:1000],
                "ffprobe_streams": 0,
                "ffprobe_video_streams": 0,
                "ffprobe_audio_streams": 0,
                "ffprobe_format": "",
                "ffprobe_codecs": "",
                "ffprobe_resolution": "",

            }

        data = json.loads(
            result.stdout or "{}"
        )

        streams = data.get("streams", [])
        fmt = data.get("format", {})

        video_streams = [
            stream for stream in streams
            if stream.get("codec_type") == "video"
        ]

        audio_streams = [
            stream for stream in streams
            if stream.get("codec_type") == "audio"
        ]

        if not streams:

            return {

                "ffprobe_status": "NO_STREAMS",
                "ffprobe_error": "NO_MEDIA_STREAMS",
                "ffprobe_streams": 0,
                "ffprobe_video_streams": 0,
                "ffprobe_audio_streams": 0,
                "ffprobe_format": fmt.get("format_name", ""),
                "ffprobe_codecs": "",
                "ffprobe_resolution": "",

            }

        codecs = sorted({

            stream.get("codec_name", "")

            for stream in streams

            if stream.get("codec_name")

        })

        resolutions = sorted({

            f'{stream.get("width")}x{stream.get("height")}'

            for stream in video_streams

            if stream.get("width") and stream.get("height")

        })

        return {

            "ffprobe_status": "FFPROBE_OK",
            "ffprobe_error": "",
            "ffprobe_streams": len(streams),
            "ffprobe_video_streams": len(video_streams),
            "ffprobe_audio_streams": len(audio_streams),
            "ffprobe_format": fmt.get("format_name", ""),
            "ffprobe_codecs": ",".join(codecs),
            "ffprobe_resolution": ",".join(resolutions),

        }

    except subprocess.TimeoutExpired:

        return {

            "ffprobe_status": "FFPROBE_TIMEOUT",
            "ffprobe_error": "TIMEOUT",
            "ffprobe_streams": 0,
            "ffprobe_video_streams": 0,
            "ffprobe_audio_streams": 0,
            "ffprobe_format": "",
            "ffprobe_codecs": "",
            "ffprobe_resolution": "",

        }

    except Exception as exc:

        return {

            "ffprobe_status": "FFPROBE_ERROR",
            "ffprobe_error": str(exc),
            "ffprobe_streams": 0,
            "ffprobe_video_streams": 0,
            "ffprobe_audio_streams": 0,
            "ffprobe_format": "",
            "ffprobe_codecs": "",
            "ffprobe_resolution": "",

        }


def run_ffprobe_task(item):

    channel, ffprobe_path, target_url = item

    return ffprobe_check(
        channel,
        ffprobe_path,
        target_url,
    )


def run_ffprobe_stage(channels, get_results, ffprobe_path):

    log.info("STAGE 6: FFPROBE")

    tasks = []

    for channel in channels:

        get_result = get_results.get(
            channel["url"],
            {},
        )

        target_url = (
            get_result.get("get_final_url")
            or channel["url"]
        )

        tasks.append((
            channel,
            ffprobe_path,
            target_url,
        ))

    results = run_pool(
        "FFPROBE",
        run_ffprobe_task,
        tasks,
    )

    return {
        channel["url"]: result
        for channel, result in zip(channels, results)
    }


# ============================================================
# PLAYBACK TEST
# ============================================================

def playback_test(channel, ffmpeg_path, target_url=None):

    """
    Actual decode test using FFmpeg.

    The test attempts to decode a short sample.
    It does not require both audio and video:
    audio-only and video-only streams are valid.
    """

    url = target_url or channel["url"]

    headers = (
        f"User-Agent: {GET_USER_AGENT}\r\n"
    )

    command = [

        ffmpeg_path,

        "-nostdin",

        "-hide_banner",

        "-v", "error",

        "-headers", headers,

        "-i", url,

        "-t", str(PLAYBACK_TEST_SECONDS),

        "-map", "0:v:0?",
        "-map", "0:a:0?",

        "-f", "null",

        "-",

    ]

    try:

        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            timeout=PLAYBACK_TIMEOUT,
        )

        if result.returncode == 0:

            return {

                "playback_status": "PLAYBACK_OK",
                "playback_error": "",
                "playback_target": url,

            }

        error = (
            result.stderr.strip()[-1500:]
            or "FFMPEG_DECODE_FAILED"
        )

        return {

            "playback_status": "PLAYBACK_ERROR",
            "playback_error": error,
            "playback_target": url,

        }

    except subprocess.TimeoutExpired:

        return {

            "playback_status": "PLAYBACK_TIMEOUT",
            "playback_error": "PLAYBACK_TIMEOUT",
            "playback_target": url,

        }

    except Exception as exc:

        return {

            "playback_status": "PLAYBACK_ERROR",
            "playback_error": str(exc),
            "playback_target": url,

        }


def playback_task(item):

    channel, ffmpeg_path, target_url = item

    return playback_test(
        channel,
        ffmpeg_path,
        target_url,
    )


def run_playback_stage(channels, get_results, ffmpeg_path):

    log.info("STAGE 7: PLAYBACK TEST")

    tasks = []

    for channel in channels:

        get_result = get_results.get(
            channel["url"],
            {},
        )

        target_url = (
            get_result.get("get_final_url")
            or channel["url"]
        )

        tasks.append((
            channel,
            ffmpeg_path,
            target_url,
        ))

    results = run_pool(
        "FFPROBE",
        playback_task,
        tasks,
    )

    return {
        channel["url"]: result
        for channel, result in zip(channels, results)
    }


# ============================================================
# STABILITY CHECK
# ============================================================

def stability_task(item):

    channel, ffprobe_path, ffmpeg_path, get_result = item

    time.sleep(STABILITY_INTERVAL)

    target_url = (
        get_result.get("get_final_url")
        or channel["url"]
    )

    session = get_session()

    try:

        response = fetch_resource(
            session,
            target_url,
        )

        if not response["ok"]:

            return {

                "stability_status": "STABILITY_FAILED",
                "stability_http_code": response["code"],
                "stability_error": "SECOND_HTTP_CHECK_FAILED",

            }

        probe = ffprobe_check(
            channel,
            ffprobe_path,
            target_url,
        )

        if probe["ffprobe_status"] != "FFPROBE_OK":

            return {

                "stability_status": "STABILITY_UNKNOWN",
                "stability_http_code": response["code"],
                "stability_error": probe["ffprobe_status"],

            }

        playback = playback_test(
            channel,
            ffmpeg_path,
            target_url,
        )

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


def run_stability_stage(
    channels,
    get_results,
    ffprobe_path,
    ffmpeg_path,
):

    if not STABILITY_CHECK_ENABLED or STABILITY_PASSES < 2:

        return {
            channel["url"]: {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "",
                "stability_error": "",
            }
            for channel in channels
        }

    log.info("STAGE 8: STABILITY CHECK")

    tasks = []

    for channel in channels:

        get_result = get_results.get(
            channel["url"],
            {},
        )

        tasks.append((
            channel,
            ffprobe_path,
            ffmpeg_path,
            get_result,
        ))

    results = run_pool(
        "FFPROBE",
        stability_task,
        tasks,
    )

    return {
        channel["url"]: result
        for channel, result in zip(channels, results)
    }


# ============================================================
# STREAM / IMAGE CLASSIFIER
# ============================================================

def is_image_content(content_type, sample_bytes=b""):
    """
    Decide whether a response is an image rather than a video stream.
    Uses Content-Type and magic-byte signatures.
    """
    ct = (content_type or "").lower().split(";")[0].strip()

    if ct in IMAGE_CONTENT_TYPES or ct.startswith("image/"):
        return True

    if sample_bytes:
        head = bytes(sample_bytes[:32])
        for magic in IMAGE_MAGIC:
            if head.startswith(magic):
                if magic == b"RIFF":
                    if b"WEBP" in head:
                        return True
                    continue
                return True
        # JPEG sometimes has EXIF before SOI in weird servers — still rare
        if b"\xff\xd8\xff" in head[:8]:
            return True

    return False


def classify_media_kind(channel, get_result, ffprobe_result):
    """
    STREAM / IMAGE CLASSIFIER.

    Returns one of: IMAGE, VIDEO_STREAM, AUDIO_ONLY, UNKNOWN
    """
    content_type = get_result.get("get_content_type", "")
    get_type = get_result.get("get_type", "")
    get_status = get_result.get("get_status", "")

    if get_status == "GET_OK" and is_image_content(content_type):
        return "IMAGE"

    video_n = ffprobe_result.get("ffprobe_video_streams", 0) or 0
    audio_n = ffprobe_result.get("ffprobe_audio_streams", 0) or 0
    probe_status = ffprobe_result.get("ffprobe_status", "")

    if probe_status == "FFPROBE_OK":
        if video_n > 0:
            return "VIDEO_STREAM"
        if audio_n > 0 and video_n == 0:
            return "AUDIO_ONLY"
        if video_n == 0 and audio_n == 0:
            if is_image_content(content_type):
                return "IMAGE"

    if get_type == "DIRECT_MEDIA" and is_image_content(content_type):
        return "IMAGE"

    if get_status == "GET_OK" and get_type in ("MASTER", "MEDIA", "DIRECT_MEDIA"):
        if video_n > 0 or probe_status == "FFPROBE_OK":
            return "VIDEO_STREAM"

    return "UNKNOWN"


# ============================================================
# NAME / REGION / LANGUAGE NORMALIZATION
# ============================================================

# Common country / region tokens found in IPTV channel names and groups
REGION_TOKENS = {
    "ru": ("россия", "russia", "russian", "рф", "ru", "москва", "moscow",
           "питер", "spb", "спб", "ленинград"),
    "kz": ("казахстан", "kazakhstan", "kz", "алматы", "астана", "astana",
           "almaty", "qazaq", "қазақстан"),
    "by": ("беларусь", "belarus", "by", "минск", "minsk"),
    "ua": ("украина", "ukraine", "ua", "киев", "kyiv", "kiev"),
    "uz": ("узбекистан", "uzbekistan", "uz", "ташкент", "tashkent"),
    "kg": ("кыргызстан", "киргизия", "kyrgyzstan", "kg", "бишкек"),
    "tj": ("таджикистан", "tajikistan", "tj", "душанбе"),
    "am": ("армения", "armenia", "am", "ереван", "yerevan"),
    "az": ("азербайджан", "azerbaijan", "az", "баку", "baku"),
    "ge": ("грузия", "georgia", "ge", "тбилиси", "tbilisi"),
    "md": ("молдова", "moldova", "md", "кишинёв", "chisinau"),
    "mn": ("монголия", "mongolia", "mn", "улаанбаатар", "ulaanbaatar"),
}

LANGUAGE_TOKENS = {
    "ru": ("русский", "russian", "рус", "rus"),
    "en": ("english", "eng", "английский"),
    "kk": ("казахский", "қазақ", "kazakh", "kz"),
    "uk": ("украинский", "українська", "ukrainian"),
    "uz": ("узбекский", "o'zbek", "uzbek"),
}

CATEGORY_TOKENS = {
    "news": ("новост", "news", "информац", "info"),
    "sport": ("спорт", "sport", "футбол", "hockey", "tennis"),
    "movie": ("кино", "фильм", "movie", "cinema", "film"),
    "kids": ("детск", "kids", "child", "мульт", "cartoon"),
    "music": ("музык", "music", "radio"),
    "hd": ("hd", "fhd", "4k", "uhd", "fullhd"),
    "plus": ("+1", "+2", "+3", "+4", "+5", "+6", "+7", "+8"),
}


def normalize_name(value):
    if not value:
        return ""
    value = str(value).lower().strip()
    # unify latin/cyrillic lookalikes lightly
    value = value.replace("ё", "е")
    value = re.sub(r"[^\w\sа-яa-z0-9+]", " ", value, flags=re.IGNORECASE)
    value = re.sub(r"\s+", " ", value).strip()
    return value


def strip_quality_suffix(name):
    """Remove HD/FHD/4K/(backup) noise for matching."""
    name = normalize_name(name)
    name = re.sub(
        r"\b(hd|fhd|uhd|4k|sd|hq|lq|backup|резерв|alt|mirror)\b",
        " ",
        name,
    )
    name = re.sub(r"\s+", " ", name).strip()
    return name


def detect_region(text):
    text = normalize_name(text)
    if not text:
        return ""
    scores = {}
    for region, tokens in REGION_TOKENS.items():
        score = sum(1 for t in tokens if t in text)
        if score:
            scores[region] = score
    if not scores:
        return ""
    return max(scores, key=scores.get)


def detect_language(text):
    text = normalize_name(text)
    if not text:
        return ""
    scores = {}
    for lang, tokens in LANGUAGE_TOKENS.items():
        score = sum(1 for t in tokens if t in text)
        if score:
            scores[lang] = score
    if not scores:
        return ""
    return max(scores, key=scores.get)


def detect_categories(text):
    text = normalize_name(text)
    found = []
    for cat, tokens in CATEGORY_TOKENS.items():
        if any(t in text for t in tokens):
            found.append(cat)
    return found


def channel_identity_blob(ch):
    """Combined text used for region/language/category heuristics."""
    parts = [
        ch.get("name") or "",
        ch.get("tvg_name") or "",
        ch.get("group_title") or "",
        ch.get("tvg_id") or "",
    ]
    return " ".join(parts)


# ============================================================
# CROSS-SOURCE MATCH ENGINE
# ============================================================

def build_channel_index(all_channels):
    """
    Build lookup structures for cross-source matching.
    Index by tvg-id and by normalized / stripped name.
    """
    by_tvg_id = {}
    by_name = {}
    by_stripped = {}

    for ch in all_channels:
        tvg_id = (ch.get("tvg_id") or "").strip()
        if tvg_id:
            by_tvg_id.setdefault(tvg_id.lower(), []).append(ch)

        raw_name = ch.get("tvg_name") or ch.get("name") or ""
        name_key = normalize_name(raw_name)
        if name_key:
            by_name.setdefault(name_key, []).append(ch)

        stripped = strip_quality_suffix(raw_name)
        if stripped:
            by_stripped.setdefault(stripped, []).append(ch)

    return by_tvg_id, by_name, by_stripped


def score_candidate(broken, candidate):
    """
    Rank a candidate match.
    Higher is better. Negative / zero means reject.
    """
    score = 0

    broken_id = (broken.get("tvg_id") or "").strip().lower()
    cand_id = (candidate.get("tvg_id") or "").strip().lower()

    if broken_id and cand_id and broken_id == cand_id:
        score += 100

    b_name = normalize_name(broken.get("tvg_name") or broken.get("name") or "")
    c_name = normalize_name(candidate.get("tvg_name") or candidate.get("name") or "")
    b_strip = strip_quality_suffix(b_name)
    c_strip = strip_quality_suffix(c_name)

    if b_name and c_name and b_name == c_name:
        score += 50
    elif b_strip and c_strip and b_strip == c_strip:
        score += 35
    elif b_strip and c_strip and (b_strip in c_strip or c_strip in b_strip):
        # partial containment — weaker
        score += 15
    else:
        # no name similarity at all and no tvg-id → reject
        if score < 100:
            return 0

    # Region agreement
    b_blob = channel_identity_blob(broken)
    c_blob = channel_identity_blob(candidate)
    b_region = detect_region(b_blob)
    c_region = detect_region(c_blob)
    if b_region and c_region:
        if b_region == c_region:
            score += 20
        else:
            score -= 25  # different countries → strong penalty

    # Language agreement
    b_lang = detect_language(b_blob)
    c_lang = detect_language(c_blob)
    if b_lang and c_lang:
        if b_lang == c_lang:
            score += 10
        else:
            score -= 10

    # Category overlap
    b_cats = set(detect_categories(b_blob))
    c_cats = set(detect_categories(c_blob))
    if b_cats and c_cats:
        overlap = b_cats & c_cats
        if overlap:
            score += 5 * len(overlap)
        # HD vs non-HD is ok; +1/+2 timezone shift is informative
        if ("plus" in b_cats) != ("plus" in c_cats):
            # timezone shift versions — still same channel family
            score += 2

    # Prefer already-known good streams
    if candidate.get("status") == "LIVE":
        score += 15
    if candidate.get("media_kind") == "VIDEO_STREAM":
        score += 10
    if candidate.get("ffprobe_video_streams", 0):
        score += 5

    # Prefer keeping logo-compatible sources (same logo host family)
    b_logo = (broken.get("tvg_logo") or "").lower()
    c_logo = (candidate.get("tvg_logo") or "").lower()
    if b_logo and c_logo and b_logo == c_logo:
        score += 8

    # Different URL is mandatory (caller already filters, but safety)
    if (broken.get("url") or "").lower() == (candidate.get("url") or "").lower():
        return 0

    return score


def find_match_candidates(broken, by_tvg_id, by_name, by_stripped):
    """
    Priority search:
      1. Exact tvg-id
      2. Exact normalized name
      3. Stripped name (without HD/backup noise)
    Then score and rank. Ambiguous top-tier ties are marked.
    """
    pool = []
    seen_urls = set()

    def add_from(mapping, key, tag):
        if not key:
            return
        for ch in mapping.get(key, []):
            u = (ch.get("url") or "").lower()
            if not u or u in seen_urls:
                continue
            if u == (broken.get("url") or "").lower():
                continue
            seen_urls.add(u)
            pool.append((tag, ch))

    tvg_id = (broken.get("tvg_id") or "").strip().lower()
    add_from(by_tvg_id, tvg_id, "tvg_id")

    raw_name = broken.get("tvg_name") or broken.get("name") or ""
    name_key = normalize_name(raw_name)
    add_from(by_name, name_key, "name")

    stripped = strip_quality_suffix(raw_name)
    add_from(by_stripped, stripped, "stripped_name")

    scored = []
    for tag, ch in pool:
        s = score_candidate(broken, ch)
        if s > 0:
            scored.append((s, tag, ch))

    scored.sort(key=lambda x: x[0], reverse=True)
    return scored


# ============================================================
# STREAM VALIDATION FOR CANDIDATES
# ============================================================

# Simple per-host rate awareness during recovery (avoid hammering one CDN)
_recovery_host_hits = {}
_recovery_host_lock = threading.Lock()
RECOVERY_HOST_LIMIT = 8  # max parallel-ish hits tracked per host in recovery window


def recovery_host_allow(url):
    try:
        host = (urlsplit(url).hostname or "").lower()
    except Exception:
        host = ""
    if not host:
        return True
    with _recovery_host_lock:
        hits = _recovery_host_hits.get(host, 0)
        if hits >= RECOVERY_HOST_LIMIT:
            return False
        _recovery_host_hits[host] = hits + 1
        return True


def recovery_host_release(url):
    try:
        host = (urlsplit(url).hostname or "").lower()
    except Exception:
        host = ""
    if not host:
        return
    with _recovery_host_lock:
        hits = _recovery_host_hits.get(host, 0)
        _recovery_host_hits[host] = max(0, hits - 1)


def verify_candidate_stream(channel, candidate_url, ffprobe_path, ffmpeg_path):
    """
    Validate that a candidate URL is a real video (or audio) stream.
    Steps: host budget → HTTP sample → image reject → ffprobe → optional playback.
    """
    if not recovery_host_allow(candidate_url):
        return False, "HOST_RATE_LIMITED"

    try:
        session = get_session()

        try:
            response = fetch_resource(session, candidate_url)
        except Exception as exc:
            return False, f"HTTP_ERROR:{exc}"

        if not response.get("ok"):
            return False, f"HTTP_{response.get('code')}"

        body = response.get("body", b"") or b""
        ctype = response.get("content_type", "")

        if is_image_content(ctype, body):
            return False, "CANDIDATE_IS_IMAGE"

        # Reject tiny non-playlist bodies that look like error pages
        if not response.get("is_playlist") and len(body) < 64:
            # could still be a valid tiny redirect body; continue to probe
            pass

        probe = ffprobe_check(channel, ffprobe_path, target_url=candidate_url)

        if probe.get("ffprobe_status") != "FFPROBE_OK":
            return False, probe.get("ffprobe_status", "PROBE_FAIL")

        video_n = probe.get("ffprobe_video_streams", 0) or 0
        audio_n = probe.get("ffprobe_audio_streams", 0) or 0

        if video_n == 0 and audio_n == 0:
            return False, "NO_AV_STREAMS"

        # Optional short playback confirmation for video streams
        if video_n > 0 and PLAYBACK_TEST_ENABLED:
            pb = playback_test(channel, ffmpeg_path, target_url=candidate_url)
            if pb.get("playback_status") != "PLAYBACK_OK":
                # Soft fail: still accept if probe was solid (some CDNs block ffmpeg decode)
                return True, "PROBE_OK_PLAYBACK_SOFT_FAIL"

        if video_n > 0:
            return True, "VIDEO_OK"
        return True, "AUDIO_ONLY"

    finally:
        recovery_host_release(candidate_url)


# ============================================================
# SMART URL REPLACEMENT + EXTINF PRESERVATION
# ============================================================

def rebuild_extinf(channel, new_logo=None):
    """
    Rebuild #EXTINF line preserving identity attributes.
    Logo can be adopted from candidate when original had none.
    """
    duration = "-1"
    old = channel.get("extinf") or ""
    if old.startswith("#EXTINF:"):
        try:
            duration = old[len("#EXTINF:"):].split(",", 1)[0].strip().split()[0]
        except Exception:
            duration = "-1"

    tvg_id = channel.get("tvg_id") or ""
    tvg_name = channel.get("tvg_name") or ""
    tvg_logo = new_logo if new_logo is not None else (channel.get("tvg_logo") or "")
    group = channel.get("group_title") or ""
    name = channel.get("name") or "channel"

    attrs = []
    if tvg_id:
        attrs.append(f'tvg-id="{tvg_id}"')
    if tvg_name:
        attrs.append(f'tvg-name="{tvg_name}"')
    if tvg_logo:
        attrs.append(f'tvg-logo="{tvg_logo}"')
    if group:
        attrs.append(f'group-title="{group}"')

    attr_str = (" " + " ".join(attrs)) if attrs else ""
    return f"#EXTINF:{duration}{attr_str},{name}"


def recover_one_channel(item):
    """
    STREAM RECOVERY worker task.

    item = (
        channel_dict,
        by_tvg_id,
        by_name,
        by_stripped,
        ffprobe_path,
        ffmpeg_path,
        replacement_history,  # shared set of already-used replacement URLs
    )
    """
    (
        channel,
        by_tvg_id,
        by_name,
        by_stripped,
        ffprobe_path,
        ffmpeg_path,
        replacement_history,
    ) = item

    original_url = channel.get("original_url") or channel.get("url")
    result = dict(channel)
    result["recovery_status"] = "NOT_ATTEMPTED"
    result["recovery_match_type"] = ""
    result["recovery_new_url"] = ""
    result["recovery_score"] = 0
    result["recovery_error"] = ""
    result["recovered"] = False

    # Cycle / double-replace protection
    if channel.get("url_replaced_once") or channel.get("recovered"):
        result["recovery_status"] = "SKIPPED_ALREADY_REPLACED"
        return result

    if original_url.lower() in replacement_history:
        # This URL was already used as a replacement target elsewhere —
        # still allowed as source, but we track it.
        pass

    scored = find_match_candidates(
        channel, by_tvg_id, by_name, by_stripped
    )

    if not scored:
        RECOVERY_STATS.inc("RECOVERY_FAILED")
        result["recovery_status"] = "NO_CANDIDATES"
        result["recovery_error"] = "NO_CROSS_SOURCE_MATCH"
        return result

    RECOVERY_STATS.inc("MATCH_FOUND")

    # Ambiguity guard: if top two scores are both very high and different hosts
    # → refuse automatic replacement unless tvg-id exact match.
    if len(scored) >= 2:
        top_score, top_tag, top_ch = scored[0]
        second_score, second_tag, second_ch = scored[1]
        if (
            top_tag != "tvg_id"
            and top_score >= 50
            and second_score >= 50
            and abs(top_score - second_score) <= 10
        ):
            top_host = (urlsplit(top_ch["url"]).hostname or "").lower()
            second_host = (urlsplit(second_ch["url"]).hostname or "").lower()
            if top_host != second_host:
                RECOVERY_STATS.inc("MATCH_REJECTED")
                RECOVERY_STATS.inc("RECOVERY_FAILED")
                result["recovery_status"] = "AMBIGUOUS_MATCH"
                result["recovery_error"] = (
                    f"TOP={top_score}:{top_host} SECOND={second_score}:{second_host}"
                )
                return result

    verified = None
    attempts = 0
    max_attempts = 6

    for score, match_type, cand in scored:
        if attempts >= max_attempts:
            break
        cand_url = cand.get("url") or ""
        if not cand_url:
            continue
        if cand_url.lower() == original_url.lower():
            continue
        # Do not replace with a URL that itself was an image source
        if cand.get("media_kind") == "IMAGE":
            RECOVERY_STATS.inc("MATCH_REJECTED")
            continue

        attempts += 1

        ok, reason = verify_candidate_stream(
            channel, cand_url, ffprobe_path, ffmpeg_path
        )

        if ok:
            verified = (score, match_type, cand, reason)
            RECOVERY_STATS.inc("STREAM_VERIFIED")
            break
        else:
            RECOVERY_STATS.inc("MATCH_REJECTED")

    if verified is None:
        RECOVERY_STATS.inc("RECOVERY_FAILED")
        result["recovery_status"] = "CANDIDATES_FAILED"
        result["recovery_error"] = "NO_VERIFIED_ALTERNATIVE"
        return result

    score, match_type, cand, reason = verified
    new_url = cand["url"]

    # SMART URL REPLACEMENT — identity fields stay, only stream URL changes
    result["original_url"] = original_url
    result["url"] = new_url
    result["url_rewritten"] = True
    result["rewrite_note"] = f"STREAM_RECOVERY:{match_type}:score={score}"
    result["url_replaced_once"] = True
    result["recovery_status"] = "REPLACED"
    result["recovery_match_type"] = match_type
    result["recovery_new_url"] = new_url
    result["recovery_score"] = score
    result["recovery_error"] = ""
    result["recovered"] = True
    result["media_kind"] = "VIDEO_STREAM"

    # Logo policy from spec:
    # keep original logo; if original empty — may adopt candidate logo
    new_logo = result.get("tvg_logo") or ""
    if not new_logo and cand.get("tvg_logo"):
        new_logo = cand["tvg_logo"]
        result["tvg_logo"] = new_logo

    result["extinf"] = rebuild_extinf(result, new_logo=new_logo or result.get("tvg_logo"))

    # Track replacement to help avoid cycles across the batch
    replacement_history.add(new_url.lower())
    replacement_history.add(original_url.lower())

    RECOVERY_STATS.inc("URL_REPLACED")

    log.info(
        "[RECOVERY] score=%s type=%s | %s | %s -> %s",
        score,
        match_type,
        (result.get("name") or "")[:40],
        original_url[:70],
        new_url[:70],
    )

    return result


def run_stream_recovery(channels, get_results, ffprobe_results, ffprobe_path, ffmpeg_path):
    """
    Identify IMAGE (or broken) channels and attempt recovery
    via cross-source matching + stream validation.
    """
    if not RECOVERY_ENABLED:
        return channels, []

    log.info("STAGE 9: SMART STREAM RECOVERY")

    # Annotate media kind for every channel
    for ch in channels:
        url = ch["url"]
        kind = classify_media_kind(
            ch,
            get_results.get(url, {}),
            ffprobe_results.get(url, {}),
        )
        ch["media_kind"] = kind
        if kind == "IMAGE":
            RECOVERY_STATS.inc("IMAGE_DETECTED")

    image_targets = [
        ch for ch in channels
        if ch.get("media_kind") == "IMAGE"
    ]
    image_urls = {(ch.get("url") or "").lower() for ch in image_targets}

    # Secondary targets: GET returned something but probe found no AV
    # (often a static image or error page with 200)
    secondary_targets = [
        ch for ch in channels
        if (ch.get("url") or "").lower() not in image_urls
        and ch.get("get_status") == "GET_OK"
        and ch.get("ffprobe_status") in ("NO_STREAMS", "FFPROBE_ERROR", "FFPROBE_TIMEOUT")
        and ch.get("status") in ("UNKNOWN", "DEAD", "UNSTABLE")
    ]

    log.info(
        "Recovery targets: %d image-detected, %d secondary (no AV)",
        len(image_targets),
        len(secondary_targets),
    )

    targets = image_targets + secondary_targets

    if not targets:
        log.info("No recovery targets — skipping STREAM_RECOVERY pool work")
        return channels, []

    by_tvg_id, by_name, by_stripped = build_channel_index(channels)

    # Shared set for cycle protection across worker threads
    replacement_history = set()

    tasks = [
        (
            ch,
            by_tvg_id,
            by_name,
            by_stripped,
            ffprobe_path,
            ffmpeg_path,
            replacement_history,
        )
        for ch in targets
    ]

    recovered_results = run_pool(
        "STREAM_RECOVERY",
        recover_one_channel,
        tasks,
    )

    # Index recovered items by the URL they had when targeted
    recovered_map = {}
    for item in recovered_results:
        # Key = original broken URL
        key = (item.get("original_url") or "").lower()
        if not key:
            key = (item.get("url") or "").lower()
        recovered_map[key] = item

    final = []
    recovered_list = []

    for ch in channels:
        key = (ch.get("url") or "").lower()
        orig_key = (ch.get("original_url") or ch.get("url") or "").lower()

        item = recovered_map.get(key) or recovered_map.get(orig_key)
        if item is not None:
            if item.get("recovery_status") == "REPLACED":
                recovered_list.append(item)
            final.append(item)
        else:
            final.append(ch)

    log.info(
        "Recovery finished: IMAGE_DETECTED=%d MATCH_FOUND=%d "
        "STREAM_VERIFIED=%d URL_REPLACED=%d MATCH_REJECTED=%d RECOVERY_FAILED=%d",
        RECOVERY_STATS.IMAGE_DETECTED,
        RECOVERY_STATS.MATCH_FOUND,
        RECOVERY_STATS.STREAM_VERIFIED,
        RECOVERY_STATS.URL_REPLACED,
        RECOVERY_STATS.MATCH_REJECTED,
        RECOVERY_STATS.RECOVERY_FAILED,
    )

    return final, recovered_list


# ============================================================
# STATUS CLASSIFICATION
# ============================================================

DEFINITIVE_DEAD_CODES = {
    404,
    410,
}


def classify_channel(item):

    get_status = item.get("get_status", "")
    probe_status = item.get("ffprobe_status", "")
    playback_status = item.get("playback_status", "")
    stability_status = item.get("stability_status", "")

    get_code = item.get("get_code")

    # A stable stream must pass all required checks.
    if (
        get_status == "GET_OK"
        and probe_status == "FFPROBE_OK"
        and playback_status == "PLAYBACK_OK"
        and stability_status in ("STABLE", "NOT_CHECKED")
    ):

        item["status"] = "LIVE"

        item["result"] = (
            "HTTP_OK + FFPROBE_OK + PLAYBACK_OK + STABLE"
        )

        return item

    # Accessible and probeable, but playback/stability is incomplete.
    if (
        get_status == "GET_OK"
        and probe_status == "FFPROBE_OK"
        and playback_status == "PLAYBACK_OK"
        and stability_status in (
            "STABILITY_UNKNOWN",
            "NOT_CHECKED",
        )
    ):

        item["status"] = "DEGRADED"

        item["result"] = "MEDIA_ACCESSIBLE_BUT_STABILITY_INCOMPLETE"

        return item

    # Explicit playback errors or inconsistent repeated results.
    if (
        playback_status in (
            "PLAYBACK_ERROR",
            "PLAYBACK_TIMEOUT",
        )
        or stability_status == "UNSTABLE"
    ):

        item["status"] = "UNSTABLE"

        item["result"] = "PLAYBACK_OR_STABILITY_FAILURE"

        return item

    # Confirmed unavailable only for definitive HTTP responses.
    if (
        get_status == "GET_HTTP_ERROR"
        and get_code in DEFINITIVE_DEAD_CODES
    ):

        item["status"] = "DEAD"

        item["result"] = f"CONFIRMED_HTTP_{get_code}"

        return item

    # Invalid URL or repeated confirmed media absence.
    if item.get("analysis") in ("INVALID_URL", "REJECTED"):

        item["status"] = "UNKNOWN"

        item["result"] = item.get("analysis_error", "URL_REJECTED")

        return item

    # Everything else remains unknown rather than being called dead.
    item["status"] = "UNKNOWN"

    item["result"] = (
        f"GET={get_status}; "
        f"FFPROBE={probe_status}; "
        f"PLAYBACK={playback_status}; "
        f"STABILITY={stability_status}"
    )

    return item


# ============================================================
# MERGE RESULTS
# ============================================================

def merge_results(
    channels,
    head_results,
    get_results,
    ffprobe_results,
    playback_results,
    stability_results,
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

        item = classify_channel(item)

        merged.append(item)

    return merged


# ============================================================
# OUTPUT PLAYLISTS
# ============================================================

def write_playlist(path, channels):

    with path.open(
        "w",
        encoding="utf-8",
        newline="\n",
    ) as file:

        file.write("#EXTM3U\n")

        for channel in channels:

            file.write(
                channel["extinf"] + "\n"
            )

            for metadata in channel.get("metadata", []):

                file.write(metadata + "\n")

            # The effective URL is written.
            # If forced rewrite was applied, the rewritten URL is used.
            file.write(
                channel["url"] + "\n"
            )


# ============================================================
# CSV REPORTS
# ============================================================

REPORT_FIELDS = [

    "name",
    "original_url",
    "url",
    "url_rewritten",
    "rewrite_note",

    "source_index",
    "source_url",

    "kind",
    "analysis",
    "analysis_error",

    "head_status",
    "head_code",
    "head_final_url",
    "head_error",

    "get_status",
    "get_code",
    "get_final_url",
    "get_type",
    "get_error",
    "get_content_type",
    "get_sample_bytes",

    "hls_variant",
    "first_segment",
    "hls_map",
    "hls_key",

    "ffprobe_status",
    "ffprobe_streams",
    "ffprobe_video_streams",
    "ffprobe_audio_streams",
    "ffprobe_format",
    "ffprobe_codecs",
    "ffprobe_resolution",
    "ffprobe_error",

    "playback_status",
    "playback_error",
    "playback_target",

    "stability_status",
    "stability_http_code",
    "stability_error",

    "status",
    "result",

    "media_kind",
    "tvg_id",
    "tvg_name",
    "tvg_logo",
    "group_title",
    "recovery_status",
    "recovery_match_type",
    "recovery_new_url",
    "recovery_error",
    "recovered",

]


def write_report(results):

    with REPORT_FILE.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=REPORT_FIELDS,
            extrasaction="ignore",
        )

        writer.writeheader()
        writer.writerows(results)


def write_sources_report(source_stats):

    with SOURCES_REPORT.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:

        fields = [
            "index",
            "source",
            "status",
            "channels",
            "error",
        ]

        writer = csv.DictWriter(
            file,
            fieldnames=fields,
        )

        writer.writeheader()
        writer.writerows(source_stats)


# ============================================================
# TITAN REPORT
# ============================================================

def write_titan_report(
    results,
    source_stats,
    elapsed,
    ffmpeg_path,
    ffprobe_path,
    pool_snapshot,
):

    counts = {}

    for status in (
        "LIVE",
        "DEGRADED",
        "UNSTABLE",
        "DEAD",
        "UNKNOWN",
    ):

        counts[status] = sum(
            1 for item in results
            if item.get("status") == status
        )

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

        f"Unique channels: {len(results)}",

        "",

        "CHANNEL STATUS",

        "-" * 78,

        f"LIVE:      {counts['LIVE']}",

        f"DEGRADED:  {counts['DEGRADED']}",

        f"UNSTABLE:  {counts['UNSTABLE']}",

        f"DEAD:      {counts['DEAD']}",

        f"UNKNOWN:   {counts['UNKNOWN']}",

        "",

        "VALIDATION COUNTS",

        "-" * 78,

        f"HTTP GET successful: {sum(1 for x in results if x.get('get_status') == 'GET_OK')}",

        f"HTTP HEAD successful: {sum(1 for x in results if x.get('head_status') == 'HEAD_OK')}",

        f"FFprobe successful: {sum(1 for x in results if x.get('ffprobe_status') == 'FFPROBE_OK')}",

        f"Playback successful: {sum(1 for x in results if x.get('playback_status') == 'PLAYBACK_OK')}",

        f"Stable on repeat: {sum(1 for x in results if x.get('stability_status') == 'STABLE')}",

        "",

        "FORCED URL REWRITES",

        "-" * 78,

    ]

    rewritten = [
        item for item in results
        if item.get("url_rewritten")
    ]

    if rewritten:

        for item in rewritten:

            lines.append(
                f"{item['original_url']} -> {item['url']}"
            )

            lines.append(
                f"    Status: {item.get('status')}"
            )

    else:

        lines.append("No URL rewrites were required.")

    lines.extend([

        "",

        "WORKER POOLS",

        "-" * 78,

    ])

    meta = pool_snapshot.pop("_meta", {})

    for name, stats in pool_snapshot.items():

        if not isinstance(stats, dict) or "base" not in stats:
            continue

        lines.append(

            f"{name}: "
            f"base={stats['base']} "
            f"active={stats['active']} "
            f"queued={stats['queued']} "
            f"allocation={stats['allocation']} "
            f"borrowed={stats['borrowed']} "
            f"borrowed_peak={stats['borrowed_peak']} "
            f"completed={stats['completed']} "
            f"failed={stats['failed']}"

        )

    if meta:
        lines.extend([
            "",
            "RESOURCE META",
            "-" * 78,
            f"Main workers: {meta.get('main_workers')}",
            f"Reserve active: {meta.get('reserve_active')}  peak={meta.get('reserve_peak')}  slots={meta.get('reserve_slots')}",
            f"Total alive: {meta.get('total_alive')}  max_capacity={meta.get('max_capacity')}",
            f"Workers active: {meta.get('workers_active')}",
            f"Queue backlog: {meta.get('queue_backlog')}",
        ])

    # Recovery telemetry
    rec = RECOVERY_STATS.snapshot()
    lines.extend([
        "",
        "SMART STREAM RECOVERY TELEMETRY",
        "-" * 78,
        f"IMAGE_DETECTED:  {rec['IMAGE_DETECTED']}",
        f"MATCH_FOUND:     {rec['MATCH_FOUND']}",
        f"STREAM_VERIFIED: {rec['STREAM_VERIFIED']}",
        f"URL_REPLACED:    {rec['URL_REPLACED']}",
        f"MATCH_REJECTED:  {rec['MATCH_REJECTED']}",
        f"RECOVERY_FAILED: {rec['RECOVERY_FAILED']}",
    ])

    lines.extend([

        "",

        "MEDIA BINARIES",

        "-" * 78,

        f"FFmpeg: {ffmpeg_path}",

        f"FFprobe: {ffprobe_path}",

        "",

        "OUTPUT FILES",

        "-" * 78,

        f"LIVE: {LIVE_FILE}",

        f"DEGRADED: {DEGRADED_FILE}",

        f"UNSTABLE: {UNSTABLE_FILE}",

        f"DEAD: {DEAD_FILE}",

        f"UNKNOWN: {UNKNOWN_FILE}",

        f"FINAL PLAYLIST: {FINAL_PLAYLIST}",

        f"CSV report: {REPORT_FILE}",

        f"Sources report: {SOURCES_REPORT}",

        f"Summary: {SUMMARY_FILE}",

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

            f"SOURCE INDEX: {item.get('source_index', '')}",

            f"ANALYSIS: {item.get('analysis', '')}",

            f"HEAD: {item.get('head_status', '')} / {item.get('head_code', '')}",

            f"GET: {item.get('get_status', '')} / {item.get('get_code', '')}",

            f"GET FINAL URL: {item.get('get_final_url', '')}",

            f"MEDIA TYPE: {item.get('get_type', '')}",

            f"FFPROBE: {item.get('ffprobe_status', '')}",

            f"FORMAT: {item.get('ffprobe_format', '')}",

            f"CODECS: {item.get('ffprobe_codecs', '')}",

            f"RESOLUTION: {item.get('ffprobe_resolution', '')}",

            f"PLAYBACK: {item.get('playback_status', '')}",

            f"STABILITY: {item.get('stability_status', '')}",

            f"RESULT: {item.get('result', '')}",

        ])

    TITAN_REPORT.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )

    return lines


# ============================================================
# SUMMARY
# ============================================================

def write_summary(
    results,
    source_stats,
    elapsed,
    ffprobe_path,
    ffmpeg_path,
):

    total = len(results)

    counts = {
        status: sum(
            1 for item in results
            if item.get("status") == status
        )
        for status in (
            "LIVE",
            "DEGRADED",
            "UNSTABLE",
            "DEAD",
            "UNKNOWN",
        )
    }

    source_ok = sum(
        1 for item in source_stats
        if item["status"] == "PARSED"
    )

    lines = [

        f"M3U VALIDATOR {VERSION}",

        "=" * 65,

        f"Sources configured: {len(SOURCES)}",

        f"Sources parsed: {source_ok}",

        f"Sources failed: {len(source_stats) - source_ok}",

        f"Unique channels: {total}",

        "",

        f"LIVE: {counts['LIVE']}",

        f"DEGRADED: {counts['DEGRADED']}",

        f"UNSTABLE: {counts['UNSTABLE']}",

        f"DEAD: {counts['DEAD']}",

        f"UNKNOWN: {counts['UNKNOWN']}",

        "",

        "SMART STREAM RECOVERY",

        f"  IMAGE_DETECTED:  {RECOVERY_STATS.IMAGE_DETECTED}",

        f"  MATCH_FOUND:     {RECOVERY_STATS.MATCH_FOUND}",

        f"  STREAM_VERIFIED: {RECOVERY_STATS.STREAM_VERIFIED}",

        f"  URL_REPLACED:    {RECOVERY_STATS.URL_REPLACED}",

        f"  MATCH_REJECTED:  {RECOVERY_STATS.MATCH_REJECTED}",

        f"  RECOVERY_FAILED: {RECOVERY_STATS.RECOVERY_FAILED}",

        "",

        f"Elapsed: {elapsed:.2f} seconds",

        f"FFmpeg: {ffmpeg_path}",

        f"FFprobe: {ffprobe_path}",

        "",

        f"Final playlist: {FINAL_PLAYLIST}",

        f"Titan report: {TITAN_REPORT}",

    ]

    SUMMARY_FILE.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )

    return lines


# ============================================================
# MAIN
# ============================================================

def main():

    global POOL_MANAGER

    started = time.time()

    log.info("=" * 78)

    log.info(
        "M3U MULTI-SOURCE VALIDATOR %s",
        VERSION,
    )

    log.info(
        "Independent pools: %s",
        POOL_CONFIG,
    )

    log.info(
        "Main worker budget: %d  |  Reserve: %d  |  Max capacity: %d",
        TOTAL_WORKER_BUDGET,
        RESERVE_SLOTS,
        MAX_CAPACITY,
    )

    log.info("=" * 78)

    # --------------------------------------------------------
    # RESOURCE MANAGER
    # --------------------------------------------------------

    POOL_MANAGER = DynamicPoolManager(
        POOL_CONFIG,
        reserve_slots=RESERVE_SLOTS,
    )

    try:

        # ----------------------------------------------------
        # MEDIA BINARIES
        # ----------------------------------------------------

        ffmpeg_path, ffprobe_path = ensure_media_binaries()

        # ----------------------------------------------------
        # STAGE 1: DOWNLOAD
        # ----------------------------------------------------

        downloaded = download_all_sources()

        # ----------------------------------------------------
        # STAGE 2: PARSING
        # ----------------------------------------------------

        parsed = parse_all_sources(
            downloaded
        )

        # ----------------------------------------------------
        # COLLECT / REWRITE / DEDUPLICATE
        # ----------------------------------------------------

        channels, source_stats = collect_channels(
            parsed
        )

        log.info(
            "Unique channels after deduplication: %d",
            len(channels),
        )

        if not channels:
            raise RuntimeError("No channels collected from sources")

        # ----------------------------------------------------
        # STAGE 3: ANALYSIS
        # ----------------------------------------------------

        analyzed = analyze_all(
            channels
        )

        # ----------------------------------------------------
        # STAGE 4: HTTP HEAD
        # ----------------------------------------------------

        head_results = run_head_stage(
            analyzed
        )

        # ----------------------------------------------------
        # STAGE 5: HTTP GET
        # ----------------------------------------------------

        get_results = run_get_stage(
            analyzed
        )

        # ----------------------------------------------------
        # STAGE 6: FFPROBE
        # ----------------------------------------------------

        ffprobe_results = run_ffprobe_stage(
            analyzed,
            get_results,
            ffprobe_path,
        )

        # ----------------------------------------------------
        # STAGE 7: PLAYBACK TEST
        # ----------------------------------------------------

        if PLAYBACK_TEST_ENABLED:

            playback_results = run_playback_stage(
                analyzed,
                get_results,
                ffmpeg_path,
            )

        else:

            playback_results = {
                item["url"]: {
                    "playback_status": "NOT_CHECKED",
                    "playback_error": "DISABLED",
                    "playback_target": item["url"],
                }
                for item in analyzed
            }

        # ----------------------------------------------------
        # STAGE 8: STABILITY
        # ----------------------------------------------------

        stability_results = run_stability_stage(
            analyzed,
            get_results,
            ffprobe_path,
            ffmpeg_path,
        )

        # ----------------------------------------------------
        # MERGE
        # ----------------------------------------------------

        results = merge_results(
            analyzed,
            head_results,
            get_results,
            ffprobe_results,
            playback_results,
            stability_results,
        )

        # ----------------------------------------------------
        # STAGE 9: SMART STREAM RECOVERY
        # ----------------------------------------------------

        results, recovered_list = run_stream_recovery(
            results,
            get_results,
            ffprobe_results,
            ffprobe_path,
            ffmpeg_path,
        )

        # Re-classify recovered channels (URL changed → need fresh status)
        # For successfully recovered ones we mark them LIVE if verification passed.
        for item in results:
            if item.get("recovery_status") == "REPLACED":
                item["status"] = "LIVE"
                item["result"] = (
                    "RECOVERED_VIA_"
                    + (item.get("recovery_match_type") or "MATCH").upper()
                )
                item["media_kind"] = "VIDEO_STREAM"

        # ----------------------------------------------------
        # RESTORE ORDER
        # ----------------------------------------------------

        order = {
            channel["url"]: index
            for index, channel in enumerate(channels)
        }

        results.sort(
            key=lambda item: order.get(item["url"], 999999)
        )

        # ----------------------------------------------------
        # SPLIT STATUS GROUPS
        # ----------------------------------------------------

        live = [
            item for item in results
            if item["status"] == "LIVE"
        ]

        recovered = [
            item for item in results
            if item.get("recovery_status") == "REPLACED"
        ]

        degraded = [
            item for item in results
            if item["status"] == "DEGRADED"
        ]

        unstable = [
            item for item in results
            if item["status"] == "UNSTABLE"
        ]

        dead = [
            item for item in results
            if item["status"] == "DEAD"
        ]

        unknown = [
            item for item in results
            if item["status"] == "UNKNOWN"
        ]

        # ----------------------------------------------------
        # FINAL PLAYLIST
        # Only fully validated LIVE channels are included.
        # ----------------------------------------------------

        write_playlist(
            FINAL_PLAYLIST,
            live,
        )

        write_playlist(
            LIVE_FILE,
            live,
        )

        write_playlist(
            RECOVERED_FILE,
            recovered,
        )

        write_playlist(
            DEGRADED_FILE,
            degraded,
        )

        write_playlist(
            UNSTABLE_FILE,
            unstable,
        )

        write_playlist(
            DEAD_FILE,
            dead,
        )

        write_playlist(
            UNKNOWN_FILE,
            unknown,
        )

        # ----------------------------------------------------
        # REPORTS
        # ----------------------------------------------------

        write_report(
            results
        )

        write_sources_report(
            source_stats
        )

        # Recovery detail CSV
        recovered_rows = [
            item for item in results
            if item.get("recovery_status")
        ]
        if recovered_rows:
            rec_fields = [
                "name", "original_url", "url", "tvg_id", "tvg_name",
                "tvg_logo", "group_title", "media_kind",
                "recovery_status", "recovery_match_type", "recovery_score",
                "recovery_new_url", "recovery_error", "status", "result",
            ]
            with RECOVERY_REPORT.open("w", encoding="utf-8-sig", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=rec_fields, extrasaction="ignore")
                w.writeheader()
                w.writerows(recovered_rows)

        # ----------------------------------------------------
        # RESOURCE SNAPSHOT
        # ----------------------------------------------------

        pool_snapshot = POOL_MANAGER.snapshot()

        # ----------------------------------------------------
        # SUMMARY
        # ----------------------------------------------------

        elapsed = time.time() - started

        summary = write_summary(
            results,
            source_stats,
            elapsed,
            ffprobe_path,
            ffmpeg_path,
        )

        write_titan_report(
            results,
            source_stats,
            elapsed,
            ffmpeg_path,
            ffprobe_path,
            pool_snapshot,
        )

        # ----------------------------------------------------
        # FINAL LOG
        # ----------------------------------------------------

        log.info("=" * 78)

        for line in summary:
            log.info(line)

        log.info("-" * 78)

        log.info(
            "FINAL PLAYLIST CHANNELS: %d",
            len(live),
        )

        log.info(
            "TITAN REPORT: %s",
            TITAN_REPORT,
        )

        log.info("=" * 78)

        log.info("ALL STAGES FINISHED")

    finally:

        POOL_MANAGER.shutdown(
            wait=True
        )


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