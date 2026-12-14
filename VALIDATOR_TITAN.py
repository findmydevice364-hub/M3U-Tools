#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U MULTI-SOURCE VALIDATOR TITAN
Version 4.4.2 FULL

REMOTE SOURCES (original + expansions + additional)
7 INDEPENDENT LOGICAL WORKER POOLS
DYNAMIC CAPACITY BORROWING
PLAYBACK TEST
FORCED HOST REWRITE
STABILITY CHECK
DETAILED TITAN REPORT

Built-in extensions (formerly separate additive module):
  * raw M3U indexing before legacy deduplication (duplicates retained)
  * static-image detection by URL extension, MIME, magic bytes and FFprobe
  * LIVE veto when a static image is detected
  * conservative cross-source channel matching and recovery
  * recovery only after full LIVE + moving-video confirmation
  * additive CSV/M3U/audit reports
  * IMAGE_RECOVERY pool + capacity planning (base 365, max 465)

Pools:
    DOWNLOAD         45
    PARSING          45
    ANALYSIS         45
    HTTP_GET         55
    HTTP_HEAD        55
    FFPROBE          75
    IMAGE_RECOVERY   45

The pools have independent queues and independent statistics.
The total concurrent task limit is the sum of their configured capacities.
Unused capacity is dynamically borrowed by overloaded queues.

Python >= 3.10
"""

from __future__ import annotations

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
import html
import signal
import atexit
import traceback as traceback_mod
import hashlib

from pathlib import Path
from collections import deque
from concurrent.futures import Future
from urllib.parse import urlsplit, urlunsplit, urljoin
from concurrent.futures import as_completed
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence
from datetime import datetime, timezone

import requests


# ============================================================
# CONFIGURATION
# ============================================================

VERSION = "4.4.2 TITAN"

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

# Live telemetry for independent TITAN_for_TITAN monitor
LIVE_STATE_FILE = OUTPUT_DIR / "TITAN_LIVE_STATE.json"
PID_FILE = Path("titan.pid")
EXIT_CODE_FILE = Path("titan.exit")

# Unique id for this process run (protects monitor against PID reuse)
import uuid as _uuid_mod
RUN_ID = f"{int(time.time())}-{_uuid_mod.uuid4().hex[:12]}"

# Shared progress visible to the external monitor
_TELEMETRY = {
    "current_stage": "INIT",
    "stage_number": 0,
    "channels_total": 0,
    "raw_records": 0,
    "extra": {},
}
_TELEMETRY_LOCK = threading.Lock()
_TELEMETRY_STOP = threading.Event()

# Crash / session outcome written into live state for the external monitor
_SESSION_OUTCOME = {
    "status": "RUNNING",  # RUNNING | SUCCESS | FAILED | CRASH | ABORTED | TIMEOUT
    "exit_code": None,
    "error": None,
    "traceback": None,
}


def mark_session_outcome(status: str, exit_code=None, error=None, tb=None) -> None:
    """Record session outcome for crash-safe telemetry (never raises)."""
    try:
        with _TELEMETRY_LOCK:
            _SESSION_OUTCOME["status"] = status
            if exit_code is not None:
                _SESSION_OUTCOME["exit_code"] = exit_code
            if error is not None:
                _SESSION_OUTCOME["error"] = str(error)[:2000]
            if tb is not None:
                _SESSION_OUTCOME["traceback"] = str(tb)[:8000]
            _TELEMETRY["session_status"] = status
            if exit_code is not None:
                _TELEMETRY["exit_code"] = exit_code
    except Exception:
        pass


def _crash_safe_dump(status: str, exit_code, error=None, tb=None) -> None:
    """Best-effort durable dump of live state + exit code on any exit path."""
    try:
        mark_session_outcome(status, exit_code=exit_code, error=error, tb=tb)
    except Exception:
        pass
    try:
        EXIT_CODE_FILE.write_text(str(exit_code if exit_code is not None else 1), encoding="utf-8")
    except Exception:
        pass
    try:
        write_live_state(force=True)
    except Exception:
        pass
    try:
        stop_telemetry_thread()
    except Exception:
        pass


def _install_crash_protection() -> None:
    """
    Install process-wide crash protection:
      - sys.excepthook for uncaught exceptions
      - threading.excepthook for worker thread crashes (3.8+)
      - atexit final flush
      - SIGTERM / SIGINT handlers that dump state before exit
    SIGKILL cannot be caught — therefore live state is written incrementally
    throughout the run.
    """
    import atexit

    def _atexit_flush():
        try:
            # If still RUNNING at process exit without explicit SUCCESS, mark FAILED
            with _TELEMETRY_LOCK:
                st = _SESSION_OUTCOME.get("status") or "RUNNING"
            if st == "RUNNING":
                mark_session_outcome("FAILED", exit_code=1, error="atexit: process ended while still RUNNING")
            write_live_state(force=True)
        except Exception:
            pass

    atexit.register(_atexit_flush)

    def _excepthook(exc_type, exc, tb):
        try:
            import traceback as _tb
            text = "".join(_tb.format_exception(exc_type, exc, tb))
            mark_session_outcome(
                "CRASH",
                exit_code=1,
                error=repr(exc),
                tb=text,
            )
            _crash_safe_dump("CRASH", 1, error=repr(exc), tb=text)
            try:
                log.error("UNCAUGHT EXCEPTION — crash dump written\n%s", text)
            except Exception:
                pass
        except Exception:
            pass
        # Chain to default
        sys.__excepthook__(exc_type, exc, tb)

    sys.excepthook = _excepthook

    if hasattr(threading, "excepthook"):
        def _thread_excepthook(args):
            try:
                import traceback as _tb
                text = "".join(_tb.format_exception(args.exc_type, args.exc_value, args.exc_traceback))
                mark_session_outcome(
                    "CRASH",
                    exit_code=1,
                    error=f"thread={getattr(args, 'thread', None)}: {args.exc_value!r}",
                    tb=text,
                )
                write_live_state(force=True)
                try:
                    log.error("WORKER THREAD CRASH: %s", args.exc_value)
                except Exception:
                    pass
            except Exception:
                pass
        threading.excepthook = _thread_excepthook

    def _signal_handler(signum, frame):
        name = signal.Signals(signum).name if hasattr(signal, "Signals") else str(signum)
        code = 130 if signum == signal.SIGINT else 143
        status = "ABORTED"
        try:
            log.warning("Signal %s received — emergency telemetry dump", name)
        except Exception:
            pass
        _crash_safe_dump(status, code, error=f"signal {name}")
        # Restore default and re-raise for normal termination
        signal.signal(signum, signal.SIG_DFL)
        os.kill(os.getpid(), signum)

    try:
        signal.signal(signal.SIGTERM, _signal_handler)
        signal.signal(signal.SIGINT, _signal_handler)
    except Exception:
        pass


# Install as early as practical (after helpers that write_live_state needs exist,
# actual install is deferred to after write_live_state is defined — see below).

# ------------------------------------------------------------
# SEVEN INDEPENDENT POOLS
# These are each pool's base capacity.
# ------------------------------------------------------------

POOL_CONFIG = {
    "DOWNLOAD": 45,
    "PARSING": 45,
    "EXACT_DEDUPLICATION": 50,
    "STRICT_18_PLUS": 50,
    "ANALYSIS": 45,
    "HTTP_GET": 55,
    "HTTP_HEAD": 55,
    "FFPROBE": 60,          # reduced: heavy decode moved to PLAYBACK
    "PLAYBACK": 25,         # independent FFmpeg decode pool
    "STABILITY": 20,        # independent stability pool
    "IMAGE_RECOVERY": 45,
}

TOTAL_WORKER_BUDGET = sum(POOL_CONFIG.values())

# Capacity planning:
# base = sum of all pool bases; max = base + reserve
EXPECTED_V4_POOL_CONFIG = {
    "DOWNLOAD": 45,
    "PARSING": 45,
    "ANALYSIS": 45,
    "HTTP_GET": 55,
    "HTTP_HEAD": 55,
    "FFPROBE": 60,
}
TITAN_ADDITIONAL_POOL_CONFIG = {
    "IMAGE_RECOVERY": 45,
    "EXACT_DEDUPLICATION": 50,
    "STRICT_18_PLUS": 50,
    "PLAYBACK": 25,
    "STABILITY": 20,
}
TITAN_ADDITIONAL_RESERVE_WORKERS = 100
TITAN_EXPECTED_BASE_WORKERS = sum(POOL_CONFIG.values())  # 495
TITAN_EXPECTED_MAX_WORKERS = TITAN_EXPECTED_BASE_WORKERS + TITAN_ADDITIONAL_RESERVE_WORKERS

# Hard cap on concurrent FFmpeg/FFprobe child processes (independent of pool size)
MAX_CONCURRENT_FFMPEG = 20
MAX_CONCURRENT_FFPROBE = 40
_FFMPEG_SEM = threading.Semaphore(MAX_CONCURRENT_FFMPEG)
_FFPROBE_SEM = threading.Semaphore(MAX_CONCURRENT_FFPROBE)

# Output for 18+ audit
REMOVED_18_PLUS_FILE = OUTPUT_DIR / "REMOVED_18_PLUS.m3u"

# ------------------------------------------------------------
# DYNAMIC RESOURCE MANAGEMENT
# ------------------------------------------------------------

# The manager does not combine the queues.
# It only reallocates unused execution capacity.

DYNAMIC_BORROWING = True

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
# FFmpeg protocol I/O timeout (microseconds) — abort hung network reads
PLAYBACK_RW_TIMEOUT_US = 15_000_000

STABILITY_CHECK_ENABLED = True
STABILITY_PASSES = 2
STABILITY_INTERVAL = 3

# Heartbeat / telemetry schema
TELEMETRY_SCHEMA_VERSION = "1.5.0"
_HEARTBEAT_COUNTER = 0
_PROGRESS_COUNTER = 0
_LAST_PROGRESS_MONO = time.monotonic()
_PEAK_RSS_BYTES = 0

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
# REMOTE SOURCES (original + expansions + additional)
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

    # ========================================================
    # TITAN ADDITIONAL SOURCES
    # ========================================================

    "https://raw.githubusercontent.com/TeaFaris/ru-iptv/main/playlist.m3u.m3u8",
    "https://raw.githubusercontent.com/dearbulut/iptv/main/playlists/best.m3u",
    "https://raw.githubusercontent.com/findmydevice364-hub/zala/refs/heads/main/donors_uz.m3u",

    # ========================================================
    # ADDITIONAL DONORS — RAFAIL1982 / IPTVru_Ver_2 / DIMONOVICH
    # ========================================================

    # RAFAIL1982
    "https://raw.githubusercontent.com/Rafail1082GitHUB/rafail1982.ru/main/PODAROK.m3u8",
    "https://raw.githubusercontent.com/Rafail1082GitHUB/rafail1982.ru/main/RAIMOND.m3u8",

    # IPTVru_Ver_2 — OWN REPOSITORY
    "https://raw.githubusercontent.com/findmydevice364-hub/IPTVru_Ver_2/gh-pages-2/mega_iptv_output%2Fmega_all_streams.m3u",

    # DIMONOVICH — MIRRORED IN OWN M3U-TOOLS REPOSITORY
    "https://raw.githubusercontent.com/findmydevice364-hub/M3U-Tools/main/Dimonovich%2Fmain%2FTV.m3u",

]


# ============================================================
# LOGGING
# ============================================================



# Console + file so TITAN_for_TITAN can follow the log without external redirect.
_LOG_FORMAT = "%(asctime)s [%(levelname)-7s] %(message)s"
_LOG_DATEFMT = "%Y-%m-%d %H:%M:%S"

logging.basicConfig(
    level=logging.INFO,
    format=_LOG_FORMAT,
    datefmt=_LOG_DATEFMT,
)

log = logging.getLogger("M3U_TITAN")

# File handler for independent monitor (read-only tail)
_TITAN_LOG_FILE = OUTPUT_DIR / "titan.log"
try:
    _fh = logging.FileHandler(_TITAN_LOG_FILE, encoding="utf-8")
    _fh.setLevel(logging.INFO)
    _fh.setFormatter(logging.Formatter(_LOG_FORMAT, datefmt=_LOG_DATEFMT))
    log.addHandler(_fh)
except OSError:
    pass


# ============================================================
# LIVE TELEMETRY (for TITAN_for_TITAN independent monitor)
# ============================================================

def _atomic_write_json(path: Path, data: dict) -> None:
    """Write JSON atomically so the monitor never sees a partial file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    text = json.dumps(data, ensure_ascii=False, indent=2, default=str)
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def set_telemetry_stage(stage_number: int, stage_name: str, **extra) -> None:
    """
    Update current stage visible to the external monitor.
    Records millisecond-precision start; previous stage is closed with actual duration.
    """
    now_mono = time.monotonic()
    now_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    with _TELEMETRY_LOCK:
        stages = _TELEMETRY.setdefault("stages", {})
        prev_num = _TELEMETRY.get("stage_number")
        prev_name = _TELEMETRY.get("current_stage")
        if prev_name and prev_num is not None and (prev_num, prev_name) != (stage_number, stage_name):
            key = f"{prev_num}:{prev_name}"
            entry = stages.setdefault(key, {
                "number": prev_num,
                "name": prev_name,
            })
            if "start_mono" in entry and "end_mono" not in entry:
                entry["end_mono"] = now_mono
                entry["end_utc"] = now_utc
                entry["actual_seconds"] = round(now_mono - entry["start_mono"], 6)
                entry["status"] = "COMPLETED"

        key = f"{stage_number}:{stage_name}"
        entry = stages.setdefault(key, {
            "number": stage_number,
            "name": stage_name,
        })
        if "start_mono" not in entry:
            entry["start_mono"] = now_mono
            entry["start_utc"] = now_utc
            entry["status"] = "RUNNING"
        entry.update(extra)

        _TELEMETRY["stage_number"] = stage_number
        _TELEMETRY["current_stage"] = stage_name
        if extra:
            _TELEMETRY["extra"].update(extra)


def close_telemetry_stage(ops_done: int | None = None, **extra) -> None:
    """Mark the current stage completed with optional operation count."""
    now_mono = time.monotonic()
    now_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    with _TELEMETRY_LOCK:
        num = _TELEMETRY.get("stage_number")
        name = _TELEMETRY.get("current_stage")
        if num is None or not name:
            return
        key = f"{num}:{name}"
        stages = _TELEMETRY.setdefault("stages", {})
        entry = stages.setdefault(key, {"number": num, "name": name})
        if "start_mono" in entry and "end_mono" not in entry:
            entry["end_mono"] = now_mono
            entry["end_utc"] = now_utc
            entry["actual_seconds"] = round(now_mono - entry["start_mono"], 6)
        entry["status"] = "COMPLETED"
        if ops_done is not None:
            entry["operations"] = ops_done
            planned = entry.get("operations_planned") or ops_done
            actual = entry.get("actual_seconds") or 0.0
            if actual > 0 and ops_done:
                entry["ops_per_second"] = round(ops_done / actual, 6)
            entry["eta_seconds"] = 0.0
            entry["estimated_total_seconds"] = actual
        entry.update(extra)
        _TELEMETRY["last_successful_stage"] = name
        _TELEMETRY["progress_counter"] = int(_TELEMETRY.get("progress_counter") or 0) + 1
        _TELEMETRY["last_progress_utc"] = now_utc


# Map stage names to pool names for live progress / ETA
_STAGE_POOL_HINTS = {
    "DOWNLOAD": "DOWNLOAD",
    "PARSING": "PARSING",
    "EXACT_DEDUPLICATION": "EXACT_DEDUPLICATION",
    "STRICT_18_PLUS_CLEANUP": "STRICT_18_PLUS",
    "ANALYSIS": "ANALYSIS",
    "HTTP_HEAD": "HTTP_HEAD",
    "HTTP_GET": "HTTP_GET",
    "FFPROBE": "FFPROBE",
    "PLAYBACK_TEST": "PLAYBACK",
    "STABILITY_CHECK": "STABILITY",
    "IMAGE_RECOVERY_POOL": "IMAGE_RECOVERY",
}


def assign_channel_id(channel: dict, index: int) -> dict:
    """
    Unique stable id per record. Same URL + different EXTINF remain distinct.
    Used as key in result dicts so merge never collapses different channels.
    """
    if channel.get("channel_id"):
        return channel
    # Prefer raw pair for stability across rewrite
    raw_ext = channel.get("raw_extinf") or channel.get("extinf") or ""
    raw_url = channel.get("raw_url") or channel.get("original_url") or channel.get("url") or ""
    digest = hashlib.sha1(
        f"{index}\0{raw_ext}\0{raw_url}".encode("utf-8", errors="replace")
    ).hexdigest()[:16]
    channel["channel_id"] = f"ch_{index}_{digest}"
    channel["channel_index"] = index
    return channel


def channel_key(channel: dict) -> str:
    """Lookup key for result maps: channel_id if present, else url (legacy)."""
    return channel.get("channel_id") or channel.get("url") or ""


def _estimate_eta(entry: dict, pools: dict) -> None:
    """
    Fill ops_per_second / eta_seconds / estimated_total_seconds on a running stage.
    Uses operations_done vs operations_planned when available, else pool completed.
    """
    if entry.get("status") != "RUNNING":
        return
    start = entry.get("start_mono")
    if not start:
        return
    elapsed = max(0.001, time.monotonic() - start)
    planned = entry.get("operations_planned")
    done = entry.get("operations")
    if done is None:
        pool_name = _STAGE_POOL_HINTS.get(str(entry.get("name") or ""))
        if pool_name and pool_name in pools:
            done = pools[pool_name].get("completed")
            entry["operations"] = done
    if not done or done <= 0:
        return
    rate = done / elapsed
    entry["ops_per_second"] = round(rate, 6)
    if planned and planned > done and rate > 0:
        remaining = planned - done
        eta = remaining / rate
        entry["eta_seconds"] = round(eta, 6)
        entry["estimated_total_seconds"] = round(elapsed + eta, 6)
    elif planned and planned > 0 and rate > 0:
        entry["eta_seconds"] = 0.0
        entry["estimated_total_seconds"] = round(max(elapsed, planned / rate), 6)


def update_telemetry(**kwargs) -> None:
    """Update arbitrary progress counters for the monitor."""
    with _TELEMETRY_LOCK:
        for key, value in kwargs.items():
            if key == "extra" and isinstance(value, dict):
                _TELEMETRY["extra"].update(value)
            else:
                _TELEMETRY[key] = value


def write_live_state(force: bool = False) -> None:
    """
    Snapshot current pool + progress state for TITAN_for_TITAN.
    Safe to call from any thread. Never raises into the main pipeline.
    """
    try:
        pools = {}
        reserve = {}
        if POOL_MANAGER is not None:
            try:
                snap = POOL_MANAGER.snapshot()
                reserve = snap.pop("_reserve", {}) or {}
                pools = snap
            except Exception:
                pools = {}
                reserve = {}

        with _TELEMETRY_LOCK:
            stages_out = {}
            for key, entry in (_TELEMETRY.get("stages") or {}).items():
                item = dict(entry)
                if item.get("status") == "RUNNING" and "start_mono" in item:
                    item["elapsed_seconds"] = round(
                        time.monotonic() - item["start_mono"], 6
                    )
                    _estimate_eta(item, pools)
                stages_out[key] = item
            outcome = dict(_SESSION_OUTCOME)
            global _HEARTBEAT_COUNTER, _PEAK_RSS_BYTES
            _HEARTBEAT_COUNTER += 1
            # Best-effort RSS of this process
            rss = 0
            try:
                with open("/proc/self/status", "r", encoding="utf-8") as f:
                    for line in f:
                        if line.startswith("VmRSS:"):
                            rss = int(line.split()[1]) * 1024
                            break
            except Exception:
                pass
            if rss > _PEAK_RSS_BYTES:
                _PEAK_RSS_BYTES = rss

            # Count active media children via /proc if possible
            active_ffmpeg = 0
            active_ffprobe = 0
            try:
                for entry in os.listdir("/proc"):
                    if not entry.isdigit():
                        continue
                    try:
                        with open(f"/proc/{entry}/comm", "r", encoding="utf-8") as cf:
                            name = cf.read().strip().lower()
                        if name == "ffmpeg":
                            active_ffmpeg += 1
                        elif name == "ffprobe":
                            active_ffprobe += 1
                    except Exception:
                        continue
            except Exception:
                pass

            state = {
                "utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "version": VERSION,
                "telemetry_schema_version": TELEMETRY_SCHEMA_VERSION,
                "pid": os.getpid(),
                "run_id": RUN_ID,
                "session_status": outcome.get("status", "RUNNING"),
                "session_error": outcome.get("error"),
                "session_traceback": outcome.get("traceback"),
                "exit_code": outcome.get("exit_code"),
                "current_stage": _TELEMETRY.get("current_stage", "UNKNOWN"),
                "stage_number": _TELEMETRY.get("stage_number", 0),
                "last_successful_stage": _TELEMETRY.get("last_successful_stage"),
                "channels_total": _TELEMETRY.get("channels_total", 0),
                "raw_records": _TELEMETRY.get("raw_records", 0),
                "exact_duplicates_removed": _TELEMETRY.get("exact_duplicates_removed", 0),
                "adult_18_plus_removed": _TELEMETRY.get("adult_18_plus_removed", 0),
                "records_retained": _TELEMETRY.get("records_retained", 0),
                "heartbeat_timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "heartbeat_counter": _HEARTBEAT_COUNTER,
                "last_progress_timestamp": _TELEMETRY.get("last_progress_utc"),
                "last_progress_counter": _TELEMETRY.get("progress_counter", 0),
                "memory_usage_mb": round(rss / (1024 * 1024), 2) if rss else None,
                "peak_memory_mb": round(_PEAK_RSS_BYTES / (1024 * 1024), 2) if _PEAK_RSS_BYTES else None,
                "active_threads": threading.active_count(),
                "active_ffmpeg": active_ffmpeg,
                "active_ffprobe": active_ffprobe,
                "extra": dict(_TELEMETRY.get("extra") or {}),
                "stages": stages_out,
                "pools": pools,
                "reserve": reserve,
                "running": POOL_MANAGER is not None and getattr(POOL_MANAGER, "running", False),
            }

        _atomic_write_json(LIVE_STATE_FILE, state)
        if not getattr(write_live_state, "_announced", False):
            write_live_state._announced = True
            try:
                log.info(
                    "LIVE_STATE path: %s (run_id=%s stage=%s)",
                    LIVE_STATE_FILE.resolve(),
                    RUN_ID,
                    state.get("current_stage"),
                )
            except Exception:
                pass
    except Exception as exc:
        # Telemetry must never break the validator.
        try:
            log.warning("live state write failed: %s", exc)
        except Exception:
            pass


def _telemetry_loop(interval: float = 2.0) -> None:
    """Background thread: keep TITAN_LIVE_STATE.json fresh while running."""
    while not _TELEMETRY_STOP.wait(interval):
        write_live_state()


def start_telemetry_thread(interval: float = 1.0) -> threading.Thread:
    t = threading.Thread(
        target=_telemetry_loop,
        args=(interval,),
        name="TITAN-TELEMETRY",
        daemon=True,
    )
    t.start()
    return t


def stop_telemetry_thread() -> None:
    _TELEMETRY_STOP.set()
    write_live_state(force=True)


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
# EXTENDED FUNCTIONS (V4.4) — raw index, image detect, recovery, reports
# ============================================================

# ---------------------------------------------------------------------------
# Additive sources and capacity plan
# ---------------------------------------------------------------------------


def extend_pool_config(original: Mapping[str, int]) -> dict[str, int]:
    """Copy the existing pool map and add IMAGE_RECOVERY without changing old pools."""
    for name, count in EXPECTED_V4_POOL_CONFIG.items():
        if original.get(name) != count:
            raise ValueError(
                f"Legacy pool mismatch for {name}: expected {count}, "
                f"received {original.get(name)!r}"
            )
    result = dict(original)
    if "IMAGE_RECOVERY" in result:
        if result["IMAGE_RECOVERY"] != 45:
            raise ValueError("IMAGE_RECOVERY already exists with a different size")
    else:
        result.update(TITAN_ADDITIONAL_POOL_CONFIG)
    return result


def capacity_snapshot(pool_config: Mapping[str, int],
                      reserve_limit: int = TITAN_ADDITIONAL_RESERVE_WORKERS) -> dict[str, int]:
    """Describe base and maximum capacity; does not spawn worker threads."""
    if reserve_limit < 0:
        raise ValueError("reserve_limit cannot be negative")
    base = sum(int(v) for v in pool_config.values())
    return {
        "legacy_workers": sum(EXPECTED_V4_POOL_CONFIG.values()),
        "additional_workers": sum(
            int(v) for k, v in pool_config.items()
            if k not in EXPECTED_V4_POOL_CONFIG
        ),
        "base_workers": base,
        "reserve_limit": reserve_limit,
        "maximum_workers": base + reserve_limit,
    }


def reserve_spawn_target(pending_tasks: int, idle_workers: int,
                         reserve_active: int,
                         reserve_limit: int = TITAN_ADDITIONAL_RESERVE_WORKERS,
                         batch_size: int = 5) -> int:
    """Return how many reserve workers the existing manager should start now."""
    if min(pending_tasks, idle_workers, reserve_active, reserve_limit) < 0:
        raise ValueError("worker/task counts cannot be negative")
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    demand = max(0, pending_tasks - idle_workers)
    desired_total = min(
        reserve_limit,
        ((demand + batch_size - 1) // batch_size) * batch_size
    )
    return max(0, desired_total - reserve_active)


# ---------------------------------------------------------------------------
# Raw M3U record model and parser
# ---------------------------------------------------------------------------

_ATTR_RE = re.compile(r"""([A-Za-z0-9_-]+)\s*=\s*(?:"((?:\\.|[^"])*)"|'([^']*)'|([^\s,]+))""")
_URL_RE = re.compile(r"^https?://", re.IGNORECASE)


@dataclass
class TitanRawM3URecord:
    source_index: int
    source_name: str
    record_index: int
    raw_extinf: str
    metadata_lines: list[str]
    stream_url: str
    attributes: dict[str, str] = field(default_factory=dict)
    channel_name: str = ""
    group_title: str = ""
    raw_prefix_lines: list[str] = field(default_factory=list)

    @property
    def tvg_id(self) -> str:
        return self.attributes.get("tvg-id", "").strip()

    @property
    def tvg_name(self) -> str:
        return self.attributes.get("tvg-name", "").strip()

    @property
    def country(self) -> str:
        return (self.attributes.get("tvg-country")
                or self.attributes.get("country") or "").strip()

    @property
    def language(self) -> str:
        return (self.attributes.get("tvg-language")
                or self.attributes.get("language") or "").strip()

    @property
    def region(self) -> str:
        return (self.attributes.get("tvg-region")
                or self.attributes.get("region") or "").strip()

    @property
    def timezone(self) -> str:
        return (
            self.attributes.get("tvg-timezone")
            or self.attributes.get("timezone")
            or self.attributes.get("tz")
            or ""
        ).strip()

    def effective_stream_url(self) -> str:
        """Stream URL after the same host rewrite used by the main pipeline."""
        rewritten, _changed = rewrite_url(self.stream_url)
        return rewritten

    def render(self, stream_url: Optional[str] = None, include_prefix: bool = False) -> str:
        """
        Render record; only stream URL can be changed.
        Global directives such as #EXTM3U are omitted from prefix by default
        so callers that already write #EXTM3U do not produce duplicates.
        """
        url = self.stream_url if stream_url is None else stream_url
        lines: list[str] = []
        if include_prefix:
            for raw in self.raw_prefix_lines:
                stripped = raw.strip().upper()
                if stripped.startswith("#EXTM3U") or stripped.startswith("#EXT-X-"):
                    continue
                lines.append(raw)
        lines.append(self.raw_extinf)
        lines.extend(self.metadata_lines)
        lines.append(url)
        return "\n".join(lines)


def _parse_extinf(line: str) -> tuple[dict[str, str], str, str]:
    attrs: dict[str, str] = {}
    for match in _ATTR_RE.finditer(line):
        key = match.group(1).lower()
        value = next((v for v in match.groups()[1:] if v is not None), "")
        attrs[key] = html.unescape(value.replace(r'\"', '"').replace(r"\\", "\\"))
    tail = line.split(",", 1)[1].strip() if "," in line else ""
    return attrs, tail, attrs.get("group-title", "")


def _normalise_source_item(item: Any, index: int) -> tuple[str, str]:
    if isinstance(item, tuple) and len(item) >= 2:
        return str(item[0]), str(item[1] or "")
    if isinstance(item, Mapping):
        name = item.get("source_name") or item.get("name") or item.get("url") or f"source_{index}"
        content = item.get("content")
        if content is None:
            content = item.get("text", "")
        return str(name), str(content or "")
    name = getattr(item, "source_name", None) or getattr(item, "name", None) or getattr(item, "url", None)
    content = getattr(item, "content", None)
    if content is None:
        content = getattr(item, "text", "")
    return str(name or f"source_{index}"), str(content or "")


def parse_raw_m3u_sources(sources: Iterable[Any]) -> list[TitanRawM3URecord]:
    """Index all source occurrences without deduplication.

    Accepts (source_name, text), mappings with source_name/content, or objects
    exposing name/url and content/text. Only a separate non-comment HTTP(S)
    line following EXTINF is considered the stream URL. tvg-logo is metadata.
    """
    records: list[TitanRawM3URecord] = []
    for source_index, item in enumerate(sources):
        source_name, content = _normalise_source_item(item, source_index)
        lines = content.replace("\r\n", "\n").replace("\r", "\n").split("\n")
        pending_extinf: Optional[str] = None
        pending_meta: list[str] = []
        prefix: list[str] = []
        record_index = 0

        for raw_line in lines:
            line = raw_line.strip()
            if not line:
                if pending_extinf is not None:
                    pending_meta.append(raw_line)
                elif not records or records[-1].source_index != source_index:
                    prefix.append(raw_line)
                continue

            if line.upper().startswith("#EXTINF:"):
                if pending_extinf is not None:
                    prefix.extend([pending_extinf, *pending_meta])
                pending_extinf = raw_line
                pending_meta = []
                continue

            if pending_extinf is not None:
                if line.startswith("#"):
                    pending_meta.append(raw_line)
                    continue
                if _URL_RE.match(line):
                    attrs, channel_name, group = _parse_extinf(pending_extinf.strip())
                    records.append(TitanRawM3URecord(
                        source_index=source_index,
                        source_name=source_name,
                        record_index=record_index,
                        raw_extinf=pending_extinf,
                        metadata_lines=list(pending_meta),
                        stream_url=line,
                        attributes=attrs,
                        channel_name=channel_name,
                        group_title=group,
                        raw_prefix_lines=list(prefix),
                    ))
                    record_index += 1
                    prefix = []
                    pending_extinf = None
                    pending_meta = []
                    continue
                pending_meta.append(raw_line)
                continue

            if line.startswith("#"):
                prefix.append(raw_line)

    return records


# ---------------------------------------------------------------------------
# Static-image detection
# ---------------------------------------------------------------------------

IMAGE_EXTENSIONS = {
    ".jpg", ".jpeg", ".jpe", ".png", ".gif", ".webp", ".bmp",
    ".tif", ".tiff", ".ico", ".avif", ".heic", ".heif", ".svg", ".apng",
}
IMAGE_MIME_TYPES = {
    "image/jpeg", "image/png", "image/gif", "image/webp", "image/bmp",
    "image/tiff", "image/x-icon", "image/vnd.microsoft.icon",
    "image/avif", "image/heic", "image/heif", "image/svg+xml", "image/apng",
}


def _magic_image_type(data: bytes) -> Optional[str]:
    if not data:
        return None
    if data.startswith(b"\xff\xd8\xff"):
        return "JPEG"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "PNG"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "GIF"
    if data.startswith(b"BM"):
        return "BMP"
    if data.startswith((b"II*\x00", b"MM\x00*")):
        return "TIFF"
    if data.startswith(b"\x00\x00\x01\x00"):
        return "ICO"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "WEBP"
    if len(data) >= 12 and data[4:8] == b"ftyp":
        brand = data[8:12]
        if brand in (b"avif", b"avis"):
            return "AVIF"
        if brand in (b"heic", b"heix", b"hevc", b"mif1", b"msf1"):
            return "HEIF"
    sample = data[:512].lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    if sample.startswith(b"<svg") or (sample.startswith(b"<?xml") and b"<svg" in sample):
        return "SVG"
    return None


def detect_static_image(url: str = "", content_type: str = "",
                        body: bytes = b"", ffprobe_format: str = "",
                        ffprobe_video_streams: Optional[int] = None) -> dict[str, Any]:
    """Return image evidence. Any positive signal must veto LIVE classification."""
    path = urlsplit(url).path.lower() if url else ""
    extension = Path(path).suffix.lower()
    mime = content_type.split(";", 1)[0].strip().lower()
    magic = _magic_image_type(body or b"")
    fmt = (ffprobe_format or "").lower()
    image_formats = (
        "image2", "mjpeg", "jpeg_pipe", "png_pipe", "gif", "webp_pipe",
        "bmp_pipe", "tiff_pipe", "svg_pipe", "ico",
    )
    signals = {
        "url_extension": extension in IMAGE_EXTENSIONS,
        "mime_type": mime in IMAGE_MIME_TYPES or mime.startswith("image/"),
        "magic_signature": magic is not None,
        "ffprobe_image_format": any(token in fmt for token in image_formats),
    }
    detected = any(signals.values())
    return {
        "is_image": detected,
        "image_type": magic or (mime[6:].upper() if mime.startswith("image/") else "")
                      or extension.lstrip(".").upper(),
        "url_extension": extension,
        "content_type": mime,
        "magic_type": magic or "",
        "ffprobe_format": ffprobe_format or "",
        "ffprobe_video_streams": ffprobe_video_streams,
        "signals": signals,
        "reason": ", ".join(k for k, v in signals.items() if v) if detected else "no image indicators",
    }


# ---------------------------------------------------------------------------
# Conservative cross-source matching and recovery
# ---------------------------------------------------------------------------

def _norm(value: str) -> str:
    return re.sub(r"\s+", " ", (value or "").strip().casefold())


def score_candidate(original: TitanRawM3URecord,
                    candidate: TitanRawM3URecord) -> tuple[int, list[str]]:
    """
    Exact tvg-id dominates. Name-only matches are intentionally insufficient.
    Same effective URL (after host rewrite) is treated as identical, not a donor.
    Timezone is included as a soft matching signal.
    """
    if original is candidate:
        return 0, []
    # Compare both raw and rewritten forms so Cinerama-style rewrites do not
    # produce false "same stream" or false "different stream" decisions.
    orig_urls = {
        original.stream_url,
        original.effective_stream_url(),
    }
    cand_urls = {
        candidate.stream_url,
        candidate.effective_stream_url(),
    }
    if orig_urls & cand_urls:
        return 0, []

    if original.tvg_id and candidate.tvg_id:
        if _norm(original.tvg_id) == _norm(candidate.tvg_id):
            return 1000, ["exact tvg-id"]
        return 0, []  # conflicting explicit IDs are a hard exclusion

    fields = (
        ("tvg_name", original.tvg_name, candidate.tvg_name, 35),
        ("channel_name", original.channel_name, candidate.channel_name, 30),
        ("country", original.country, candidate.country, 15),
        ("region", original.region, candidate.region, 12),
        ("language", original.language, candidate.language, 10),
        ("timezone", original.timezone, candidate.timezone, 10),
        ("group_title", original.group_title, candidate.group_title, 8),
    )
    score = 0
    reasons: list[str] = []
    for label, left, right, points in fields:
        if _norm(left) and _norm(right) and _norm(left) == _norm(right):
            score += points
            reasons.append(f"matching {label}")
    if len(reasons) < 2:
        return 0, []
    return score, reasons


@dataclass
class TitanRecoveryResult:
    recovered: list[dict[str, Any]] = field(default_factory=list)
    unresolved: list[dict[str, Any]] = field(default_factory=list)
    image_detections: list[dict[str, Any]] = field(default_factory=list)
    audit_events: list[dict[str, Any]] = field(default_factory=list)


def _validator_accepts(result: Any) -> tuple[bool, str]:
    if not isinstance(result, Mapping):
        return False, "validator returned no structured evidence"
    status = str(result.get("status", "")).upper()
    if status != "LIVE":
        return False, f"validator status is {status or 'missing'}, not LIVE"
    if result.get("is_image") is True:
        return False, "validator marked candidate as image"
    if result.get("video_confirmed") is not True:
        return False, "moving video was not explicitly confirmed"
    return True, str(result.get("evidence") or "full TITAN validation: LIVE + video_confirmed")


def _audit_event(action: str, original: TitanRawM3URecord,
                 replacement_url: str, rationale: str,
                 image_evidence: Mapping[str, Any], validation: str,
                 candidate_source: str = "", score: int = 0) -> dict[str, Any]:
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "action": action,
        "source": original.source_name,
        "record_index": original.record_index,
        "channel_name": original.channel_name,
        "tvg_id": original.tvg_id,
        "original_url": original.stream_url,
        "replacement_url": replacement_url,
        "candidate_source": candidate_source,
        "match_score": score,
        "rationale": rationale,
        "image_evidence": json.dumps(dict(image_evidence), ensure_ascii=False, default=str),
        "validation_evidence": validation,
        "rollback": f"restore original URL: {original.stream_url}",
    }


def _lookup_evidence(
    evidence_map: Mapping[str, Mapping[str, Any]],
    record: TitanRawM3URecord,
) -> dict[str, Any]:
    """Resolve image evidence by raw or rewritten URL."""
    for key in (record.stream_url, record.effective_stream_url()):
        if key in evidence_map:
            return dict(evidence_map[key])
    return dict(detect_static_image(url=record.stream_url))


def prevalidate_candidates_parallel(
    candidates: Sequence[TitanRawM3URecord],
    validate_one: Callable[[TitanRawM3URecord], Mapping[str, Any]],
) -> dict[str, tuple[bool, str]]:
    """
    Submit every unique candidate URL to IMAGE_RECOVERY (or the supplied
    validator) in parallel and return a cache of (accepted, note).
    """
    unique: dict[str, TitanRawM3URecord] = {}
    for candidate in candidates:
        unique.setdefault(candidate.stream_url, candidate)
        unique.setdefault(candidate.effective_stream_url(), candidate)

    if not unique:
        return {}

    # Prefer the pool path when available; fall back to sequential.
    cache: dict[str, tuple[bool, str]] = {}
    if POOL_MANAGER is not None and "IMAGE_RECOVERY" in getattr(POOL_MANAGER, "pool_config", {}):
        futures = {}
        for url, cand in unique.items():
            futures[url] = POOL_MANAGER.submit("IMAGE_RECOVERY", validate_one, cand)
        for url, future in futures.items():
            try:
                cache[url] = _validator_accepts(future.result())
            except Exception as exc:
                cache[url] = (False, f"validator exception: {exc}")
    else:
        for url, cand in unique.items():
            try:
                cache[url] = _validator_accepts(validate_one(cand))
            except Exception as exc:
                cache[url] = (False, f"validator exception: {exc}")
    return cache


def recover_image_records(
    records: Sequence[TitanRawM3URecord],
    validate_candidate: Callable[[TitanRawM3URecord], Mapping[str, Any]],
    image_evidence: Optional[Mapping[str, Mapping[str, Any]]] = None,
    min_score: int = 45,
    unique_margin: int = 10,
    parallel_prevalidate: bool = True,
) -> TitanRecoveryResult:
    """Recover only when a unique donor passes full LIVE + moving-video validation.

    image_evidence maps stream URL (raw or rewritten) to detect_static_image evidence.
    When parallel_prevalidate is True, all candidate URLs are validated concurrently
    through the IMAGE_RECOVERY pool before sequential match resolution.
    """
    result = TitanRecoveryResult()
    evidence_map = image_evidence or {}

    # Phase 1: identify image records and collect candidate donors.
    image_records: list[tuple[TitanRawM3URecord, dict[str, Any], list]] = []
    all_candidate_objs: list[TitanRawM3URecord] = []

    for original in records:
        evidence = _lookup_evidence(evidence_map, original)
        if not evidence.get("is_image"):
            continue

        result.image_detections.append({
            "source_name": original.source_name,
            "record_index": original.record_index,
            "channel_name": original.channel_name,
            "tvg_id": original.tvg_id,
            "stream_url": original.stream_url,
            "effective_url": original.effective_stream_url(),
            "image_type": evidence.get("image_type", ""),
            "reason": evidence.get("reason", ""),
            "signals": json.dumps(evidence.get("signals", {}), ensure_ascii=False),
        })

        ranked = []
        for candidate in records:
            score, reasons = score_candidate(original, candidate)
            if score >= min_score:
                ranked.append((score, candidate, reasons))
                all_candidate_objs.append(candidate)
        ranked.sort(key=lambda item: item[0], reverse=True)
        image_records.append((original, evidence, ranked))

    # Phase 2: parallel validation of every unique donor candidate.
    if parallel_prevalidate:
        validated_cache = prevalidate_candidates_parallel(
            all_candidate_objs,
            validate_candidate,
        )
    else:
        validated_cache = {}

    # Phase 3: resolve each image record against the validation cache.
    for original, evidence, ranked in image_records:
        if not ranked:
            reason = "no sufficiently matching donor record"
            result.unresolved.append({"record": original, "reason": reason, "candidate_url": ""})
            result.audit_events.append(_audit_event("UNRESOLVED", original, "", reason, evidence, ""))
            continue

        best_score = ranked[0][0]
        top = [item for item in ranked if best_score - item[0] < unique_margin]
        unique_top: dict[str, tuple[int, TitanRawM3URecord, list[str]]] = {}
        for item in top:
            unique_top.setdefault(item[1].stream_url, item)

        accepted = []
        rejected = []
        for candidate_url, (_, candidate, reasons) in unique_top.items():
            cache_keys = [candidate_url, candidate.effective_stream_url()]
            ok_note = None
            for key in cache_keys:
                if key in validated_cache:
                    ok_note = validated_cache[key]
                    break
            if ok_note is None:
                try:
                    ok_note = _validator_accepts(validate_candidate(candidate))
                    validated_cache[candidate_url] = ok_note
                except Exception as exc:
                    ok_note = (False, f"validator exception: {exc}")
                    validated_cache[candidate_url] = ok_note
            ok, note = ok_note
            if ok:
                accepted.append((candidate, reasons, note))
            else:
                rejected.append(f"{candidate_url}: {note}")

        if len(accepted) != 1:
            reason = (
                "ambiguous: multiple fully validated donor streams"
                if len(accepted) > 1
                else "no donor passed full LIVE video validation"
            )
            if rejected:
                reason += "; " + " | ".join(rejected)
            result.unresolved.append({"record": original, "reason": reason, "candidate_url": ""})
            result.audit_events.append(_audit_event("UNRESOLVED", original, "", reason, evidence, ""))
            continue

        candidate, reasons, validation_note = accepted[0]
        # Prefer the rewritten (effective) donor URL so FINAL_PLAYLIST matches
        # the same host form used by the main validation pipeline.
        replacement = candidate.effective_stream_url()
        result.recovered.append({
            "record": original,
            "original_url": original.stream_url,
            "original_effective_url": original.effective_stream_url(),
            "replacement_url": replacement,
            "candidate_source": candidate.source_name,
            "candidate_record_index": candidate.record_index,
            "score": best_score,
            "match_reasons": reasons,
            "validation": validation_note,
        })
        result.audit_events.append(_audit_event(
            "RECOVERED", original, candidate.stream_url, "; ".join(reasons),
            evidence, validation_note, candidate_source=candidate.source_name,
            score=best_score,
        ))

    return result


# ---------------------------------------------------------------------------
# Additive reports; old TITAN outputs are not touched
# ---------------------------------------------------------------------------

def write_additional_reports(output_dir: str | Path,
                             records: Sequence[TitanRawM3URecord],
                             recovery: TitanRecoveryResult) -> dict[str, str]:
    """Write additive CSV/M3U/audit outputs (JSONL + human-readable TXT)."""
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    image_csv = out / "IMAGE_DETECTION_REPORT.csv"
    recovery_csv = out / "STREAM_RECOVERY_REPORT.csv"
    recovered_m3u = out / "RECOVERED_STREAMS.m3u"
    unresolved_m3u = out / "UNRESOLVED_IMAGE_ENTRIES.m3u"
    audit_log = out / "RECOVERY_AUDIT.log"
    audit_txt = out / "RECOVERY_AUDIT.txt"
    pool_txt = out / "POOL_CAPACITY.txt"

    def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
        fields: list[str] = []
        for row in rows:
            for key in row:
                if key not in fields:
                    fields.append(key)
        with path.open("w", newline="", encoding="utf-8-sig") as handle:
            if not fields:
                return
            writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    write_csv(image_csv, recovery.image_detections)

    recovery_rows = []
    for item in recovery.recovered:
        record = item["record"]
        recovery_rows.append({
            "source_name": record.source_name,
            "record_index": record.record_index,
            "channel_name": record.channel_name,
            "tvg_id": record.tvg_id,
            "original_url": item["original_url"],
            "replacement_url": item["replacement_url"],
            "candidate_source": item["candidate_source"],
            "score": item["score"],
            "match_reasons": "; ".join(item["match_reasons"]),
            "validation": item["validation"],
        })
    for item in recovery.unresolved:
        record = item["record"]
        recovery_rows.append({
            "source_name": record.source_name,
            "record_index": record.record_index,
            "channel_name": record.channel_name,
            "tvg_id": record.tvg_id,
            "original_url": record.stream_url,
            "replacement_url": "",
            "candidate_source": "",
            "score": "",
            "match_reasons": item["reason"],
            "validation": "UNRESOLVED",
        })
    write_csv(recovery_csv, recovery_rows)

    replacement_by_record = {
        id(item["record"]): item["replacement_url"] for item in recovery.recovered
    }
    recovered_lines = ["#EXTM3U"]
    for record in records:
        if id(record) in replacement_by_record:
            recovered_lines.append(record.render(replacement_by_record[id(record)]))
    recovered_m3u.write_text("\n".join(recovered_lines) + "\n", encoding="utf-8")

    unresolved_lines = ["#EXTM3U"]
    for item in recovery.unresolved:
        unresolved_lines.append(item["record"].render())
    unresolved_m3u.write_text("\n".join(unresolved_lines) + "\n", encoding="utf-8")

    # JSONL machine audit
    with audit_log.open("w", encoding="utf-8") as handle:
        for event in recovery.audit_events:
            handle.write(json.dumps(event, ensure_ascii=False, default=str) + "\n")

    # Human-readable TXT audit (not only JSON)
    txt_lines = [
        f"TITAN RECOVERY AUDIT — {VERSION}",
        f"Generated: {datetime.now(timezone.utc).isoformat()}",
        "=" * 78,
        f"Image detections: {len(recovery.image_detections)}",
        f"Recovered:         {len(recovery.recovered)}",
        f"Unresolved:        {len(recovery.unresolved)}",
        f"Audit events:      {len(recovery.audit_events)}",
        "",
    ]
    for event in recovery.audit_events:
        txt_lines.extend([
            "-" * 78,
            f"[{event.get('timestamp_utc', '')}] {event.get('action', '')}",
            f"  Source:            {event.get('source', '')}",
            f"  Record index:      {event.get('record_index', '')}",
            f"  Channel:           {event.get('channel_name', '')}",
            f"  tvg-id:            {event.get('tvg_id', '')}",
            f"  Original URL:      {event.get('original_url', '')}",
            f"  Replacement URL:   {event.get('replacement_url', '')}",
            f"  Candidate source:  {event.get('candidate_source', '')}",
            f"  Match score:       {event.get('match_score', '')}",
            f"  Rationale:         {event.get('rationale', '')}",
            f"  Validation:        {event.get('validation_evidence', '')}",
            f"  Image evidence:    {event.get('image_evidence', '')}",
            f"  Rollback:          {event.get('rollback', '')}",
            "",
        ])
    if not recovery.audit_events:
        txt_lines.append("(no recovery audit events)")
    audit_txt.write_text("\n".join(txt_lines) + "\n", encoding="utf-8")

    # Capacity snapshot as readable TXT
    snap = capacity_snapshot(POOL_CONFIG)
    pool_lines = [
        f"TITAN POOL CAPACITY — {VERSION}",
        f"Generated: {datetime.now(timezone.utc).isoformat()}",
        "=" * 78,
        f"Legacy workers:     {snap['legacy_workers']}",
        f"Additional workers: {snap['additional_workers']}",
        f"Base workers:       {snap['base_workers']}",
        f"Reserve limit:      {snap['reserve_limit']}",
        f"Maximum workers:    {snap['maximum_workers']}",
        "",
        "Pool base capacities:",
    ]
    for name, count in POOL_CONFIG.items():
        pool_lines.append(f"  {name:16s} {count}")
    pool_lines.extend([
        "",
        "Architecture notes:",
        "  * Freed workers from finished stages return to the shared budget.",
        "  * DYNAMIC_BORROWING assigns spare capacity to overloaded queues.",
        "  * Reserve workers spawn only when base capacity is fully saturated",
        "    and pending demand still exceeds idle capacity.",
        "  * No single pool may starve others: base shares are reserved first.",
    ])
    pool_txt.write_text("\n".join(pool_lines) + "\n", encoding="utf-8")

    return {
        "image_detection_report": str(image_csv),
        "stream_recovery_report": str(recovery_csv),
        "recovered_streams": str(recovered_m3u),
        "unresolved_image_entries": str(unresolved_m3u),
        "recovery_audit_jsonl": str(audit_log),
        "recovery_audit_txt": str(audit_txt),
        "pool_capacity_txt": str(pool_txt),
    }


# ---------------------------------------------------------------------------
# Offline self-test
# ---------------------------------------------------------------------------

def self_test() -> dict[str, Any]:
    """Run deterministic, network-free checks; raises AssertionError on failure."""
    sample = """#EXTM3U
#EXTINF:-1 tvg-id="demo.one" tvg-name="Demo One" tvg-logo="https://cdn.test/logo.png" group-title="News" tvg-timezone="Europe/Moscow",Demo One
#EXTVLCOPT:http-user-agent=Test
https://cdn.test/channel.jpg
#EXTINF:-1 tvg-id="demo.one" tvg-name="Demo One" group-title="News" tvg-timezone="Europe/Moscow",Demo One
https://stream.test/demo.m3u8
#EXTINF:-1 tvg-id="demo.one" tvg-name="Demo One" group-title="News",Demo One
https://stream.test/demo.m3u8
"""
    records = parse_raw_m3u_sources([("source-A", sample)])
    assert len(records) == 3, f"duplicate occurrences lost: {len(records)}"
    assert records[0].stream_url == "https://cdn.test/channel.jpg"
    assert records[0].attributes["tvg-logo"] == "https://cdn.test/logo.png"
    assert records[0].timezone == "Europe/Moscow"
    assert records[1].stream_url == records[2].stream_url

    # Main-pipeline parser must NOT treat tvg-logo as the stream URL.
    legacy_channels = parse_m3u(sample)
    legacy_urls = [ch["url"] for ch in legacy_channels]
    assert "https://cdn.test/logo.png" not in legacy_urls, (
        f"legacy parse_m3u accepted logo as stream: {legacy_urls}"
    )
    assert "https://cdn.test/channel.jpg" in legacy_urls
    assert "https://stream.test/demo.m3u8" in legacy_urls

    # Render must not re-emit #EXTM3U when prefix is suppressed.
    rendered = records[0].render("https://stream.test/demo.m3u8")
    assert rendered.count("#EXTM3U") == 0

    jpeg = b"\xff\xd8\xff\xe0" + b"\x00" * 20
    image = detect_static_image(
        url="https://host.test/live",
        content_type="application/octet-stream",
        body=jpeg,
        ffprobe_format="image2",
        ffprobe_video_streams=1,
    )
    assert image["is_image"] is True and image["magic_type"] == "JPEG"

    recovered = recover_image_records(
        records,
        validate_candidate=lambda candidate: {
            "status": "LIVE",
            "video_confirmed": True,
            "is_image": False,
            "evidence": "self-test moving video confirmed",
        },
        image_evidence={records[0].stream_url: image},
        parallel_prevalidate=False,
    )
    assert len(recovered.recovered) == 1, recovered.unresolved
    assert recovered.recovered[0]["replacement_url"] == "https://stream.test/demo.m3u8"
    assert records[0].stream_url == "https://cdn.test/channel.jpg"

    # Exact tvg-id match dominates.
    score, reasons = score_candidate(records[0], records[1])
    assert score == 1000 and reasons == ["exact tvg-id"]

    # Soft matching path including timezone when tvg-id is absent.
    soft_a = TitanRawM3URecord(
        source_index=0, source_name="A", record_index=0,
        raw_extinf='#EXTINF:-1 tvg-name="Soft" tvg-timezone="Europe/Moscow" group-title="News",Soft',
        metadata_lines=[], stream_url="https://a.test/img.jpg",
        attributes={"tvg-name": "Soft", "tvg-timezone": "Europe/Moscow", "group-title": "News"},
        channel_name="Soft", group_title="News",
    )
    soft_b = TitanRawM3URecord(
        source_index=1, source_name="B", record_index=0,
        raw_extinf='#EXTINF:-1 tvg-name="Soft" tvg-timezone="Europe/Moscow" group-title="News",Soft',
        metadata_lines=[], stream_url="https://b.test/live.m3u8",
        attributes={"tvg-name": "Soft", "tvg-timezone": "Europe/Moscow", "group-title": "News"},
        channel_name="Soft", group_title="News",
    )
    soft_score, soft_reasons = score_candidate(soft_a, soft_b)
    assert soft_score >= 45
    assert any("timezone" in r for r in soft_reasons)

    # Base now includes EXACT_DEDUPLICATION + STRICT_18_PLUS + IMAGE_RECOVERY
    snapshot = capacity_snapshot(POOL_CONFIG)
    assert snapshot["base_workers"] == TITAN_EXPECTED_BASE_WORKERS, snapshot
    assert snapshot["maximum_workers"] == TITAN_EXPECTED_MAX_WORKERS, snapshot
    assert reserve_spawn_target(20, 5, 0) > 0
    # Exact dedup: only identical EXTINF+URL pairs collapse
    sample_chs = [
        {"extinf": '#EXTINF:-1 group-title="Кино",Channel HD', "url": "https://example.com/live/123.m3u8", "original_url": "https://example.com/live/123.m3u8"},
        {"extinf": '#EXTINF:-1 group-title="Кино",Channel HD', "url": "https://example.com/live/123.m3u8", "original_url": "https://example.com/live/123.m3u8"},
        {"extinf": '#EXTINF:-1 group-title="Фильмы",Channel HD', "url": "https://example.com/live/123.m3u8", "original_url": "https://example.com/live/123.m3u8"},
        {"extinf": '#EXTINF:-1,X', "url": "https://example.com/a", "original_url": "https://example.com/a"},
        {"extinf": '#EXTINF:-1,X', "url": "https://example.com/a?token=1", "original_url": "https://example.com/a?token=1"},
    ]
    retained, rem = exact_deduplicate_channels(sample_chs)
    assert rem == 1 and len(retained) == 4, (rem, len(retained))
    adult = {"extinf": '#EXTINF:-1 group-title="XXX",Adult 18+', "name": "Adult 18+", "url": "https://x/a"}
    normal = {"extinf": '#EXTINF:-1 group-title="Кино",Movie', "name": "Movie", "url": "https://x/b"}
    assert is_confirmed_18_plus(adult) is True
    assert is_confirmed_18_plus(normal) is False

    # regression_suite is defined later in the module; resolve at call time.
    extra = regression_suite()

    out = {
        "raw_records_including_duplicates": len(records),
        "image_signature_detection": "PASS",
        "strict_live_video_recovery": "PASS",
        "original_record_unchanged": "PASS",
        "legacy_parser_rejects_logo": "PASS",
        "timezone_matching": "PASS",
        "render_no_duplicate_extm3u": "PASS",
        "base_workers": snapshot["base_workers"],
        "maximum_workers": snapshot["maximum_workers"],
    }
    out.update(extra)
    return out



# ============================================================
# URL NORMALIZATION HELPERS (Cinerama rewrite + evidence lookup)
# ============================================================

def normalize_lookup_keys(url: str) -> list[str]:
    """
    Return ordered unique keys for indexing validation / image evidence.
    Includes the original URL and the host-rewritten form so lookups remain
    consistent across the RAW index and the main pipeline.
    """
    keys: list[str] = []
    if not url:
        return keys
    keys.append(url)
    try:
        rewritten, changed = rewrite_url(url)
        if changed and rewritten and rewritten not in keys:
            keys.append(rewritten)
    except Exception:
        pass
    # Also index by lowercased variants for case-insensitive hosts.
    for key in list(keys):
        lower = key.lower()
        if lower not in keys:
            keys.append(lower)
    return keys


def index_results_by_url(results: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """Build a multi-key index of validated channel rows."""
    index: dict[str, Mapping[str, Any]] = {}
    for item in results:
        for field_name in ("url", "original_url", "get_final_url"):
            value = item.get(field_name)
            if not value:
                continue
            for key in normalize_lookup_keys(str(value)):
                index.setdefault(key, item)
    return index


def index_evidence_by_url(evidence_map: Mapping[str, Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """Expand an evidence map so both raw and rewritten URLs resolve."""
    expanded: dict[str, Mapping[str, Any]] = {}
    for url, evidence in evidence_map.items():
        for key in normalize_lookup_keys(url):
            expanded.setdefault(key, evidence)
    return expanded


def transfer_donor_evidence(target: dict[str, Any], donor: Mapping[str, Any]) -> None:
    """
    Copy technical validation fields from the donor row into the recovered row
    so report.csv and TITAN_REPORT describe the stream that is actually live.
    """
    fields = (
        "get_status", "get_code", "get_final_url", "get_type", "get_content_type",
        "get_sample_bytes",
        "hls_variant", "first_segment", "hls_map", "hls_key",
        "ffprobe_status", "ffprobe_streams", "ffprobe_video_streams",
        "ffprobe_audio_streams", "ffprobe_format", "ffprobe_codecs",
        "ffprobe_resolution", "ffprobe_error",
        "playback_status", "playback_error", "playback_target",
        "stability_status", "stability_http_code", "stability_error",
        "kind", "analysis", "analysis_error",
        "head_status", "head_code", "head_final_url", "head_error",
    )
    for field_name in fields:
        if field_name in donor:
            target[field_name] = donor[field_name]


def regression_suite() -> dict[str, str]:
    """
    Additional offline regressions covering logo-as-stream, rewrite mismatch,
    and render hygiene. Raises AssertionError on failure.
    """
    results: dict[str, str] = {}

    # --- Logo must never become a channel URL in the main parser ---
    logo_playlist = """#EXTM3U
#EXTINF:-1 tvg-id="x" tvg-logo="https://cdn.example/logo.png",Channel X
https://stream.example/live.m3u8
#EXTINF:-1 tvg-logo="https://cdn.example/banner.jpg" tvg-name="Y",Channel Y
https://stream.example/y.ts
"""
    parsed = parse_m3u(logo_playlist)
    urls = [c["url"] for c in parsed]
    assert all(not u.endswith((".png", ".jpg", ".jpeg", ".gif", ".webp")) for u in urls), urls
    assert len(parsed) == 2
    results["logo_not_stream"] = "PASS"

    # --- Inline attribute URL rejection helper ---
    attr_line = '#EXTINF:-1 tvg-logo="https://cdn.example/logo.png",Name'
    assert _inline_stream_url_from_extinf(attr_line) is None
    results["inline_attr_rejected"] = "PASS"

    # --- Rewrite-aware lookup keys ---
    # HOST_REWRITES maps stream8.cinerama.uz -> stream1.cinerama.uz
    sample_url = "https://stream8.cinerama.uz/path/stream.m3u8"
    keys = normalize_lookup_keys(sample_url)
    assert sample_url in keys
    assert any("stream1.cinerama.uz" in k for k in keys), keys
    results["rewrite_lookup_keys"] = "PASS"

    # --- Evidence map expansion ---
    evidence = detect_static_image(url=sample_url, body=b"\xff\xd8\xff\xe0" + b"\x00" * 8)
    expanded = index_evidence_by_url({sample_url: evidence})
    assert any("stream1.cinerama.uz" in k for k in expanded), list(expanded)
    results["evidence_index_rewrite"] = "PASS"

    # --- Donor evidence transfer ---
    target: dict[str, Any] = {"url": "https://old/image.jpg", "status": "UNKNOWN"}
    donor = {
        "url": "https://donor/live.m3u8",
        "ffprobe_status": "FFPROBE_OK",
        "ffprobe_format": "hls",
        "ffprobe_codecs": "h264,aac",
        "ffprobe_resolution": "1920x1080",
        "playback_status": "PLAYBACK_OK",
        "playback_target": "https://donor/live.m3u8",
        "stability_status": "STABLE",
        "get_status": "GET_OK",
        "get_final_url": "https://donor/live.m3u8",
    }
    transfer_donor_evidence(target, donor)
    assert target["ffprobe_status"] == "FFPROBE_OK"
    assert target["playback_status"] == "PLAYBACK_OK"
    assert target["stability_status"] == "STABLE"
    assert target["get_final_url"] == "https://donor/live.m3u8"
    results["donor_evidence_transfer"] = "PASS"

    # --- Render without duplicate EXTM3U ---
    rec = TitanRawM3URecord(
        source_index=0, source_name="t", record_index=0,
        raw_extinf="#EXTINF:-1,Test",
        metadata_lines=[],
        stream_url="https://x/a",
        raw_prefix_lines=["#EXTM3U", "#EXT-X-VERSION:3"],
    )
    body = rec.render("https://x/b")
    assert "#EXTM3U" not in body
    assert "#EXT-X-VERSION" not in body
    results["render_clean"] = "PASS"

    return results


# ============================================================
# DYNAMIC SEVEN-POOL RESOURCE MANAGER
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
    Independent queues (seven pools in V4.4.2) with shared physical budget.

    Capacity preservation principle:
      * When a stage finishes, its workers are NOT destroyed and do NOT
        stay idle forever. They return to the shared budget.
      * DYNAMIC_BORROWING reassigns spare slots to overloaded queues
        proportional to queue pressure — not equal shares.
      * Base shares are reserved first so one busy pool cannot starve others.
      * Reserve workers (up to reserve_limit) start ONLY after every base
        worker is busy and pending demand still exceeds idle capacity.

    No task is moved after execution has started.
    """

    def __init__(self, pool_config, reserve_limit=TITAN_ADDITIONAL_RESERVE_WORKERS):

        self.pool_config = dict(pool_config)

        self.base_workers = sum(
            self.pool_config.values()
        )

        self.total_workers = self.base_workers

        self.reserve_limit = max(0, int(reserve_limit))
        self.reserve_active = 0
        self._worker_serial = 0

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

        self.threads = []

        for index in range(self.base_workers):
            self._start_worker()

        log.info(
            "TITAN RESOURCE MANAGER: %d base workers, reserve_limit=%d, %d independent pools",
            self.base_workers,
            self.reserve_limit,
            len(self.pool_config),
        )

    def _start_worker(self):
        self._worker_serial += 1
        worker = threading.Thread(
            target=self._worker_loop,
            name=f"TITAN-WORKER-{self._worker_serial}",
            daemon=True,
        )
        worker.start()
        self.threads.append(worker)

    def pending_and_idle(self):
        """Return (pending_tasks, idle_workers) under lock."""
        with self.condition:
            pending = sum(len(q) for q in self.queues.values())
            active_total = sum(self.active.values())
            idle = max(0, self.total_workers - active_total)
            return pending, idle

    def maybe_spawn_reserve(self):
        """
        Spawn reserve workers only when base capacity is fully saturated.

        Principle:
          1. Workers freed by finished stages stay in the shared budget and
             are reassigned by DYNAMIC_BORROWING to overloaded queues.
          2. Reserve is a second tier: it starts only when every base worker
             is busy AND pending tasks still exceed idle capacity.
          3. A single hung network call is not solved by more threads; other
             tasks in the same pool continue to be served.
        """
        with self.condition:
            if not self.running or self.reserve_limit <= 0:
                return 0

            pending = sum(len(q) for q in self.queues.values())
            active_total = sum(self.active.values())
            idle = max(0, self.total_workers - active_total)

            # Do not touch reserve while any base capacity is still free.
            # Freed stage workers must be redistributed first.
            base_busy = active_total >= self.base_workers
            if not base_busy:
                return 0

            if pending <= idle:
                return 0

            to_start = reserve_spawn_target(
                pending,
                idle,
                self.reserve_active,
                self.reserve_limit,
            )
            for _ in range(to_start):
                self._start_worker()
                self.reserve_active += 1
                self.total_workers += 1
            if to_start:
                log.info(
                    "RESERVE SPAWN: +%d (reserve=%d/%d total=%d pending=%d idle=%d) "
                    "— base saturated, redistribution insufficient",
                    to_start,
                    self.reserve_active,
                    self.reserve_limit,
                    self.total_workers,
                    pending,
                    idle,
                )
            return to_start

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

            self.condition.notify_all()

        # Demand may justify reserve workers beyond base budget.
        self.maybe_spawn_reserve()

        return future

    def _calculate_allocations(self):

        """
        First reserve each pool's base share up to its demand.
        Then distribute unused capacity to pools with excess demand.
        """

        demand = {}

        for name in self.pool_config:

            demand[name] = (
                self.active[name]
                + len(self.queues[name])
            )

        allocation = {}

        for name, base in self.pool_config.items():

            allocation[name] = min(
                base,
                demand[name],
            )

        used = sum(allocation.values())

        spare = max(
            0,
            self.total_workers - used,
        )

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

            candidates.append(
                (pressure, name)
            )

        if not candidates:
            return None

        candidates.sort(
            reverse=True
        )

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

                    self.condition.wait(
                        timeout=0.5
                    )

                if not self.running and task is None:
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

            result["_reserve"] = {
                "base_workers": self.base_workers,
                "reserve_active": self.reserve_active,
                "reserve_limit": self.reserve_limit,
                "total_workers": self.total_workers,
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

def _extinf_attribute_urls(line: str) -> set[str]:
    """
    Collect every URL that appears inside EXTINF attribute values
    (tvg-logo, tvg-url, catchup-source, etc.). These must never be
    treated as the channel stream URL.
    """
    found: set[str] = set()
    for match in re.finditer(
        r'''(?i)(?:tvg-logo|tvg-url|logo|catchup-source|url-tvg)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s,]+))''',
        line,
    ):
        value = next((g for g in match.groups() if g), "")
        cleaned = clean_url(value) if value else None
        if cleaned:
            found.add(cleaned)
        # also keep raw value for comparison
        if value and value.startswith(("http://", "https://")):
            found.add(value.strip())
    return found


def _inline_stream_url_from_extinf(line: str) -> Optional[str]:
    """
    Accept an inline stream URL only from the display-name side of EXTINF
    (after the first comma), never from attribute values such as tvg-logo.

    Standard M3U places the stream on the following line; inline URLs are
    rare and must be validated carefully.
    """
    if "," not in line:
        return None
    _prefix, _, label = line.partition(",")
    # Search only in the label / display-name portion.
    candidate = get_url_from_text(label)
    if not candidate:
        return None
    attr_urls = _extinf_attribute_urls(line)
    if candidate in attr_urls:
        return None
    # Reject obvious image / logo paths even if somehow outside attributes.
    path = urlsplit(candidate).path.lower()
    image_exts = (
        ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp",
        ".svg", ".ico", ".tif", ".tiff", ".avif", ".heic",
    )
    if any(path.endswith(ext) for ext in image_exts):
        return None
    return candidate


def parse_m3u(content):
    """
    Legacy main-pipeline parser (V4.0 compatible behaviour with V4.4 fixes).

    Stream URL rules:
      1. Preferred: non-comment HTTP(S) line following #EXTINF.
      2. Inline URL in EXTINF is accepted only from the display-name side
         (after the comma) and never from tvg-logo / attribute values.
      3. Attribute URLs (tvg-logo, etc.) are metadata only.
    """

    lines = content.lstrip("\ufeff").splitlines()

    channels = []

    current_extinf = None       # stripped form used for parsing
    current_extinf_raw = None   # exact source line for strict dedup
    current_metadata = []

    for raw in lines:

        line = raw.strip()

        if not line:
            continue

        if line.startswith("#EXTINF:"):

            current_extinf = line
            # Preserve the original line character-for-character when possible.
            # Prefer `raw` if it is still an EXTINF line; otherwise use stripped.
            current_extinf_raw = raw if raw.lstrip().startswith("#EXTINF:") else line
            current_metadata = []

            inline_url = _inline_stream_url_from_extinf(line)

            if inline_url:

                prefix, _, label = line.partition(",")

                name = URL_PATTERN.sub(
                    "",
                    label,
                ).strip(" ,;\t")

                if not name or name.isdigit():
                    name = default_channel_name(inline_url)

                channels.append({

                    "name": name,

                    "url": inline_url,

                    # Operational EXTINF may be normalized for playlist output
                    "extinf": prefix + "," + name,

                    # Strict dedup keys — original strings only
                    "raw_extinf": current_extinf_raw,
                    "raw_url": inline_url,

                    "metadata": [],

                })

                current_extinf = None
                current_extinf_raw = None
                current_metadata = []

            continue

        if line.startswith("#"):

            if current_extinf is not None:
                current_metadata.append(line)

            continue

        # Keep exact original URL line for strict dedup (before clean_url)
        raw_url_line = raw if raw.strip() else line
        url = clean_url(line)

        if not url:
            continue

        if current_extinf is not None:

            prefix, _, label = current_extinf.partition(",")

            name = label.strip()

            if not name or name.isdigit():
                name = default_channel_name(url)

            channels.append({

                "name": name,

                "url": url,

                "extinf": current_extinf,  # keep parsed EXTINF as-is (not rebuilt)

                "raw_extinf": current_extinf_raw or current_extinf,

                "raw_url": raw_url_line if not raw_url_line.lstrip().startswith("#") else line,

                "metadata": list(current_metadata),

            })

            current_extinf = None
            current_extinf_raw = None
            current_metadata = []

        else:

            channels.append({

                "name": default_channel_name(url),

                "url": url,

                "extinf": "#EXTINF:-1," + default_channel_name(url),

                "raw_extinf": "#EXTINF:-1," + default_channel_name(url),

                "raw_url": raw_url_line if not raw_url_line.lstrip().startswith("#") else line,

                "metadata": [],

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

# ============================================================
# STRICT EXACT DEDUPLICATION (EXTINF + URL character-exact)
# ============================================================

def exact_dedup_key(extinf: str, url: str) -> tuple[str, str]:
    """
    Duplicate ONLY when both strings match character-for-character.
    No lowercasing, no query stripping, no whitespace normalization.
    """
    return (extinf if extinf is not None else "", url if url is not None else "")


def _channel_dedup_pair(channel: dict) -> tuple[str, str]:
    """
    Strict key: prefer raw_extinf + raw_url (original source text).
    Fallback to operational fields only if raw_* absent.
    No lowercasing, no strip of the key strings themselves.
    """
    extinf = channel.get("raw_extinf")
    if extinf is None:
        extinf = channel.get("extinf") or ""
    url = channel.get("raw_url")
    if url is None:
        url = channel.get("original_url") or channel.get("url") or ""
    return exact_dedup_key(extinf, url)


def exact_deduplicate_channels(channels: list) -> tuple[list, int]:
    """
    Remove records only when raw #EXTINF and raw URL are both exact duplicates.
    Preserves first occurrence order. Metadata lines stay on the retained record.
    Returns (retained, duplicates_removed).
    """
    seen: set[tuple[str, str]] = set()
    retained = []
    removed = 0

    for channel in channels:
        key = _channel_dedup_pair(channel)
        if key in seen:
            removed += 1
            continue
        seen.add(key)
        retained.append(channel)

    return retained, removed


def _dedup_batch_mark(batch: list) -> list:
    """
    Worker task: return list of (index_in_batch, is_duplicate_vs_local_first).
    Global merge is done by the stage orchestrator using the same strict key.
    """
    # Identity pass — parallel workers only compute keys; merge is sequential
    # on the returned keys so global first-occurrence order is preserved.
    return [_channel_dedup_pair(ch) for ch in batch]


# ============================================================
# STRICT 18+ CATEGORY FILTER
# ============================================================

# Only unambiguous adult markers. Ambiguous words (film, romance, etc.) are ignored.
_ADULT_MARKERS = re.compile(
    r"(?:"
    r"\b18\s*\+\b|"
    r"\bxxx\b|"
    r"\badult\b|"
    r"\berotic\b|"
    r"\bporn(?:o|ography)?\b|"
    r"\bsex\s*18\b|"
    r"\bдля\s*взрослых\b|"
    r"\bэротик\w*\b|"
    r"\bпорно\w*\b|"
    r"\bxxx\s*adult\b"
    r")",
    re.IGNORECASE,
)

# group-title / category tokens that alone confirm 18+
_ADULT_GROUP_EXACT = {
    "18+", "18 +", "xxx", "adult", "adults", "erotic", "erotica",
    "porn", "porno", "pornography", "для взрослых", "эротика", "порно",
}


def is_confirmed_18_plus(channel: dict) -> bool:
    """
    True only when adult category is explicitly confirmed.
    Checks group-title, channel name, and full EXTINF for unambiguous markers.
    Does NOT remove ordinary movies/series based on vague words.
    """
    extinf = channel.get("extinf") or ""
    name = channel.get("name") or ""

    # Extract group-title if present
    group = ""
    m = re.search(r'group-title\s*=\s*"([^"]*)"', extinf, re.IGNORECASE)
    if m:
        group = m.group(1).strip()
    else:
        m = re.search(r"group-title\s*=\s*'([^']*)'", extinf, re.IGNORECASE)
        if m:
            group = m.group(1).strip()

    group_norm = re.sub(r"\s+", " ", group).strip().casefold()
    if group_norm in {g.casefold() for g in _ADULT_GROUP_EXACT}:
        return True

    # Marker in group-title
    if group and _ADULT_MARKERS.search(group):
        return True

    # Marker in channel display name
    if name and _ADULT_MARKERS.search(name):
        return True

    # Marker in full EXTINF (covers tvg-name etc. only when explicit)
    if extinf and _ADULT_MARKERS.search(extinf):
        return True

    return False


def strict_18_plus_filter(channels: list) -> tuple[list, list]:
    """
    Split into (kept, removed_18_plus).
    Only confirmed 18+ records are removed.
    """
    kept = []
    removed = []
    for ch in channels:
        if is_confirmed_18_plus(ch):
            removed.append(ch)
        else:
            kept.append(ch)
    return kept, removed


def write_removed_18_plus(path: Path, channels: list) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["#EXTM3U", f"# TITAN REMOVED 18+ AUDIT — {VERSION}"]
    for ch in channels:
        if ch.get("extinf"):
            lines.append(ch["extinf"])
        for meta in ch.get("metadata") or []:
            lines.append(meta)
        lines.append(ch.get("original_url") or ch.get("url") or "")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def collect_channels(parsed):
    """
    Collect channels with forced host rewrite.
    Deduplication is NOT applied here — EXACT_DEDUPLICATION stage does that.
    """
    channels = []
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
            effective_url, rewritten = rewrite_url(original_url)

            item = dict(channel)
            item["original_url"] = original_url
            item["url"] = effective_url
            item["url_rewritten"] = rewritten
            item["source_index"] = source.get("index")
            item["source_url"] = source.get("source")
            item["rewrite_note"] = (
                "FORCED_HOST_REWRITE" if rewritten else ""
            )
            # Preserve exact EXTINF for strict dedup key
            if "extinf" not in item or not item["extinf"]:
                item["extinf"] = channel.get("extinf") or ""

            channels.append(item)

            if rewritten:
                log.info(
                    "[FORCED REWRITE] %s -> %s",
                    original_url,
                    effective_url,
                )

    return channels, source_stats


def _split_batches(items: list, batch_count: int) -> list[list]:
    """Split items into up to batch_count non-empty contiguous batches."""
    if not items:
        return []
    n = max(1, min(batch_count, len(items)))
    size = (len(items) + n - 1) // n
    return [items[i:i + size] for i in range(0, len(items), size)]


def run_exact_deduplication_stage(channels: list) -> tuple[list, int]:
    """
    STAGE 3: EXACT DEDUPLICATION — character-exact raw EXTINF + raw URL.

    Parallel path: up to 50 workers each hash/key a batch; a single sequential
    merge preserves global first-occurrence order (required for strict dedup).
    """
    log.info("STAGE 3: EXACT DEDUPLICATION")
    if not channels:
        return [], 0

    workers = POOL_CONFIG.get("EXACT_DEDUPLICATION", 50)
    batches = _split_batches(channels, workers)

    # Parallel key extraction (real multi-worker load on the pool)
    if POOL_MANAGER is not None and "EXACT_DEDUPLICATION" in POOL_CONFIG and len(batches) > 1:
        futures = [
            POOL_MANAGER.submit("EXACT_DEDUPLICATION", _dedup_batch_mark, batch)
            for batch in batches
        ]
        key_batches = [f.result() for f in futures]
    else:
        key_batches = [_dedup_batch_mark(batch) for batch in batches]

    # Sequential merge in original order — only exact key collisions drop
    seen: set[tuple[str, str]] = set()
    retained = []
    removed = 0
    idx = 0
    for batch, keys in zip(batches, key_batches):
        for ch, key in zip(batch, keys):
            if key in seen:
                removed += 1
            else:
                seen.add(key)
                retained.append(ch)
            idx += 1

    log.info(
        "EXACT DEDUPLICATION: raw=%d removed=%d retained=%d batches=%d workers=%d",
        len(channels),
        removed,
        len(retained),
        len(batches),
        workers,
    )
    return retained, removed


def _adult_batch_flags(batch: list) -> list:
    """Worker: return True for each channel that is confirmed 18+."""
    return [is_confirmed_18_plus(ch) for ch in batch]


def run_strict_18_plus_stage(channels: list) -> tuple[list, int]:
    """
    STAGE 4: STRICT 18+ CLEANUP — only confirmed adult category.
    Parallel path: up to 50 workers classify batches; results merged in order.
    """
    log.info("STAGE 4: STRICT 18+ CLEANUP")
    if not channels:
        return [], 0

    workers = POOL_CONFIG.get("STRICT_18_PLUS", 50)
    batches = _split_batches(channels, workers)

    if POOL_MANAGER is not None and "STRICT_18_PLUS" in POOL_CONFIG and len(batches) > 1:
        futures = [
            POOL_MANAGER.submit("STRICT_18_PLUS", _adult_batch_flags, batch)
            for batch in batches
        ]
        flag_batches = [f.result() for f in futures]
    else:
        flag_batches = [_adult_batch_flags(batch) for batch in batches]

    kept = []
    removed_list = []
    for batch, flags in zip(batches, flag_batches):
        for ch, is_adult in zip(batch, flags):
            if is_adult:
                removed_list.append(ch)
            else:
                kept.append(ch)

    if removed_list:
        write_removed_18_plus(REMOVED_18_PLUS_FILE, removed_list)
        log.info(
            "STRICT 18+ CLEANUP: removed=%d retained=%d batches=%d workers=%d audit=%s",
            len(removed_list),
            len(kept),
            len(batches),
            workers,
            REMOVED_18_PLUS_FILE,
        )
    else:
        log.info(
            "STRICT 18+ CLEANUP: removed=0 retained=%d batches=%d workers=%d",
            len(kept),
            len(batches),
            workers,
        )

    return kept, len(removed_list)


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

    log.info("STAGE 5: ANALYSIS")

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

    log.info("STAGE 6: HTTP HEAD")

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
                    "get_body_sample": bytes(body[:512]),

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
                "get_body_sample": bytes(body[:512]),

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

    log.info("STAGE 7: HTTP GET")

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

    log.info("STAGE 8: FFPROBE")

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

    Uses -rw_timeout to abort hung network I/O and a process-group kill
    on subprocess timeout so orphan FFmpeg processes do not accumulate.
    Concurrent FFmpeg is capped by _FFMPEG_SEM.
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
        "-rw_timeout", str(PLAYBACK_RW_TIMEOUT_US),
        "-headers", headers,
        "-i", url,
        "-t", str(PLAYBACK_TEST_SECONDS),
        "-map", "0:v:0?",
        "-map", "0:a:0?",
        "-f", "null",
        "-",
    ]

    acquired = _FFMPEG_SEM.acquire(timeout=PLAYBACK_TIMEOUT + 5)
    if not acquired:
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": "FFMPEG_SLOT_TIMEOUT",
            "playback_target": url,
            "channel_id": channel.get("channel_id"),
        }

    proc = None
    try:
        # start_new_session so timeout can kill the whole process group
        proc = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        try:
            stdout, stderr = proc.communicate(timeout=PLAYBACK_TIMEOUT)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                proc.communicate(timeout=2)
            except Exception:
                pass
            return {
                "playback_status": "PLAYBACK_TIMEOUT",
                "playback_error": "PLAYBACK_TIMEOUT",
                "playback_target": url,
                "channel_id": channel.get("channel_id"),
            }

        if proc.returncode == 0:
            return {
                "playback_status": "PLAYBACK_OK",
                "playback_error": "",
                "playback_target": url,
                "channel_id": channel.get("channel_id"),
            }

        error = (
            (stderr or "").strip()[-1500:]
            or "FFMPEG_DECODE_FAILED"
        )
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": error,
            "playback_target": url,
            "channel_id": channel.get("channel_id"),
        }

    except Exception as exc:
        return {
            "playback_status": "PLAYBACK_ERROR",
            "playback_error": str(exc),
            "playback_target": url,
            "channel_id": channel.get("channel_id"),
        }
    finally:
        try:
            _FFMPEG_SEM.release()
        except Exception:
            pass


def playback_task(item):

    channel, ffmpeg_path, target_url = item

    return playback_test(
        channel,
        ffmpeg_path,
        target_url,
    )


def run_playback_stage(channels, get_results, ffmpeg_path):
    """
    STAGE 9: PLAYBACK TEST on independent PLAYBACK pool.
    Only channels with analysis URL_VALID-like readiness and GET_OK are tested.
    Others receive PLAYBACK_SKIPPED with an explicit reason.
    """
    log.info("STAGE 9: PLAYBACK TEST")

    if not PLAYBACK_TEST_ENABLED:
        return {
            channel_key(ch): {
                "playback_status": "NOT_CHECKED",
                "playback_error": "DISABLED",
                "playback_target": ch.get("url"),
                "channel_id": ch.get("channel_id"),
            }
            for ch in channels
        }

    tasks = []
    skipped = {}

    for channel in channels:
        key = channel_key(channel)
        get_result = get_results.get(key) or get_results.get(channel.get("url"), {})

        # Pre-filter: only GET_OK (or equivalent success) go to FFmpeg
        get_status = (get_result.get("get_status") or "").upper()
        if get_status and get_status not in ("GET_OK", "OK", "SUCCESS"):
            skipped[key] = {
                "playback_status": "PLAYBACK_SKIPPED",
                "playback_error": f"PREFILTER_GET:{get_status or 'MISSING'}",
                "playback_target": channel.get("url"),
                "channel_id": channel.get("channel_id"),
            }
            continue

        analysis = (channel.get("analysis_status") or channel.get("url_status") or "").upper()
        if analysis and analysis in ("URL_INVALID", "INVALID", "REJECTED"):
            skipped[key] = {
                "playback_status": "PLAYBACK_SKIPPED",
                "playback_error": f"PREFILTER_ANALYSIS:{analysis}",
                "playback_target": channel.get("url"),
                "channel_id": channel.get("channel_id"),
            }
            continue

        target_url = (
            get_result.get("get_final_url")
            or channel["url"]
        )
        tasks.append((channel, ffmpeg_path, target_url))

    pool_name = "PLAYBACK" if "PLAYBACK" in POOL_CONFIG else "FFPROBE"
    if tasks:
        results_list = run_pool(pool_name, playback_task, tasks)
        tested = {
            channel_key(ch): res
            for (ch, _, _), res in zip(tasks, results_list)
        }
    else:
        tested = {}

    out = dict(skipped)
    out.update(tested)
    # Ensure every channel has an entry
    for ch in channels:
        k = channel_key(ch)
        if k not in out:
            out[k] = {
                "playback_status": "NOT_CHECKED",
                "playback_error": "NO_TASK",
                "playback_target": ch.get("url"),
                "channel_id": ch.get("channel_id"),
            }
    return out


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
    ffprobe_results=None,
    playback_results=None,
):
    """
    STAGE 10: STABILITY CHECK on independent STABILITY pool.
    Prefer channels that already passed GET_OK + FFPROBE_OK + PLAYBACK_OK.
    Others get NOT_CHECKED / SKIPPED without launching another FFmpeg round-trip.
    """

    if not STABILITY_CHECK_ENABLED or STABILITY_PASSES < 2:

        return {
            channel_key(channel): {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "",
                "stability_error": "DISABLED_OR_SINGLE_PASS",
                "channel_id": channel.get("channel_id"),
            }
            for channel in channels
        }

    log.info("STAGE 10: STABILITY CHECK")
    ffprobe_results = ffprobe_results or {}
    playback_results = playback_results or {}

    tasks = []
    skipped = {}

    for channel in channels:
        key = channel_key(channel)
        get_result = (
            get_results.get(key)
            or get_results.get(channel.get("url"), {})
        )
        probe = (
            ffprobe_results.get(key)
            or ffprobe_results.get(channel.get("url"), {})
        )
        play = (
            playback_results.get(key)
            or playback_results.get(channel.get("url"), {})
        )

        get_ok = (get_result.get("get_status") or "").upper() in ("GET_OK", "OK", "SUCCESS")
        probe_ok = (probe.get("ffprobe_status") or "").upper() in ("FFPROBE_OK", "OK")
        play_ok = (play.get("playback_status") or "").upper() in ("PLAYBACK_OK", "OK")

        if not (get_ok and probe_ok and play_ok):
            reason_parts = []
            if not get_ok:
                reason_parts.append(f"get={get_result.get('get_status') or 'MISSING'}")
            if not probe_ok:
                reason_parts.append(f"ffprobe={probe.get('ffprobe_status') or 'MISSING'}")
            if not play_ok:
                reason_parts.append(f"playback={play.get('playback_status') or 'MISSING'}")
            skipped[key] = {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "",
                "stability_error": "PREFILTER:" + ",".join(reason_parts),
                "channel_id": channel.get("channel_id"),
            }
            continue

        tasks.append((channel, ffprobe_path, ffmpeg_path, get_result))

    pool_name = "STABILITY" if "STABILITY" in POOL_CONFIG else "FFPROBE"
    if tasks:
        results_list = run_pool(pool_name, stability_task, tasks)
        tested = {
            channel_key(ch): res
            for (ch, _, _, _), res in zip(tasks, results_list)
        }
    else:
        tested = {}

    out = dict(skipped)
    out.update(tested)
    for ch in channels:
        k = channel_key(ch)
        if k not in out:
            out[k] = {
                "stability_status": "NOT_CHECKED",
                "stability_http_code": "",
                "stability_error": "NO_TASK",
                "channel_id": ch.get("channel_id"),
            }
    return out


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

def _result_lookup(results: dict, channel: dict) -> dict:
    """Look up stage results by channel_id first, then legacy url key."""
    if not results:
        return {}
    cid = channel.get("channel_id")
    if cid and cid in results:
        return results[cid]
    key = channel_key(channel)
    if key in results:
        return results[key]
    url = channel.get("url")
    if url and url in results:
        return results[url]
    return {}


def merge_results(
    channels,
    head_results,
    get_results,
    ffprobe_results,
    playback_results,
    stability_results,
):
    """
    Merge stage results onto channels.
    Prefer channel_id keys so identical URLs with different EXTINF stay distinct.
    Falls back to url for legacy result maps.
    """

    merged = []

    for channel in channels:

        item = {
            **channel,
            **_result_lookup(head_results, channel),
            **_result_lookup(get_results, channel),
            **_result_lookup(ffprobe_results, channel),
            **_result_lookup(playback_results, channel),
            **_result_lookup(stability_results, channel),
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

    "is_image",
    "recovery_applied",
    "recovery_from",
    "recovery_score",
    "recovery_original_url",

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
    recovery_result=None,
    additional_paths=None,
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

    recovered_count = sum(1 for item in results if item.get("recovery_applied"))
    image_veto_count = sum(
        1 for item in results
        if str(item.get("result", "")).startswith("IMAGE_VETO")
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

    for name, stats in pool_snapshot.items():

        if name.startswith("_"):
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

    reserve_info = pool_snapshot.get("_reserve") or {}
    if reserve_info:
        lines.append(
            f"RESERVE: base_workers={reserve_info.get('base_workers')} "
            f"reserve_active={reserve_info.get('reserve_active')} "
            f"reserve_limit={reserve_info.get('reserve_limit')} "
            f"total_workers={reserve_info.get('total_workers')}"
        )

    lines.extend([

        "",

        "IMAGE DETECTION / STREAM RECOVERY",

        "-" * 78,

        f"IMAGE_VETO applied (LIVE demoted): {image_veto_count}",

        f"Recovery applied into FINAL_PLAYLIST: {recovered_count}",

    ])

    if recovery_result is not None:
        lines.extend([
            f"Image detections (raw index): {len(recovery_result.image_detections)}",
            f"Recovered donors: {len(recovery_result.recovered)}",
            f"Unresolved image entries: {len(recovery_result.unresolved)}",
            f"Audit events: {len(recovery_result.audit_events)}",
        ])

    if additional_paths:
        lines.append("Extended report paths:")
        for key, path in additional_paths.items():
            lines.append(f"  {key}: {path}")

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
    exit_code = 0

    # Publish PID + run_id so the independent monitor can attach safely.
    try:
        PID_FILE.write_text(
            f"{os.getpid()}\nrun_id={RUN_ID}\n",
            encoding="utf-8",
        )
    except OSError:
        pass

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
        "Total worker budget: %d",
        TOTAL_WORKER_BUDGET,
    )

    log.info("=" * 78)

    # --------------------------------------------------------
    # RESOURCE MANAGER
    # --------------------------------------------------------

    POOL_MANAGER = DynamicPoolManager(
        POOL_CONFIG
    )

    # Background live-state writer for TITAN_for_TITAN monitor
    start_telemetry_thread(interval=1.0)
    set_telemetry_stage(0, "INIT")
    write_live_state()

    try:

        # ----------------------------------------------------
        # MEDIA BINARIES
        # ----------------------------------------------------

        set_telemetry_stage(0, "MEDIA_BINARIES")
        ffmpeg_path, ffprobe_path = ensure_media_binaries()

        # ----------------------------------------------------
        # STAGE 1: DOWNLOAD
        # ----------------------------------------------------

        set_telemetry_stage(1, "DOWNLOAD")
        write_live_state()
        downloaded = download_all_sources()
        close_telemetry_stage(ops_done=len(downloaded))

        # ----------------------------------------------------
        # RAW M3U INDEX (before legacy deduplication)
        # Keeps every occurrence including duplicates and source origin.
        # ----------------------------------------------------

        raw_source_items = []
        for item in downloaded:
            raw_source_items.append({
                "source_name": item.get("source", f"source_{item.get('index')}"),
                "content": item.get("content", ""),
            })
        raw_records = parse_raw_m3u_sources(raw_source_items)
        log.info(
            "Raw M3U records indexed (duplicates retained): %d",
            len(raw_records),
        )
        update_telemetry(raw_records=len(raw_records))
        write_live_state()

        # ----------------------------------------------------
        # STAGE 2: PARSING
        # ----------------------------------------------------

        set_telemetry_stage(2, "PARSING")
        write_live_state()
        parsed = parse_all_sources(
            downloaded
        )
        close_telemetry_stage(ops_done=len(parsed))

        # ----------------------------------------------------
        # COLLECT / REWRITE (no URL-only dedup)
        # ----------------------------------------------------

        channels, source_stats = collect_channels(
            parsed
        )
        # Assign unique channel_id early (survives URL collisions across EXTINF)
        for i, ch in enumerate(channels):
            assign_channel_id(ch, i)
        log.info(
            "Channels collected (pre exact-dedup): %d",
            len(channels),
        )
        update_telemetry(channels_total=len(channels))
        write_live_state()

        if not channels:
            # Controlled empty-source outcome — keep diagnostics, no fake channels
            mark_session_outcome(
                "FAILED",
                exit_code=2,
                error="NO_CHANNELS: no channels collected from sources",
            )
            write_live_state(force=True)
            raise RuntimeError("No channels collected from sources")

        # ----------------------------------------------------
        # STAGE 3: EXACT DEDUPLICATION (EXTINF + URL exact)
        # ----------------------------------------------------

        set_telemetry_stage(3, "EXACT_DEDUPLICATION", operations_planned=len(channels))
        write_live_state()
        channels, exact_removed = run_exact_deduplication_stage(channels)
        for i, ch in enumerate(channels):
            assign_channel_id(ch, i)
        update_telemetry(
            exact_duplicates_removed=exact_removed,
            records_retained=len(channels),
            channels_total=len(channels),
        )
        close_telemetry_stage(ops_done=len(channels), duplicates_removed=exact_removed)
        write_live_state()

        log.info(
            "RAW RECORDS: %s | EXACT DUPLICATES REMOVED: %d | UNIQUE RECORDS RETAINED: %d",
            _TELEMETRY.get("raw_records", "n/a"),
            exact_removed,
            len(channels),
        )

        # ----------------------------------------------------
        # STAGE 4: STRICT 18+ CLEANUP
        # ----------------------------------------------------

        set_telemetry_stage(4, "STRICT_18_PLUS_CLEANUP", operations_planned=len(channels))
        write_live_state()
        channels, adult_removed = run_strict_18_plus_stage(channels)
        update_telemetry(
            adult_18_plus_removed=adult_removed,
            records_retained=len(channels),
            channels_total=len(channels),
        )
        close_telemetry_stage(ops_done=len(channels), adult_removed=adult_removed)
        write_live_state()

        log.info(
            "18+ RECORDS REMOVED: %d | RECORDS RETAINED: %d",
            adult_removed,
            len(channels),
        )

        if not channels:
            raise RuntimeError("No channels remaining after exact dedup / 18+ filter")

        # ----------------------------------------------------
        # STAGE 5: ANALYSIS
        # ----------------------------------------------------

        set_telemetry_stage(5, "ANALYSIS", operations_planned=len(channels))
        write_live_state()
        analyzed = analyze_all(
            channels
        )
        close_telemetry_stage(ops_done=len(analyzed))

        # ----------------------------------------------------
        # STAGE 6: HTTP HEAD
        # ----------------------------------------------------

        set_telemetry_stage(6, "HTTP_HEAD", operations_planned=len(analyzed))
        write_live_state()
        head_results = run_head_stage(
            analyzed
        )
        close_telemetry_stage(ops_done=len(analyzed))

        # ----------------------------------------------------
        # STAGE 7: HTTP GET
        # ----------------------------------------------------

        set_telemetry_stage(7, "HTTP_GET", operations_planned=len(analyzed))
        write_live_state()
        get_results = run_get_stage(
            analyzed
        )
        close_telemetry_stage(ops_done=len(analyzed))

        # ----------------------------------------------------
        # STAGE 8: FFPROBE
        # ----------------------------------------------------

        set_telemetry_stage(8, "FFPROBE", operations_planned=len(analyzed))
        write_live_state()
        ffprobe_results = run_ffprobe_stage(
            analyzed,
            get_results,
            ffprobe_path,
        )
        close_telemetry_stage(ops_done=len(analyzed))

        # ----------------------------------------------------
        # STAGE 9: PLAYBACK TEST
        # ----------------------------------------------------

        set_telemetry_stage(9, "PLAYBACK_TEST", operations_planned=len(analyzed))
        write_live_state()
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
        close_telemetry_stage(ops_done=len(analyzed))

        # ----------------------------------------------------
        # STAGE 10: STABILITY
        # ----------------------------------------------------

        set_telemetry_stage(10, "STABILITY_CHECK", operations_planned=len(analyzed))
        write_live_state()
        stability_results = run_stability_stage(
            analyzed,
            get_results,
            ffprobe_path,
            ffmpeg_path,
            ffprobe_results=ffprobe_results,
            playback_results=playback_results,
        )
        close_telemetry_stage(ops_done=len(analyzed))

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
        # STATIC-IMAGE DETECTION + LIVE VETO
        # Uses URL extension, MIME, magic bytes (from GET sample)
        # and FFprobe format. Any positive signal vetoes LIVE.
        # ----------------------------------------------------

        image_evidence_map = {}
        for item in results:
            url = item.get("url", "")
            content_type = item.get("get_content_type", "") or ""
            body_sample = item.get("get_body_sample") or b""
            if not isinstance(body_sample, (bytes, bytearray)):
                body_sample = b""
            ffprobe_fmt = item.get("ffprobe_format", "") or ""
            video_streams = item.get("ffprobe_video_streams")
            evidence = detect_static_image(
                url=url,
                content_type=content_type,
                body=bytes(body_sample),
                ffprobe_format=ffprobe_fmt,
                ffprobe_video_streams=video_streams,
            )
            image_evidence_map[url] = evidence
            if evidence.get("is_image"):
                item["is_image"] = True
                if item.get("status") == "LIVE":
                    item["status"] = "UNKNOWN"
                    item["result"] = (
                        "IMAGE_VETO: " + str(evidence.get("reason", "static image detected"))
                    )
                    log.info(
                        "[IMAGE VETO] %s marked non-LIVE (%s)",
                        item.get("name", url),
                        evidence.get("reason"),
                    )

        # ----------------------------------------------------
        # IMAGE RECORD RECOVERY via IMAGE_RECOVERY pool
        # Recovery only when a unique donor passes full LIVE
        # + moving-video confirmation via existing results.
        # Candidate validation is submitted to the IMAGE_RECOVERY pool.
        # ----------------------------------------------------

        # Index validated results by both original_url and effective url so
        # Cinerama-style host rewrites still resolve correctly.
        validated_by_url: dict[str, dict] = {}
        for item in results:
            for key in (
                item.get("url"),
                item.get("original_url"),
                item.get("get_final_url"),
            ):
                if key:
                    validated_by_url[key] = item

        def _validate_candidate_sync(candidate: TitanRawM3URecord):
            existing = (
                validated_by_url.get(candidate.stream_url)
                or validated_by_url.get(candidate.effective_stream_url())
            )
            if existing is None:
                return {
                    "status": "UNKNOWN",
                    "video_confirmed": False,
                    "is_image": True,
                    "evidence": "candidate URL not present in validated unique set",
                }
            is_live = existing.get("status") == "LIVE"
            is_image = bool(existing.get("is_image"))
            video_ok = (
                existing.get("ffprobe_status") == "FFPROBE_OK"
                and existing.get("playback_status") == "PLAYBACK_OK"
                and (existing.get("ffprobe_video_streams") or 0) > 0
            )
            return {
                "status": "LIVE" if is_live else existing.get("status", "UNKNOWN"),
                "video_confirmed": bool(is_live and video_ok and not is_image),
                "is_image": is_image,
                "evidence": (
                    f"existing TITAN status={existing.get('status')}; "
                    f"ffprobe={existing.get('ffprobe_status')}; "
                    f"playback={existing.get('playback_status')}; "
                    f"video_streams={existing.get('ffprobe_video_streams')}"
                ),
                # Attach donor technical fields for later report transfer.
                "donor_snapshot": {
                    "get_status": existing.get("get_status"),
                    "get_code": existing.get("get_code"),
                    "get_final_url": existing.get("get_final_url"),
                    "get_type": existing.get("get_type"),
                    "get_content_type": existing.get("get_content_type"),
                    "ffprobe_status": existing.get("ffprobe_status"),
                    "ffprobe_streams": existing.get("ffprobe_streams"),
                    "ffprobe_video_streams": existing.get("ffprobe_video_streams"),
                    "ffprobe_audio_streams": existing.get("ffprobe_audio_streams"),
                    "ffprobe_format": existing.get("ffprobe_format"),
                    "ffprobe_codecs": existing.get("ffprobe_codecs"),
                    "ffprobe_resolution": existing.get("ffprobe_resolution"),
                    "playback_status": existing.get("playback_status"),
                    "playback_error": existing.get("playback_error"),
                    "playback_target": existing.get("playback_target"),
                    "stability_status": existing.get("stability_status"),
                    "stability_http_code": existing.get("stability_http_code"),
                    "stability_error": existing.get("stability_error"),
                },
            }

        def validate_candidate(candidate: TitanRawM3URecord):
            """
            Callback for recover_image_records / prevalidate_candidates_parallel.
            Uses existing TITAN classification keyed by raw and rewritten URL.
            """
            return _validate_candidate_sync(candidate)

        # IMAGE_RECOVERY is a pool, not a numbered pipeline stage (use 11)
        set_telemetry_stage(11, "IMAGE_RECOVERY_POOL")
        write_live_state()
        recovery_result = recover_image_records(
            raw_records,
            validate_candidate=validate_candidate,
            image_evidence=image_evidence_map,
            parallel_prevalidate=True,
        )
        log.info(
            "Recovery: recovered=%d unresolved=%d image_detections=%d",
            len(recovery_result.recovered),
            len(recovery_result.unresolved),
            len(recovery_result.image_detections),
        )
        update_telemetry(extra={
            "recovered": len(recovery_result.recovered),
            "unresolved": len(recovery_result.unresolved),
            "image_detections": len(recovery_result.image_detections),
        })
        write_live_state()

        # ----------------------------------------------------
        # APPLY RECOVERED URLS INTO MAIN RESULTS / FINAL PLAYLIST
        # Replaces image URLs with confirmed LIVE donor streams and
        # copies the donor's technical validation evidence into the row.
        # ----------------------------------------------------

        recovery_by_original: dict[str, dict] = {}
        for item in recovery_result.recovered:
            recovery_by_original[item["original_url"]] = item
            if item.get("original_effective_url"):
                recovery_by_original[item["original_effective_url"]] = item

        DONOR_EVIDENCE_FIELDS = (
            "get_status", "get_code", "get_final_url", "get_type", "get_content_type",
            "ffprobe_status", "ffprobe_streams", "ffprobe_video_streams",
            "ffprobe_audio_streams", "ffprobe_format", "ffprobe_codecs",
            "ffprobe_resolution", "playback_status", "playback_error",
            "playback_target", "stability_status", "stability_http_code",
            "stability_error",
        )

        applied_recovery = 0
        for item in results:
            orig = item.get("original_url") or item.get("url")
            rec = (
                recovery_by_original.get(orig)
                or recovery_by_original.get(item.get("url"))
            )
            if not rec:
                continue
            replacement = rec["replacement_url"]
            donor = (
                validated_by_url.get(replacement)
                or validated_by_url.get(rec.get("replacement_url"))
            )
            item["url"] = replacement
            item["recovery_applied"] = True
            item["recovery_from"] = rec.get("candidate_source", "")
            item["recovery_score"] = rec.get("score", 0)
            item["recovery_original_url"] = rec.get("original_url", orig)
            item["status"] = "LIVE"
            item["result"] = (
                "RECOVERED: image replaced by validated LIVE donor; "
                + str(rec.get("validation", ""))
            )
            item["is_image"] = False
            # Transfer donor technical evidence so report.csv matches the
            # stream that actually ends up in FINAL_PLAYLIST.
            if donor:
                for field_name in DONOR_EVIDENCE_FIELDS:
                    if field_name in donor:
                        item[field_name] = donor[field_name]
            applied_recovery += 1
            log.info(
                "[RECOVERY APPLIED] %s -> %s (score=%s)",
                orig,
                replacement,
                rec.get("score"),
            )
        log.info("Recovery applied into main results: %d", applied_recovery)

        # ----------------------------------------------------
        # SPLIT STATUS GROUPS
        # ----------------------------------------------------

        live = [
            item for item in results
            if item["status"] == "LIVE"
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

        # ----------------------------------------------------
        # EXTENDED REPORTS (image detection / recovery / audit)
        # ----------------------------------------------------

        additional_paths = write_additional_reports(
            OUTPUT_DIR,
            raw_records,
            recovery_result,
        )
        log.info("Extended reports written:")
        for key, path in additional_paths.items():
            log.info("  %s -> %s", key, path)

        snap = capacity_snapshot(POOL_CONFIG)
        log.info(
            "Capacity: base_workers=%d maximum_workers=%d "
            "(legacy=%d additional=%d reserve_limit=%d)",
            snap["base_workers"],
            snap["maximum_workers"],
            snap["legacy_workers"],
            snap["additional_workers"],
            snap["reserve_limit"],
        )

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
            recovery_result=recovery_result,
            additional_paths=additional_paths,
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
        set_telemetry_stage(12, "FINISHED")
        mark_session_outcome("SUCCESS", exit_code=0)
        write_live_state(force=True)

    except Exception as exc:
        exit_code = 1
        mark_session_outcome(
            "CRASH",
            exit_code=1,
            error=repr(exc),
            tb=traceback_mod.format_exc(),
        )
        try:
            write_live_state(force=True)
        except Exception:
            pass
        raise

    finally:

        try:
            stop_telemetry_thread()
        except Exception:
            pass

        try:
            if POOL_MANAGER is not None:
                POOL_MANAGER.shutdown(wait=True)
        except Exception:
            pass

        try:
            EXIT_CODE_FILE.write_text(str(exit_code), encoding="utf-8")
        except OSError:
            pass

        try:
            write_live_state(force=True)
        except Exception:
            pass


# Install crash protection once write_live_state / mark_session_outcome exist
try:
    _install_crash_protection()
except Exception:
    pass


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:

        main()
        mark_session_outcome("SUCCESS", exit_code=0)
        write_live_state(force=True)
        sys.exit(0)

    except KeyboardInterrupt:

        log.warning("Interrupted by user")
        try:
            set_telemetry_stage(-1, "INTERRUPTED")
            _crash_safe_dump("ABORTED", 130, error="KeyboardInterrupt")
        except Exception:
            pass
        sys.exit(130)

    except Exception as exc:

        log.exception("FATAL ERROR")
        try:
            set_telemetry_stage(-1, "FATAL_ERROR")
            _crash_safe_dump(
                "CRASH",
                1,
                error=repr(exc),
                tb=traceback_mod.format_exc(),
            )
        except Exception:
            pass
        sys.exit(1)