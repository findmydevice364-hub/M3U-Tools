
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
TITAN_for_TITAN.py
Version 1.3 FULL

Independent telemetry monitor for M3U MULTI-SOURCE VALIDATOR TITAN.

DEPENDENCIES:
    Python Standard Library ONLY.
    No pip install.
    No psutil.
    No third-party modules.

Designed for:
    GitHub Actions / Ubuntu Linux.

Outputs:
    TITAN_TELEMETRY.log
    TITAN_REPORT.txt
    TITAN_LAST_STATE.json

Monitoring (direct):
    - TITAN_LIVE_STATE.json written by the main TITAN process
      (current stage, pool queues/active/borrowed, reserve, progress)
    - Main TITAN PID + child process tree via /proc
    - CPU usage, TREE_RSS_SUM, thread counts
    - FFprobe / FFmpeg process counts
    - Main TITAN log (read-only) for stages, RESERVE SPAWN, recovery
    - SIGTERM / SIGINT
    - Periodic durable snapshots
    - Run identity (PID + start_ticks + cmdline + optional run_id)
    - LIVE_STATE staleness detection

The monitor never controls the main TITAN process.

v1.3 fixes:
    - exit_grace works after process disappearance (no premature PID reset)
    - PID identity: start_ticks + cmdline, not only /proc/PID existence
    - Stage deduplication across log + live-state sources
    - Correct /proc/stat total (exclude guest/guest_nice double-count)
    - TREE_RSS_SUM_BYTES naming
    - No unbounded in-memory event list
    - Batched fsync for non-critical events
    - LIVE_STATE age / STALE status
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import signal
import sys
import time
import traceback
from pathlib import Path


VERSION = "1.4.0"

# Session outcome labels (aligned with validator)
SESSION_SUCCESS = "SUCCESS"
SESSION_FAILED = "FAILED"
SESSION_CRASH = "CRASH"
SESSION_ABORTED = "ABORTED"
SESSION_TIMEOUT = "TIMEOUT"
SESSION_RUNNING = "RUNNING"

# Events that force immediate durable flush
CRITICAL_EVENTS = frozenset({
    "MONITOR_START",
    "MONITOR_READY",
    "MONITOR_FINALIZATION_START",
    "MONITOR_FINALIZED",
    "MONITOR_EXCEPTION",
    "MAIN_PID_ATTACHED",
    "MAIN_PID_LOST",
    "MAIN_PROCESS_DISAPPEARED",
    "TITAN_DETECTED",
    "WAITING_FOR_TITAN",
    "ALL_STAGES_FINISHED",
    "LIVE_STATE_STALE",
    "VALIDATOR_CRASH",
    "VALIDATOR_FAILED",
    "VALIDATOR_ABORTED",
    "SESSION_OUTCOME",
})

# Heuristic: cmdline of main TITAN should match one of these tokens
TITAN_CMDLINE_HINTS = (
    "titan.py",
    "m3u",
    "M3U_TITAN",
    "MULTI-SOURCE",
    "validator",
)


# ============================================================
# TIME
# ============================================================

def utc_now():
    return datetime.datetime.now(
        datetime.timezone.utc
    )


def utc_stamp():
    return utc_now().isoformat(timespec="milliseconds")


def local_stamp():
    return datetime.datetime.now().astimezone().isoformat(
        timespec="milliseconds"
    )


def format_duration(seconds):
    if seconds is None:
        return "UNKNOWN"

    ms = max(0, int(seconds * 1000))

    hours, ms = divmod(ms, 3_600_000)
    minutes, ms = divmod(ms, 60_000)
    seconds, ms = divmod(ms, 1000)

    return (
        f"{hours:02d}:{minutes:02d}:"
        f"{seconds:02d}.{ms:03d}"
    )


def format_hms_ms(seconds):
    """Display duration as '_ _ ч. _ _ м. _ _ с. _ _ _ мс.'"""
    if seconds is None:
        return "__ ч. __ м. __ с. ___ мс."
    ms_total = max(0, int(round(float(seconds) * 1000)))
    hours, rem = divmod(ms_total, 3_600_000)
    minutes, rem = divmod(rem, 60_000)
    secs, ms = divmod(rem, 1000)
    return f"{hours:02d} ч. {minutes:02d} м. {secs:02d} с. {ms:03d} мс."


def safe_write(path, content):
    path = Path(path)
    temp = path.with_name(path.name + ".tmp")

    with open(temp, "w", encoding="utf-8") as f:
        f.write(content)
        f.flush()
        os.fsync(f.fileno())

    os.replace(temp, path)


def safe_read_text(path):
    try:
        return Path(path).read_text(
            encoding="utf-8",
            errors="replace"
        ).strip()
    except (OSError, ValueError):
        return None


# ============================================================
# LINUX /PROC READER
# ============================================================

class ProcReader:

    def __init__(self):
        self.clock_ticks = os.sysconf("SC_CLK_TCK")
        self.page_size = os.sysconf("SC_PAGE_SIZE")

    @staticmethod
    def proc_directories():

        proc = Path("/proc")

        try:
            for entry in proc.iterdir():
                if entry.name.isdigit():
                    yield entry
        except OSError:
            return

    @staticmethod
    def read_stat(pid):

        path = Path("/proc") / str(pid) / "stat"

        try:
            raw = path.read_text(encoding="utf-8")
        except OSError:
            return None

        # The comm field can contain spaces and parentheses.
        left = raw.find("(")
        right = raw.rfind(")")

        if left < 0 or right <= left:
            return None

        try:
            comm = raw[left + 1:right]
            fields = raw[right + 2:].split()

            return {
                "pid": int(raw[:left].strip()),
                "name": comm,
                "state": fields[0],
                "ppid": int(fields[1]),
                "utime": int(fields[11]),
                "stime": int(fields[12]),
                "threads": int(fields[17]),
                "start_ticks": int(fields[19])
            }

        except (IndexError, ValueError):
            return None

    def read_status(self, pid):

        path = Path("/proc") / str(pid) / "status"

        try:
            content = path.read_text(encoding="utf-8")
        except OSError:
            return {}

        result = {}

        for line in content.splitlines():

            if line.startswith("VmRSS:"):
                try:
                    result["rss_bytes"] = (
                        int(line.split()[1]) * 1024
                    )
                except (ValueError, IndexError):
                    pass

            elif line.startswith("Threads:"):
                try:
                    result["threads"] = int(line.split()[1])
                except (ValueError, IndexError):
                    pass

        return result

    def read_system_cpu(self):
        """
        Parse first line of /proc/stat.

        Fields after 'cpu':
          user nice system idle iowait irq softirq steal guest guest_nice
        guest / guest_nice are already accounted inside user/nice on Linux;
        including them again would inflate the denominator.
        """
        try:
            line = Path("/proc/stat").read_text(
                encoding="utf-8"
            ).splitlines()[0]

            fields = line.split()
            # Skip the "cpu" label; take at most the first 8 counters
            # (user .. steal). Do NOT sum guest / guest_nice.
            values = [int(x) for x in fields[1:9]]

            total = sum(values)
            idle = values[3]
            if len(values) > 4:
                idle += values[4]  # iowait

            return {
                "total": total,
                "idle": idle
            }

        except (OSError, ValueError, IndexError):
            return None

    @staticmethod
    def read_cmdline(pid):
        path = Path("/proc") / str(pid) / "cmdline"
        try:
            raw = path.read_bytes()
        except OSError:
            return ""
        return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()

    def process_identity(self, pid):
        """
        Stable identity for a running process:
        pid + start_ticks + short cmdline fragment.
        Protects against PID reuse.
        """
        record = self.read_stat(pid)
        if not record:
            return None
        cmdline = self.read_cmdline(pid)
        return {
            "pid": int(pid),
            "start_ticks": record.get("start_ticks"),
            "name": record.get("name"),
            "cmdline": cmdline[:500],
            "ppid": record.get("ppid"),
        }

    def looks_like_titan(self, identity) -> bool:
        if not identity:
            return False
        blob = " ".join([
            str(identity.get("name") or ""),
            str(identity.get("cmdline") or ""),
        ]).lower()
        return any(hint.lower() in blob for hint in TITAN_CMDLINE_HINTS)

    def process_tree(self, root_pid):

        records = {}

        for entry in self.proc_directories():

            try:
                pid = int(entry.name)
            except ValueError:
                continue

            record = self.read_stat(pid)

            if record:
                records[pid] = record

        if root_pid not in records:
            return []

        children = {}

        for pid, record in records.items():

            parent = record["ppid"]

            children.setdefault(parent, []).append(pid)

        result = []
        pending = [root_pid]
        visited = set()

        while pending:

            pid = pending.pop(0)

            if pid in visited:
                continue

            visited.add(pid)

            record = records.get(pid)

            if not record:
                continue

            result.append(record)

            pending.extend(children.get(pid, []))

        return result

    def snapshot(self, root_pid, previous_cpu=None,
                 previous_system=None):

        tree = self.process_tree(root_pid)

        if not tree:

            return {
                "status": "NOT_VISIBLE",
                "pid": root_pid,
                "process_count": 0,
                "child_count": 0,
                "thread_count": 0,
                "cpu_percent_host": None,
                # Sum of VmRSS across the tree; may double-count shared pages.
                "tree_rss_sum_bytes": None,
                "ffprobe_count": 0,
                "ffmpeg_count": 0,
                "processes": []
            }

        root = next(
            (p for p in tree if p["pid"] == root_pid),
            None
        )

        if root is None:
            return {"status": "ROOT_NOT_VISIBLE"}

        cpu_ticks = sum(
            p["utime"] + p["stime"] for p in tree
        )

        system = self.read_system_cpu()

        cpu_percent = None

        if previous_cpu is not None and previous_system:
            if system:

                delta_process = cpu_ticks - previous_cpu
                delta_system = (
                    system["total"] - previous_system["total"]
                )

                if delta_system > 0 and delta_process >= 0:

                    cpu_percent = round(
                        delta_process / delta_system * 100,
                        3
                    )

        tree_rss_sum = 0
        threads = 0
        ffprobe = 0
        ffmpeg = 0

        processes = []

        for item in tree:

            status = self.read_status(item["pid"])

            tree_rss_sum += status.get("rss_bytes", 0)

            threads += status.get(
                "threads",
                item.get("threads", 0)
            )

            name = item["name"].lower()

            if "ffprobe" in name:
                ffprobe += 1

            if "ffmpeg" in name:
                ffmpeg += 1

            processes.append({
                "pid": item["pid"],
                "ppid": item["ppid"],
                "name": item["name"],
                "state": item["state"],
                "threads": status.get(
                    "threads",
                    item.get("threads")
                )
            })

        return {
            "status": "RUNNING",
            "pid": root_pid,
            "process_count": len(tree),
            "child_count": max(0, len(tree) - 1),
            "thread_count": threads,
            "cpu_percent_host": cpu_percent,
            # Intentionally named: sum of per-process VmRSS, not unique phys mem.
            "tree_rss_sum_bytes": tree_rss_sum,
            "ffprobe_count": ffprobe,
            "ffmpeg_count": ffmpeg,
            "cpu_ticks": cpu_ticks,
            "system_cpu": system,
            "processes": processes
        }


# ============================================================
# MONITOR
# ============================================================

class TitanMonitor:

    STAGE_RE = re.compile(
        r"\bSTAGE\s+(\d+)\s*:\s*(.+?)\s*$",
        re.IGNORECASE
    )

    RESERVE_RE = re.compile(
        r"RESERVE\s+SPAWN\s*:\s*\+(\d+).*?"
        r"reserve\s*=\s*(\d+)\s*/\s*(\d+).*?"
        r"total\s*=\s*(\d+).*?"
        r"pending\s*=\s*(\d+)",
        re.IGNORECASE
    )

    TASK_RE = re.compile(
        r"(?:completed tasks|tasks completed|"
        r"выполнено задач)\s*[:=]\s*([\d, ]+)",
        re.IGNORECASE
    )

    RAW_RECORDS_RE = re.compile(
        r"Raw M3U records indexed.*?:\s*(\d+)",
        re.IGNORECASE
    )

    CHANNELS_RE = re.compile(
        r"Unique channels after deduplication:\s*(\d+)",
        re.IGNORECASE
    )

    RECOVERY_RE = re.compile(
        r"Recovery:\s*recovered=(\d+)\s+unresolved=(\d+)\s+image_detections=(\d+)",
        re.IGNORECASE
    )

    RECOVERY_APPLIED_RE = re.compile(
        r"Recovery applied into main results:\s*(\d+)",
        re.IGNORECASE
    )

    IMAGE_VETO_RE = re.compile(
        r"\[IMAGE VETO\]\s+(.+?)\s+marked non-LIVE\s+\((.+?)\)",
        re.IGNORECASE
    )

    FINISHED_RE = re.compile(
        r"ALL STAGES FINISHED",
        re.IGNORECASE
    )

    LOG_TIME_RE = re.compile(
        r"^(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}"
        r"(?:[.,]\d{1,6})?)"
    )

    def __init__(self, args):

        self.args = args

        self.output = Path(args.output_dir)
        self.output.mkdir(parents=True, exist_ok=True)

        self.telemetry_path = (
            self.output / "TITAN_TELEMETRY.log"
        )

        self.report_path = (
            self.output / "TITAN_REPORT.txt"
        )

        self.state_path = (
            self.output / "TITAN_LAST_STATE.json"
        )

        # Full session telemetry (TXT + JSON only, as specified)
        self.session_dir = self.output / "TITAN"
        self.session_dir.mkdir(parents=True, exist_ok=True)
        self.session_txt_path = self.session_dir / "TITAN_FULL_SESSION.txt"
        self.session_json_path = self.session_dir / "TITAN_FULL_SESSION.json"

        self.pid_file = (
            Path(args.pid_file)
            if args.pid_file else None
        )

        self.log_path = (
            Path(args.log)
            if args.log else None
        )

        self.exit_code_file = (
            Path(args.exit_code_file)
            if args.exit_code_file else None
        )

        # Direct live-state file written by the main TITAN process
        self.live_state_path = (
            Path(args.live_state)
            if args.live_state
            else Path("results") / "TITAN_LIVE_STATE.json"
        )

        self.main_pid = args.pid

        self.proc = ProcReader()

        self.start_time = utc_stamp()
        self.start_monotonic = time.monotonic()

        self.last_cpu_ticks = None
        self.last_system_cpu = None

        self.log_file = None
        self.log_position = 0
        self.log_inode = None

        self.works = []
        self.current_work = None
        # Dedup key set: (stage_number, stage_name) already registered
        self._registered_stages = set()

        self.stop_requested = False
        self.received_signal = None
        self.session_outcome = SESSION_RUNNING
        self.session_outcome_reason = None
        self._finalized = False

        self.main_seen = False
        self.main_missing_since = None
        self.main_process_status = "UNKNOWN"

        # Run identity locked at attach time
        self.main_identity = None   # {pid, start_ticks, cmdline, name, run_id}
        self.run_id = None

        self.last_snapshot = {}
        self.last_completed_tasks = "UNKNOWN"
        self.last_live_state = {}
        self.last_live_state_mtime_ns = None
        self.last_live_state_read_mono = None
        self.live_state_status = "NONE"  # NONE | FRESH | STALE | ERROR

        self.raw_records = "UNKNOWN"
        self.channels_total = "UNKNOWN"
        self.recovery_stats = {}

        self.last_telemetry_time = 0
        self.last_report_time = 0
        self.last_fsync_mono = 0.0
        self.fsync_interval = 2.0  # batch ordinary events

        self.event_file = open(
            self.telemetry_path,
            "a",
            encoding="utf-8",
            buffering=1
        )

        self.event(
            "MONITOR_START",
            {
                "version": VERSION,
                "monitor_pid": os.getpid(),
                "main_pid": self.main_pid,
                "live_state_path": str(self.live_state_path),
                "python": sys.version.split()[0],
                "proc_available": Path("/proc").exists()
            },
            critical=True,
        )

    # --------------------------------------------------------
    # EVENT WRITER
    # --------------------------------------------------------

    def event(self, name, data=None, critical: bool = False):
        """
        Append one JSONL event. Critical events force fsync immediately;
        ordinary events are flushed to userspace and fsynced in batches.
        No in-memory event list — durable journal is the source of truth.
        """
        record = {
            "utc": utc_stamp(),
            "local": local_stamp(),
            "event": name,
            "main_pid": self.main_pid,
            "run_id": self.run_id,
            "data": data or {}
        }

        line = json.dumps(
            record,
            ensure_ascii=False,
            default=str
        )

        self.event_file.write(line + "\n")
        self.event_file.flush()

        force = critical or (name in CRITICAL_EVENTS)
        now = time.monotonic()
        if force or (now - self.last_fsync_mono) >= self.fsync_interval:
            try:
                os.fsync(self.event_file.fileno())
            except OSError:
                pass
            self.last_fsync_mono = now

    # --------------------------------------------------------
    # PID ATTACHMENT (monitor may start BEFORE main TITAN)
    # --------------------------------------------------------

    def _identity_matches_locked(self, identity) -> bool:
        """True if identity is the same process we already attached to."""
        locked = self.main_identity
        if not locked or not identity:
            return False
        return (
            locked.get("pid") == identity.get("pid")
            and locked.get("start_ticks") == identity.get("start_ticks")
        )

    def _try_set_pid(self, pid, source: str, run_id=None) -> bool:
        try:
            pid = int(pid)
        except (TypeError, ValueError):
            return False
        if pid <= 0:
            return False

        identity = self.proc.process_identity(pid)
        if not identity:
            return False

        # Prefer processes that look like TITAN; still allow explicit PID
        # when user passed --pid, but warn if cmdline is unrelated.
        if source != "cli_pid" and not self.proc.looks_like_titan(identity):
            # Soft reject: pid file may be stale and reused by unrelated process
            self.event(
                "PID_REJECTED_NOT_TITAN",
                {
                    "pid": pid,
                    "source": source,
                    "name": identity.get("name"),
                    "cmdline": (identity.get("cmdline") or "")[:200],
                }
            )
            return False

        # Same process already attached
        if self._identity_matches_locked(identity):
            return True

        # New process while we are still in exit_grace for a previous run:
        # only accept if previous run is fully closed or this is clearly new.
        if self.main_seen and self.main_missing_since is not None:
            # Still waiting for exit_grace of previous disappearance
            return False

        identity["run_id"] = run_id or identity.get("run_id")
        self.main_pid = pid
        self.main_identity = identity
        self.run_id = identity.get("run_id") or (
            f"{pid}:{identity.get('start_ticks')}"
        )
        self.main_seen = True
        self.main_missing_since = None
        self.main_process_status = "RUNNING"

        self.event(
            "MAIN_PID_ATTACHED",
            {
                "pid": pid,
                "source": source,
                "start_ticks": identity.get("start_ticks"),
                "name": identity.get("name"),
                "cmdline": (identity.get("cmdline") or "")[:200],
                "run_id": self.run_id,
            },
            critical=True,
        )
        return True

    def _mark_process_missing(self):
        """
        Process no longer visible. Keep main_pid / main_seen so exit_grace
        can complete. Do NOT clear identity until grace expires or finalize.
        """
        if self.main_missing_since is None:
            self.main_missing_since = time.monotonic()
            self.event(
                "MAIN_PID_LOST",
                {
                    "pid": self.main_pid,
                    "run_id": self.run_id,
                    "start_ticks": (self.main_identity or {}).get("start_ticks"),
                },
                critical=True,
            )
        self.main_process_status = "NOT_VISIBLE"

    def _process_still_ours(self) -> bool:
        """Validate locked identity against current /proc state."""
        if not self.main_pid or not self.main_identity:
            return False
        current = self.proc.process_identity(self.main_pid)
        if not current:
            return False
        return self._identity_matches_locked(current)

    def attach_pid(self):
        """
        Discover / validate main TITAN PID.

        When monitor starts first: returns False until titan.pid or
        LIVE_STATE appears with a live matching process.

        When process disappears: does NOT reset main_seen; starts
        exit_grace tracking via _mark_process_missing().
        """
        # Already attached — verify identity is still the same process
        if self.main_pid and self.main_identity:
            if self._process_still_ours():
                self.main_missing_since = None
                self.main_process_status = "RUNNING"
                return True
            # Same PID slot gone or reused → treat as disappearance
            self._mark_process_missing()
            return False

        # Explicit --pid from CLI
        if self.args.pid and not self.main_identity:
            if self._try_set_pid(self.args.pid, "cli_pid"):
                return True

        # 1) pid file written by main TITAN at startup
        if self.pid_file:
            value = safe_read_text(self.pid_file)
            if value:
                # Support plain "12345" or "12345\nrun_id=..."
                lines = [ln.strip() for ln in value.splitlines() if ln.strip()]
                try:
                    pid_val = int(lines[0])
                except (ValueError, IndexError):
                    self.event(
                        "PID_FILE_INVALID",
                        {"value": value[:100]}
                    )
                    pid_val = None
                run_id = None
                for ln in lines[1:]:
                    if ln.startswith("run_id="):
                        run_id = ln.split("=", 1)[1].strip()
                if pid_val is not None:
                    if self._try_set_pid(pid_val, "pid_file", run_id=run_id):
                        return True

        # 2) pid + run_id from live state
        if self.live_state_path and self.live_state_path.exists():
            try:
                data = json.loads(
                    self.live_state_path.read_text(
                        encoding="utf-8", errors="replace"
                    )
                )
                if self._try_set_pid(
                    data.get("pid"),
                    "live_state",
                    run_id=data.get("run_id"),
                ):
                    return True
            except (OSError, ValueError, json.JSONDecodeError):
                pass

        return bool(self.main_pid and self.main_identity and self._process_still_ours())

    # --------------------------------------------------------
    # DIRECT LIVE STATE (written by main TITAN)
    # --------------------------------------------------------

    def _resolve_live_state_path(self) -> Path | None:
        """
        Prefer configured path; fall back to common locations so CI path
        mismatches do not leave the monitor blind.
        """
        candidates = []
        if self.live_state_path:
            candidates.append(Path(self.live_state_path))
        candidates.extend([
            Path("results/TITAN_LIVE_STATE.json"),
            Path("TITAN_LIVE_STATE.json"),
            Path("results/runs") / "TITAN_LIVE_STATE.json",
        ])
        # Also scan results/runs/*/TITAN_LIVE_STATE.json (newest mtime)
        runs = Path("results/runs")
        if runs.is_dir():
            try:
                found = sorted(
                    runs.glob("*/TITAN_LIVE_STATE.json"),
                    key=lambda p: p.stat().st_mtime if p.exists() else 0,
                    reverse=True,
                )
                candidates.extend(found[:5])
            except OSError:
                pass

        best = None
        best_mtime = -1.0
        for path in candidates:
            try:
                if path.is_file():
                    mt = path.stat().st_mtime
                    if mt > best_mtime:
                        best = path
                        best_mtime = mt
            except OSError:
                continue
        return best

    @staticmethod
    def _normalize_live_state(data: dict) -> dict:
        """
        Accept current and legacy field names so the monitor is not blind
        when TITAN versions differ slightly.
        """
        if not isinstance(data, dict):
            return {}
        out = dict(data)

        # Stage aliases
        if out.get("current_stage") is None:
            out["current_stage"] = (
                out.get("stage")
                or out.get("stage_name")
                or (out.get("extra") or {}).get("stage")
            )
        if out.get("stage_number") is None:
            sn = out.get("stage_num") or out.get("stage_id")
            if sn is not None:
                out["stage_number"] = sn

        # Counters
        if out.get("channels_total") is None:
            out["channels_total"] = out.get("channels") or out.get("unique_channels")
        if out.get("raw_records") is None:
            out["raw_records"] = out.get("raw") or out.get("raw_count")

        # Pools may be nested under resource_manager / pools_snapshot
        if not out.get("pools"):
            for key in ("pools_snapshot", "pool_stats", "resource_pools"):
                if isinstance(out.get(key), dict):
                    out["pools"] = out[key]
                    break

        return out

    def _apply_pool_completed_to_works(self, data: dict) -> None:
        """
        Fill completed_tasks on works from pool completed counters so reports
        stop showing UNKNOWN when LIVE_STATE carries pool stats.
        """
        pools = data.get("pools") or {}
        if not isinstance(pools, dict):
            return

        # Map work/stage names → pool names
        name_map = {
            "DOWNLOAD": "DOWNLOAD",
            "PARSING": "PARSING",
            "EXACT_DEDUPLICATION": "EXACT_DEDUPLICATION",
            "STRICT_18_PLUS_CLEANUP": "STRICT_18_PLUS",
            "STRICT_18_PLUS": "STRICT_18_PLUS",
            "ANALYSIS": "ANALYSIS",
            "HTTP_HEAD": "HTTP_HEAD",
            "HTTP HEAD": "HTTP_HEAD",
            "HTTP_GET": "HTTP_GET",
            "HTTP GET": "HTTP_GET",
            "FFPROBE": "FFPROBE",
            "PLAYBACK_TEST": "FFPROBE",
            "PLAYBACK TEST": "FFPROBE",
            "STABILITY_CHECK": "FFPROBE",
            "STABILITY CHECK": "FFPROBE",
            "IMAGE_RECOVERY_POOL": "IMAGE_RECOVERY",
            "IMAGE_RECOVERY": "IMAGE_RECOVERY",
        }

        total_completed = 0
        for name, p in pools.items():
            if isinstance(p, dict):
                try:
                    total_completed += int(p.get("completed") or 0)
                except (TypeError, ValueError):
                    pass
        if total_completed:
            self.last_completed_tasks = total_completed

        stage_name = str(data.get("current_stage") or "")
        pool_name = name_map.get(stage_name) or name_map.get(stage_name.upper())
        if pool_name and pool_name in pools and isinstance(pools[pool_name], dict):
            completed = pools[pool_name].get("completed")
            if completed is not None and self.current_work is not None:
                self.current_work["completed_tasks"] = completed
                self.current_work["pool_active"] = pools[pool_name].get("active")
                self.current_work["pool_queued"] = pools[pool_name].get("queued")
                self.current_work["pool_failed"] = pools[pool_name].get("failed")

        # Backfill finished works from matching pools when still UNKNOWN
        for work in self.works:
            if work.get("completed_tasks") not in (None, "UNKNOWN"):
                continue
            wname = str(work.get("name") or "")
            pname = name_map.get(wname) or name_map.get(wname.upper())
            if pname and pname in pools and isinstance(pools[pname], dict):
                c = pools[pname].get("completed")
                if c is not None:
                    work["completed_tasks"] = c

    def read_live_state(self, stale_after: float = 15.0):
        """
        Read TITAN_LIVE_STATE.json produced by the main validator.
        Tracks mtime_ns and age; emits LIVE_STATE_STALE when data is old.
        Adaptive to legacy field names and alternate paths.
        """
        path = self._resolve_live_state_path()
        if path is None:
            self.live_state_status = "NONE"
            return None

        # Remember resolved path for diagnostics
        if path != self.live_state_path:
            self.event(
                "LIVE_STATE_PATH_RESOLVED",
                {
                    "configured": str(self.live_state_path),
                    "resolved": str(path),
                },
            )
            self.live_state_path = path

        try:
            stat = path.stat()
            mtime_ns = getattr(stat, "st_mtime_ns", int(stat.st_mtime * 1e9))
            age = time.time() - stat.st_mtime

            if (
                self.last_live_state_mtime_ns is not None
                and mtime_ns == self.last_live_state_mtime_ns
                and self.last_live_state
            ):
                if age > stale_after and self.live_state_status != "STALE":
                    self.live_state_status = "STALE"
                    self.event(
                        "LIVE_STATE_STALE",
                        {
                            "age_seconds": round(age, 3),
                            "stale_after": stale_after,
                            "path": str(path),
                        },
                        critical=True,
                    )
                return self.last_live_state

            text = path.read_text(encoding="utf-8", errors="replace")
            raw = json.loads(text)
            data = self._normalize_live_state(raw)

            self.last_live_state = data
            self.last_live_state_mtime_ns = mtime_ns
            self.last_live_state_read_mono = time.monotonic()

            if age > stale_after:
                self.live_state_status = "STALE"
            else:
                self.live_state_status = "FRESH"

            if data.get("run_id") and not self.run_id:
                self.run_id = data["run_id"]

            if data.get("channels_total") is not None:
                self.channels_total = data["channels_total"]
            if data.get("raw_records") is not None:
                self.raw_records = data["raw_records"]

            stage_name = data.get("current_stage")
            stage_num = data.get("stage_number")

            if stage_name is not None and stage_num is not None:
                try:
                    self.start_work(
                        int(stage_num),
                        str(stage_name),
                        data.get("utc", "UNKNOWN"),
                        source="live_state",
                    )
                except Exception:
                    pass

            self._apply_pool_completed_to_works(data)

            self.event(
                "LIVE_STATE",
                {
                    "stage": stage_name,
                    "stage_number": stage_num,
                    "channels_total": data.get("channels_total"),
                    "raw_records": data.get("raw_records"),
                    "running": data.get("running"),
                    "run_id": data.get("run_id"),
                    "session_status": data.get("session_status"),
                    "age_seconds": round(age, 3),
                    "status": self.live_state_status,
                    "path": str(path),
                    "reserve": data.get("reserve"),
                    "pools": {
                        name: {
                            "active": p.get("active"),
                            "queued": p.get("queued"),
                            "allocation": p.get("allocation"),
                            "borrowed": p.get("borrowed"),
                            "completed": p.get("completed"),
                            "failed": p.get("failed"),
                        }
                        for name, p in (data.get("pools") or {}).items()
                        if isinstance(p, dict)
                    },
                    "extra": data.get("extra"),
                },
            )

            return data

        except (OSError, ValueError, json.JSONDecodeError) as exc:
            self.live_state_status = "ERROR"
            self.event(
                "LIVE_STATE_READ_ERROR",
                {"error": str(exc), "path": str(path)}
            )
            return None

    # --------------------------------------------------------
    # LOG TIME PARSER
    # --------------------------------------------------------

    def extract_log_timestamp(self, line):

        match = self.LOG_TIME_RE.search(line)

        if not match:
            return "UNKNOWN"

        value = match.group(1).replace(",", ".")

        try:
            parsed = datetime.datetime.fromisoformat(value)

            if parsed.tzinfo is None:
                return (
                    parsed.isoformat(timespec="milliseconds")
                    + " [TIMEZONE_UNKNOWN]"
                )

            return parsed.isoformat(
                timespec="milliseconds"
            )

        except ValueError:
            return "UNKNOWN"

    # --------------------------------------------------------
    # LOG READER
    # --------------------------------------------------------

    def read_main_log(self):

        if not self.log_path:
            return

        if not self.log_path.exists():
            return

        try:

            stat = self.log_path.stat()

            inode = getattr(stat, "st_ino", None)

            rotated = (
                self.log_file is not None
                and (
                    stat.st_size < self.log_position
                    or (
                        self.log_inode is not None
                        and inode != self.log_inode
                    )
                )
            )

            if self.log_file is None or rotated:

                if self.log_file:
                    self.log_file.close()

                self.log_file = open(
                    self.log_path,
                    "r",
                    encoding="utf-8",
                    errors="replace"
                )

                self.log_position = 0
                self.log_inode = inode

                if rotated:
                    self.event("MAIN_LOG_ROTATED_OR_TRUNCATED")

            self.log_file.seek(self.log_position)

            lines = self.log_file.readlines()

            self.log_position = self.log_file.tell()

            for line in lines:
                self.process_log_line(line.rstrip("\r\n"))

        except OSError as exc:

            self.event(
                "MAIN_LOG_READ_ERROR",
                {"error": str(exc)}
            )

    # --------------------------------------------------------
    # WORK TRACKING
    # --------------------------------------------------------

    def start_work(self, number, name, log_time, source: str = "log"):
        """
        Register a STAGE transition once.
        Both log parser and live-state reader call this; duplicates
        of the same (number, name) are ignored.
        """
        key = (int(number), str(name).strip())
        if key in self._registered_stages:
            return

        observed = utc_stamp()

        if self.current_work:

            previous = self.current_work

            if previous["status"] == "RUNNING":

                previous["status"] = (
                    "NEXT_STAGE_OBSERVED"
                )

                previous["transition_timestamp"] = log_time

                previous["transition_observed_utc"] = observed

                previous["duration_seconds_observed"] = (
                    time.monotonic()
                    - previous["_start_monotonic"]
                )

                self.event(
                    "WORK_TRANSITION_OBSERVED",
                    {
                        "from_work": previous["number"],
                        "to_work": number,
                        "previous_finish": "UNKNOWN",
                        "transition_log_time": log_time,
                        "source": source,
                    }
                )

        work = {
            "number": number,
            "name": name,
            "status": "RUNNING",
            "start_timestamp": log_time,
            "start_observed_utc": observed,
            "finish_timestamp": "UNKNOWN",
            "transition_timestamp": "UNKNOWN",
            "completed_tasks": "UNKNOWN",
            "reserve_added": 0,
            "duration_seconds_observed": None,
            "source": source,
            "_start_monotonic": time.monotonic()
        }

        self._registered_stages.add(key)
        self.works.append(work)
        self.current_work = work

        self.event(
            "WORK_START",
            {
                "number": number,
                "name": name,
                "log_timestamp": log_time,
                "source": source,
            }
        )

    # --------------------------------------------------------
    # MAIN LOG PARSER
    # --------------------------------------------------------

    def process_log_line(self, line):

        if not line.strip():
            return

        log_time = self.extract_log_timestamp(line)

        stage = self.STAGE_RE.search(line)

        if stage:

            self.start_work(
                int(stage.group(1)),
                stage.group(2).strip(),
                log_time
            )

        reserve = self.RESERVE_RE.search(line)

        if reserve:

            added, amount, limit, total, pending = (
                map(int, reserve.groups())
            )

            if self.current_work:
                self.current_work["reserve_added"] += added

            self.event(
                "RESERVE_SPAWN",
                {
                    "added": added,
                    "reserve": amount,
                    "reserve_limit": limit,
                    "reported_total": total,
                    "reported_pending": pending,
                    "log_timestamp": log_time
                }
            )

        tasks = self.TASK_RE.search(line)

        if tasks:

            value = tasks.group(1)

            try:
                count = int(
                    value.replace(",", "").replace(" ", "")
                )

                self.last_completed_tasks = count

                if self.current_work:
                    self.current_work["completed_tasks"] = count

                self.event(
                    "TASK_COUNTER_OBSERVED",
                    {
                        "completed": count,
                        "log_timestamp": log_time
                    }
                )

            except ValueError:
                pass

        raw_m = self.RAW_RECORDS_RE.search(line)
        if raw_m:
            try:
                self.raw_records = int(raw_m.group(1))
                self.event(
                    "RAW_RECORDS_OBSERVED",
                    {"raw_records": self.raw_records, "log_timestamp": log_time}
                )
            except ValueError:
                pass

        ch_m = self.CHANNELS_RE.search(line)
        if ch_m:
            try:
                self.channels_total = int(ch_m.group(1))
                self.event(
                    "CHANNELS_OBSERVED",
                    {"channels_total": self.channels_total, "log_timestamp": log_time}
                )
            except ValueError:
                pass

        rec_m = self.RECOVERY_RE.search(line)
        if rec_m:
            try:
                recovered, unresolved, images = map(int, rec_m.groups())
                self.recovery_stats = {
                    "recovered": recovered,
                    "unresolved": unresolved,
                    "image_detections": images,
                }
                self.event(
                    "RECOVERY_STATS",
                    {**self.recovery_stats, "log_timestamp": log_time}
                )
            except ValueError:
                pass

        applied_m = self.RECOVERY_APPLIED_RE.search(line)
        if applied_m:
            try:
                applied = int(applied_m.group(1))
                self.recovery_stats["applied"] = applied
                self.event(
                    "RECOVERY_APPLIED",
                    {"applied": applied, "log_timestamp": log_time}
                )
            except ValueError:
                pass

        veto_m = self.IMAGE_VETO_RE.search(line)
        if veto_m:
            self.event(
                "IMAGE_VETO",
                {
                    "channel": veto_m.group(1).strip(),
                    "reason": veto_m.group(2).strip(),
                    "log_timestamp": log_time,
                }
            )

        if self.FINISHED_RE.search(line):
            self.event(
                "ALL_STAGES_FINISHED",
                {"log_timestamp": log_time}
            )
            if self.current_work and self.current_work["status"] == "RUNNING":
                self.current_work["status"] = "FINISHED"
                self.current_work["finish_timestamp"] = log_time
                self.current_work["duration_seconds_observed"] = (
                    time.monotonic() - self.current_work["_start_monotonic"]
                )

        upper = line.upper()

        important = (
            "ERROR",
            "EXCEPTION",
            "WARNING",
            "FAILED",
            "TIMEOUT",
            "SIGTERM",
            "INTERRUPTED",
            "OVERFLOW",
            "RECOVER",
            "QUEUE",
            "FATAL",
        )

        if any(word in upper for word in important):

            self.event(
                "MAIN_LOG_DIAGNOSTIC",
                {
                    "line": line[:1000],
                    "log_timestamp": log_time
                }
            )

    # --------------------------------------------------------
    # PROCESS TELEMETRY
    # --------------------------------------------------------

    def collect_processes(self):

        if not self.main_pid:
            return {"status": "WAITING_FOR_PID"}

        snapshot = self.proc.snapshot(
            self.main_pid,
            self.last_cpu_ticks,
            self.last_system_cpu
        )

        if snapshot.get("status") == "RUNNING":

            self.main_seen = True
            self.main_missing_since = None
            self.main_process_status = "RUNNING"

            self.last_cpu_ticks = snapshot.get("cpu_ticks")
            self.last_system_cpu = snapshot.get("system_cpu")

        else:

            if self.main_seen:

                if self.main_missing_since is None:
                    self.main_missing_since = time.monotonic()

                self.main_process_status = "NOT_VISIBLE"

            else:
                self.main_process_status = snapshot.get(
                    "status", "UNKNOWN"
                )

        self.last_snapshot = snapshot

        self.event(
            "PROCESS_SNAPSHOT",
            snapshot
        )

        return snapshot

    # --------------------------------------------------------
    # EXIT CODE
    # --------------------------------------------------------

    def read_exit_code(self):

        if not self.exit_code_file:
            return "UNKNOWN"

        value = safe_read_text(self.exit_code_file)

        if value is None:
            return "UNKNOWN"

        try:
            return int(value)
        except ValueError:
            return "UNKNOWN"

    # --------------------------------------------------------
    # STATE SNAPSHOT
    # --------------------------------------------------------

    def save_state(self):

        live = self.last_live_state or {}
        identity = self.main_identity or {}

        state = {
            "version": VERSION,
            "saved_utc": utc_stamp(),
            "monitor_pid": os.getpid(),
            "main_pid": self.main_pid,
            "run_id": self.run_id,
            "main_identity": {
                "pid": identity.get("pid"),
                "start_ticks": identity.get("start_ticks"),
                "name": identity.get("name"),
                "cmdline": (identity.get("cmdline") or "")[:200],
            },
            "main_process_status": self.main_process_status,
            "main_seen": self.main_seen,
            "main_missing_seconds": (
                round(time.monotonic() - self.main_missing_since, 3)
                if self.main_missing_since is not None else None
            ),
            "last_process_snapshot": self.last_snapshot,
            "last_completed_tasks": self.last_completed_tasks,
            "raw_records": self.raw_records,
            "channels_total": self.channels_total,
            "recovery_stats": self.recovery_stats,
            "live_state_status": self.live_state_status,
            "live_state": {
                "current_stage": live.get("current_stage"),
                "stage_number": live.get("stage_number"),
                "channels_total": live.get("channels_total"),
                "raw_records": live.get("raw_records"),
                "running": live.get("running"),
                "run_id": live.get("run_id"),
                "reserve": live.get("reserve"),
                "pools": live.get("pools"),
                "extra": live.get("extra"),
                "utc": live.get("utc"),
            },
            "current_work": (
                self.current_work["number"]
                if self.current_work else None
            ),
            "works": self.public_works(),
            "received_signal": self.received_signal,
            "exit_code": self.read_exit_code()
        }

        safe_write(
            self.state_path,
            json.dumps(
                state,
                ensure_ascii=False,
                indent=2,
                default=str
            )
        )

    def public_works(self):

        result = []

        for work in self.works:

            item = {
                key: value
                for key, value in work.items()
                if not key.startswith("_")
            }

            result.append(item)

        return result

    # --------------------------------------------------------
    # REPORT
    # --------------------------------------------------------

    def build_report(self):

        lines = []
        live = self.last_live_state or {}

        lines.extend([
            "=" * 76,
            "TITAN MONITOR REPORT",
            f"VERSION: {VERSION}",
            "=" * 76,
            f"MONITOR START: {self.start_time}",
            f"REPORT TIME:   {utc_stamp()}",
            f"MAIN PID:      {self.main_pid or 'UNKNOWN'}",
            f"PROCESS STATE: {self.main_process_status}",
            f"EXIT CODE:     {self.read_exit_code()}",
            f"SIGNAL:        {self.received_signal or 'UNKNOWN'}",
            f"RAW RECORDS:   {self.raw_records}",
            f"CHANNELS:      {self.channels_total}",
            ""
        ])

        if self.received_signal:
            run_status = "INTERRUPTED"
        elif self.read_exit_code() == 0:
            run_status = "COMPLETED"
        elif isinstance(self.read_exit_code(), int):
            run_status = "FAILED"
        elif self.main_process_status == "NOT_VISIBLE":
            run_status = "PROCESS_DISAPPEARED_EXIT_UNKNOWN"
        else:
            run_status = "UNKNOWN"

        lines.append(f"RUN STATUS: {run_status}")

        # Direct live state from main TITAN
        lines.extend([
            "",
            "=" * 76,
            "DIRECT LIVE STATE (from TITAN_LIVE_STATE.json)",
            "=" * 76,
            f"STAGE:          {live.get('current_stage', 'UNKNOWN')}",
            f"STAGE NUMBER:   {live.get('stage_number', 'UNKNOWN')}",
            f"RUNNING:        {live.get('running', 'UNKNOWN')}",
            f"STATE UTC:      {live.get('utc', 'UNKNOWN')}",
            f"CHANNELS:       {live.get('channels_total', self.channels_total)}",
            f"RAW RECORDS:    {live.get('raw_records', self.raw_records)}",
        ])

        reserve = live.get("reserve") or {}
        if reserve:
            lines.extend([
                f"BASE WORKERS:   {reserve.get('base_workers', 'UNKNOWN')}",
                f"RESERVE ACTIVE: {reserve.get('reserve_active', 'UNKNOWN')}",
                f"RESERVE LIMIT:  {reserve.get('reserve_limit', 'UNKNOWN')}",
                f"TOTAL WORKERS:  {reserve.get('total_workers', 'UNKNOWN')}",
            ])

        pools = live.get("pools") or {}
        if pools:
            lines.append("")
            lines.append("POOLS (active / queued / allocation / borrowed / completed / failed):")
            for name, p in pools.items():
                if not isinstance(p, dict):
                    continue
                lines.append(
                    f"  {name:16s}  "
                    f"act={p.get('active', 0):3d}  "
                    f"q={p.get('queued', 0):4d}  "
                    f"alloc={p.get('allocation', 0):3d}  "
                    f"brw={p.get('borrowed', 0):3d}  "
                    f"ok={p.get('completed', 0):5d}  "
                    f"fail={p.get('failed', 0):4d}"
                )

        if self.recovery_stats:
            lines.extend([
                "",
                f"RECOVERY: recovered={self.recovery_stats.get('recovered')} "
                f"unresolved={self.recovery_stats.get('unresolved')} "
                f"images={self.recovery_stats.get('image_detections')} "
                f"applied={self.recovery_stats.get('applied', 'n/a')}",
            ])

        lines.extend(["", "=" * 76, "WORK REPORTS", "=" * 76])

        if not self.works:
            lines.append("WORK DATA: UNKNOWN")

        for work in self.public_works():

            lines.extend([
                "",
                f"WORK {work['number']} — {work['name']}",
                f"START:             {work['start_timestamp']}",
                f"START OBSERVED:    {work['start_observed_utc']}",
                f"COMPLETED TASKS:   {work['completed_tasks']}",
                f"RESERVE ADDED:     {work['reserve_added']}",
                f"STATUS:            {work['status']}",
                f"FINISH:            {work['finish_timestamp']}",
                f"TRANSITION:        {work['transition_timestamp']}",
                f"DURATION OBSERVED: "
                f"{format_duration(work['duration_seconds_observed'])}",
            ])

        snapshot = self.last_snapshot

        lines.extend([
            "",
            "=" * 76,
            "PROCESS TELEMETRY (/proc)",
            "=" * 76,
            f"PROCESS STATUS: {snapshot.get('status', 'UNKNOWN')}",
            f"PROCESS COUNT:  {snapshot.get('process_count', 'UNKNOWN')}",
            f"CHILD COUNT:    {snapshot.get('child_count', 'UNKNOWN')}",
            f"THREAD COUNT:   {snapshot.get('thread_count', 'UNKNOWN')}",
            f"CPU HOST:            {snapshot.get('cpu_percent_host', 'UNKNOWN')}%",
            f"TREE_RSS_SUM_BYTES:  {snapshot.get('tree_rss_sum_bytes', 'UNKNOWN')}",
            f"FFPROBE:             {snapshot.get('ffprobe_count', 'UNKNOWN')}",
            f"FFMPEG:              {snapshot.get('ffmpeg_count', 'UNKNOWN')}",
            "",
            f"RUN ID:              {self.run_id or 'UNKNOWN'}",
            f"LIVE STATE STATUS:   {self.live_state_status}",
            "",
            "=" * 76,
            "DATA RELIABILITY",
            "=" * 76,
            "Primary source: TITAN_LIVE_STATE.json (written by main TITAN every ~2s).",
            "Fallback: log parsing (STAGE / RESERVE / recovery) + /proc process tree.",
            "TREE_RSS_SUM_BYTES: sum of VmRSS over process tree; shared pages may be counted more than once.",
            "CPU HOST: process CPU ticks / host ticks (guest/guest_nice excluded from host total).",
            "PID identity: pid + start_ticks + cmdline; protects against PID reuse.",
            "Stages: deduplicated across log and live-state sources.",
            "Exit code: written by main TITAN to --exit-code-file (default titan.exit).",
            "",
            "END OF REPORT",
            "=" * 76
        ])

        return "\n".join(lines) + "\n"

    def save_report(self):

        safe_write(
            self.report_path,
            self.build_report()
        )
        self.save_full_session()

    def build_full_session_payload(self) -> dict:
        """Structured session data shared by TXT and JSON outputs."""
        live = self.last_live_state or {}
        stages_src = live.get("stages") or {}
        stages = []
        for key, entry in sorted(
            stages_src.items(),
            key=lambda kv: (kv[1].get("number") if isinstance(kv[1], dict) else 999, str(kv[0])),
        ):
            if not isinstance(entry, dict):
                continue
            actual = entry.get("actual_seconds")
            if actual is None and entry.get("status") == "RUNNING" and entry.get("start_mono"):
                actual = entry.get("elapsed_seconds")
            stages.append({
                "number": entry.get("number"),
                "name": entry.get("name"),
                "status": entry.get("status"),
                "start_utc": entry.get("start_utc"),
                "end_utc": entry.get("end_utc"),
                "actual_seconds": actual,
                "actual_display": format_hms_ms(actual),
                "operations": entry.get("operations"),
                "operations_planned": entry.get("operations_planned"),
                "ops_per_second": entry.get("ops_per_second"),
                "eta_seconds": entry.get("eta_seconds"),
                "eta_display": format_hms_ms(entry.get("eta_seconds")),
                "estimated_total_seconds": entry.get("estimated_total_seconds"),
                "estimated_total_display": format_hms_ms(
                    entry.get("estimated_total_seconds")
                ),
                "duplicates_removed": entry.get("duplicates_removed"),
                "adult_removed": entry.get("adult_removed"),
            })

        # Fallback: works list from log/live stage tracking
        if not stages and self.works:
            for w in self.public_works():
                stages.append({
                    "number": w.get("number"),
                    "name": w.get("name"),
                    "status": w.get("status"),
                    "start_utc": w.get("start_observed_utc"),
                    "end_utc": w.get("transition_observed_utc") or w.get("finish_timestamp"),
                    "actual_seconds": w.get("duration_seconds_observed"),
                    "actual_display": format_hms_ms(w.get("duration_seconds_observed")),
                    "operations": w.get("completed_tasks"),
                })

        snap = self.last_snapshot or {}
        session_elapsed = time.monotonic() - self.start_monotonic

        return {
            "version": VERSION,
            "run_id": self.run_id,
            "monitor_start_utc": self.start_time,
            "report_utc": utc_stamp(),
            "session_elapsed_seconds": round(session_elapsed, 6),
            "session_elapsed_display": format_hms_ms(session_elapsed),
            "session_outcome": self.session_outcome,
            "session_outcome_reason": self.session_outcome_reason,
            "validator_session_status": live.get("session_status"),
            "validator_session_error": live.get("session_error"),
            "validator_session_traceback": live.get("session_traceback"),
            "main_pid": self.main_pid,
            "main_process_status": self.main_process_status,
            "exit_code": self.read_exit_code(),
            "received_signal": self.received_signal,
            "raw_records": live.get("raw_records", self.raw_records),
            "exact_duplicates_removed": live.get("exact_duplicates_removed"),
            "adult_18_plus_removed": live.get("adult_18_plus_removed"),
            "records_retained": live.get("records_retained", self.channels_total),
            "channels_total": live.get("channels_total", self.channels_total),
            "stages": stages,
            "pools": live.get("pools") or {},
            "reserve": live.get("reserve") or {},
            "process": {
                "cpu_percent_host": snap.get("cpu_percent_host"),
                "tree_rss_sum_bytes": snap.get("tree_rss_sum_bytes"),
                "thread_count": snap.get("thread_count"),
                "process_count": snap.get("process_count"),
                "ffprobe_count": snap.get("ffprobe_count"),
                "ffmpeg_count": snap.get("ffmpeg_count"),
            },
            "live_state_status": self.live_state_status,
        }

    def build_full_session_text(self, payload: dict) -> str:
        lines = [
            "=" * 78,
            "TITAN FULL SESSION REPORT",
            f"MONITOR VERSION: {payload.get('version')}",
            f"RUN ID:          {payload.get('run_id')}",
            f"MONITOR START:   {payload.get('monitor_start_utc')}",
            f"REPORT TIME:     {payload.get('report_utc')}",
            f"SESSION ELAPSED: {payload.get('session_elapsed_display')}",
            f"SESSION OUTCOME: {payload.get('session_outcome')}",
            f"OUTCOME REASON:  {payload.get('session_outcome_reason')}",
            f"MAIN PID:        {payload.get('main_pid')}",
            f"PROCESS STATE:   {payload.get('main_process_status')}",
            f"EXIT CODE:       {payload.get('exit_code')}",
            f"SIGNAL:          {payload.get('received_signal')}",
            f"VALIDATOR STATUS:{payload.get('validator_session_status')}",
            "",
            "COUNTERS",
            "-" * 78,
            f"RAW RECORDS:               {payload.get('raw_records')}",
            f"EXACT DUPLICATES REMOVED:  {payload.get('exact_duplicates_removed')}",
            f"18+ RECORDS REMOVED:       {payload.get('adult_18_plus_removed')}",
            f"RECORDS RETAINED:          {payload.get('records_retained')}",
            "",
            "STAGE CHRONOLOGY (millisecond precision)",
            "-" * 78,
        ]

        stages = payload.get("stages") or []
        for idx, st in enumerate(stages):
            num = st.get("number")
            name = st.get("name")
            lines.append("")
            lines.append(f"ЭТАП {num}: {name}")
            lines.append(
                f"  1. Запуск этапа:                    => [ {st.get('start_utc') or format_hms_ms(None)} ]"
            )
            lines.append(
                f"  2. Статус / worker (из live state):  => [ {st.get('status')} ]"
            )
            lines.append(
                f"  3. Количество операций:             => [ {st.get('operations')} ]"
            )
            if st.get("operations_planned") is not None:
                lines.append(
                    f"     Запланировано операций:          => [ {st.get('operations_planned')} ]"
                )
            est = st.get("estimated_total_display") or format_hms_ms(st.get("estimated_total_seconds"))
            eta = st.get("eta_display") or format_hms_ms(st.get("eta_seconds"))
            rate = st.get("ops_per_second")
            lines.append(
                f"  4. Расчётное время выполнения:      => [ {est} ]  "
                f"(ETA remaining: {eta}; rate={rate} ops/s)"
            )
            lines.append(
                f"  5. Фактическое время выполнения:    => [ {st.get('actual_display')} ]"
            )
            # Transition to next
            if idx + 1 < len(stages):
                nxt = stages[idx + 1]
                lines.append(
                    f"  6. Переход к этапу {nxt.get('number')}:           => [ {nxt.get('start_utc') or st.get('end_utc') or format_hms_ms(None)} ]"
                )
            else:
                lines.append(
                    f"  6. Завершение последнего этапа:     => [ {st.get('end_utc') or format_hms_ms(None)} ]"
                )
            if st.get("duplicates_removed") is not None:
                lines.append(f"     EXACT DUPLICATES REMOVED:        => [ {st.get('duplicates_removed')} ]")
            if st.get("adult_removed") is not None:
                lines.append(f"     18+ RECORDS REMOVED:             => [ {st.get('adult_removed')} ]")

        proc = payload.get("process") or {}
        lines.extend([
            "",
            "PROCESS / RESOURCE SNAPSHOT",
            "-" * 78,
            f"CPU HOST %:           {proc.get('cpu_percent_host')}",
            f"TREE_RSS_SUM_BYTES:   {proc.get('tree_rss_sum_bytes')}",
            f"THREADS:              {proc.get('thread_count')}",
            f"PROCESSES:            {proc.get('process_count')}",
            f"FFPROBE:              {proc.get('ffprobe_count')}",
            f"FFMPEG:               {proc.get('ffmpeg_count')}",
            "",
            "POOLS (last live state)",
            "-" * 78,
        ])
        for name, p in (payload.get("pools") or {}).items():
            if not isinstance(p, dict):
                continue
            lines.append(
                f"  {name:20s} act={p.get('active')} q={p.get('queued')} "
                f"alloc={p.get('allocation')} brw={p.get('borrowed')} "
                f"ok={p.get('completed')} fail={p.get('failed')}"
            )

        lines.extend([
            "",
            "ИТОГОВЫЙ ОТЧЁТ ВРЕМЕНИ СЕССИИ",
            "-" * 78,
            f"Общее время выполнения: {payload.get('session_elapsed_display')}",
            f"LIVE_STATE status:      {payload.get('live_state_status')}",
            "",
            "END OF TITAN FULL SESSION REPORT",
            "=" * 78,
            "",
        ])
        return "\n".join(lines)

    def save_full_session(self):
        payload = self.build_full_session_payload()
        safe_write(
            self.session_json_path,
            json.dumps(payload, ensure_ascii=False, indent=2, default=str),
        )
        safe_write(
            self.session_txt_path,
            self.build_full_session_text(payload),
        )

    # --------------------------------------------------------
    # SIGNAL HANDLING
    # --------------------------------------------------------

    def handle_signal(self, signum, frame):

        # Minimal handler: flag stop; finalize runs in main loop / finally.
        try:
            self.received_signal = signal.Signals(signum).name
        except Exception:
            self.received_signal = str(signum)
        self.stop_requested = True
        # Emergency incremental dump — do not rely on later finalize alone
        try:
            self.read_live_state()
            self.save_state()
            self.save_full_session()
        except Exception:
            pass

    def resolve_session_outcome(self) -> str:
        """
        Derive SUCCESS / FAILED / CRASH / ABORTED / TIMEOUT from real signals:
        exit code file, live-state session_status, process disappearance, signals.
        """
        live = self.last_live_state or {}
        live_status = (live.get("session_status") or "").upper()
        exit_code = self.read_exit_code()

        if self.received_signal in ("SIGINT", "SIGTERM"):
            outcome = SESSION_ABORTED
            reason = f"monitor received {self.received_signal}"
        elif live_status in (
            SESSION_SUCCESS, SESSION_FAILED, SESSION_CRASH,
            SESSION_ABORTED, SESSION_TIMEOUT,
        ):
            outcome = live_status
            reason = live.get("session_error") or f"validator session_status={live_status}"
        elif exit_code == 0:
            outcome = SESSION_SUCCESS
            reason = "exit_code=0"
        elif exit_code == 130:
            outcome = SESSION_ABORTED
            reason = "exit_code=130 (SIGINT)"
        elif exit_code == 143:
            outcome = SESSION_ABORTED
            reason = "exit_code=143 (SIGTERM)"
        elif isinstance(exit_code, int) and exit_code != 0:
            # Non-zero without explicit CRASH in live state → FAILED or CRASH
            if live.get("session_traceback") or live_status == SESSION_CRASH:
                outcome = SESSION_CRASH
                reason = live.get("session_error") or f"exit_code={exit_code}"
            else:
                outcome = SESSION_FAILED
                reason = f"exit_code={exit_code}"
        elif self.main_seen and self.main_process_status == "NOT_VISIBLE":
            # Process gone: classify by exit code when present
            if exit_code == 137:
                outcome = SESSION_CRASH
                reason = "POSSIBLE_OOM_OR_SIGKILL (exit_code=137)"
            elif exit_code is None or exit_code == "UNKNOWN":
                outcome = SESSION_CRASH
                reason = "UNEXPECTED_PROCESS_TERMINATION (no exit_code file)"
            else:
                outcome = SESSION_CRASH
                reason = f"process disappeared exit_code={exit_code}"
        else:
            outcome = SESSION_FAILED
            reason = "outcome unresolved"

        self.session_outcome = outcome
        self.session_outcome_reason = reason
        return outcome

    # --------------------------------------------------------
    # FINALIZATION
    # --------------------------------------------------------

    def finalize(self):
        """
        Crash-safe finalization. Idempotent. Always writes TXT+JSON session
        reports. Called from finally so the monitor survives validator death.
        """
        if self._finalized:
            return
        self._finalized = True

        try:
            self.event(
                "MONITOR_FINALIZATION_START",
                {
                    "signal": self.received_signal,
                    "main_process_status": self.main_process_status,
                },
                critical=True,
            )
        except Exception:
            pass

        # Final observational reads — never raise out of finalize
        for step in (
            self.read_live_state,
            self.read_main_log,
            self.collect_processes,
        ):
            try:
                step()
            except Exception as exc:
                try:
                    self.event("FINALIZE_STEP_ERROR", {"step": step.__name__, "error": repr(exc)})
                except Exception:
                    pass

        try:
            if self.current_work and self.current_work["status"] == "RUNNING":
                self.current_work["status"] = "INTERRUPTED_OR_FINISH_UNKNOWN"
                self.current_work["finish_timestamp"] = "UNKNOWN"
                self.current_work["duration_seconds_observed"] = (
                    time.monotonic() - self.current_work["_start_monotonic"]
                )
        except Exception:
            pass

        try:
            outcome = self.resolve_session_outcome()
            self.event(
                "SESSION_OUTCOME",
                {
                    "outcome": outcome,
                    "reason": self.session_outcome_reason,
                    "exit_code": self.read_exit_code(),
                    "run_id": self.run_id,
                },
                critical=True,
            )
            if outcome == SESSION_CRASH:
                self.event("VALIDATOR_CRASH", {
                    "exit_code": self.read_exit_code(),
                    "error": (self.last_live_state or {}).get("session_error"),
                    "traceback": ((self.last_live_state or {}).get("session_traceback") or "")[:2000],
                }, critical=True)
            elif outcome == SESSION_FAILED:
                self.event("VALIDATOR_FAILED", {
                    "exit_code": self.read_exit_code(),
                    "reason": self.session_outcome_reason,
                }, critical=True)
            elif outcome == SESSION_ABORTED:
                self.event("VALIDATOR_ABORTED", {
                    "signal": self.received_signal,
                    "exit_code": self.read_exit_code(),
                }, critical=True)
        except Exception:
            pass

        try:
            self.save_state()
        except Exception:
            pass

        try:
            self.event(
                "MONITOR_FINALIZED",
                {
                    "signal": self.received_signal,
                    "exit_code": self.read_exit_code(),
                    "session_outcome": self.session_outcome,
                },
                critical=True,
            )
        except Exception:
            pass

        # Durable session reports (TXT + JSON) — required even on crash
        try:
            self.save_report()
        except Exception:
            try:
                self.save_full_session()
            except Exception:
                pass

        try:
            self.event_file.flush()
            os.fsync(self.event_file.fileno())
        except Exception:
            pass

        try:
            self.event_file.close()
        except Exception:
            pass

        try:
            if self.log_file:
                self.log_file.close()
        except Exception:
            pass

    # --------------------------------------------------------
    # MAIN LOOP
    # --------------------------------------------------------

    def run(self):

        self.event(
            "MONITOR_READY",
            {
                "interval": self.args.interval,
                "log": str(self.log_path or "NONE"),
                "live_state": str(self.live_state_path),
                "pid_file": str(self.pid_file or "NONE"),
                "mode": "WAIT_FOR_TITAN_THEN_MONITOR",
            }
        )

        waiting_announced = False
        attached_announced = False

        try:

            while not self.stop_requested:

                attached = self.attach_pid()

                # --- exit_grace path: we saw TITAN, now it's gone ---
                if (
                    self.main_seen
                    and self.main_missing_since is not None
                    and not attached
                ):
                    missing_for = time.monotonic() - self.main_missing_since
                    now = time.monotonic()
                    if now - self.last_telemetry_time >= self.args.interval:
                        self.collect_processes()
                        self.read_live_state()
                        self.read_main_log()
                        self.save_state()
                        self.last_telemetry_time = now
                    if now - self.last_report_time >= self.args.report_interval:
                        self.save_report()
                        self.last_report_time = now

                    if missing_for >= self.args.exit_grace:
                        self.event(
                            "MAIN_PROCESS_DISAPPEARED",
                            {
                                "missing_seconds": round(missing_for, 3),
                                "exit_code": self.read_exit_code(),
                                "run_id": self.run_id,
                                "pid": self.main_pid,
                            },
                            critical=True,
                        )
                        break

                    time.sleep(0.2)
                    continue

                if not attached:
                    if not waiting_announced:
                        self.event(
                            "WAITING_FOR_TITAN",
                            {
                                "pid_file": str(self.pid_file or "NONE"),
                                "live_state": str(self.live_state_path),
                                "hint": "Start main TITAN; monitor will attach automatically",
                                "wait_timeout": self.args.wait_timeout,
                            },
                            critical=True,
                        )
                        waiting_announced = True
                        attached_announced = False
                    now = time.monotonic()
                    # Do not wait forever: if TITAN never appears, exit TIMEOUT
                    if (
                        not self.main_seen
                        and self.args.wait_timeout
                        and self.args.wait_timeout > 0
                        and (now - self.start_monotonic) >= self.args.wait_timeout
                    ):
                        self.session_outcome = SESSION_TIMEOUT
                        self.session_outcome_reason = (
                            f"main TITAN did not appear within "
                            f"{self.args.wait_timeout}s"
                        )
                        self.event(
                            "SESSION_OUTCOME",
                            {
                                "outcome": SESSION_TIMEOUT,
                                "reason": self.session_outcome_reason,
                            },
                            critical=True,
                        )
                        break
                    if now - self.last_report_time >= self.args.report_interval:
                        self.save_state()
                        self.save_report()
                        self.last_report_time = now
                    time.sleep(0.5)
                    continue

                if not attached_announced:
                    self.event(
                        "TITAN_DETECTED",
                        {
                            "main_pid": self.main_pid,
                            "run_id": self.run_id,
                            "message": "Main TITAN is running — full telemetry collection started",
                        },
                        critical=True,
                    )
                    attached_announced = True
                    waiting_announced = False

                # --- full telemetry while TITAN is alive ---
                self.read_live_state()
                self.read_main_log()

                now = time.monotonic()

                if now - self.last_telemetry_time >= self.args.interval:

                    self.collect_processes()
                    self.save_state()

                    self.last_telemetry_time = now

                if now - self.last_report_time >= self.args.report_interval:

                    self.save_report()
                    self.last_report_time = now

                time.sleep(0.2)

        except Exception as exc:

            try:
                self.event(
                    "MONITOR_EXCEPTION",
                    {
                        "error": repr(exc),
                        "traceback": traceback.format_exc()
                    }
                )
            except Exception:
                pass

            raise

        finally:
            self.finalize()


# ============================================================
# ARGUMENTS
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="TITAN independent telemetry monitor"
    )

    parser.add_argument("--pid", type=int, default=None)
    parser.add_argument(
        "--pid-file",
        default="titan.pid",
        help="Written by main TITAN at start; monitor may start first and wait",
    )
    parser.add_argument(
        "--log",
        default="results/titan.log",
        help="Main TITAN log file (written automatically by titan.py)",
    )

    parser.add_argument(
        "--exit-code-file",
        default="titan.exit",
        help="Written by main TITAN on exit",
    )

    parser.add_argument(
        "--live-state",
        default="results/TITAN_LIVE_STATE.json",
        help="Live pool/stage JSON written by main TITAN every ~2s",
    )

    parser.add_argument(
        "--output-dir",
        default="titan_monitor"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=1.0
    )

    parser.add_argument(
        "--report-interval",
        type=float,
        default=5.0
    )

    parser.add_argument(
        "--exit-grace",
        type=float,
        default=3.0
    )

    parser.add_argument(
        "--wait-timeout",
        type=float,
        default=600.0,
        help="Max seconds to wait for main TITAN to appear before TIMEOUT exit (0=forever)",
    )

    args = parser.parse_args()

    if not args.pid and not args.pid_file:
        parser.error("Specify --pid or --pid-file")

    if args.pid is not None and args.pid <= 0:
        parser.error("--pid must be positive")

    if args.interval < 0.25:
        parser.error("--interval must be at least 0.25")

    if args.report_interval < 1:
        parser.error("--report-interval must be at least 1")

    if args.exit_grace < 1:
        parser.error("--exit-grace must be at least 1")

    return args


# ============================================================
# ENTRY POINT
# ============================================================

def main():

    args = parse_args()

    monitor = TitanMonitor(args)

    # atexit safety net: if process is torn down unexpectedly, still dump
    import atexit

    def _atexit_finalize():
        try:
            if not monitor._finalized:
                monitor.finalize()
        except Exception:
            pass

    atexit.register(_atexit_finalize)

    signal.signal(signal.SIGTERM, monitor.handle_signal)
    signal.signal(signal.SIGINT, monitor.handle_signal)

    try:
        monitor.run()
        # One-shot supervisor: after finalize (in run's finally), exit.
        # Map session outcome to process exit code for CI visibility.
        outcome = monitor.session_outcome or SESSION_SUCCESS
        if outcome == SESSION_SUCCESS:
            return 0
        if outcome == SESSION_ABORTED:
            return 130
        if outcome == SESSION_TIMEOUT:
            return 124
        if outcome == SESSION_CRASH:
            return 2
        return 1

    except Exception:
        traceback.print_exc()
        try:
            if not monitor._finalized:
                monitor.finalize()
        except Exception:
            pass
        return 1


if __name__ == "__main__":
    sys.exit(main())