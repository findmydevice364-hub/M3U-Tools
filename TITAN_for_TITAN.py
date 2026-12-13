
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
TITAN_for_TITAN.py
Version 1.2 FULL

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
    - CPU usage, RAM RSS, thread counts
    - FFprobe / FFmpeg process counts
    - Main TITAN log (read-only) for stages, RESERVE SPAWN, recovery
    - SIGTERM / SIGINT
    - Periodic durable snapshots

The monitor never controls the main TITAN process.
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


VERSION = "1.2.0"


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

        try:
            line = Path("/proc/stat").read_text(
                encoding="utf-8"
            ).splitlines()[0]

            fields = line.split()

            values = [int(x) for x in fields[1:]]

            total = sum(values)

            idle = values[3]

            if len(values) > 4:
                idle += values[4]

            return {
                "total": total,
                "idle": idle
            }

        except (OSError, ValueError, IndexError):
            return None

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
                "rss_bytes": None,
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

        rss = 0
        threads = 0
        ffprobe = 0
        ffmpeg = 0

        processes = []

        for item in tree:

            status = self.read_status(item["pid"])

            rss += status.get("rss_bytes", 0)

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
            "rss_bytes": rss,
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

        self.events = []

        self.stop_requested = False
        self.received_signal = None

        self.main_seen = False
        self.main_missing_since = None
        self.main_process_status = "UNKNOWN"

        self.last_snapshot = {}
        self.last_completed_tasks = "UNKNOWN"
        self.last_live_state = {}
        self.last_live_state_mtime = None

        self.raw_records = "UNKNOWN"
        self.channels_total = "UNKNOWN"
        self.recovery_stats = {}

        self.last_telemetry_time = 0
        self.last_report_time = 0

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
            }
        )

    # --------------------------------------------------------
    # EVENT WRITER
    # --------------------------------------------------------

    def event(self, name, data=None):

        record = {
            "utc": utc_stamp(),
            "local": local_stamp(),
            "event": name,
            "main_pid": self.main_pid,
            "data": data or {}
        }

        line = json.dumps(
            record,
            ensure_ascii=False,
            default=str
        )

        self.event_file.write(line + "\n")
        self.event_file.flush()

        try:
            os.fsync(self.event_file.fileno())
        except OSError:
            pass

        self.events.append(record)

    # --------------------------------------------------------
    # PID ATTACHMENT (monitor may start BEFORE main TITAN)
    # --------------------------------------------------------

    def _try_set_pid(self, pid, source: str) -> bool:
        try:
            pid = int(pid)
        except (TypeError, ValueError):
            return False
        if pid <= 0:
            return False
        # Verify process still exists
        if not (Path("/proc") / str(pid)).exists():
            return False
        if self.main_pid == pid:
            return True
        self.main_pid = pid
        self.event(
            "MAIN_PID_ATTACHED",
            {"pid": pid, "source": source}
        )
        return True

    def attach_pid(self):
        """
        Discover main TITAN PID. Safe when monitor starts first:
        keeps returning False until titan.pid or LIVE_STATE appears.
        """
        if self.main_pid:
            # Re-validate that the process is still there
            if (Path("/proc") / str(self.main_pid)).exists():
                return True
            # Process gone — allow re-attach if a new run starts
            self.event("MAIN_PID_LOST", {"pid": self.main_pid})
            self.main_pid = None
            self.main_seen = False
            self.main_missing_since = None
            self.main_process_status = "UNKNOWN"

        # 1) pid file written by main TITAN at startup
        if self.pid_file:
            value = safe_read_text(self.pid_file)
            if value:
                try:
                    if self._try_set_pid(int(value.strip()), "pid_file"):
                        return True
                except ValueError:
                    self.event(
                        "PID_FILE_INVALID",
                        {"value": value[:100]}
                    )

        # 2) pid embedded in live state (if main already running)
        if self.live_state_path and self.live_state_path.exists():
            try:
                data = json.loads(
                    self.live_state_path.read_text(encoding="utf-8", errors="replace")
                )
                if self._try_set_pid(data.get("pid"), "live_state"):
                    return True
            except (OSError, ValueError, json.JSONDecodeError):
                pass

        return False

    # --------------------------------------------------------
    # DIRECT LIVE STATE (written by main TITAN)
    # --------------------------------------------------------

    def read_live_state(self):
        """
        Read TITAN_LIVE_STATE.json produced by the main validator.
        This is the primary direct telemetry channel.
        """
        path = self.live_state_path

        if not path.exists():
            return None

        try:
            stat = path.stat()
            mtime = stat.st_mtime

            # Skip if unchanged
            if (
                self.last_live_state_mtime is not None
                and mtime == self.last_live_state_mtime
                and self.last_live_state
            ):
                return self.last_live_state

            text = path.read_text(encoding="utf-8", errors="replace")
            data = json.loads(text)

            self.last_live_state = data
            self.last_live_state_mtime = mtime

            # Keep derived counters
            if "channels_total" in data:
                self.channels_total = data["channels_total"]
            if "raw_records" in data:
                self.raw_records = data["raw_records"]

            stage_name = data.get("current_stage")
            stage_num = data.get("stage_number")

            if stage_name and stage_num is not None:
                # Mirror stage into WORK tracking if new
                if (
                    not self.current_work
                    or self.current_work.get("number") != stage_num
                    or self.current_work.get("name") != stage_name
                ):
                    self.start_work(
                        int(stage_num),
                        str(stage_name),
                        data.get("utc", "UNKNOWN"),
                    )

            self.event(
                "LIVE_STATE",
                {
                    "stage": stage_name,
                    "stage_number": stage_num,
                    "channels_total": data.get("channels_total"),
                    "raw_records": data.get("raw_records"),
                    "running": data.get("running"),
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

    def start_work(self, number, name, log_time):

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
                        "transition_log_time": log_time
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
            "_start_monotonic": time.monotonic()
        }

        self.works.append(work)
        self.current_work = work

        self.event(
            "WORK_START",
            {
                "number": number,
                "name": name,
                "log_timestamp": log_time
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

        state = {
            "version": VERSION,
            "saved_utc": utc_stamp(),
            "monitor_pid": os.getpid(),
            "main_pid": self.main_pid,
            "main_process_status": self.main_process_status,
            "last_process_snapshot": self.last_snapshot,
            "last_completed_tasks": self.last_completed_tasks,
            "raw_records": self.raw_records,
            "channels_total": self.channels_total,
            "recovery_stats": self.recovery_stats,
            "live_state": {
                "current_stage": live.get("current_stage"),
                "stage_number": live.get("stage_number"),
                "channels_total": live.get("channels_total"),
                "raw_records": live.get("raw_records"),
                "running": live.get("running"),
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
            f"CPU HOST:       {snapshot.get('cpu_percent_host', 'UNKNOWN')}%",
            f"RAM RSS BYTES:  {snapshot.get('rss_bytes', 'UNKNOWN')}",
            f"FFPROBE:        {snapshot.get('ffprobe_count', 'UNKNOWN')}",
            f"FFMPEG:         {snapshot.get('ffmpeg_count', 'UNKNOWN')}",
            "",
            "=" * 76,
            "DATA RELIABILITY",
            "=" * 76,
            "Primary source: TITAN_LIVE_STATE.json (written by main TITAN every ~2s).",
            "Fallback: log parsing (STAGE / RESERVE / recovery) + /proc process tree.",
            "WORK finish time: UNKNOWN unless explicit finish event exists.",
            "Exit code: written by main TITAN to --exit-code-file (default titan.exit).",
            "CPU HOST: process CPU time as percentage of total host CPU.",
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

    # --------------------------------------------------------
    # SIGNAL HANDLING
    # --------------------------------------------------------

    def handle_signal(self, signum, frame):

        # Keep the handler minimal.
        self.received_signal = signal.Signals(signum).name
        self.stop_requested = True

    # --------------------------------------------------------
    # FINALIZATION
    # --------------------------------------------------------

    def finalize(self):

        self.event(
            "MONITOR_FINALIZATION_START",
            {
                "signal": self.received_signal,
                "main_process_status": self.main_process_status
            }
        )

        # Final read before freezing the report.
        self.read_live_state()
        self.read_main_log()
        self.collect_processes()

        if self.current_work and self.current_work["status"] == "RUNNING":

            self.current_work["status"] = (
                "INTERRUPTED_OR_FINISH_UNKNOWN"
            )

            self.current_work["finish_timestamp"] = "UNKNOWN"

            self.current_work["duration_seconds_observed"] = (
                time.monotonic()
                - self.current_work["_start_monotonic"]
            )

        self.save_state()

        self.event(
            "MONITOR_FINALIZED",
            {
                "signal": self.received_signal,
                "exit_code": self.read_exit_code()
            }
        )

        self.save_report()

        self.event_file.flush()

        try:
            os.fsync(self.event_file.fileno())
        except OSError:
            pass

        self.event_file.close()

        if self.log_file:
            self.log_file.close()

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

                if not attached:
                    if not waiting_announced:
                        self.event(
                            "WAITING_FOR_TITAN",
                            {
                                "pid_file": str(self.pid_file or "NONE"),
                                "live_state": str(self.live_state_path),
                                "hint": "Start main TITAN; monitor will attach automatically",
                            }
                        )
                        waiting_announced = True
                        attached_announced = False
                    # Still refresh report so operator sees WAITING state
                    now = time.monotonic()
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
                            "message": "Main TITAN is running — full telemetry collection started",
                        }
                    )
                    attached_announced = True
                    waiting_announced = False

                # --- full telemetry while TITAN is alive ---
                self.read_live_state()   # TITAN's own pool/stage telemetry
                self.read_main_log()     # STAGE / RESERVE / recovery events

                now = time.monotonic()

                if now - self.last_telemetry_time >= self.args.interval:

                    self.collect_processes()  # /proc: CPU, RSS, threads, ffprobe/ffmpeg
                    self.save_state()

                    self.last_telemetry_time = now

                if now - self.last_report_time >= self.args.report_interval:

                    self.save_report()
                    self.last_report_time = now

                # Main process disappearance is not immediately
                # treated as confirmed completion.
                if (
                    self.main_seen
                    and self.main_missing_since is not None
                ):

                    missing_for = (
                        time.monotonic()
                        - self.main_missing_since
                    )

                    if missing_for >= self.args.exit_grace:

                        self.event(
                            "MAIN_PROCESS_DISAPPEARED",
                            {
                                "missing_seconds": round(
                                    missing_for, 3
                                ),
                                "exit_code": self.read_exit_code()
                            }
                        )

                        break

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

    signal.signal(signal.SIGTERM, monitor.handle_signal)
    signal.signal(signal.SIGINT, monitor.handle_signal)

    try:
        monitor.run()
        return 0

    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())