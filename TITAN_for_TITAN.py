
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
TITAN_for_TITAN.py
Version 1.1 FULL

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

Monitoring:
    - Main TITAN PID
    - Child process tree
    - CPU usage from /proc
    - RAM RSS
    - Thread counts
    - FFprobe / FFmpeg process counts
    - Main TITAN log (read-only)
    - WORK stage transitions
    - Reserve activation events
    - Task counters when recognizable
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


VERSION = "1.1.0"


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
    # PID ATTACHMENT
    # --------------------------------------------------------

    def attach_pid(self):

        if self.main_pid:
            return True

        if not self.pid_file:
            return False

        value = safe_read_text(self.pid_file)

        if not value:
            return False

        try:
            pid = int(value)

            if pid <= 0:
                return False

            self.main_pid = pid

            self.event(
                "MAIN_PID_ATTACHED",
                {"pid": pid}
            )

            return True

        except ValueError:

            self.event(
                "PID_FILE_INVALID",
                {"value": value[:100]}
            )

            return False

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
            "QUEUE"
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

        state = {
            "version": VERSION,
            "saved_utc": utc_stamp(),
            "monitor_pid": os.getpid(),
            "main_pid": self.main_pid,
            "main_process_status": self.main_process_status,
            "last_process_snapshot": self.last_snapshot,
            "last_completed_tasks": self.last_completed_tasks,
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
                "SPEED:             UNKNOWN",
                "ETA:               UNKNOWN",
                "ACCELERATION:      UNKNOWN",
                "QUEUE STATE:      UNKNOWN unless logged"
            ])

        snapshot = self.last_snapshot

        lines.extend([
            "",
            "=" * 76,
            "PROCESS TELEMETRY",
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
            "WORK finish time: UNKNOWN unless explicit finish event exists.",
            "WORK transition: based on next STAGE marker.",
            "Queue depth: UNKNOWN unless supplied by main log.",
            "Task throughput: UNKNOWN without reliable task counters.",
            "ETA: UNKNOWN without total workload and progress.",
            "Exit code: requires exit-code file from runner.",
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
                "log": str(self.log_path or "NONE")
            }
        )

        try:

            while not self.stop_requested:

                self.attach_pid()
                self.read_main_log()

                now = time.monotonic()

                if now - self.last_telemetry_time >= self.args.interval:

                    self.collect_processes()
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
    parser.add_argument("--pid-file", default=None)
    parser.add_argument("--log", default=None)

    parser.add_argument(
        "--exit-code-file",
        default=None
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
