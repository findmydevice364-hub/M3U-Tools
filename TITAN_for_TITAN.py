
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
TITAN_for_TITAN.py
Version: 1.0.0

Independent telemetry and reporting monitor for M3U TITAN.

Features:
    - External monitoring of the main TITAN process.
    - PID / PID-file attachment.
    - CPU and RAM monitoring (psutil when available).
    - Child process monitoring (FFprobe / FFmpeg).
    - Read-only monitoring of the main TITAN log.
    - WORK timeline and stage transitions.
    - Reserve activation event detection.
    - Independent JSONL telemetry log.
    - Human-readable TXT report.
    - SIGTERM / SIGINT final snapshot.
    - Periodic durable snapshots.

The main TITAN source code is NOT modified.

Optional dependency:
    pip install psutil

Example:
    python TITAN_for_TITAN.py --pid-file titan.pid \
        --log titan.log --output-dir titan_monitor

Or:
    python TITAN_for_TITAN.py --pid 1234 \
        --log titan.log --output-dir titan_monitor
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import signal
import sys
import time
import traceback
from pathlib import Path
from typing import Optional

VERSION = "1.0.0"

try:
    import psutil
except ImportError:
    psutil = None


# ============================================================
# TIME AND FORMATTING
# ============================================================

def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def timestamp():
    return utc_now().isoformat(timespec="milliseconds")


def local_timestamp():
    return dt.datetime.now().astimezone().isoformat(
        timespec="milliseconds"
    )


def duration_text(seconds):
    if seconds is None:
        return "UNKNOWN"

    seconds = max(0.0, seconds)
    milliseconds = int(round(seconds * 1000))

    hours, remainder = divmod(milliseconds, 3_600_000)
    minutes, remainder = divmod(remainder, 60_000)
    secs, millis = divmod(remainder, 1000)

    return (
        f"{hours:02d}:{minutes:02d}:"
        f"{secs:02d}.{millis:03d}"
    )


def safe_write(path: Path, content: str):
    """Atomic replacement for report files."""
    temporary = path.with_suffix(path.suffix + ".tmp")

    with open(temporary, "w", encoding="utf-8") as file:
        file.write(content)
        file.flush()
        os.fsync(file.fileno())

    os.replace(temporary, path)


# ============================================================
# MONITOR
# ============================================================

class TitanMonitor:

    STAGE_PATTERN = re.compile(
        r"\bSTAGE\s+(\d+)\s*:\s*([A-Z0-9 _-]+)",
        re.IGNORECASE
    )

    RESERVE_PATTERN = re.compile(
        r"RESERVE\s+SPAWN\s*:\s*\+(\d+).*?"
        r"reserve\s*=\s*(\d+)\s*/\s*(\d+).*?"
        r"total\s*=\s*(\d+).*?"
        r"pending\s*=\s*(\d+)",
        re.IGNORECASE
    )

    COMPLETED_PATTERN = re.compile(
        r"(?:completed|tasks completed|выполнено задач)"
        r"\s*[:=]\s*([\d, ]+)",
        re.IGNORECASE
    )

    def __init__(self, args):

        self.args = args

        self.output_dir = Path(args.output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)

        self.telemetry_path = (
            self.output_dir / "TITAN_TELEMETRY.log"
        )

        self.report_path = (
            self.output_dir / "TITAN_REPORT.txt"
        )

        self.snapshot_path = (
            self.output_dir / "TITAN_LAST_STATE.json"
        )

        self.main_pid = args.pid
        self.pid_file = (
            Path(args.pid_file) if args.pid_file else None
        )

        self.main_log = (
            Path(args.log) if args.log else None
        )

        self.log_position = 0

        self.started_at = utc_now()
        self.started_monotonic = time.monotonic()

        self.last_snapshot = 0.0
        self.last_report = 0.0

        self.stop_requested = False
        self.stop_signal = None
        self.stop_reason = None

        self.main_process_alive = None
        self.last_process_snapshot = {}

        self.work_items = []
        self.current_work = None
        self.events = []

        self.last_known_completed = "UNKNOWN"
        self.last_log_activity = None

        self.telemetry_file = open(
            self.telemetry_path,
            "a",
            encoding="utf-8",
            buffering=1
        )

        self.log_handle = None

        self.write_event(
            "MONITOR_START",
            {
                "version": VERSION,
                "monitor_pid": os.getpid(),
                "main_pid": self.main_pid,
                "psutil_available": psutil is not None
            }
        )

    # --------------------------------------------------------
    # EVENT LOG
    # --------------------------------------------------------

    def write_event(self, event, data=None):

        record = {
            "timestamp_utc": timestamp(),
            "timestamp_local": local_timestamp(),
            "event": event,
            "main_pid": self.main_pid,
            "data": data or {}
        }

        self.telemetry_file.write(
            json.dumps(
                record,
                ensure_ascii=False,
                default=str
            ) + "\n"
        )

        self.telemetry_file.flush()
        os.fsync(self.telemetry_file.fileno())

        self.events.append(record)

    # --------------------------------------------------------
    # PID ATTACHMENT
    # --------------------------------------------------------

    def attach_pid(self):

        if self.main_pid:
            return True

        if not self.pid_file:
            return False

        if not self.pid_file.exists():
            return False

        try:
            value = self.pid_file.read_text(
                encoding="utf-8"
            ).strip()

            self.main_pid = int(value)

            self.write_event(
                "MAIN_PID_ATTACHED",
                {"pid": self.main_pid}
            )

            return True

        except (ValueError, OSError) as exc:

            self.write_event(
                "PID_FILE_ERROR",
                {"error": str(exc)}
            )

            return False

    # --------------------------------------------------------
    # PROCESS MONITORING
    # --------------------------------------------------------

    def collect_process_snapshot(self):

        if not self.main_pid:
            return {
                "status": "WAITING_FOR_PID",
                "pid": None
            }

        if psutil is not None:

            try:
                process = psutil.Process(self.main_pid)

                processes = [process]
                processes.extend(
                    process.children(recursive=True)
                )

                process_data = []

                for item in processes:

                    try:
                        with item.oneshot():

                            process_data.append({
                                "pid": item.pid,
                                "ppid": item.ppid(),
                                "name": item.name(),
                                "status": item.status(),
                                "cpu_percent": item.cpu_percent(
                                    interval=None
                                ),
                                "memory_rss": item.memory_info().rss,
                                "create_time": item.create_time()
                            })

                    except (
                        psutil.NoSuchProcess,
                        psutil.AccessDenied
                    ):
                        continue

                main_cpu = process.cpu_percent(
                    interval=None
                )

                main_memory = process.memory_info().rss

                return {
                    "status": process.status(),
                    "pid": self.main_pid,
                    "cpu_percent": main_cpu,
                    "memory_rss": main_memory,
                    "child_count": max(
                        0, len(process_data) - 1
                    ),
                    "processes": process_data
                }

            except psutil.NoSuchProcess:

                return {
                    "status": "NOT_RUNNING",
                    "pid": self.main_pid,
                    "processes": []
                }

            except psutil.AccessDenied:

                return {
                    "status": "ACCESS_DENIED",
                    "pid": self.main_pid
                }

        # Standard-library fallback.
        # Linux /proc process information.
        proc_path = Path("/proc") / str(self.main_pid)

        if not proc_path.exists():

            return {
                "status": "NOT_RUNNING_OR_UNAVAILABLE",
                "pid": self.main_pid
            }

        try:

            stat = (
                proc_path / "stat"
            ).read_text(encoding="utf-8")

            status = (
                proc_path / "status"
            ).read_text(encoding="utf-8")

            memory = re.search(
                r"VmRSS:\s+(\d+)\s+kB",
                status
            )

            return {
                "status": "RUNNING",
                "pid": self.main_pid,
                "memory_rss": (
                    int(memory.group(1)) * 1024
                    if memory else None
                ),
                "proc_stat_available": bool(stat)
            }

        except OSError as exc:

            return {
                "status": "UNKNOWN",
                "pid": self.main_pid,
                "error": str(exc)
            }

    # --------------------------------------------------------
    # MAIN TITAN LOG READER
    # --------------------------------------------------------

    def read_main_log(self):

        if not self.main_log:
            return

        if not self.main_log.exists():
            return

        try:

            if self.log_handle is None:
                self.log_handle = open(
                    self.main_log,
                    "r",
                    encoding="utf-8",
                    errors="replace"
                )
                self.log_position = 0

            # Handle log truncation.
            current_size = self.main_log.stat().st_size

            if current_size < self.log_position:

                self.log_handle.close()

                self.log_handle = open(
                    self.main_log,
                    "r",
                    encoding="utf-8",
                    errors="replace"
                )

                self.log_position = 0

                self.write_event("MAIN_LOG_TRUNCATED")

            self.log_handle.seek(self.log_position)

            lines = self.log_handle.readlines()

            self.log_position = self.log_handle.tell()

            for line in lines:
                self.process_log_line(line.rstrip())

        except OSError as exc:

            self.write_event(
                "MAIN_LOG_READ_ERROR",
                {"error": str(exc)}
            )

    # --------------------------------------------------------
    # LOG PARSER
    # --------------------------------------------------------

    def process_log_line(self, line):

        if not line.strip():
            return

        self.last_log_activity = timestamp()

        # Keep the original line unchanged in the event data.
        stage_match = self.STAGE_PATTERN.search(line)

        if stage_match:

            stage_number = int(stage_match.group(1))
            stage_name = stage_match.group(2).strip()

            self.start_work(
                stage_number,
                stage_name,
                source="MAIN_TITAN_LOG"
            )

        reserve_match = self.RESERVE_PATTERN.search(line)

        if reserve_match:

            added, reserve, limit, total, pending = (
                map(int, reserve_match.groups())
            )

            self.write_event(
                "RESERVE_SPAWN",
                {
                    "added": added,
                    "reserve": reserve,
                    "reserve_limit": limit,
                    "total_workers_reported": total,
                    "pending_reported": pending,
                    "source": "MAIN_TITAN_LOG"
                }
            )

            if self.current_work is not None:
                self.current_work["reserve_added"] += added

        completed_match = self.COMPLETED_PATTERN.search(line)

        if completed_match:

            value = completed_match.group(1)

            try:
                self.last_known_completed = int(
                    value.replace(",", "").replace(" ", "")
                )
            except ValueError:
                self.last_known_completed = "UNKNOWN"

            if self.current_work is not None:
                self.current_work["completed_tasks"] = (
                    self.last_known_completed
                )

        # Capture relevant diagnostic messages without
        # copying every ordinary log line into the event log.
        upper = line.upper()

        keywords = (
            "ERROR",
            "EXCEPTION",
            "WARNING",
            "FAILED",
            "TIMEOUT",
            "SIGTERM",
            "INTERRUPTED",
            "QUEUE",
            "OVERFLOW",
            "RECOVER"
        )

        if any(word in upper for word in keywords):

            self.write_event(
                "MAIN_LOG_EVENT",
                {
                    "line": line[:1200]
                }
            )

    # --------------------------------------------------------
    # WORK TIMELINE
    # --------------------------------------------------------

    def start_work(self, number, name, source):

        now = utc_now()

        if self.current_work is not None:

            previous = self.current_work

            if previous["status"] == "RUNNING":

                previous["status"] = (
                    "TRANSITION_INFERRED"
                )

                previous["transition_timestamp"] = (
                    now.isoformat(timespec="milliseconds")
                )

                previous["duration_seconds"] = (
                    time.monotonic()
                    - previous["start_monotonic"]
                )

                self.write_event(
                    "WORK_TRANSITION",
                    {
                        "from_work": previous["number"],
                        "to_work": number,
                        "from_stage": previous["name"],
                        "to_stage": name
                    }
                )

        item = {
            "number": number,
            "name": name,
            "status": "RUNNING",
            "start_timestamp": now.isoformat(
                timespec="milliseconds"
            ),
            "finish_timestamp": "UNKNOWN",
            "transition_timestamp": "UNKNOWN",
            "duration_seconds": None,
            "completed_tasks": "UNKNOWN",
            "reserve_added": 0,
            "start_monotonic": time.monotonic()
        }

        self.work_items.append(item)
        self.current_work = item

        self.write_event(
            "WORK_START",
            {
                "number": number,
                "name": name,
                "source": source
            }
        )

    # --------------------------------------------------------
    # PERIODIC TELEMETRY
    # --------------------------------------------------------

    def collect_telemetry(self):

        process_data = self.collect_process_snapshot()

        self.last_process_snapshot = process_data

        self.write_event(
            "PROCESS_SNAPSHOT",
            process_data
        )

        alive = process_data.get("status") not in (
            "NOT_RUNNING",
            "NOT_RUNNING_OR_UNAVAILABLE"
        )

        if self.main_pid and not alive:

            if self.main_process_alive is not False:

                self.write_event(
                    "MAIN_PROCESS_NOT_RUNNING",
                    {
                        "pid": self.main_pid,
                        "status": process_data.get("status"),
                        "exit_code": "UNKNOWN"
                    }
                )

            self.main_process_alive = False

        else:
            self.main_process_alive = alive

    # --------------------------------------------------------
    # SNAPSHOT
    # --------------------------------------------------------

    def save_snapshot(self):

        state = {
            "version": VERSION,
            "timestamp_utc": timestamp(),
            "monitor_pid": os.getpid(),
            "main_pid": self.main_pid,
            "main_process": self.last_process_snapshot,
            "last_completed_tasks": self.last_known_completed,
            "current_work": (
                self.current_work["number"]
                if self.current_work else None
            ),
            "work_items": self.work_items,
            "stop_signal": self.stop_signal,
            "stop_reason": self.stop_reason
        }

        safe_write(
            self.snapshot_path,
            json.dumps(
                state,
                ensure_ascii=False,
                indent=2,
                default=str
            )
        )

        self.write_event("SNAPSHOT_SAVED")

    # --------------------------------------------------------
    # FINAL REPORT
    # --------------------------------------------------------

    def build_report(self):

        lines = []

        lines.append("=" * 72)
        lines.append("TITAN MONITOR REPORT")
        lines.append(f"VERSION: {VERSION}")
        lines.append("=" * 72)

        lines.append(f"MONITOR START: {self.started_at.isoformat()}")
        lines.append(f"REPORT TIME:   {timestamp()}")
        lines.append(f"MAIN PID:      {self.main_pid or 'UNKNOWN'}")

        if self.stop_signal:
            run_status = "INTERRUPTED"
        elif self.main_process_alive is False:
            run_status = "PROCESS_STOPPED"
        elif self.stop_reason == "MAIN_PROCESS_EXIT":
            run_status = "PROCESS_STOPPED"
        else:
            run_status = "MONITOR_ACTIVE_OR_UNKNOWN"

        lines.append(f"RUN STATUS:    {run_status}")
        lines.append(
            f"STOP SIGNAL:   {self.stop_signal or 'NONE / UNKNOWN'}"
        )
        lines.append(
            f"STOP REASON:   {self.stop_reason or 'UNKNOWN'}"
        )

        lines.append("")
        lines.append("=" * 72)
        lines.append("WORK REPORTS")
        lines.append("=" * 72)

        if not self.work_items:
            lines.append("WORK DATA: UNKNOWN")

        for work in self.work_items:

            lines.append("")
            lines.append(
                f"WORK {work['number']} — {work['name']}"
            )

            lines.append(
                f"START:             {work['start_timestamp']}"
            )

            lines.append(
                f"COMPLETED TASKS:   {work['completed_tasks']}"
            )

            lines.append(
                f"RESERVE ADDED:     {work['reserve_added']}"
            )

            lines.append(
                f"STATUS:            {work['status']}"
            )

            lines.append(
                f"FINISH:            {work['finish_timestamp']}"
            )

            lines.append(
                f"TRANSITION:        {work['transition_timestamp']}"
            )

            lines.append(
                f"DURATION:          "
                f"{duration_text(work['duration_seconds'])}"
            )

            lines.append(
                "SPEED / ETA:       UNKNOWN "
                "(requires reliable task counters)"
            )

        lines.append("")
        lines.append("=" * 72)
        lines.append("PROCESS DIAGNOSTICS")
        lines.append("=" * 72)

        process = self.last_process_snapshot

        lines.append(
            f"PROCESS STATUS: {process.get('status', 'UNKNOWN')}"
        )

        lines.append(
            f"CPU:            "
            f"{process.get('cpu_percent', 'UNKNOWN')}"
        )

        memory = process.get("memory_rss")

        lines.append(
            f"RAM RSS:        "
            f"{memory if memory is not None else 'UNKNOWN'}"
        )

        lines.append(
            f"CHILD PROCESSES: "
            f"{process.get('child_count', 'UNKNOWN')}"
        )

        lines.append(
            f"EXIT CODE:      UNKNOWN "
            "(external PID observation cannot determine it)"
        )

        lines.append("")
        lines.append("=" * 72)
        lines.append("DATA LIMITATIONS")
        lines.append("=" * 72)

        lines.append(
            "Internal queue depth: UNKNOWN unless present in main log."
        )

        lines.append(
            "Worker busy/idle counts: UNKNOWN unless present in main log."
        )

        lines.append(
            "Exact task throughput: UNKNOWN without task counters."
        )

        lines.append(
            "Exact exit code: UNKNOWN for externally observed PID."
        )

        lines.append(
            "WORK finish: inferred only when next stage marker appears."
        )

        lines.append("")
        lines.append("END OF REPORT")
        lines.append("=" * 72)

        return "\n".join(lines) + "\n"

    def save_report(self):

        safe_write(
            self.report_path,
            self.build_report()
        )

    # --------------------------------------------------------
    # SHUTDOWN
    # --------------------------------------------------------

    def request_stop(self, signum=None, frame=None):

        if self.stop_requested:
            return

        self.stop_requested = True

        self.stop_signal = (
            signal.Signals(signum).name
            if signum else "UNKNOWN"
        )

        self.stop_reason = "MONITOR_SIGNAL"

        # Keep signal handler minimal.
        self.write_event(
            "MONITOR_SIGNAL_RECEIVED",
            {
                "signal": self.stop_signal,
                "last_work": (
                    self.current_work["number"]
                    if self.current_work else None
                )
            }
        )

    def finalize(self):

        self.stop_reason = (
            self.stop_reason or "MONITOR_FINALIZE"
        )

        if self.current_work is not None:

            if self.current_work["status"] == "RUNNING":

                self.current_work["status"] = "INTERRUPTED"

                self.current_work["finish_timestamp"] = timestamp()

                self.current_work["duration_seconds"] = (
                    time.monotonic()
                    - self.current_work["start_monotonic"]
                )

        self.collect_telemetry()
        self.read_main_log()
        self.save_snapshot()

        self.write_event(
            "MONITOR_FINALIZED",
            {
                "stop_signal": self.stop_signal,
                "stop_reason": self.stop_reason
            }
        )

        self.save_report()

        self.telemetry_file.flush()
        os.fsync(self.telemetry_file.fileno())
        self.telemetry_file.close()

        if self.log_handle:
            self.log_handle.close()

    # --------------------------------------------------------
    # MAIN LOOP
    # --------------------------------------------------------

    def run(self):

        self.write_event(
            "MONITOR_READY",
            {
                "sample_interval": self.args.interval
            }
        )

        try:

            while not self.stop_requested:

                self.attach_pid()
                self.read_main_log()

                now = time.monotonic()

                if now - self.last_snapshot >= self.args.interval:

                    self.collect_telemetry()
                    self.save_snapshot()

                    self.last_snapshot = now

                if now - self.last_report >= self.args.report_interval:

                    self.save_report()
                    self.last_report = now

                if (
                    self.main_pid
                    and self.main_process_alive is False
                ):

                    self.stop_reason = "MAIN_PROCESS_EXIT"

                    self.write_event(
                        "MAIN_PROCESS_EXIT_DETECTED",
                        {"pid": self.main_pid}
                    )

                    break

                time.sleep(0.25)

        except Exception as exc:

            self.write_event(
                "MONITOR_EXCEPTION",
                {
                    "error": repr(exc),
                    "traceback": traceback.format_exc()
                }
            )

            raise

        finally:

            try:
                self.finalize()
            except Exception:
                traceback.print_exc()


# ============================================================
# ARGUMENTS
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Independent TITAN telemetry monitor"
    )

    parser.add_argument(
        "--pid",
        type=int,
        default=None,
        help="Main TITAN PID"
    )

    parser.add_argument(
        "--pid-file",
        default=None,
        help="File containing main TITAN PID"
    )

    parser.add_argument(
        "--log",
        default=None,
        help="Path to main TITAN log"
    )

    parser.add_argument(
        "--output-dir",
        default="titan_monitor",
        help="Telemetry and report directory"
    )

    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Telemetry sampling interval in seconds"
    )

    parser.add_argument(
        "--report-interval",
        type=float,
        default=5.0,
        help="Report refresh interval in seconds"
    )

    args = parser.parse_args()

    if args.interval < 0.25:
        parser.error("--interval must be at least 0.25 seconds")

    if args.report_interval < 1:
        parser.error("--report-interval must be at least 1 second")

    if not args.pid and not args.pid_file:
        parser.error("Specify --pid or --pid-file")

    return args


# ============================================================
# ENTRY POINT
# ============================================================

def main():

    args = parse_args()

    monitor = TitanMonitor(args)

    signal.signal(
        signal.SIGTERM,
        monitor.request_stop
    )

    signal.signal(
        signal.SIGINT,
        monitor.request_stop
    )

    try:
        monitor.run()
    except Exception:
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
