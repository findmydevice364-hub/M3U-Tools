
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
IPTV SERVER HUNTER 2.4
M3U / HLS recursive discovery + UDP proxy support for Televizo.

Python 3.11+
Install: pip install aiohttp
Run: python IPTV_SERVER_HUNTER.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlparse

import aiohttp


# ============================================================
# CONFIGURATION
# ============================================================

APP_NAME = "IPTV SERVER HUNTER"
VERSION = "2.4"

OUTPUT_DIR = Path("IPTV_SERVER_HUNTER_RESULTS")
LOG_DIR = OUTPUT_DIR / "logs"

WORKERS = 30
RETRIES = 2

TIMEOUT = aiohttp.ClientTimeout(
    total=25,
    connect=8,
    sock_read=15
)

MAX_SOURCE_BYTES = 64 * 1024 * 1024
MAX_STREAM_BYTES = 512 * 1024
MAX_URLS = 100000
MAX_DEPTH = 10

USER_AGENT = f"IPTV-Server-Hunter/{VERSION}"


# ============================================================
# EXPLICIT SOURCE PLAYLISTS
# ============================================================

SOURCES = (
    "http://185.249.173.133:3333/playlist.m3u8",
    "http://45.195.139.56:8000/playlist.m3u8",

    "http://178.63.98.119:8000/playlist.m3u8",
    "http://185.188.188.234:80/playlist.m3u8",
)


# ============================================================
# EXPLICITLY PROVIDED STREAMS
# ============================================================

SEED_STREAMS = [

    {
        "name": "M5",
        "group": "Additional sources",
        "url": "http://185.188.188.234:80/M5/index.m3u8",
        "kind": "HLS"
    },

    {
        "name": "NovaSport5",
        "group": "Additional sources",
        "url": "http://185.188.188.234:80/NovaSport5/index.m3u8",
        "kind": "HLS"
    },

    {
        "name": "Kinowood HD",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.3.239:1234",
        "kind": "UDP_PROXY"
    },

    {
        "name": "chan1 HD",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.4.21:1234",
        "kind": "UDP_PROXY"
    },

    {
        "name": "N/A HD",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.4.26:1234",
        "kind": "UDP_PROXY"
    },

    {
        "name": "Suspilne:Sport HD",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.4.116:1234",
        "kind": "UDP_PROXY"
    },

    {
        "name": "We-Ukraine HD",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.4.126:1234",
        "kind": "UDP_PROXY"
    },

    {
        "name": "Unknown UDP channel",
        "group": "UDP MULTICAST",
        "url": "http://194.213.121.1:4321/udp/228.0.4.158:1234",
        "kind": "UDP_PROXY"
    },
]


# ============================================================
# DATA
# ============================================================

class Stream:

    def __init__(
        self,
        name,
        group,
        url,
        source="",
        parent="",
        kind="CHANNEL",
        depth=0
    ):
        self.name = name or "Unknown"
        self.group = group or "Unsorted"
        self.url = url
        self.source = source
        self.parent = parent
        self.kind = kind
        self.depth = depth

        self.status = "PENDING"
        self.http_status = None
        self.content_type = ""
        self.bytes_received = 0
        self.hls_type = ""
        self.segment_count = 0
        self.child_count = 0
        self.error = ""
        self.checked_at = ""

    def to_dict(self):
        return dict(self.__dict__)


# ============================================================
# HELPERS
# ============================================================

def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def clean(value):
    return re.sub(
        r"[\r\n\t]+",
        " ",
        str(value or "")
    ).strip()


def normalize_url(url):
    url = clean(url)

    if not url:
        return ""

    if url.startswith("//"):
        return "http:" + url

    if re.match(r"^[\w.-]+:\d+/", url):
        return "http://" + url

    return url


def valid_http_url(url):
    try:
        parsed = urlparse(url)

        return (
            parsed.scheme.lower() in ("http", "https")
            and bool(parsed.netloc)
        )

    except Exception:
        return False


def is_udp_proxy(url):
    path = urlparse(url).path

    return bool(
        re.search(
            r"/udp/\d{1,3}(?:\.\d{1,3}){3}:\d+",
            path,
            re.I
        )
    )


def extract_play_id(url):
    parts = [
        x for x in urlparse(url).path.split("/")
        if x
    ]

    for i, part in enumerate(parts[:-1]):

        if part.casefold() == "play":

            candidate = parts[i + 1]

            if re.fullmatch(r"[a-zA-Z0-9]{2,24}", candidate):
                return candidate.casefold()

    return ""


def weak_name(name):
    value = clean(name).casefold()

    return value in {
        "",
        "unknown",
        "unnamed stream",
        "unknown udp channel",
        "index.m3u8",
        "stream"
    }


def parse_extinf(line):

    payload = line.split(",", 1)

    name = payload[1].strip() if len(payload) > 1 else "Unknown"

    group_match = re.search(
        r'group-title\s*=\s*"([^"]*)"',
        line,
        re.I
    )

    group = group_match.group(1) if group_match else ""

    return clean(name), clean(group)


def parse_m3u(body, base_url):

    result = []

    pending_name = "Unknown"
    pending_group = ""
    has_extinf = False

    for raw in body.replace("\ufeff", "").splitlines():

        line = raw.strip()

        if not line:
            continue

        if line.upper().startswith("#EXTINF"):

            pending_name, pending_group = parse_extinf(line)
            has_extinf = True
            continue

        if line.startswith("#"):
            continue

        url = normalize_url(urljoin(base_url, line))

        if not valid_http_url(url):
            pending_name = "Unknown"
            pending_group = ""
            has_extinf = False
            continue

        name = pending_name if has_extinf else (
            urlparse(url).path.rsplit("/", 1)[-1] or "Unknown"
        )

        result.append({
            "name": clean(name),
            "group": clean(pending_group),
            "url": url,
            "kind": "UDP_PROXY" if is_udp_proxy(url) else "CHANNEL"
        })

        pending_name = "Unknown"
        pending_group = ""
        has_extinf = False

        if len(result) >= MAX_URLS:
            break

    return result


def parse_hls_children(body, base_url, parent_name, parent_group):

    children = []
    pending = None

    for raw in body.splitlines():

        line = raw.strip()

        upper = line.upper()

        if upper.startswith("#EXT-X-STREAM-INF:"):

            pending = line
            continue

        if upper.startswith("#EXT-X-MEDIA:"):

            attrs = dict(
                re.findall(
                    r'([A-Z0-9-]+)=("[^"]*"|[^,]*)',
                    line.split(":", 1)[1],
                    re.I
                )
            )

            uri = attrs.get("URI", "").strip('"')

            if uri:

                url = normalize_url(urljoin(base_url, uri))

                if valid_http_url(url):

                    label = attrs.get("NAME", "MEDIA").strip('"')

                    children.append({
                        "name": f"{parent_name} [{label}]",
                        "group": parent_group,
                        "url": url,
                        "kind": "HLS_MEDIA"
                    })

            continue

        if pending and line and not line.startswith("#"):

            url = normalize_url(urljoin(base_url, line))

            if valid_http_url(url):

                resolution = ""

                match = re.search(
                    r"RESOLUTION=([0-9x]+)",
                    pending,
                    re.I
                )

                if match:
                    resolution = match.group(1)

                label = (
                    f"{parent_name} [{resolution}]"
                    if resolution else f"{parent_name} [variant]"
                )

                children.append({
                    "name": label,
                    "group": parent_group,
                    "url": url,
                    "kind": "VARIANT"
                })

            pending = None

    return children


# ============================================================
# HUNTER
# ============================================================

class IPTVServerHunter:

    def __init__(self):

        self.semaphore = asyncio.Semaphore(WORKERS)

        self.session = None

        self.streams = []
        self.visited = set()

        self.fetch_cache = {}

        self.name_by_url = {}
        self.name_by_id = {}

        self.learning_stats = {
            "learned_from_extinf": 0,
            "learned_from_seed": 0,
            "learned_from_id": 0
        }

        self.source_reports = []

    async def __aenter__(self):

        connector = aiohttp.TCPConnector(
            limit=WORKERS,
            ttl_dns_cache=300
        )

        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=TIMEOUT,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "*/*"
            },
            trust_env=True
        )

        return self

    async def __aexit__(self, exc_type, exc, tb):

        if self.session:
            await self.session.close()

    # --------------------------------------------------------
    # NAME LEARNING
    # --------------------------------------------------------

    def learn_name(self, url, name, origin):

        name = clean(name)

        if weak_name(name):
            return

        self.name_by_url[url] = name

        channel_id = extract_play_id(url)

        if channel_id and channel_id not in self.name_by_id:

            self.name_by_id[channel_id] = name

            self.learning_stats[
                "learned_from_extinf"
                if origin == "EXTINF"
                else "learned_from_seed"
            ] += 1

    def resolve_name(self, url, current):

        learned = self.name_by_url.get(url)

        if learned:
            return learned

        channel_id = extract_play_id(url)

        if channel_id:

            learned = self.name_by_id.get(channel_id)

            if learned and weak_name(current):

                self.learning_stats["learned_from_id"] += 1
                return learned

        return current

    # --------------------------------------------------------
    # HTTP FETCH
    # --------------------------------------------------------

    async def fetch(self, url, limit, stream_mode=False):

        if url in self.fetch_cache:
            return self.fetch_cache[url]

        last_error = ""
        result = {
            "status": None,
            "body": "",
            "content_type": "",
            "bytes": 0,
            "final_url": url,
            "error": ""
        }

        for attempt in range(RETRIES + 1):

            try:

                async with self.semaphore:

                    async with self.session.get(
                        url,
                        allow_redirects=True
                    ) as response:

                        result["status"] = response.status
                        result["content_type"] = response.headers.get(
                            "Content-Type", ""
                        )
                        result["final_url"] = str(response.url)

                        try:

                            data = await asyncio.wait_for(
                                response.content.read(limit + 1),
                                timeout=6 if stream_mode else 20
                            )

                        except asyncio.TimeoutError:

                            data = b""

                            if stream_mode and response.status in (200, 206):

                                result["error"] = (
                                    "HTTP response received, but no data "
                                    "arrived before read timeout"
                                )

                        data = data[:limit]

                        result["body"] = data.decode(
                            response.charset or "utf-8",
                            errors="replace"
                        )

                        result["bytes"] = len(data)

                        if not result["error"]:
                            result["error"] = ""

                        self.fetch_cache[url] = result

                        return result

            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                OSError
            ) as exc:

                last_error = f"{type(exc).__name__}: {exc}"

                if attempt < RETRIES:
                    await asyncio.sleep(1)

        result["error"] = last_error

        self.fetch_cache[url] = result

        return result

    # --------------------------------------------------------
    # SOURCE PLAYLISTS
    # --------------------------------------------------------

    async def inspect_source(self, source_url):

        logging.info("[SOURCE] %s", source_url)

        response = await self.fetch(
            source_url,
            MAX_SOURCE_BYTES
        )

        report = {
            "url": source_url,
            "status": response["status"],
            "channels_found": 0,
            "error": response["error"]
        }

        if response["status"] != 200:

            report["result"] = "HTTP_ERROR"
            self.source_reports.append(report)
            return

        body = response["body"]

        if "#EXTM3U" not in body[:32768].upper():

            report["result"] = "NOT_M3U"
            self.source_reports.append(report)
            return

        entries = parse_m3u(
            body,
            response["final_url"]
        )

        report["result"] = "PLAYLIST_FOUND"
        report["channels_found"] = len(entries)

        self.source_reports.append(report)

        # Learn all names before scanning individual streams.
        for item in entries:

            self.learn_name(
                item["url"],
                item["name"],
                "EXTINF"
            )

        for item in entries:

            self.add_stream(
                item["name"],
                item["group"],
                item["url"],
                source_url,
                kind=item["kind"]
            )

        logging.info(
            "[SOURCE OK] %s | entries=%d",
            source_url,
            len(entries)
        )

    # --------------------------------------------------------
    # ADD STREAM
    # --------------------------------------------------------

    def add_stream(
        self,
        name,
        group,
        url,
        source="",
        parent="",
        kind="CHANNEL",
        depth=0
    ):

        url = normalize_url(url)

        if not valid_http_url(url):
            return None

        if url in self.visited:
            return None

        if len(self.visited) >= MAX_URLS:
            return None

        self.visited.add(url)

        name = self.resolve_name(url, name)

        if is_udp_proxy(url):
            kind = "UDP_PROXY"
            group = group or "UDP MULTICAST"

        stream = Stream(
            name=name,
            group=group,
            url=url,
            source=source,
            parent=parent,
            kind=kind,
            depth=depth
        )

        self.streams.append(stream)

        self.learn_name(url, name, "SEED")

        return stream

    # --------------------------------------------------------
    # STREAM VALIDATION
    # --------------------------------------------------------

    async def inspect_stream(self, stream):

        stream.checked_at = timestamp()

        # UDP proxy is HTTP transport carrying a multicast stream.
        # Test the supplied proxy URL, not an invented native UDP URL.

        udp = stream.kind == "UDP_PROXY" or is_udp_proxy(stream.url)

        response = await self.fetch(
            stream.url,
            MAX_STREAM_BYTES,
            stream_mode=udp
        )

        stream.http_status = response["status"]
        stream.content_type = response["content_type"]
        stream.bytes_received = response["bytes"]
        stream.error = response["error"]

        status = response["status"]
        body = response["body"]

        if status is None:

            stream.status = (
                "UDP_PROXY_UNREACHABLE"
                if udp else "UNREACHABLE"
            )

            return []

        if status not in (200, 206):

            stream.status = "HTTP_ERROR"
            stream.error = f"HTTP {status}"

            return []

        # UDP proxy: HTTP 200 alone does not prove that the
        # multicast payload is a playable MPEG-TS stream.

        if udp:

            if "#EXTM3U" in body[:32768].upper():

                stream.status = "UDP_PROXY_RETURNS_M3U"
                stream.hls_type = "M3U"

                return parse_m3u(
                    body,
                    response["final_url"]
                )

            if body:

                stream.status = "UDP_PROXY_DATA_RECEIVED"

                stream.hls_type = "UDP_PROXY"

                return []

            stream.status = "UDP_PROXY_HTTP_OK_NO_DATA"

            return []

        # Ordinary HTTP / HLS streams.

        if "#EXTM3U" not in body[:32768].upper():

            stream.status = "HTTP_STREAM_RESPONDS"
            stream.hls_type = "NON_HLS"

            return []

        upper = body.upper()

        if (
            "#EXT-X-STREAM-INF" in upper
            or "#EXT-X-MEDIA:" in upper
            or "#EXT-X-I-FRAME-STREAM-INF" in upper
        ):

            stream.hls_type = "HLS_MASTER"

            children = parse_hls_children(
                body,
                response["final_url"],
                stream.name,
                stream.group
            )

            stream.child_count = len(children)

            stream.status = (
                "MASTER_FOUND"
                if children else "MASTER_WITHOUT_CHILDREN"
            )

            return children

        if "#EXTINF" in upper:

            entries = parse_m3u(
                body,
                response["final_url"]
            )

            stream.hls_type = "NESTED_M3U"
            stream.child_count = len(entries)

            stream.status = (
                "M3U_INDEX_FOUND"
                if entries else "M3U_INDEX_EMPTY"
            )

            return entries

        stream.hls_type = "HLS_MEDIA_PLAYLIST"

        stream.segment_count = sum(
            1 for line in body.splitlines()
            if line.strip() and not line.strip().startswith("#")
        )

        stream.status = "MEDIA_PLAYLIST_FOUND"

        return []

    # --------------------------------------------------------
    # RECURSIVE DISCOVERY
    # --------------------------------------------------------

    async def deep_scan(self):

        queue = deque(
            (stream, 0)
            for stream in self.streams
        )

        processed = 0

        while queue:

            batch = []

            while queue and len(batch) < WORKERS:
                batch.append(queue.popleft())

            results = await asyncio.gather(
                *(
                    self.inspect_stream(stream)
                    for stream, _depth in batch
                ),
                return_exceptions=True
            )

            new_items = []

            for (parent, depth), children in zip(batch, results):

                processed += 1

                if isinstance(children, Exception):

                    parent.status = "CHECK_ERROR"
                    parent.error = str(children)

                    continue

                if depth >= MAX_DEPTH:

                    if children:
                        parent.error = "MAX_DEPTH_REACHED"

                    continue

                for child in children:

                    if isinstance(child, Stream):
                        continue

                    child_url = normalize_url(child.get("url", ""))

                    if not child_url:
                        continue

                    child_name = self.resolve_name(
                        child_url,
                        child.get("name", "Unknown")
                    )

                    self.learn_name(
                        child_url,
                        child_name,
                        "EXTINF"
                    )

                    item = self.add_stream(
                        child_name,
                        child.get("group", parent.group),
                        child_url,
                        source=parent.source,
                        parent=parent.url,
                        kind=child.get("kind", "CHANNEL_ENTRY"),
                        depth=depth + 1
                    )

                    if item:
                        new_items.append((item, depth + 1))

            queue.extend(new_items)

            logging.info(
                "[DEEP SCAN] processed=%d discovered=%d queue=%d",
                processed,
                len(self.streams),
                len(queue)
            )

    # --------------------------------------------------------
    # REPORTS
    # --------------------------------------------------------

    @staticmethod
    def make_m3u(items):

        lines = ["#EXTM3U"]

        for item in items:

            name = clean(item.name) or "Unknown"
            group = clean(item.group or "Unsorted")
            group = group.replace('"', "'")

            lines.append(
                f'#EXTINF:-1 group-title="{group}",{name}'
            )

            lines.append(item.url)

        return "\n".join(lines) + "\n"

    def write_m3u(self, filename, items):

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        (OUTPUT_DIR / filename).write_text(
            self.make_m3u(items),
            encoding="utf-8"
        )

    def write_reports(self):

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        LOG_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        data = [
            stream.to_dict()
            for stream in self.streams
        ]

        counts = {}

        for item in self.streams:

            counts[item.status] = (
                counts.get(item.status, 0) + 1
            )

        udp_streams = [
            x for x in self.streams
            if x.kind == "UDP_PROXY"
        ]

        udp_data_received = [
            x for x in udp_streams
            if x.status == "UDP_PROXY_DATA_RECEIVED"
        ]

        name_map = {
            "version": VERSION,
            "generated_at": timestamp(),
            "url_mapping_count": len(self.name_by_url),
            "play_id_mapping_count": len(self.name_by_id),
            "learning_stats": self.learning_stats,
            "url_mapping": dict(sorted(self.name_by_url.items())),
            "play_id_mapping": dict(sorted(self.name_by_id.items()))
        }

        (OUTPUT_DIR / "CHANNEL_NAME_LEARNING.json").write_text(
            json.dumps(
                name_map,
                ensure_ascii=False,
                indent=2
            ),
            encoding="utf-8"
        )

        (OUTPUT_DIR / "streams_report.json").write_text(
            json.dumps(
                data,
                ensure_ascii=False,
                indent=2
            ),
            encoding="utf-8"
        )

        (OUTPUT_DIR / "sources_report.json").write_text(
            json.dumps(
                self.source_reports,
                ensure_ascii=False,
                indent=2
            ),
            encoding="utf-8"
        )

        self.write_m3u(
            "HUNTER_ALL_DISCOVERED.m3u",
            self.streams
        )

        self.write_m3u(
            "HUNTER_ALL_CHANNELS_AND_VARIANTS.m3u",
            [
                x for x in self.streams
                if x.kind in (
                    "CHANNEL",
                    "CHANNEL_ENTRY",
                    "VARIANT",
                    "UDP_PROXY"
                )
            ]
        )

        self.write_m3u(
            "HUNTER_RESPONDING.m3u",
            [
                x for x in self.streams
                if x.status in (
                    "MEDIA_PLAYLIST_FOUND",
                    "HTTP_STREAM_RESPONDS",
                    "MASTER_FOUND",
                    "M3U_INDEX_FOUND",
                    "UDP_PROXY_DATA_RECEIVED",
                    "UDP_PROXY_RETURNS_M3U"
                )
            ]
        )

        self.write_m3u(
            "HUNTER_UDP_MULTICAST.m3u",
            udp_streams
        )

        self.write_m3u(
            "HUNTER_UDP_DATA_RECEIVED.m3u",
            udp_data_received
        )

        self.write_m3u(
            "HUNTER_UNVERIFIED_OR_FAILED.m3u",
            [
                x for x in self.streams
                if x.status not in (
                    "MEDIA_PLAYLIST_FOUND",
                    "HTTP_STREAM_RESPONDS",
                    "MASTER_FOUND",
                    "M3U_INDEX_FOUND",
                    "UDP_PROXY_DATA_RECEIVED",
                    "UDP_PROXY_RETURNS_M3U"
                )
            ]
        )

        summary = {
            "version": VERSION,
            "generated_at": timestamp(),

            "sources_checked": len(self.source_reports),

            "source_playlists_found": sum(
                x.get("result") == "PLAYLIST_FOUND"
                for x in self.source_reports
            ),

            "total_discovered_urls": len(self.streams),

            "unique_urls": len(self.visited),

            "udp_proxy_urls": len(udp_streams),

            "udp_proxy_data_received": len(udp_data_received),

            "learned_url_names": len(self.name_by_url),

            "learned_play_ids": len(self.name_by_id),

            "learning_stats": self.learning_stats,

            "status_counts": counts,

            "limitations": [
                (
                    "UDP proxy HTTP response does not by itself prove "
                    "successful playback in Televizo."
                ),
                (
                    "Native UDP multicast is not directly tested by "
                    "this HTTP-based GitHub Actions scanner."
                ),
                (
                    "A failed multicast test from GitHub Actions must "
                    "not be interpreted as a dead channel."
                ),
                (
                    "Discovery is limited to supplied playlists and "
                    "explicitly linked child playlists."
                ),
                (
                    "The scanner does not brute-force unknown IDs "
                    "or scan arbitrary IP ranges."
                )
            ]
        }

        (OUTPUT_DIR / "summary.json").write_text(
            json.dumps(
                summary,
                ensure_ascii=False,
                indent=2
            ),
            encoding="utf-8"
        )

        report = [
            "=" * 70,
            f"{APP_NAME} v{VERSION}",
            f"REPORT: {timestamp()}",
            "=" * 70,
            "",
            f"SOURCES CHECKED: {len(self.source_reports)}",
            f"DISCOVERED URLS: {len(self.streams)}",
            f"UDP PROXY URLS: {len(udp_streams)}",
            f"UDP DATA RECEIVED: {len(udp_data_received)}",
            f"LEARNED URL NAMES: {len(self.name_by_url)}",
            f"LEARNED PLAY IDs: {len(self.name_by_id)}",
            "",
            "STATUS COUNTS:"
        ]

        report.extend(
            f"{key}: {value}"
            for key, value in sorted(counts.items())
        )

        report.extend([
            "",
            "SOURCE DETAILS:"
        ])

        for source in self.source_reports:

            report.append(
                f"{source['url']} | "
                f"{source.get('result')} | "
                f"channels={source.get('channels_found', 0)}"
            )

        report.extend([
            "",
            "UDP NOTES:",
            "- UDP proxy URLs are tested over HTTP.",
            "- HTTP response is not a guarantee of playable video.",
            "- Native multicast is not tested from GitHub Actions.",
            "- Unknown channel names are not invented.",
            "- UDP results are stored separately from HLS.",
            "",
            "=" * 70
        ])

        (OUTPUT_DIR / "HUNTER_REPORT.txt").write_text(
            "\n".join(report) + "\n",
            encoding="utf-8"
        )

        logging.info(
            "[FINISHED] discovered=%d statuses=%s",
            len(self.streams),
            counts
        )


# ============================================================
# MAIN
# ============================================================

async def main():

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    LOG_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(
                LOG_DIR / "HUNTER.log",
                encoding="utf-8"
            )
        ],
        force=True
    )

    logging.info("=" * 70)
    logging.info("%s v%s", APP_NAME, VERSION)
    logging.info("Sources: %d", len(SOURCES))
    logging.info("Workers: %d", WORKERS)
    logging.info("=" * 70)

    async with IPTVServerHunter() as hunter:

        # Add known streams first, so their names are available
        # before the playlist discovery begins.

        for item in SEED_STREAMS:

            hunter.add_stream(
                item["name"],
                item["group"],
                item["url"],
                source="USER_SEED",
                kind=item["kind"]
            )

        await asyncio.gather(
            *(
                hunter.inspect_source(url)
                for url in SOURCES
            )
        )

        logging.info("[START] Recursive discovery")

        await hunter.deep_scan()

        hunter.write_reports()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("[STOP] Interrupted by user.")

    except Exception:
        logging.exception("[FATAL] Unexpected error")
        raise
