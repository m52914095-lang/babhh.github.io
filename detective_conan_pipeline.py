#!/usr/bin/env python3
"""
Detective Conan Complete Pipeline
==================================
Downloads EVERYTHING Detective Conan — all 28 movies, all OVAs, all specials,
all TV episodes — in both original quality and 1080p remastered.

Flow:
  1. Search nyaa.si for each media entry (original + remastered)
  2. Pick torrent with most seeds
  3. Download via aria2c (skip if stalled 0B/s for 60s)
  4. Split files >50GB into chunks
  5. Create soft-sub MKV (remux) + hard-sub MKV (burn-in) via ffmpeg
  6. Rename: Detective Conan Type(Number) Quality SubType
  7. Upload to StreamP2P

Usage:
  python detective_conan_pipeline.py
  python detective_conan_pipeline.py --skip-remastered
  python detective_conan_pipeline.py --type movie
  python detective_conan_pipeline.py --dry-run
  python detective_conan_pipeline.py --start-movie 20   (start from movie 20)
  python detective_conan_pipeline.py --start-tv 900     (start from episode 900)
"""

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlencode

import requests
from bs4 import BeautifulSoup

# ═══════════════════════════════════════════════════════════════
# CONFIGURATION
# ═══════════════════════════════════════════════════════════════

STREAMP2P_API_KEY = "a7165e18e69dc32127258688"
STREAMP2P_API_BASE = "https://api.streamp2p.com"
NYAA_BASE = "https://nyaa.si"

MAX_TORRENT_SIZE_GB = 50
STALL_TIMEOUT_SECONDS = 60
MAX_DOWNLOAD_TIME_SECONDS = 10800   # 3 hours per torrent
MAX_RETRIES_PER_TORRENT = 2
REQUESTS_TIMEOUT = 30
RATE_LIMIT_DELAY = 2.5             # seconds between nyaa requests (avoid 429)
CHUNK_SIZE_GB = 50
FABRE_USER = "fabrebatalla18"

ANIME_NAME = "Detective Conan"

# ── Logging ──────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("conan_pipeline.log"),
    ],
)
logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
# COMPLETE DETECTIVE CONAN MEDIA DATABASE
# ═══════════════════════════════════════════════════════════════

MOVIES = [
    {"num":  1, "title": "The Time-Bombed Skyscraper",                  "year": 1997, "jp": "時計じかけの摩天楼"},
    {"num":  2, "title": "The Fourteenth Target",                       "year": 1998, "jp": "14番目の標的"},
    {"num":  3, "title": "The Last Wizard of the Century",              "year": 1999, "jp": "世紀末の魔術師"},
    {"num":  4, "title": "Captured in Her Eyes",                        "year": 2000, "jp": "瞳の中の暗殺者"},
    {"num":  5, "title": "Countdown to Heaven",                         "year": 2001, "jp": "天国へのカウントダウン"},
    {"num":  6, "title": "The Phantom of Baker Street",                 "year": 2002, "jp": "ベイカー街の亡霊"},
    {"num":  7, "title": "Crossroad in the Ancient Capital",            "year": 2003, "jp": "迷宮の十字路"},
    {"num":  8, "title": "Magician of the Silver Sky",                  "year": 2004, "jp": "銀翼の奇術師"},
    {"num":  9, "title": "Strategy Above the Depths",                   "year": 2005, "jp": "水平線上の陰謀"},
    {"num": 10, "title": "The Private Eyes' Requiem",                   "year": 2006, "jp": "探偵たちの鎮魂歌"},
    {"num": 11, "title": "Jolly Roger in the Deep Azure",               "year": 2007, "jp": "紺碧の棺"},
    {"num": 12, "title": "Full Score of Fear",                          "year": 2008, "jp": "戦慄の楽譜"},
    {"num": 13, "title": "The Raven Chaser",                            "year": 2009, "jp": "漆黒の追跡者"},
    {"num": 14, "title": "The Lost Ship in the Sky",                    "year": 2010, "jp": "天空の難破船"},
    {"num": 15, "title": "Quarter of Silence",                          "year": 2011, "jp": "沈黙の15分"},
    {"num": 16, "title": "The Eleventh Striker",                        "year": 2012, "jp": "第11のストライカー"},
    {"num": 17, "title": "Private Eye in the Distant Sea",              "year": 2013, "jp": "絶海の探偵"},
    {"num": 18, "title": "The Sniper from Another Dimension",           "year": 2014, "jp": "異次元の狙撃手"},
    {"num": 19, "title": "Sunflowers of Inferno",                       "year": 2015, "jp": "業火の向日葵"},
    {"num": 20, "title": "The Darkest Nightmare",                       "year": 2016, "jp": "純黒の悪夢"},
    {"num": 21, "title": "The Crimson Love Letter",                     "year": 2017, "jp": "から紅の恋歌"},
    {"num": 22, "title": "Zero the Enforcer",                           "year": 2018, "jp": "ゼロの執行人"},
    {"num": 23, "title": "The Fist of Blue Sapphire",                   "year": 2019, "jp": "紺青の拳"},
    {"num": 24, "title": "The Scarlet Bullet",                          "year": 2021, "jp": "緋色の弾丸"},
    {"num": 25, "title": "The Bride of Halloween",                      "year": 2022, "jp": "ハロウィンの花嫁"},
    {"num": 26, "title": "Black Iron Submarine",                        "year": 2023, "jp": "黒鉄の魚影"},
    {"num": 27, "title": "The Million-dollar Pentagram",                "year": 2024, "jp": "百万ドルの五稜星"},
    {"num": 28, "title": "One-Eyed Wish",                               "year": 2025, "jp": "独眼の願い"},
]

# All known OVAs
OVAS = [
    {"num":  1, "title": "Conan vs Kid vs Yaiba",                  "year": 2000},
    {"num":  2, "title": "16 Suspects",                            "year": 2002},
    {"num":  3, "title": "Conan and Heiji and the Vanished Boy",   "year": 2003},
    {"num":  4, "title": "Conan, Kid and the Mother Island",       "year": 2004},
    {"num":  5, "title": "The Target is Kogoro",                   "year": 2005},
    {"num":  6, "title": "The Illusionist Yaiba",                  "year": 2006},
    {"num":  7, "title": "A Challenge from Agasa",                 "year": 2007},
    {"num":  8, "title": "The High School Detective Trip",         "year": 2008},
    {"num":  9, "title": "The Mysterious Teacher",                 "year": 2009},
    {"num": 10, "title": "The Fantasia of the Detective Boys",     "year": 2010},
    {"num": 11, "title": "The Secret Order of 13",                 "year": 2011},
    {"num": 12, "title": "The Miracle of Excalibur",               "year": 2012},
]

# All known specials
SPECIALS = [
    {"num":  1, "title": "Lupin III vs Detective Conan",                          "year": 2009},
    {"num":  2, "title": "Conan vs Lupin III vs Kid",                             "year": 2023},
    {"num":  3, "title": "The Episode of the Haunted Warehouse",                  "year": 2010},
    {"num":  4, "title": "OVA 11 Secret Order of 13",                             "year": 2011},
    {"num":  5, "title": "The Miracle of Excalibur OVA 12",                       "year": 2012},
    {"num":  6, "title": "Live Action Special",                                   "year": 2011},
    {"num":  7, "title": "Happy Birthday Conan Special",                          "year": 2015},
    {"num":  8, "title": "The Black History Two Candles",                         "year": 2016},
    {"num":  9, "title": "The Woman Who Became 996s Bride",                       "year": 2016},
    {"num": 10, "title": "The Raven Chaser Prologue",                             "year": 2017},
    {"num": 11, "title": "Episode One The Great Detective Turned Small",          "year": 2016},
    {"num": 12, "title": "The Crimson School Trip",                               "year": 2019},
    {"num": 13, "title": "Furuya Rei Passing Away Survival",                      "year": 2023},
]

# TV episode ranges (for batch downloading)
TV_EPISODE_RANGES = [
    {"label": "EP001-200",    "start": 1,    "end": 200,   "year_start": 1996, "year_end": 2000},
    {"label": "EP201-400",    "start": 201,  "end": 400,   "year_start": 2001, "year_end": 2005},
    {"label": "EP401-600",    "start": 401,  "end": 600,   "year_start": 2005, "year_end": 2009},
    {"label": "EP601-800",    "start": 601,  "end": 800,   "year_start": 2010, "year_end": 2015},
    {"label": "EP801-1000",   "start": 801,  "end": 1000,  "year_start": 2015, "year_end": 2022},
    {"label": "EP1001-1199",  "start": 1001, "end": 1199,  "year_start": 2022, "year_end": 2025},
]

# Latest episodes (individually or smaller batches - these should be 1080p)
LATEST_EPISODE_BATCHES = [
    {"label": "EP1100-1149",  "start": 1100, "end": 1149},
    {"label": "EP1150-1199",  "start": 1150, "end": 1199},
]


# ═══════════════════════════════════════════════════════════════
# UTILITY FUNCTIONS
# ═══════════════════════════════════════════════════════════════

def safe_filename(name: str, max_len: int = 80) -> str:
    name = re.sub(r'[\\/*?:"<>|\x00-\x1f]', '', name)
    name = name.strip('. ')
    return name[:max_len]


def parse_size_to_gb(size_str: str) -> float:
    size_str = size_str.strip().upper()
    match = re.search(r'([\d.]+)\s*(TIB|TB|GIB|GB|MIB|MB|KIB|KB)', size_str)
    if not match:
        return 0.0
    value = float(match.group(1))
    unit = match.group(2)
    multipliers = {'TB': 1024, 'TIB': 1024, 'GB': 1, 'GIB': 1, 'MB': 1/1024, 'MIB': 1/1024}
    return value * multipliers.get(unit, 0)


def format_size_gb(gb: float) -> str:
    if gb >= 1024:
        return f"{gb/1024:.1f} TB"
    return f"{gb:.1f} GB"


def generate_output_name(media_type: str, number: str, quality: str, sub_type: str) -> str:
    """
    Naming scheme:
      Detective Conan Movie 4 Remastered SS
      Detective Conan Episode 996 Original HS
      Detective Conan OVA 7 Original SS
      Detective Conan Special Lupin III vs Detective Conan Remastered HS
    """
    parts = ["Detective Conan"]
    # Map internal type to display type
    display_type = {"TV": "Episode"}.get(media_type.strip(), media_type.strip())
    parts.append(display_type)
    if number:
        parts.append(number.strip())
    parts.append(quality.strip())
    parts.append(sub_type.strip())
    return " ".join(parts)


def get_original_quality(year: int) -> str:
    """Return the expected original video quality for a given release year."""
    if year <= 1999:
        return "DVD"
    elif year <= 2004:
        return "DVD"
    elif year <= 2008:
        return "480p"
    elif year <= 2011:
        return "720p"
    elif year <= 2014:
        return "720p"
    else:
        return "1080p"


def get_original_search_terms(year: int) -> list:
    """Return nyaa search quality terms for original release year."""
    if year <= 2004:
        return ["DVD", "480p"]
    elif year <= 2011:
        return ["480p", "720p"]
    else:
        return ["720p"]


def pad_num(n: int) -> str:
    return f"{n:02d}"


def pad_ep(n: int) -> str:
    return f"{n:03d}"


# ═══════════════════════════════════════════════════════════════
# NYAA.SI TORRENT SEARCHER
# ═══════════════════════════════════════════════════════════════

class NyaaSearcher:
    """
    Searches nyaa.si for torrents. nyaa search is very sensitive so
    we use clean, minimal queries and filter results in Python.
    """

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml",
            "Accept-Language": "en-US,en;q=0.9",
        })

    def search(
        self,
        query: str,
        category: str = "0_0",
        filter_val: str = "0",
        max_pages: int = 2,
        uploader: str = "",
    ) -> list:
        """
        Search nyaa.si for torrents matching query.
        Returns list of torrent dicts sorted by seeders (desc).
        """
        results = []

        for page in range(max_pages):
            params = {"f": filter_val, "c": category, "q": query, "s": "seeders", "o": "desc"}
            if uploader:
                params["u"] = uploader
            url = f"{NYAA_BASE}/?{urlencode(params)}"
            if page > 0:
                url += f"&offset={page * 75}"

            try:
                resp = self.session.get(url, timeout=REQUESTS_TIMEOUT)
                if resp.status_code == 429:
                    logger.warning("  Rate limited (429), waiting 8s...")
                    time.sleep(8)
                    resp = self.session.get(url, timeout=REQUESTS_TIMEOUT)

                if resp.status_code != 200:
                    logger.debug(f"  HTTP {resp.status_code} for: {query}")
                    continue

                soup = BeautifulSoup(resp.text, "html.parser")
                rows = soup.select("table.torrent-list tbody tr")

                if not rows:
                    break

                for row in rows:
                    t = self._parse_row(row)
                    if t:
                        results.append(t)

            except Exception as e:
                logger.debug(f"  Search error: {e}")

            time.sleep(RATE_LIMIT_DELAY)

        return results

    def search_user(self, username: str, query: str = "", max_pages: int = 3) -> list:
        """Search specifically from a nyaa user's uploads."""
        return self.search(query, uploader=username, max_pages=max_pages)

    def _parse_row(self, row) -> Optional[dict]:
        try:
            cells = row.select("td")
            if len(cells) < 8:
                return None

            links = cells[1].select("a")
            if not links:
                return None
            name = links[-1].get_text(strip=True)
            nyaa_link = f"{NYAA_BASE}{links[-1]['href']}"

            magnet_tag = cells[2].select_one("a[href^='magnet:']")
            if not magnet_tag:
                return None
            magnet = magnet_tag["href"]

            size_str = cells[3].get_text(strip=True)
            size_gb = parse_size_to_gb(size_str)

            seeds = int(cells[5].get_text(strip=True) or "0")
            leechers = int(cells[6].get_text(strip=True) or "0")

            uploader_tag = cells[7].select_one("a")
            uploader = uploader_tag.get_text(strip=True) if uploader_tag else "Unknown"

            # Detect quality
            lower = name.lower()
            if "2160p" in lower or "4k" in lower:
                quality = "4K"
            elif "1080p" in lower:
                quality = "1080p"
            elif "720p" in lower:
                quality = "720p"
            elif "480p" in lower:
                quality = "480p"
            elif "dvd" in lower:
                quality = "DVD"
            elif "sd" in lower or "360p" in lower:
                quality = "SD"
            else:
                quality = "Unknown"

            # Detect subtitles
            has_subs = bool(re.search(
                r'\b(sub|softsub|hardsub|eng(lish)?|dub|ass|srt)\b', lower
            ))

            # Detect BD/Blu-ray
            is_bd = bool(re.search(r'\b(bd|blu-ray|bluray)\b', lower))

            return {
                "name": name,
                "magnet": magnet,
                "seeds": seeds,
                "leechers": leechers,
                "size_gb": round(size_gb, 3),
                "size_str": size_str,
                "uploader": uploader,
                "quality": quality,
                "has_subs": has_subs,
                "is_bd": is_bd,
                "nyaa_link": nyaa_link,
            }

        except (KeyError, IndexError, ValueError, TypeError):
            return None


# ═══════════════════════════════════════════════════════════════
# TORRENT SELECTOR
# ═══════════════════════════════════════════════════════════════

class TorrentSelector:
    """Pick the best torrent from search results using seed-based scoring."""

    @staticmethod
    def pick(
        torrents: list,
        prefer_quality: str = "",      # "1080p", "720p", "480p", "DVD", "4K"
        require_subs: bool = False,
        require_bd: bool = False,
        max_size_gb: float = MAX_TORRENT_SIZE_GB,
        name_must_contain: str = "",   # keywords that must appear in torrent name
        name_must_not_contain: str = "",  # keywords that must NOT appear
    ) -> Optional[dict]:
        """Score torrents and return the best one."""
        if not torrents:
            return None

        candidates = torrents

        # Filter: must contain keywords
        if name_must_contain:
            must = [k.strip().lower() for k in name_must_contain.split(",")]
            filtered = []
            for t in candidates:
                lower = t["name"].lower()
                if any(k in lower for k in must):
                    filtered.append(t)
            if filtered:
                candidates = filtered

        # Filter: must NOT contain keywords
        if name_must_not_contain:
            avoid = [k.strip().lower() for k in name_must_not_contain.split(",")]
            filtered = []
            for t in candidates:
                lower = t["name"].lower()
                if not any(k in lower for k in avoid):
                    filtered.append(t)
            if filtered:
                candidates = filtered

        # Filter: subtitles required
        if require_subs:
            with_subs = [t for t in candidates if t["has_subs"]]
            if with_subs:
                candidates = with_subs

        # Filter: BD required
        if require_bd:
            bd_only = [t for t in candidates if t["is_bd"]]
            if bd_only:
                candidates = bd_only

        # Filter: size limit
        candidates = [t for t in candidates if t["size_gb"] <= max_size_gb or max_size_gb <= 0]
        if not candidates:
            return None

        # Score
        scored = []
        for t in candidates:
            score = TorrentSelector._score(t, prefer_quality, require_subs)
            scored.append((score, t))

        scored.sort(key=lambda x: x[0], reverse=True)
        best = scored[0][1]
        logger.info(f"    -> Selected: \"{best['name'][:70]}\" "
                    f"[{best['quality']}, {best['seeds']}S, {best['size_str']}]")
        return best

    @staticmethod
    def _score(t: dict, prefer_quality: str, require_subs: bool) -> float:
        score = 0.0

        # Seeds (most important)
        s = t["seeds"]
        if s >= 200:   score += 60
        elif s >= 100:  score += 50
        elif s >= 50:   score += 40
        elif s >= 20:   score += 30
        elif s >= 10:   score += 20
        elif s >= 5:    score += 10
        elif s > 0:     score += 5
        else:           score -= 80

        # Quality match
        q = t["quality"]
        if prefer_quality:
            if q == prefer_quality:     score += 45
            elif prefer_quality == "1080p" and q == "4K":  score += 35
            elif prefer_quality == "4K" and q == "1080p":  score += 20
            elif prefer_quality == "720p" and q == "1080p": score += 15
            elif prefer_quality == "480p" and q == "720p":  score += 15
            elif prefer_quality == "DVD" and q == "480p":   score += 15

        # Subtitle bonus
        if t["has_subs"]:
            score += 20
        elif require_subs:
            score -= 30

        # BD bonus
        if t["is_bd"]:
            score += 10

        # Trusted uploaders
        up = t["uploader"].lower()
        if any(g in up for g in ["subsplease", "erai", "commie", "doki", "fff", "deadfish", "horriblesubs"]):
            score += 10
        if FABRE_USER.lower() in up:
            score += 8

        # File size sanity
        size = t["size_gb"]
        if 0.5 <= size <= 100:
            score += 5
        elif size > 300:
            score -= 15

        return score


# ═══════════════════════════════════════════════════════════════
# TORRENT DOWNLOADER (aria2c with RPC stall detection)
# ═══════════════════════════════════════════════════════════════

class TorrentDownloader:
    """
    Downloads via aria2c with JSON-RPC. Monitors download speed and
    automatically skips if stuck at 0B/s for STALL_TIMEOUT_SECONDS.
    """

    def __init__(self, download_dir: str = "./downloads"):
        self.download_dir = Path(download_dir)
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self._rpc_port = 6800
        self._rpc_secret = "conanpipe"
        self._rpc_url = f"http://localhost:{self._rpc_port}/jsonrpc"

    def _rpc(self, method: str, params: list = None) -> Optional[dict]:
        if params is None:
            params = []
        full = [f"token:{self._rpc_secret}"] + params
        try:
            r = requests.post(self._rpc_url,
                              json={"jsonrpc": "2.0", "id": "1", "method": method, "params": full},
                              timeout=10)
            if r.ok:
                return r.json().get("result")
        except Exception:
            pass
        return None

    def download(self, magnet: str, name: str, task_label: str = "") -> dict:
        """
        Download magnet link. Returns {"success": bool, "dir": str, "files": list, ...}.
        Skips to next if stalled at 0B/s for STALL_TIMEOUT_SECONDS.
        """
        safe = safe_filename(name)
        target = self.download_dir / safe
        target.mkdir(parents=True, exist_ok=True)

        # Kill existing aria2c on this port
        subprocess.run(["fuser", "-k", f"{self._rpc_port}/tcp"], capture_output=True, timeout=10)
        time.sleep(1)

        label = task_label or name[:50]
        logger.info(f"  Downloading: {label}")

        cmd = [
            "aria2c",
            "--seed-time=0",
            f"--dir={target}",
            "--enable-rpc=true",
            f"--rpc-listen-port={self._rpc_port}",
            f"--rpc-secret={self._rpc_secret}",
            "--rpc-listen-all=false",
            "--allow-overwrite=true",
            "--auto-file-renaming=true",
            "--max-concurrent-downloads=5",
            "--split=10",
            "--min-split-size=10M",
            "--bt-max-peers=100",
            "--bt-request-peer-speed-limit=1M",
            "--summary-interval=30",
            magnet,
        ]

        try:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

            # Wait for download to register
            gid = None
            for _ in range(60):
                active = self._rpc("aria2.tellActive")
                if active and isinstance(active, list) and len(active) > 0:
                    gid = active[0]["gid"]
                    break
                if proc.poll() is not None:
                    break
                time.sleep(1)

            if not gid:
                logger.warning(f"  aria2c failed to start download: {label}")
                proc.terminate()
                proc.wait(timeout=10)
                return self._fail(str(target))

            # Monitor with stall detection
            last_bytes = 0
            stall_start = None
            t0 = time.time()

            while time.time() - t0 < MAX_DOWNLOAD_TIME_SECONDS:
                if proc.poll() is not None:
                    break

                st = self._rpc("aria2.tellStatus", [gid, [
                    "completedLength", "totalLength", "downloadSpeed",
                    "connections", "numSeeders", "status"
                ]])
                if not st:
                    time.sleep(5)
                    continue

                status = st.get("status", "")
                done = int(st.get("completedLength", 0))
                total = int(st.get("totalLength", 0))
                speed = int(st.get("downloadSpeed", 0))

                if status == "complete":
                    logger.info(f"  Download complete: {label}")
                    break
                if status == "error":
                    logger.warning(f"  Download error: {label}")
                    break
                if status == "removed":
                    logger.warning(f"  Download removed (stalled): {label}")
                    break

                # Stall detection
                if done == last_bytes and speed == 0:
                    if stall_start is None:
                        stall_start = time.time()
                        logger.info(f"  Stall detected at {format_size_gb(done/(1024**3))}, waiting {STALL_TIMEOUT_SECONDS}s...")
                    elif time.time() - stall_start >= STALL_TIMEOUT_SECONDS:
                        logger.warning(f"  STALLED for {STALL_TIMEOUT_SECONDS}s -> SKIPPING: {label}")
                        self._rpc("aria2.forceRemove", [gid])
                        proc.terminate()
                        proc.wait(timeout=15)
                        self._cleanup(target)
                        return self._fail(str(target))
                else:
                    stall_start = None
                    last_bytes = done

                # Progress
                if total > 0:
                    pct = (done / total) * 100
                    spd = speed / (1024 * 1024)
                    logger.info(f"    [{pct:5.1f}%] {spd:6.1f} MB/s | "
                                f"{format_size_gb(done/(1024**3))}/{format_size_gb(total/(1024**3))}")

                time.sleep(10)

            proc.wait(timeout=30)
            return self._collect(target, label)

        except subprocess.TimeoutExpired:
            proc.kill()
            logger.warning(f"  Timeout: {label}")
            return self._fail(str(target))
        except Exception as e:
            logger.error(f"  Download error: {label} - {e}")
            try: proc.kill()
            except: pass
            return self._fail(str(target))

    def _collect(self, target: Path, label: str) -> dict:
        subprocess.run(["fuser", "-k", f"{self._rpc_port}/tcp"], capture_output=True, timeout=10)
        files = sorted([str(f) for f in target.rglob("*")
                        if f.is_file() and f.stat().st_size > 1024])
        total_gb = sum(Path(f).stat().st_size for f in files) / (1024**3)
        ok = len(files) > 0 and total_gb > 0
        if ok:
            logger.info(f"  Got {len(files)} files ({format_size_gb(total_gb)})")
        else:
            logger.warning(f"  No usable files downloaded for {label}")
        return {"success": ok, "dir": str(target), "files": files, "total_size_gb": round(total_gb, 2)}

    def _cleanup(self, path: Path):
        for f in path.rglob("*"):
            if f.is_file() and f.stat().st_size < 1024:
                try: f.unlink()
                except: pass

    def _fail(self, d: str) -> dict:
        return {"success": False, "dir": d, "files": [], "total_size_gb": 0}


# ═══════════════════════════════════════════════════════════════
# FILE SPLITTER
# ═══════════════════════════════════════════════════════════════

class FileSplitter:
    @staticmethod
    def split_if_needed(file_path: str, max_gb: float = CHUNK_SIZE_GB) -> list:
        """Split file if > max_gb. Returns list of paths."""
        path = Path(file_path)
        size_gb = path.stat().st_size / (1024**3)
        if size_gb <= max_gb:
            return [file_path]

        logger.info(f"  Splitting {path.name} ({format_size_gb(size_gb)}) into {max_gb:.0f}GB chunks")
        chunk_dir = path.parent / f"{path.stem}_chunks"
        chunk_dir.mkdir(exist_ok=True)

        chunk_mb = int(max_gb * 1024)
        prefix = str(chunk_dir / path.stem)

        subprocess.run(["split", "-b", f"{chunk_mb}M", "-d", str(path), prefix],
                       check=True, timeout=3600)

        chunks = sorted(chunk_dir.glob(f"{path.stem}*"))
        valid = [str(c) for c in chunks if c.exists() and c.stat().st_size > 0]
        logger.info(f"  Split into {len(valid)} chunks")
        return valid


# ═══════════════════════════════════════════════════════════════
# SUBTITLE PROCESSOR (ffmpeg)
# ═══════════════════════════════════════════════════════════════

class SubtitleProcessor:
    """Creates soft-sub MKV (remux) and hard-sub MKV (burn-in) via ffmpeg."""

    @staticmethod
    def get_subs(input_file: str) -> list:
        try:
            r = subprocess.run(
                ["ffprobe", "-v", "error", "-select_streams", "s",
                 "-show_entries", "stream=index,codec_name,language",
                 "-of", "json", input_file],
                capture_output=True, text=True, timeout=60)
            if r.returncode == 0:
                return json.loads(r.stdout).get("streams", [])
        except: pass
        return []

    @staticmethod
    def has_subs(input_file: str) -> bool:
        return len(SubtitleProcessor.get_subs(input_file)) > 0

    @staticmethod
    def soft_sub(input_file: str, output_file: str) -> bool:
        """Remux keeping all streams (fast, no quality loss)."""
        try:
            r = subprocess.run(
                ["ffmpeg", "-i", input_file, "-map", "0", "-c", "copy",
                 "-movflags", "+faststart", "-y", output_file],
                capture_output=True, text=True, timeout=3600)
            if r.returncode == 0 and Path(output_file).exists():
                mb = Path(output_file).stat().st_size / (1024*1024)
                logger.info(f"  Soft sub OK: {Path(output_file).name} ({mb:.0f} MB)")
                return True
            else:
                logger.error(f"  Soft sub fail: {r.stderr[-200:]}")
                return False
        except Exception as e:
            logger.error(f"  Soft sub error: {e}")
            return False

    @staticmethod
    def hard_sub(input_file: str, output_file: str) -> bool:
        """Burn first subtitle track into video (re-encode)."""
        subs = SubtitleProcessor.get_subs(input_file)
        if not subs:
            logger.info(f"  No subtitles in {Path(input_file).name}, skipping hard sub")
            return False

        temp_sub = output_file + ".tmp.ass"
        try:
            # Extract subtitle
            extracted = False
            for fmt in ["ass", "srt"]:
                r = subprocess.run(
                    ["ffmpeg", "-i", input_file, "-map", "0:s:0", "-c:s", fmt,
                     "-y", temp_sub],
                    capture_output=True, text=True, timeout=300)
                if r.returncode == 0 and Path(temp_sub).exists() and Path(temp_sub).stat().st_size > 0:
                    extracted = True
                    break
                if Path(temp_sub).exists():
                    Path(temp_sub).unlink()

            if not extracted:
                logger.warning(f"  Could not extract subs from {Path(input_file).name}")
                return False

            ext = Path(temp_sub).suffix
            vf = f"ASS='{temp_sub}'" if ext == ".ass" else f"SUBTITLE='{temp_sub}'"

            r = subprocess.run(
                ["ffmpeg", "-i", input_file,
                 "-vf", vf,
                 "-c:v", "libx264", "-preset", "medium", "-crf", "20",
                 "-c:a", "aac", "-b:a", "128k",
                 "-c:s", "copy",
                 "-movflags", "+faststart",
                 "-y", output_file],
                capture_output=True, text=True, timeout=14400)

            if r.returncode == 0 and Path(output_file).exists():
                mb = Path(output_file).stat().st_size / (1024*1024)
                logger.info(f"  Hard sub OK: {Path(output_file).name} ({mb:.0f} MB)")
                return True
            else:
                logger.error(f"  Hard sub fail: {r.stderr[-300:]}")
                return False
        except Exception as e:
            logger.error(f"  Hard sub error: {e}")
            return False
        finally:
            try:
                if Path(temp_sub).exists():
                    Path(temp_sub).unlink()
            except: pass


# ═══════════════════════════════════════════════════════════════
# STREAMP2P UPLOADER
# ═══════════════════════════════════════════════════════════════

class StreamP2PUploader:
    """Uploads processed files to StreamP2P using API key."""

    def __init__(self, api_key: str = STREAMP2P_API_KEY):
        self.api_key = api_key
        self.base = STREAMP2P_API_BASE
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {api_key}",
            "X-API-Key": api_key,
            "User-Agent": "ConanPipeline/1.0",
        })

    def upload(self, file_path: str, title: str) -> dict:
        path = Path(file_path)
        if not path.exists():
            logger.error(f"  Upload: file missing: {file_path}")
            return {"success": False}

        gb = path.stat().st_size / (1024**3)
        logger.info(f"  Uploading: {title} ({format_size_gb(gb)})")

        # Try multiple API patterns
        for strategy in [self._v1_init_put, self._v1_multipart, self._direct]:
            try:
                result = strategy(file_path, title)
                if result.get("success"):
                    return result
            except Exception as e:
                logger.debug(f"  Upload attempt failed: {e}")

        logger.error(f"  All upload strategies failed for: {title}")
        return {"success": False}

    def _v1_init_put(self, fp, title):
        path = Path(fp)
        r = self.session.post(f"{self.base}/v1/upload/init", json={
            "filename": path.name, "title": title,
            "size": path.stat().st_size, "mimeType": "video/x-matroska",
        }, timeout=REQUESTS_TIMEOUT)
        if r.status_code == 404: return {"success": False}
        if not r.ok: return {"success": False}
        d = r.json()
        url = d.get("url", d.get("uploadUrl", d.get("upload_url", "")))
        uid = d.get("id", d.get("uploadId", d.get("upload_id", "")))
        if not url: return {"success": False}
        with open(fp, "rb") as f:
            pr = requests.put(url, data=f, headers={"Content-Type": "video/x-matroska"}, timeout=7200)
        if pr.ok:
            logger.info(f"  Uploaded: {title} [id={uid}]")
            return {"success": True, "id": uid}
        return {"success": False}

    def _v1_multipart(self, fp, title):
        path = Path(fp)
        with open(fp, "rb") as f:
            r = self.session.post(f"{self.base}/v1/upload",
                files={"file": (path.name, f, "video/x-matroska")},
                data={"title": title}, timeout=7200)
        if r.ok:
            d = r.json()
            logger.info(f"  Uploaded: {title} [id={d.get('id','')}]")
            return {"success": True, "id": d.get("id", "")}
        return {"success": False}

    def _direct(self, fp, title):
        path = Path(fp)
        with open(fp, "rb") as f:
            r = self.session.post(f"{self.base}/upload",
                files={"file": (path.name, f, "video/x-matroska")},
                data={"title": title, "api_key": self.api_key}, timeout=7200)
        if r.ok:
            d = r.json()
            logger.info(f"  Uploaded: {title} [id={d.get('id','')}]")
            return {"success": True, "id": d.get("id", "")}
        return {"success": False}


# ═══════════════════════════════════════════════════════════════
# BUILD THE COMPLETE DOWNLOAD PLAN
# ═══════════════════════════════════════════════════════════════

def build_plan(
    searcher: NyaaSearcher,
    selector: TorrentSelector,
    skip_remastered: bool = False,
    skip_original: bool = False,
    media_filter: str = "",
    start_movie: int = 1,
    start_tv: int = 1,
) -> list:
    """
    Build a complete download plan for EVERYTHING Detective Conan.
    Returns list of download tasks, each with magnet + metadata.
    """
    plan = []
    seen = set()

    def add(task: dict):
        """Add task if not duplicate."""
        m = task["magnet"]
        if m not in seen:
            seen.add(m)
            plan.append(task)

    # ── 1. MOVIES (28) ──────────────────────────────────────────
    if not media_filter or media_filter == "Movie":
        logger.info("\n" + "="*60)
        logger.info("  SEARCHING: 28 DETECTIVE CONAN MOVIES")
        logger.info("="*60)

        for movie in MOVIES:
            if movie["num"] < start_movie:
                continue

            num = pad_num(movie["num"])
            year = movie["year"]
            num_str = str(movie["num"])
            original_quality = get_original_quality(year)
            original_terms = get_original_search_terms(year)

            logger.info(f"\n  Movie {num}: {movie['title']} ({year})")
            logger.info(f"    Original quality: {original_quality}")

            # ── Original (with subtitles) ──
            if not skip_original:
                for term in original_terms:
                    # Search with movie number in various formats
                    for query_pattern in [
                        f"Detective Conan Movie {num} {term} sub",
                        f"Case Closed Movie {num} {term} sub",
                        f"Detective Conan {num} {year} {term} sub",
                        f"Meitantei Conan Movie {num} {term}",
                    ]:
                        results = searcher.search(query_pattern, max_pages=2)
                        best = selector.pick(
                            results, prefer_quality=term, require_subs=True,
                            name_must_not_contain="batch,collection",
                        )
                        if best:
                            add({
                                "magnet": best["magnet"],
                                "name": best["name"],
                                "seeds": best["seeds"],
                                "quality_label": "Original",
                                "media_type": "Movie",
                                "number": num_str,
                                "movie_title": movie["title"],
                                "year": year,
                            })
                            break
                    time.sleep(RATE_LIMIT_DELAY)

            # ── Remastered 1080p (with subtitles) ──
            if not skip_remastered:
                for query_pattern in [
                    f"Detective Conan Movie {num} 1080p sub",
                    f"Case Closed Movie {num} 1080p sub",
                    f"Detective Conan {num} 1080p sub",
                ]:
                    results = searcher.search(query_pattern, max_pages=2)
                    best = selector.pick(
                        results, prefer_quality="1080p", require_subs=True,
                        name_must_not_contain="batch,collection",
                    )
                    if best:
                        add({
                            "magnet": best["magnet"],
                            "name": best["name"],
                            "seeds": best["seeds"],
                            "quality_label": "Remastered",
                            "media_type": "Movie",
                            "number": num_str,
                            "movie_title": movie["title"],
                            "year": year,
                        })
                        break
                time.sleep(RATE_LIMIT_DELAY)

            # ── High quality (4K if available) ──
            if year >= 2015:  # Only newer movies have 4K releases
                for query_pattern in [
                    f"Detective Conan Movie {num} 2160p",
                    f"Detective Conan Movie {num} 4K",
                ]:
                    results = searcher.search(query_pattern, max_pages=1)
                    best = selector.pick(
                        results, prefer_quality="4K", require_subs=True,
                        name_must_not_contain="batch,collection",
                    )
                    if best:
                        add({
                            "magnet": best["magnet"],
                            "name": best["name"],
                            "seeds": best["seeds"],
                            "quality_label": "4K",
                            "media_type": "Movie",
                            "number": num_str,
                            "movie_title": movie["title"],
                            "year": year,
                        })
                        break
                time.sleep(RATE_LIMIT_DELAY)

    # ── 2. TV EPISODES (batch downloads) ────────────────────────
    if not media_filter or media_filter == "TV":
        logger.info("\n" + "="*60)
        logger.info("  SEARCHING: TV EPISODES (batch downloads)")
        logger.info("="*60)

        for rng in TV_EPISODE_RANGES:
            if rng["end"] < start_tv:
                continue

            logger.info(f"\n  {rng['label']}")

            # ── Original quality for this era ──
            if not skip_original:
                oq = get_original_quality(rng["year_start"])
                for query_pattern in [
                    f"Detective Conan {rng['start']}-{rng['end']} {oq}",
                    f"Detective Conan {rng['label']} {oq}",
                    f"Case Closed {rng['start']}-{rng['end']} {oq}",
                    f"Meitantei Conan {rng['start']}-{rng['end']} {oq}",
                ]:
                    results = searcher.search(query_pattern, max_pages=2)
                    best = selector.pick(
                        results, prefer_quality=oq, require_subs=True,
                    )
                    if best:
                        add({
                            "magnet": best["magnet"],
                            "name": best["name"],
                            "seeds": best["seeds"],
                            "quality_label": "Original",
                            "media_type": "TV",
                            "number": f"{rng['start']}-{rng['end']}",
                            "ep_range": f"{rng['start']}-{rng['end']}",
                        })
                        break
                time.sleep(RATE_LIMIT_DELAY)

            # ── Remastered 1080p (from fabrebatalla18 if available) ──
            if not skip_remastered:
                # First try fabrebatalla18 specifically
                fabre_results = searcher.search_user(FABRE_USER, "Detective Conan", max_pages=5)
                fabre_match = None
                for t in fabre_results:
                    name_lower = t["name"].lower()
                    if "1080" in name_lower:
                        rng_start = str(rng["start"])
                        rng_end = str(rng["end"])
                        if rng_start in name_lower or rng_end in name_lower or rng["label"] in name_lower:
                            fabre_match = t
                            break
                        # Broader match for larger ranges
                        if "conan" in name_lower and t["quality"] == "1080p":
                            fabre_match = t
                            break

                if fabre_match:
                    add({
                        "magnet": fabre_match["magnet"],
                        "name": fabre_match["name"],
                        "seeds": fabre_match["seeds"],
                        "quality_label": "Remastered",
                        "media_type": "TV",
                        "number": f"{rng['start']}-{rng['end']}",
                        "ep_range": f"{rng['start']}-{rng['end']}",
                        "from_user": FABRE_USER,
                    })
                else:
                    # Fallback: general nyaa search
                    for query_pattern in [
                        f"Detective Conan {rng['start']}-{rng['end']} 1080p",
                        f"Detective Conan {rng['label']} 1080p",
                        f"Case Closed {rng['start']}-{rng['end']} 1080p",
                    ]:
                        results = searcher.search(query_pattern, max_pages=2)
                        best = selector.pick(results, prefer_quality="1080p")
                        if best:
                            add({
                                "magnet": best["magnet"],
                                "name": best["name"],
                                "seeds": best["seeds"],
                                "quality_label": "Remastered",
                                "media_type": "TV",
                                "number": f"{rng['start']}-{rng['end']}",
                                "ep_range": f"{rng['start']}-{rng['end']}",
                            })
                            break
                time.sleep(RATE_LIMIT_DELAY)

        # ── Latest episodes (small batches, 1080p) ──
        logger.info("\n  Latest episodes (1080p):")
        for rng in LATEST_EPISODE_BATCHES:
            if rng["end"] < start_tv:
                continue

            for query_pattern in [
                f"Detective Conan {rng['start']}-{rng['end']} 1080p",
                f"Detective Conan EP{rng['start']}-{rng['end']} 1080p",
            ]:
                results = searcher.search(query_pattern, max_pages=2)
                best = selector.pick(results, prefer_quality="1080p")
                if best:
                    add({
                        "magnet": best["magnet"],
                        "name": best["name"],
                        "seeds": best["seeds"],
                        "quality_label": "Remastered",
                        "media_type": "TV",
                        "number": f"{rng['start']}-{rng['end']}",
                        "ep_range": f"{rng['start']}-{rng['end']}",
                    })
                    break
            time.sleep(RATE_LIMIT_DELAY)

    # ── 3. OVAs (12) ────────────────────────────────────────────
    if not media_filter or media_filter == "OVA":
        logger.info("\n" + "="*60)
        logger.info("  SEARCHING: OVAs")
        logger.info("="*60)

        for ova in OVAS:
            num = pad_num(ova["num"])
            year = ova["year"]
            num_str = str(ova["num"])
            oq = get_original_quality(year)

            logger.info(f"\n  OVA {num}: {ova['title']} ({year})")

            # Original
            if not skip_original:
                for q in [
                    f"Detective Conan OVA {num} sub",
                    f"Meitantei Conan OVA {num} {oq}",
                    f"Detective Conan OVA {num} {oq}",
                ]:
                    results = searcher.search(q, max_pages=2)
                    best = selector.pick(results, prefer_quality=oq, require_subs=True)
                    if best:
                        add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                             "quality_label": "Original", "media_type": "OVA", "number": num_str,
                             "ova_title": ova["title"]})
                        break
                time.sleep(RATE_LIMIT_DELAY)

            # Remastered
            if not skip_remastered:
                for q in [
                    f"Detective Conan OVA {num} 1080p",
                ]:
                    results = searcher.search(q, max_pages=2)
                    best = selector.pick(results, prefer_quality="1080p")
                    if best:
                        add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                             "quality_label": "Remastered", "media_type": "OVA", "number": num_str,
                             "ova_title": ova["title"]})
                        break
                time.sleep(RATE_LIMIT_DELAY)

        # Also try batch OVA searches
        if not skip_original:
            for q in ["Detective Conan OVA batch sub", "Meitantei Conan OVA sub"]:
                results = searcher.search(q, max_pages=1)
                best = selector.pick(results, require_subs=True,
                                     name_must_not_contain="remastered,1080")
                if best:
                    add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                         "quality_label": "Original", "media_type": "OVA", "number": "Batch"})
                    break
            time.sleep(RATE_LIMIT_DELAY)

        if not skip_remastered:
            for q in ["Detective Conan OVA 1080p"]:
                results = searcher.search(q, max_pages=1)
                best = selector.pick(results, prefer_quality="1080p")
                if best:
                    add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                         "quality_label": "Remastered", "media_type": "OVA", "number": "Batch"})
                    break
            time.sleep(RATE_LIMIT_DELAY)

    # ── 4. SPECIALS ─────────────────────────────────────────────
    if not media_filter or media_filter == "Special":
        logger.info("\n" + "="*60)
        logger.info("  SEARCHING: SPECIALS")
        logger.info("="*60)

        for sp in SPECIALS:
            num = pad_num(sp["num"])
            year = sp["year"]
            num_str = sp["title"]
            oq = get_original_quality(year)

            logger.info(f"\n  Special {num}: {sp['title']} ({year})")

            # Build search terms from special title keywords
            title_words = sp["title"].split()
            key_terms = []
            skip_words = {"the", "of", "and", "a", "in", "to", "for", "vs", "who", "became"}
            for w in title_words:
                w_clean = re.sub(r'[^a-zA-Z0-9]', '', w)
                if w_clean.lower() not in skip_words and len(w_clean) > 2:
                    key_terms.append(w_clean)
            search_hint = " ".join(key_terms[:4]) if key_terms else ""

            # Original
            if not skip_original:
                queries = [
                    f"Detective Conan Special {num}",
                    f"Detective Conan {search_hint}",
                ]
                for q in queries:
                    results = searcher.search(q, max_pages=2)
                    best = selector.pick(results, require_subs=True)
                    if best:
                        add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                             "quality_label": "Original", "media_type": "Special", "number": num_str,
                             "special_title": sp["title"]})
                        break
                time.sleep(RATE_LIMIT_DELAY)

            # Remastered
            if not skip_remastered:
                queries = [
                    f"Detective Conan Special {num} 1080p",
                    f"Detective Conan {search_hint} 1080p",
                ]
                for q in queries:
                    results = searcher.search(q, max_pages=2)
                    best = selector.pick(results, prefer_quality="1080p")
                    if best:
                        add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                             "quality_label": "Remastered", "media_type": "Special", "number": num_str,
                             "special_title": sp["title"]})
                        break
                time.sleep(RATE_LIMIT_DELAY)

        # Batch specials
        if not skip_original:
            for q in ["Detective Conan Special batch sub", "Meitantei Conan Special sub"]:
                results = searcher.search(q, max_pages=1)
                best = selector.pick(results, require_subs=True)
                if best:
                    add({"magnet": best["magnet"], "name": best["name"], "seeds": best["seeds"],
                         "quality_label": "Original", "media_type": "Special", "number": "Batch"})
                    break
            time.sleep(RATE_LIMIT_DELAY)

    # ── 5. FABREBATALLA18 REMASTERED RAWs (comprehensive) ──────
    if not skip_remastered and not media_filter:
        logger.info("\n" + "="*60)
        logger.info(f"  SEARCHING: {FABRE_USER} REMASTERED RAWs (all types)")
        logger.info("="*60)

        fabre_results = searcher.search_user(FABRE_USER, "Conan", max_pages=8)
        for t in fabre_results:
            m = t["magnet"]
            if m not in seen and t["quality"] in ("1080p", "4K"):
                mt = "TV"  # default
                num = ""
                nl = t["name"].lower()

                if "movie" in nl or "gekijouban" in nl:
                    mt = "Movie"
                    # Try to extract movie number
                    for i in range(28, 0, -1):
                        if f"movie {i}" in nl or f"movie{i}" in nl or f"m{i:02d}" in nl:
                            num = str(i)
                            break
                    if not num:
                        num = "Unknown"
                elif "ova" in nl:
                    mt = "OVA"
                    match = re.search(r'ova[\s._-]?(\d+)', nl)
                    num = str(int(match.group(1))) if match else "Unknown"
                elif "special" in nl or "sp" in nl:
                    mt = "Special"
                    # For specials, try to find a title-like name in the torrent name
                    num = "Unknown"
                else:
                    # TV batch - extract range
                    match = re.search(r'(\d{3,4})\s*[-~]\s*(\d{3,4})', nl)
                    if match:
                        num = f"{match.group(1)}-{match.group(2)}"
                    else:
                        match = re.search(r'ep(\d{3,4})', nl)
                        if match:
                            num = match.group(1)

                add({
                    "magnet": t["magnet"],
                    "name": t["name"],
                    "seeds": t["seeds"],
                    "quality_label": "Remastered",
                    "media_type": mt,
                    "number": num or "Unknown",
                    "from_user": FABRE_USER,
                })

        time.sleep(RATE_LIMIT_DELAY)

    return plan


# ═══════════════════════════════════════════════════════════════
# MAIN PIPELINE
# ═══════════════════════════════════════════════════════════════

def run_pipeline(
    skip_remastered: bool = False,
    skip_original: bool = False,
    skip_upload: bool = False,
    media_filter: str = "",
    dry_run: bool = False,
    start_movie: int = 1,
    start_tv: int = 1,
    download_dir: str = "./downloads",
    output_dir: str = "./output",
):
    """Execute the complete Detective Conan pipeline."""

    dl_dir = Path(download_dir)
    dl_dir.mkdir(parents=True, exist_ok=True)
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    searcher = NyaaSearcher()
    selector = TorrentSelector()
    downloader = TorrentDownloader(str(dl_dir))
    splitter = FileSplitter()
    sub_proc = SubtitleProcessor()
    uploader = StreamP2PUploader()

    stats = {
        "tasks": 0, "downloaded": 0, "failed": 0,
        "ss_created": 0, "hs_created": 0, "uploaded": 0,
        "movies": 0, "tv": 0, "ovas": 0, "specials": 0,
    }

    # ── STEP 1: BUILD PLAN ────────────────────────────────────
    logger.info("=" * 70)
    logger.info("  DETECTIVE CONAN COMPLETE PIPELINE")
    logger.info(f"  28 Movies | 12 OVAs | 13 Specials | 1199+ TV Episodes")
    logger.info(f"  Remastered: {'yes' if not skip_remastered else 'no'} | "
                f"Original: {'yes' if not skip_original else 'no'} | "
                f"Upload: {'yes' if not skip_upload else 'no'} | "
                f"Dry run: {dry_run}")
    logger.info("=" * 70)

    plan = build_plan(
        searcher, selector,
        skip_remastered=skip_remastered,
        skip_original=skip_original,
        media_filter=media_filter,
        start_movie=start_movie,
        start_tv=start_tv,
    )

    if not plan:
        logger.error("No torrents found! Check your internet connection and nyaa.si availability.")
        return

    stats["tasks"] = len(plan)

    # Count by type
    for t in plan:
        mt = t.get("media_type", "TV")
        if mt == "Movie": stats["movies"] += 1
        elif mt == "TV": stats["tv"] += 1
        elif mt == "OVA": stats["ovas"] += 1
        elif mt == "Special": stats["specials"] += 1

    logger.info(f"\n  Download plan: {len(plan)} tasks")
    logger.info(f"    Movies:   {stats['movies']}")
    logger.info(f"    TV:       {stats['tv']}")
    logger.info(f"    OVAs:     {stats['ovas']}")
    logger.info(f"    Specials: {stats['specials']}")

    if dry_run:
        logger.info("\n=== DRY RUN PLAN ===")
        for i, task in enumerate(plan):
            mt = task.get("media_type", "?")
            ql = task.get("quality_label", "?")
            num = task.get("number", "?")
            src = f" (from {task.get('from_user','')})" if task.get("from_user") else ""
            logger.info(f"  {i+1:3d}. [{mt:7s}] [{ql:10s}] {num} - {task['name'][:60]}{src}")
        logger.info(f"\n  Total: {len(plan)} downloads planned")
        # Save plan to JSON
        plan_path = out_dir / "download_plan.json"
        with open(plan_path, "w") as f:
            json.dump(plan, f, indent=2, ensure_ascii=False)
        logger.info(f"  Plan saved to: {plan_path}")
        return

    # ── STEP 2: DOWNLOAD ──────────────────────────────────────
    logger.info("\n" + "="*70)
    logger.info("  STEP 2: DOWNLOADING")
    logger.info("="*70)

    download_results = []

    for i, task in enumerate(plan):
        mt = task.get("media_type", "?")
        ql = task.get("quality_label", "?")
        num = task.get("number", "?")
        label = f"[{i+1}/{len(plan)}] {mt} {num} ({ql})"

        logger.info(f"\n  {label}")
        logger.info(f"    {task['name'][:70]}")

        result = downloader.download(task["magnet"], task["name"], task_label=label)

        if result["success"]:
            result["task"] = task
            download_results.append(result)
            stats["downloaded"] += 1
        else:
            stats["failed"] += 1
            logger.warning(f"    FAILED - will retry with alternative torrent")

            # Retry
            for retry in range(MAX_RETRIES_PER_TORRENT):
                logger.info(f"    Retry {retry+1}/{MAX_RETRIES_PER_TORRENT}...")
                # Search for alternative
                alt_results = searcher.search(task["name"][:30], max_pages=1)
                alt_results = [r for r in alt_results if r["magnet"] != task["magnet"]]
                if alt_results:
                    alt = selector.pick(alt_results, prefer_quality=task.get("quality_label", ""))
                    if alt:
                        result = downloader.download(alt["magnet"], alt["name"], task_label=label)
                        if result["success"]:
                            result["task"] = task
                            download_results.append(result)
                            stats["downloaded"] += 1
                            stats["failed"] -= 1
                            break
                time.sleep(RATE_LIMIT_DELAY)

        # Free space: remove completed download dir after processing later
        time.sleep(1)

    # ── STEP 3: PROCESS (split + sub + rename) ────────────────
    logger.info("\n" + "="*70)
    logger.info("  STEP 3: PROCESSING (split + soft sub + hard sub + rename)")
    logger.info("="*70)

    processed_files = []

    for i, dl in enumerate(download_results):
        task = dl.get("task", {})
        files = dl.get("files", [])
        mt = task.get("media_type", "TV")
        ql = task.get("quality_label", "Original")
        num = task.get("number", "")

        logger.info(f"\n  Processing [{i+1}/{len(download_results)}]: {mt} {num} ({ql})")

        for fp_str in files:
            fp = Path(fp_str)
            if fp.suffix.lower() not in (".mkv", ".mp4", ".avi", ".wmv", ".flv"):
                continue

            # Split large files
            chunks = splitter.split_if_needed(fp_str)

            for chunk_path in chunks:
                # Generate output names
                ss_name = generate_output_name(mt, num, ql, "SS")
                hs_name = generate_output_name(mt, num, ql, "HS")

                ss_out = str(out_dir / f"{safe_filename(ss_name)}.mkv")
                hs_out = str(out_dir / f"{safe_filename(hs_name)}.mkv")

                # Soft sub
                if sub_proc.soft_sub(chunk_path, ss_out):
                    stats["ss_created"] += 1
                    processed_files.append({"path": ss_out, "title": ss_name, "sub": "SS"})

                    # Hard sub
                    if sub_proc.hard_sub(chunk_path, hs_out):
                        stats["hs_created"] += 1
                        processed_files.append({"path": hs_out, "title": hs_name, "sub": "HS"})

        # Free space: remove original download
        try:
            shutil.rmtree(dl["dir"], ignore_errors=True)
        except: pass

    # ── STEP 4: UPLOAD ────────────────────────────────────────
    if not skip_upload and processed_files:
        logger.info("\n" + "="*70)
        logger.info("  STEP 4: UPLOADING TO STREAMP2P")
        logger.info("="*70)

        for i, item in enumerate(processed_files):
            logger.info(f"\n  Uploading [{i+1}/{len(processed_files)}]: {item['title']} ({item['sub']})")
            result = uploader.upload(item["path"], item["title"])
            if result.get("success"):
                stats["uploaded"] += 1
            else:
                logger.warning(f"    Upload failed: {item['title']}")
            time.sleep(2)

    # ── SUMMARY ───────────────────────────────────────────────
    logger.info("\n" + "=" * 70)
    logger.info("  DETECTIVE CONAN PIPELINE COMPLETE")
    logger.info("=" * 70)
    logger.info(f"  Total tasks:       {stats['tasks']}")
    logger.info(f"  Downloaded:        {stats['downloaded']}")
    logger.info(f"  Failed:            {stats['failed']}")
    logger.info(f"  Soft subs created: {stats['ss_created']}")
    logger.info(f"  Hard subs created: {stats['hs_created']}")
    logger.info(f"  Uploaded to P2P:   {stats['uploaded']}")
    logger.info(f"  Output directory:  {out_dir}")
    logger.info("=" * 70)

    # Save stats
    with open(out_dir / "pipeline_stats.json", "w") as f:
        json.dump({"anime": "Detective Conan", "stats": stats,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")}, f, indent=2)


# ═══════════════════════════════════════════════════════════════
# ENTRY POINT
# ═══════════════════════════════════════════════════════════════

def main():
    p = argparse.ArgumentParser(
        description="Detective Conan Complete Download Pipeline - All 28 Movies, OVAs, Specials, 1199+ Episodes",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python detective_conan_pipeline.py                    # Everything
  python detective_conan_pipeline.py --dry-run           # Plan only, no downloads
  python detective_conan_pipeline.py --type movie        # Movies only
  python detective_conan_pipeline.py --skip-original     # Remastered only
  python detective_conan_pipeline.py --start-movie 20    # Start from movie 20
  python detective_conan_pipeline.py --start-tv 900      # Start from episode 900
  python detective_conan_pipeline.py --skip-upload       # Download & process only
        """,
    )

    p.add_argument("--skip-remastered", action="store_true", help="Skip 1080p remastered")
    p.add_argument("--skip-original", action="store_true", help="Skip original quality")
    p.add_argument("--skip-upload", action="store_true", help="Skip StreamP2P upload")
    p.add_argument("--dry-run", action="store_true", help="Plan only, no downloads")
    p.add_argument("--type", "-t", default="", choices=["", "Movie", "TV", "OVA", "Special"],
                   help="Only process this media type")
    p.add_argument("--start-movie", type=int, default=1, help="Start from movie N")
    p.add_argument("--start-tv", type=int, default=1, help="Start from TV episode N")
    p.add_argument("--download-dir", default="./downloads", help="Temp download directory")
    p.add_argument("--output-dir", default="./output", help="Processed output directory")
    p.add_argument("--max-size", type=float, default=MAX_TORRENT_SIZE_GB, help="Max GB before split")
    p.add_argument("--stall-timeout", type=int, default=STALL_TIMEOUT_SECONDS, help="Stall skip seconds")

    args = p.parse_args()

    global MAX_TORRENT_SIZE_GB, STALL_TIMEOUT_SECONDS
    MAX_TORRENT_SIZE_GB = args.max_size
    STALL_TIMEOUT_SECONDS = args.stall_timeout

    run_pipeline(
        skip_remastered=args.skip_remastered,
        skip_original=args.skip_original,
        skip_upload=args.skip_upload,
        media_filter=args.type,
        dry_run=args.dry_run,
        start_movie=args.start_movie,
        start_tv=args.start_tv,
        download_dir=args.download_dir,
        output_dir=args.output_dir,
    )


if __name__ == "__main__":
    main()
