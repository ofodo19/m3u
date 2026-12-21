#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
script_events_aggregator.py

Merges a trimmed set of sports playlists into ONE file, events.json,
that the VertexStream app reads. One entry per real match, with every stream found for it.

Active sources (priority order): SportsOnline, Reproductor Web, Skibid, Formatura Maxi.

Per event: sport, league, home/away team (+logos), start time (UTC, ISO + epoch ms),
expected duration, a "live_hint" flag and a list of streams ({type, url, headers, label, ...}).
The app decides Live / Recent / Upcoming from `start_ms` + `duration_min` and its own clock.

Times in the source playlists are UTC (the GitHub runners run in UTC). Sources that only
give HH:MM (and optionally a weekday) are resolved to the nearest sensible date.

Usage:
    python script_events_aggregator.py                 # writes events.json
    python script_events_aggregator.py --now 2026-12-11T20:34:24Z --no-logos   # testing
Only the standard library is needed.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
OUTPUT = ROOT / "events.json"
LOGO_CACHE = ROOT / "team_logos_cache.json"
UTC = timezone.utc

# Keep events until this long after the expected end (feeds the app's "Recent" tab).
KEEP_AFTER_END_MIN = 360
# --- how the awkward sources are handled (all overridable from the workflow's env: block) ---
# EVENTS_DISABLED_SOURCES  comma separated source ids to leave out entirely (default: none)
# RBTV_MODE      fallback (default) = RBTV is only ever an extra, last-ranked server on a match that
#                already has another source; it never makes an event on its own and is never first.
#                Its links are web pages, not video, so they are a last resort. full | off also work.
# CHANNELS_MODE  sport (default) = only sports TV channels from tv247us/tvnow247, all | off also work.
# CHANNEL_MAX_AGE_HOURS  channel lists whose newest token is older than this are ignored (default 6).
DISABLED_SOURCES = {x.strip() for x in os.environ.get("EVENTS_DISABLED_SOURCES", "").split(",") if x.strip()}
RBTV_MODE = os.environ.get("RBTV_MODE", "fallback").strip().lower()
CHANNELS_MODE = os.environ.get("CHANNELS_MODE", "sport").strip().lower()
CHANNEL_MAX_AGE_HOURS = float(os.environ.get("CHANNEL_MAX_AGE_HOURS", "6"))
if RBTV_MODE == "off":
    DISABLED_SOURCES.add("rbtv")
if CHANNELS_MODE == "off":
    DISABLED_SOURCES.update({"tv247us", "tvnow247"})
# EMBED_MODE     allowed (default) = streams of type "embed" (web pages the app can only open in a WebView,
#                which crashes Android TV / devices without a working WebView) are kept ONLY for the sources
#                listed in EMBED_ALLOWED_SOURCES. none = drop every embed. all = old behaviour (keep all).
# EMBED_ALLOWED_SOURCES  comma separated source ids allowed to stay as embeds (default: sportsonline)
# DEFAULT_STREAM_SOURCE  source whose stream is listed first in every event, i.e. the app's default server
#                (default: sportsonline)
EMBED_MODE = os.environ.get("EMBED_MODE", "allowed").strip().lower()
EMBED_ALLOWED_SOURCES = {x.strip() for x in os.environ.get("EMBED_ALLOWED_SOURCES", "sportsonline").split(",") if x.strip()}
DEFAULT_STREAM_SOURCE = os.environ.get("DEFAULT_STREAM_SOURCE", "sportsonline").strip()
CHANNEL_SOURCES = {"tv247us": "lista_tv247us.m3u", "tvnow247": "lista_tvnow247.m3u"}
SPORT_CHANNEL_RE = re.compile(
    r"sport|espn|bein|dazn|tnt\b|eurosport|nfl|nba|nhl|mlb|\bf1\b|golf|tennis|tenis|premier|laliga|"
    r"supersport|setanta|willow|viaplay|eleven|sky\s*cricket|fight|wwe|ufc|racing|motogp|cricket|"
    r"match\s*(tv|premier)|canal\+|movistar|digi\b|arena|sony\s*(ten|sports)|star\s*sports|\bbt\b", re.I)


def channel_wanted(title: str, group: str = "") -> bool:
    return CHANNELS_MODE == "all" or bool(SPORT_CHANNEL_RE.search(title or ""))


def channel_logo(url: Optional[str]) -> Optional[str]:
    """tv247/tvnow247 list ~820 logos as logo.clearbit.com/<domain>; Clearbit's free logo service was
    retired, so serve the same site's icon from Google's favicon service instead (no key needed)."""
    if not url:
        return None
    m = re.match(r"https?://logo\.clearbit\.com/([^/?#]+)", url)
    return f"https://www.google.com/s2/favicons?domain={m.group(1)}&sz=128" if m else url


def channel_list_ts(path: Path) -> Optional[datetime]:
    """Newest 'ts' inside the base64 tokens of a tv247us/tvnow247 list (when it was generated)."""
    if not path.exists():
        return None
    newest = None
    for tok in re.findall(r"token=([A-Za-z0-9_\-]+)", path.read_text(encoding="utf-8", errors="replace")):
        try:
            ts = json.loads(base64.urlsafe_b64decode(tok + "=" * (-len(tok) % 4))).get("ts")
        except (ValueError, json.JSONDecodeError, AttributeError):
            continue
        if isinstance(ts, (int, float)) and (newest is None or ts > newest):
            newest = ts
    return datetime.fromtimestamp(newest / 1000, UTC) if newest else None
MAX_STREAMS_PER_EVENT = 14
THESPORTSDB_KEY = "123"  # public test key of TheSportsDB (free tier)

DURATION_MIN = {
    "football": 120, "basketball": 150, "american-football": 200, "hockey": 165,
    "baseball": 200, "cricket": 240, "tennis": 180, "fighting": 240, "golf": 360,
    "motorsport": 150, "rugby": 110, "volleyball": 120, "handball": 100, "padel": 120,
    "other": 150,
}

SOURCE_NAMES = {
    "sportsonline": "SportsOnline",
    "reproductor_web": "Reproductor Web",
    "skibid": "Skibid",
    "formaturamaxi": "Formatura Maxi",
    # kept for any residual env / merge edge cases
    "fancode": "FanCode", "ppv": "PPV", "ak47": "AK47", "streamed": "Streamed",
    "rbtv": "RBTV", "playtorrio": "PlayTorrio", "daddylive": "DaddyLive",
    "zicotv": "ZicoTV", "icastresana": "Icastresana", "tv247us": "TV247US",
    "tvnow247": "TVNow247", "golxu": "Golxu", "arena4viewer": "Arena4Viewer",
    "acestream": "AceStream", "ipfs": "IPFS",
}
# Lower = shown first. Direct HLS sources first, then embed pages.
SOURCE_PRIORITY = {
    "sportsonline": 1,
    "reproductor_web": 2,
    "skibid": 3,
    "formaturamaxi": 4,
    "fancode": 50, "ppv": 50, "streamed": 50, "rbtv": 99,
    "ak47": 50, "playtorrio": 50, "daddylive": 50, "zicotv": 50,
    "golxu": 50, "tv247us": 50, "tvnow247": 50, "icastresana": 50,
    "arena4viewer": 50, "acestream": 50, "ipfs": 50,
}

# --------------------------------------------------------------------------- stale-source guard
# A source list that stopped refreshing must not keep showing old matches as "live".
# Freshness comes from the last timestamp in the scraper's own log (mtime is useless on CI
# checkouts). Sources whose entries carry a real kick-off time can tolerate an older list;
# "live-only" sources (no kick-off time, listed = on air now) cannot.
SOURCE_LOGS = {
    "rbtv": "lista_rbtv_futbol.log",
    "sportsonline": "lista_sportsonline.log",
    "streamed": "lista_streamed.log",
    "ppv": "lista_ppv.log",
    "fancode": "lista_fancode.log",
    "ak47": "lista_ak47sports.log",
}
MAX_AGE_HOURS_TIMED = 36      # rbtv, sportsonline, streamed, playtorrio
MAX_AGE_HOURS_LIVE_ONLY = 3   # fancode, ppv, ak47
LIVE_ONLY_SOURCES = {"fancode", "ppv", "ak47"}
LOG_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2})")
PPV_WINDOW_RE = re.compile(r"/(\d{10})/(\d{10})(?:/|$)")


def log_last_run(path: Path) -> Optional[datetime]:
    """Timestamp (UTC) of the last dated line in a scraper log, or None."""
    if not path.exists():
        return None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None
    for line in reversed(lines):
        m = LOG_TS_RE.match(line.strip())
        if m:
            try:
                return datetime.strptime(f"{m.group(1)} {m.group(2)}", "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
            except ValueError:
                return None
    return None


def source_freshness(source: str, now: datetime) -> tuple:
    """-> (age_hours or None, max_hours, stale?)  Unknown age is never treated as stale."""
    max_h = MAX_AGE_HOURS_LIVE_ONLY if source in LIVE_ONLY_SOURCES else MAX_AGE_HOURS_TIMED
    ts = None
    if source == "playtorrio":
        try:
            raw = json.loads((ROOT / "playtorrio_events.json").read_text(encoding="utf-8")).get("generated_at")
            if raw:
                ts = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=UTC)
        except (OSError, ValueError, json.JSONDecodeError):
            ts = None
    elif source in SOURCE_LOGS:
        ts = log_last_run(ROOT / SOURCE_LOGS[source])
    elif source in CHANNEL_SOURCES:
        ts = channel_list_ts(ROOT / CHANNEL_SOURCES[source])
        max_h = CHANNEL_MAX_AGE_HOURS
    if ts is None:
        return None, max_h, False
    age_h = max((now - ts).total_seconds() / 3600.0, 0.0)
    return age_h, max_h, age_h > max_h


def ppv_token_expired(url: str, now: datetime) -> bool:
    """PPV links embed their validity window (/from/until/); past `until` they are dead."""
    m = PPV_WINDOW_RE.search(url)
    return bool(m) and int(m.group(2)) < now.timestamp()


# --------------------------------------------------------------------------- sport detection

SPORT_RULES = [
    ("american-football", ("american football", "american-football", "nfl", "ncaaf", "college football", "cfl", "futbol americano", "fútbol americano")),
    ("basketball", ("basket", "nba", "wnba", "euroleague", "baloncesto", "ncaab", "fiba")),
    ("hockey", ("hockey", "nhl", "khl")),
    ("baseball", ("baseball", "mlb", "beisbol", "béisbol")),
    ("cricket", ("cricket", "ipl", "t20")),
    ("tennis", ("tennis", "tenis", "atp", "wta", "wimbledon")),
    ("fighting", ("boxing", "boxeo", "mma", "ufc", "fight", "lucha", "wrestling", "wwe", "bellator")),
    ("golf", ("golf", "pga", "dp world")),
    ("padel", ("padel", "pádel")),
    ("motorsport", ("motorsport", "formula", "f1", "motogp", "nascar", "indycar", "rally")),
    ("rugby", ("rugby",)),
    ("volleyball", ("volley",)),
    ("handball", ("handball", "balonmano")),
    ("football", ("football", "soccer", "futbol", "fútbol", "calcio", "laliga", "premier league",
                  "bundesliga", "serie a", "ligue 1", "champions league", "europa league")),
]
_SPORT_RX = [(sport, re.compile(r"(?<![a-z0-9])(?:" + "|".join(re.escape(k) for k in kws) + ")", re.I))
             for sport, kws in SPORT_RULES]
SPORT_WORDS = {"golf", "boxing", "boxeo", "padel", "tennis", "mma", "ufc", "f1", "wwe", "cricket", "rugby", "hockey"}


def detect_sport(*hints: Optional[str], default: str = "other") -> str:
    text = " | ".join(h for h in hints if h)
    if text:
        for sport, rx in _SPORT_RX:
            if rx.search(text):
                return sport
    return default


# --------------------------------------------------------------------------- text helpers

_FOLD = str.maketrans({"ł": "l", "Ł": "L", "đ": "d", "Đ": "D", "ø": "o", "Ø": "O", "æ": "ae", "Æ": "AE",
                       "œ": "oe", "Œ": "OE", "ß": "ss", "ð": "d", "Ð": "D", "þ": "th", "Þ": "Th", "ı": "i"})


def deaccent(s: str) -> str:
    s = unicodedata.normalize("NFKC", s).translate(_FOLD)
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def clean_name(n: Optional[str]) -> Optional[str]:
    """Display name: full-width chars -> ascii, '(W)' -> 'Women', collapse spaces."""
    if not n:
        return n
    n = unicodedata.normalize("NFKC", n)
    n = re.sub(r"\s*\((?:w|women)\)\s*$", " Women", n, flags=re.I)
    return re.sub(r"\s+", " ", n).strip()


STOP_TOKENS = {
    "fc", "cf", "sc", "ac", "as", "sv", "fk", "sk", "bk", "if", "cd", "ud", "sd", "rc", "afc",
    "ssc", "us", "fsv", "vfb", "vfl", "tsg", "de", "da", "do", "del", "the", "club", "calcio",
    "futbol", "football", "1",
}


def team_tokens(name: str) -> list:
    s = deaccent(name or "").lower().replace("&", " ").replace("'", "")
    s = re.sub(r"\blos angeles\b|\bl\.\s?a\.", " la ", s)
    s = re.sub(r"\(w\)|\bwomen\b|\bfemale\b|\bfemenino\b|\bfeminine\b", " w ", s)
    toks = [t for t in re.split(r"[^a-z0-9]+", s) if t]
    kept = [t for t in toks if t not in STOP_TOKENS]
    return kept or toks


def _tok_match(x: str, y: str) -> bool:
    if x == y:
        return True
    if len(x) >= 4 and len(y) >= 4 and (x.startswith(y) or y.startswith(x)):
        return True
    return min(len(x), len(y)) >= 5 and SequenceMatcher(None, x, y).ratio() >= 0.8


def team_match(a: list, b: list) -> bool:
    if not a or not b or ("w" in a) != ("w" in b):
        return False
    short, long_ = (a, b) if len(a) <= len(b) else (b, a)
    return all(any(_tok_match(t, u) for u in long_) for t in short)


def title_key(title: str) -> str:
    return " ".join(team_tokens(title))


# --------------------------------------------------------------------------- M3U parsing

ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')
HEADER_CANON = {"user-agent": "User-Agent", "referer": "Referer", "referrer": "Referer", "origin": "Origin"}


def parse_m3u(path: Path) -> list:
    if not path.exists():
        print(f"[warn] missing {path.name}", file=sys.stderr)
        return []
    entries, attrs, title, opts = [], None, "", {}
    for raw in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.upper().startswith("#EXTINF"):
            rest = re.sub(r"^#EXTINF:[^\s,]*\s*", "", line, flags=re.I)
            attrs = dict(ATTR_RE.findall(rest))
            idx = rest.rfind('",')
            title = rest[idx + 2:].strip() if idx >= 0 else rest.partition(",")[2].strip()
            if not title:
                title = attrs.get("tvg-name", "")
            opts = {}
        elif line.upper().startswith("#EXTVLCOPT:"):
            k, _, v = line[len("#EXTVLCOPT:"):].partition("=")
            opts[k.strip().lower()] = v.strip()
        elif line.startswith("#"):
            continue
        elif attrs is not None:
            headers = {}
            if "http-user-agent" in opts:
                headers["User-Agent"] = opts["http-user-agent"]
            for key in ("http-referrer", "http-referer"):
                if key in opts:
                    headers["Referer"] = opts[key]
            if "http-origin" in opts:
                headers["Origin"] = opts["http-origin"]
            entries.append({"attrs": attrs, "title": title, "url": line, "headers": headers})
            attrs, title, opts = None, "", {}
    return entries


def make_stream(url: str, source: str, label: str = "", lang: str = "", quality: str = "",
                headers: Optional[dict] = None) -> Optional[dict]:
    """Normalise one stream. Returns None for links the app can never play."""
    url = (url or "").strip()
    hdrs = dict(headers or {})
    if "|" in url:  # kodi style  url|User-Agent=..&Referer=..
        url, _, tail = url.partition("|")
        for pair in tail.split("&"):
            k, _, v = pair.partition("=")
            if k.strip() and v.strip():
                hdrs[HEADER_CANON.get(k.strip().lower(), k.strip())] = v.strip()
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return None  # acestream://, sop://, rtmp:// ...
    host = parts.hostname.lower()
    if host in ("127.0.0.1", "localhost", "0.0.0.0") or parts.port == 6878 or "acestream" in url.lower():
        return None  # needs a local AceStream engine
    if not url.isascii():  # accents in a path make some HTTP stacks throw before playback starts
        url = urlunsplit(urlsplit(url)._replace(path=quote(urlsplit(url).path, safe="/%:@!$&'()*+,;=-._~"),
                                                query=quote(urlsplit(url).query, safe="/%:@!$&'()*+,;=-._~?")))
        parts = urlsplit(url)
    if "@" in parts.netloc:  # strip user@ marker, it only confuses players
        url = urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
    path = urlsplit(url).path.lower()
    kind = "hls" if (".m3u8" in path or "/api/proxy/playlist" in url) else "dash" if path.endswith(".mpd") else "embed"
    out = {"type": kind, "url": url, "source": SOURCE_NAMES.get(source, source), "source_id": source}
    if label:
        out["label"] = label
    if lang:
        out["lang"] = lang
    if quality:
        out["quality"] = quality
    if hdrs:
        out["headers"] = hdrs
    return out


# --------------------------------------------------------------------------- title parsing

SEPARATORS = [
    (re.compile(r"\s+vs\.?\s+", re.I), False),
    (re.compile(r"\s+x\s+", re.I), False),
    (re.compile(r"\s+@\s+"), True),   # "Away @ Home"
    (re.compile(r"\s+v\s+", re.I), False),
]
PREFIX_RE = re.compile(r"^\s*([^:\[\]()]{2,40}?)\s*:\s+(.+)$")
QUALITY_TAGS = {"HD", "SD", "FHD", "UHD", "4K", "720P", "1080P"}
LANG_FIX = {"ENGLISH": "English", "SPANISH": "Spanish", "GERMAN": "German", "FRENCH": "French",
            "ITALIAN": "Italian", "PORTUGUESE": "Portuguese", "BRAZILIAN": "Portuguese (BR)",
            "TURKISH": "Turkish", "ARABIC": "Arabic", "POLISH": "Polish", "RUSSIAN": "Russian",
            "DUTCH": "Dutch", "EN": "English", "ES": "Spanish", "DE": "German", "FR": "French",
            "IT": "Italian", "PT": "Portuguese", "TR": "Turkish", "AR": "Arabic", "PL": "Polish"}


def pretty_lang(s: str) -> str:
    out = []
    for piece in re.split(r"\s*(?:&|/|,)\s*", s.strip()):
        key = piece.strip().upper()
        out.append(LANG_FIX.get(key, piece.strip().title()))
    return " & ".join(o for o in out if o)


def pretty_label(s: str) -> str:
    s = s.strip()
    m = re.match(r"^(SPORTTV|SPORT TV)\s*(\d+)$", s, re.I)
    if m:
        return f"Sport TV {m.group(2)}"
    m = re.match(r"^ELEVEN\s*(\d+)$", s, re.I)
    if m:
        return f"Eleven {m.group(1)}"
    return s


def split_teams(text: str):
    for rx, swap in SEPARATORS:
        parts = rx.split(text)
        if len(parts) == 2 and parts[0].strip() and parts[1].strip():
            a, b = parts[0].strip(), parts[1].strip()
            return (b, a) if swap else (a, b)
    return None, None


def parse_title(raw: str) -> dict:
    """'[19:30] NFL: Vikings @ Patriots [HD1 - ENGLISH]' -> structured pieces."""
    t = unicodedata.normalize("NFKC", raw).strip()
    info = {"time": None, "live": False, "tags": [], "label": "", "lang": "", "quality": "",
            "prefix": None, "home": None, "away": None, "core": ""}
    m = re.match(r"^\[(\d{1,2}):(\d{2})\]\s*", t)
    if m:
        info["time"] = (int(m.group(1)), int(m.group(2)))
        t = t[m.end():]
    if re.search(r"\[\s*LIVE\s*\]", t, re.I):
        info["live"] = True
        t = re.sub(r"\[\s*LIVE\s*\]", " ", t, flags=re.I)
    # tails produced by the scrapers: "- Opción 2", "--- CH 1"
    m = re.search(r"\s*[-–]\s*Opci[oó]n\s*(\d+)\s*(?=\[|$)", t, re.I)
    if m:
        info["label"] = f"Option {m.group(1)}"
        t = t[:m.start()] + " " + t[m.end():]
    m = re.search(r"\s*-{2,}\s*(CH\s*\d+)\s*$", t, re.I)
    if m:
        info["label"] = pretty_label(m.group(1).upper())
        t = t[:m.start()]
    t = re.sub(r"\((w|women)\)", " Women", t, flags=re.I)
    tags = []

    def grab(match):
        tags.append(match.group(1).strip())
        return " "
    t = re.sub(r"\[([^\]]*)\]", grab, t)
    t = re.sub(r"\(([^)]*)\)\s*$", grab, t)       # trailing "(Hockey)" / "(NBA)"
    info["tags"] = [x for x in tags if x]
    for tag in info["tags"]:
        up = tag.upper()
        if up in QUALITY_TAGS:
            info["quality"] = up
        elif " - " in tag:
            first, _, rest = tag.partition(" - ")
            info["label"] = info["label"] or pretty_label(first)
            info["lang"] = pretty_lang(rest)
        elif up in LANG_FIX:
            info["lang"] = LANG_FIX[up]
        elif not info["label"]:
            info["label"] = pretty_label(tag)
    t = re.sub(r"\s+", " ", t).strip(" -–—")
    pm = PREFIX_RE.match(t)
    if pm and len(pm.group(1).split()) <= 3:
        info["prefix"], t = pm.group(1).strip(), pm.group(2).strip()
    info["core"] = t
    info["home"], info["away"] = split_teams(t)
    return info


# --------------------------------------------------------------------------- model

@dataclass
class Raw:
    source: str
    sport: str
    title: str
    league: Optional[str] = None
    league_logo: Optional[str] = None
    home: Optional[str] = None
    away: Optional[str] = None
    home_logo: Optional[str] = None
    away_logo: Optional[str] = None
    image: Optional[str] = None
    start: Optional[datetime] = None
    start_rank: int = 9          # 0 exact timestamp, 1 weekday+time, 2 HH:MM guess
    live_hint: bool = False
    streams: list = field(default_factory=list)

    def __post_init__(self):
        self.home, self.away = clean_name(self.home), clean_name(self.away)

    @property
    def prio(self) -> int:
        return SOURCE_PRIORITY.get(self.source, 50)

    def has_teams(self) -> bool:
        return bool(self.home and self.away)


def resolve_hhmm(hh: int, mm: int, now: datetime) -> datetime:
    """HH:MM (UTC, no date) -> the occurrence nearest to now, within [now-4h, now+20h]."""
    best = None
    for off in (-1, 0, 1):
        d = (now + timedelta(days=off)).date()
        cand = datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC)
        if now - timedelta(hours=4) <= cand <= now + timedelta(hours=20):
            if best is None or abs(cand - now) < abs(best - now):
                best = cand
    if best is None:  # outside the window, still return closest future
        d = now.date()
        return datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC)
    return best


def resolve_weekday(day_name: str, hh: int, mm: int, now: datetime):
    days = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6,
            "lunes": 0, "martes": 1, "miércoles": 2, "miercoles": 2, "jueves": 3,
            "viernes": 4, "sábado": 5, "sabado": 5, "domingo": 6}
    key = day_name.strip().lower()[:3]
    if key not in days and day_name.strip().lower() in days:
        key = day_name.strip().lower()
    if key not in days:
        return None
    target = days[key]
    for off in range(0, 8):
        cand_date = (now + timedelta(days=off)).date()
        if cand_date.weekday() == target:
            return datetime(cand_date.year, cand_date.month, cand_date.day, hh, mm, tzinfo=UTC)
    return None


def ms_to_dt(v) -> Optional[datetime]:
    if v is None:
        return None
    try:
        n = int(float(v))
        if n > 1e12:
            n //= 1000
        return datetime.fromtimestamp(n, tz=UTC)
    except (TypeError, ValueError, OSError):
        return None


def build_raw(source: str, e: dict, info: dict, sport: str, **kw) -> Raw:
    a = e["attrs"]
    return Raw(
        source=source, sport=sport,
        title=info["core"] or e["title"],
        home=info["home"], away=info["away"], live_hint=info["live"] or kw.pop("live_hint", False),
        **kw,
    )


def parse_rbtv(now):
    out = []
    for e in parse_m3u(ROOT / "lista_rbtv_futbol.m3u"):
        a = e["attrs"]
        info = parse_title(e["title"])
        league = a.get("group-title") or None
        if "{" in (league or "") or "{" in e["url"]:
            continue  # upstream decode glitch in script_lista_rbtv_futbol.py (broken league + URL)
        core = info["core"]
        if league and core.lower().startswith(league.lower() + " - "):
            core = core[len(league) + 3:]
        home, away = a.get("x-home") or None, a.get("x-away") or None
        if not (home and away):
            home, away = split_teams(core)
        if not (home and away):
            continue
        start, rank = ms_to_dt(a.get("x-start")), 0
        if start is None and info["time"]:
            start, rank = resolve_hhmm(*info["time"], now), 2
        s = make_stream(e["url"], "rbtv", label="Server", headers=e["headers"])
        if not s:
            continue
        out.append(Raw(source="rbtv", sport="football", title=f"{home} vs {away}", league=league,
                       league_logo=a.get("x-league-logo") or None, home=home, away=away,
                       home_logo=a.get("x-home-logo") or None, away_logo=a.get("x-away-logo") or None,
                       start=start, start_rank=rank, streams=[s]))
    return out


def parse_sportsonline(now):
    out = []
    for e in parse_m3u(ROOT / "lista_sportsonline.m3u"):
        a = e["attrs"]
        group = a.get("group-title", "")
        if not group.lower().startswith("eventos"):
            continue  # 24/7 channels
        info = parse_title(a.get("tvg-name") or e["title"])
        start, rank = None, 9
        if info["time"]:
            day = group.split("-", 1)[-1].strip()
            start = resolve_weekday(day, *info["time"], now)
            rank = 1
            if start is None:
                start, rank = resolve_hhmm(*info["time"], now), 2
        s = make_stream(e["url"], "sportsonline", label=info["label"], lang=info["lang"], headers=e["headers"])
        if not s:
            continue
        r = build_raw("sportsonline", e, info, "football", start=start, start_rank=rank, streams=[s])
        out.append(r)
    return out



def parse_reproductor_web(now):
    """lista_reproductor_web.m3u – PHP endpoints like SportsOnline (pirlotv style).

    Titles look like: '2026-12-19 09:00 - Serie A - Sassuolo vs Parma - Canal 17 (HD)'
    """
    out = []
    for e in parse_m3u(ROOT / "lista_reproductor_web.m3u"):
        a = e["attrs"]
        raw_title = a.get("tvg-name") or e["title"] or ""
        if not raw_title:
            continue
        start, rank = None, 9
        # ISO-ish leading date+time
        m = re.match(
            r"^(\d{4}-\d{2}-\d{2})\s+(\d{1,2}):(\d{2})\s*[-–]\s*(.+)$",
            raw_title.strip(),
        )
        core = raw_title
        league = a.get("group-title") or None
        if m:
            y, mo, d = map(int, m.group(1).split("-"))
            hh, mm = int(m.group(2)), int(m.group(3))
            rest = m.group(4).strip()
            try:
                start = datetime(y, mo, d, hh, mm, tzinfo=UTC)
                rank = 0
            except ValueError:
                start = None
            # rest often: "Serie A - Team vs Team - Canal N (HD)"
            parts = re.split(r"\s[-–]\s", rest)
            if len(parts) >= 2:
                league = league or parts[0].strip()
                # drop trailing canal / option tags for the match core
                team_part = parts[1].strip()
                for p in parts[2:]:
                    if re.search(r"(?i)canal|opci[oó]n|server|hd\b|sd\b", p):
                        continue
                    if " vs " in p.lower() or " x " in p.lower():
                        team_part = p.strip()
                core = team_part
            else:
                core = rest
        info = parse_title(core if start else raw_title)
        if info["time"] and start is None:
            start, rank = resolve_hhmm(*info["time"], now), 2
        label = info["label"] or "Reproductor Web"
        s = make_stream(
            e["url"], "reproductor_web",
            label=label, lang=info["lang"], quality=info["quality"],
            headers=e["headers"],
        )
        if not s:
            continue
        sport = detect_sport(league or "", info["prefix"], info["core"] or core, default="football")
        title = info["core"] or core
        if info["home"] and info["away"]:
            title = f"{info['home']} vs {info['away']}"
        out.append(Raw(
            source="reproductor_web", sport=sport,
            title=title, league=league,
            home=info["home"], away=info["away"],
            start=start, start_rank=rank,
            streams=[s],
        ))
    return out


def parse_streamed(now):
    out = []
    for e in parse_m3u(ROOT / "lista_streamed.m3u"):
        a = e["attrs"]
        info = parse_title(a.get("tvg-name") or e["title"])
        if not info["core"]:
            continue
        start = ms_to_dt(a.get("x-start"))
        rank = 0 if start else 9
        if start is None and info["time"]:
            start, rank = resolve_hhmm(*info["time"], now), 2
        s = make_stream(e["url"], "streamed", label=info["label"], lang=info["lang"], quality=info["quality"], headers=e["headers"])
        if not s:
            continue
        sport = detect_sport(a.get("group-title"), info["prefix"], default="football")
        out.append(Raw(source="streamed", sport=sport, title=info["core"], home=info["home"], away=info["away"],
                       start=start, start_rank=rank, streams=[s]))
    return out


def parse_ppv(now):
    out = []
    for e in parse_m3u(ROOT / "lista_ppv.m3u"):
        if ppv_token_expired(e["url"], now):
            continue
        a = e["attrs"]
        info = parse_title(a.get("tvg-name") or e["title"])
        if not info["core"]:
            continue
        s = make_stream(e["url"], "ppv", label=info["label"], lang=info["lang"], headers=e["headers"])
        if not s:
            continue
        sport = detect_sport(a.get("group-title"), info["prefix"], default="other")
        out.append(Raw(source="ppv", sport=sport, title=info["core"], home=info["home"], away=info["away"],
                       live_hint=True, streams=[s]))
    return out


def parse_fancode(now):
    out = []
    for e in parse_m3u(ROOT / "lista_fancode.m3u"):
        a = e["attrs"]
        info = parse_title(a.get("tvg-name") or e["title"])
        if not info["core"]:
            continue
        s = make_stream(e["url"], "fancode", label=info["label"], headers=e["headers"])
        if not s:
            continue
        sport = detect_sport(a.get("group-title"), default="other")
        out.append(Raw(source="fancode", sport=sport, title=info["core"], home=info["home"], away=info["away"],
                       image=a.get("tvg-logo") or None, live_hint=info["live"] or True, streams=[s]))
    return out


def parse_ak47(now):
    out = []
    for e in parse_m3u(ROOT / "lista_ak47sports.m3u"):
        a = e["attrs"]
        name = a.get("tvg-name") or e["title"]
        if not re.search(r"\svs\.?\s", name, re.I):
            continue  # the file is mostly 24/7 channels + VOD; only keep "A vs B" events
        info = parse_title(name)
        s = make_stream(e["url"], "ak47", label=info["label"], headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title", "")
        out.append(Raw(source="ak47", sport=detect_sport(group, info["prefix"], default="other"),
                       title=info["core"], league=None, home=info["home"], away=info["away"],
                       live_hint=True, streams=[s]))
    return out


def parse_playtorrio(now):
    path = ROOT / "playtorrio_events.json"
    if not path.exists():
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return []
    out = []
    for ev in data.get("events", []):
        start = ms_to_dt(ev.get("timestamp"))
        if start is None or abs(start - now) > timedelta(hours=36):
            continue  # stale snapshot (the repo file sometimes keeps old timestamps)
        info = parse_title(ev.get("title", ""))
        streams = []
        for src in ev.get("sources", []):
            s = make_stream(src.get("url", ""), "playtorrio", label=src.get("channel") or src.get("name", ""),
                            lang=re.sub(r"^[^\w]*", "", src.get("country", "")).strip())
            if s:
                streams.append(s)
        if not streams or not info["core"]:
            continue
        out.append(Raw(source="playtorrio", sport=detect_sport(ev.get("league"), default="football"),
                       title=info["core"], league=ev.get("league") or None, home=info["home"], away=info["away"],
                       start=start, start_rank=0, streams=streams))
    return out



def parse_daddylive(now):
    """lista_daddylive_deportes.m3u – event titles with [HH:MM] Team vs Team."""
    out = []
    for e in parse_m3u(ROOT / "lista_daddylive_deportes.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        info = parse_title(title)
        if not info["home"] or not info["away"]:
            continue
        start, rank = None, 9
        if info["time"]:
            start, rank = resolve_hhmm(*info["time"], now), 2
        group = a.get("group-title") or ""
        sport = detect_sport(group, info["prefix"], default="football")
        s = make_stream(e["url"], "daddylive", label=info["label"] or "Link",
                        lang=info["lang"], quality=info["quality"], headers=e["headers"])
        if not s:
            continue
        out.append(Raw(
            source="daddylive", sport=sport,
            title=f"{info['home']} vs {info['away']}",
            league=group.replace("Eventos En Vivo - ", "").strip() or None,
            home=info["home"], away=info["away"],
            start=start, start_rank=rank,
            live_hint=info["live"] or (start is None),
            streams=[s],
        ))
    return out


def parse_zicotv(now):
    """lista_zicotv.m3u – keep only match-style titles (vs / @ / Team - Team)."""
    out = []
    for e in parse_m3u(ROOT / "lista_zicotv.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        # Skip pure channel names (no match separator)
        if not re.search(r"\s+(?:vs\.?|x|@|-)\s+", title, re.I):
            continue
        info = parse_title(title)
        if not info["home"] or not info["away"]:
            # try "Team - Team" which split_teams may miss if no vs/@
            m = re.search(r"^(.+?)\s+-\s+(.+)$", info["core"] or title)
            if m:
                info["home"], info["away"] = m.group(1).strip(), m.group(2).strip()
                info["core"] = f"{info['home']} vs {info['away']}"
            else:
                continue
        group = a.get("group-title") or ""
        sport = detect_sport(group, info["prefix"], title, default="other")
        s = make_stream(e["url"], "zicotv", label=info["label"] or "ZicoTV",
                        lang=info["lang"], quality=info["quality"], headers=e["headers"])
        if not s:
            continue
        out.append(Raw(
            source="zicotv", sport=sport,
            title=info["core"] or f"{info['home']} vs {info['away']}",
            league=group or None,
            home=info["home"], away=info["away"],
            live_hint=True,  # listed = currently airing
            streams=[s],
        ))
    return out



def parse_formaturamaxi(now):
    """lista_formaturamaxi.m3u – 24/7 channels that sometimes carry live matches."""
    out = []
    for e in parse_m3u(ROOT / "lista_formaturamaxi.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        s = make_stream(e["url"], "formaturamaxi", label=title, headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        sport = detect_sport(group, title, default="other")
        out.append(Raw(
            source="formaturamaxi", sport=sport,
            title=title, league=group or None,
            live_hint=True, streams=[s],
        ))
    return out


def parse_skibid(now):
    """lista_skibid.m3u – sports channels (sometimes live matches)."""
    out = []
    for e in parse_m3u(ROOT / "lista_skibid.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        s = make_stream(e["url"], "skibid", label=title, headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        out.append(Raw(
            source="skibid", sport=detect_sport(group, title, default="football"),
            title=title, league=group or None,
            live_hint=True, streams=[s],
        ))
    return out


def parse_tv247us(now):
    """lista_tv247us.m3u – 24/7 channels."""
    out = []
    for e in parse_m3u(ROOT / "lista_tv247us.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        if not channel_wanted(title):
            continue
        s = make_stream(e["url"], "tv247us", label=title, headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        out.append(Raw(
            source="tv247us", sport=detect_sport(group, title, default="other"),
            title=title, league=group or None, image=channel_logo(a.get("tvg-logo")),
            live_hint=True, streams=[s],
        ))
    return out


def parse_tvnow247(now):
    """lista_tvnow247.m3u – 24/7 channels."""
    out = []
    for e in parse_m3u(ROOT / "lista_tvnow247.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        if not channel_wanted(title):
            continue
        s = make_stream(e["url"], "tvnow247", label=title, headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        out.append(Raw(
            source="tvnow247", sport=detect_sport(group, title, default="other"),
            title=title, league=group or None, image=channel_logo(a.get("tvg-logo")),
            live_hint=True, streams=[s],
        ))
    return out


def parse_golxu(now):
    """lista_golxu.m3u – timed event titles."""
    out = []
    for e in parse_m3u(ROOT / "lista_golxu.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        info = parse_title(title)
        # Golxu titles often start with date: "2026-09-27 21:00 - Team vs Team"
        start, rank = None, 9
        m = re.match(r"^(\d{4}-\d{2}-\d{2})\s+(\d{1,2}):(\d{2})\s*[-–]\s*(.+)$", title.strip())
        if m:
            try:
                start = datetime.strptime(f"{m.group(1)} {m.group(2)}:{m.group(3)}", "%Y-%m-%d %H:%M").replace(tzinfo=UTC)
                rank = 0
                title = m.group(4).strip()
                info = parse_title(title)
            except ValueError:
                pass
        if info["time"] and start is None:
            start, rank = resolve_hhmm(*info["time"], now), 2
        if not info["core"] and not (info["home"] and info["away"]):
            info["core"] = title
        s = make_stream(e["url"], "golxu", label=info["label"] or "Golxu",
                        lang=info["lang"], headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        out.append(Raw(
            source="golxu",
            sport=detect_sport(group, info["prefix"], title, default="football"),
            title=info["core"] or title,
            league=group.replace("Golxu - ", "").strip() or None,
            home=info["home"], away=info["away"],
            start=start, start_rank=rank,
            live_hint=info["live"] or (start is None),
            streams=[s],
        ))
    return out


def parse_icastresana(now):
    """lista_icastresana.m3u – events + channels (AceStream links are dropped by make_stream)."""
    out = []
    for e in parse_m3u(ROOT / "lista_icastresana.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        info = parse_title(title)
        start, rank = None, 9
        if info["time"]:
            start, rank = resolve_hhmm(*info["time"], now), 2
        s = make_stream(e["url"], "icastresana", label=info["label"] or "Icastresana",
                        headers=e["headers"])
        if not s:
            continue  # drops AceStream
        out.append(Raw(
            source="icastresana",
            sport=detect_sport(a.get("group-title"), info["prefix"], title, default="other"),
            title=info["core"] or title,
            home=info["home"], away=info["away"],
            start=start, start_rank=rank,
            live_hint=info["live"] or True,
            streams=[s],
        ))
    return out


def parse_arena4viewer(now):
    """arena4viewer.m3u – events (mostly AceStream → will be filtered)."""
    out = []
    for e in parse_m3u(ROOT / "arena4viewer.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title or title.strip().startswith("AV") and " - " not in title:
            continue
        info = parse_title(title)
        start, rank = None, 9
        # titles like: AV 7 - SOCCER - SPANISH LEAGUE - ELCHE-SEVILLA [11/12/2026 - 21:00 CET]
        m = re.search(r"\[(\d{1,2})/(\d{1,2})/(\d{4})\s*[-–]\s*(\d{1,2}):(\d{2})", title)
        if m:
            try:
                d, mo, y, hh, mm = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4)), int(m.group(5))
                start = datetime(y, mo, d, hh, mm, tzinfo=UTC)
                rank = 0
            except ValueError:
                pass
        s = make_stream(e["url"], "arena4viewer", label=info["label"] or "Arena4Viewer",
                        headers=e["headers"])
        if not s:
            continue
        group = a.get("group-title") or ""
        out.append(Raw(
            source="arena4viewer",
            sport=detect_sport(group, info["prefix"], title, default="other"),
            title=info["core"] or title,
            home=info["home"], away=info["away"],
            start=start, start_rank=rank,
            live_hint=info["live"] or (start is None),
            streams=[s],
        ))
    return out


def parse_acestream(now):
    """canales_acestream.m3u + lista_scraper_acestream_api.m3u – AceStream only (usually empty after filter)."""
    out = []
    for fname in ("canales_acestream.m3u", "lista_scraper_acestream_api.m3u"):
        for e in parse_m3u(ROOT / fname):
            a = e["attrs"]
            title = a.get("tvg-name") or e["title"]
            if not title:
                continue
            s = make_stream(e["url"], "acestream", label=title, headers=e["headers"])
            if not s:
                continue
            out.append(Raw(
                source="acestream", sport=detect_sport(title, default="other"),
                title=title, live_hint=True, streams=[s],
            ))
    return out


def parse_ipfs(now):
    """ipfs_io.m3u – channels."""
    out = []
    for e in parse_m3u(ROOT / "ipfs_io.m3u"):
        a = e["attrs"]
        title = a.get("tvg-name") or e["title"]
        if not title:
            continue
        s = make_stream(e["url"], "ipfs", label=title, headers=e["headers"])
        if not s:
            continue
        out.append(Raw(
            source="ipfs", sport=detect_sport(title, default="other"),
            title=title, live_hint=True, streams=[s],
        ))
    return out


PARSERS = [
    parse_sportsonline,      # default / highest priority
    parse_reproductor_web,   # PHP endpoints, same style as SportsOnline
    parse_skibid,            # clean direct HLS
    parse_formaturamaxi,     # clean direct HLS
]


# --------------------------------------------------------------------------- merging

@dataclass
class Group:
    key: str
    sport: str
    title: str
    league: Optional[str] = None
    home: Optional[str] = None
    away: Optional[str] = None
    home_logo: Optional[str] = None
    away_logo: Optional[str] = None
    league_logo: Optional[str] = None
    image: Optional[str] = None
    start: Optional[datetime] = None
    start_rank: int = 9
    start_source_prio: int = 50  # SOURCE_PRIORITY of the stream that supplied `start`
    live_hint: bool = False
    streams: list = field(default_factory=list)
    sources: set = field(default_factory=set)

    def absorb(self, r: Raw):
        self.sources.add(r.source)
        if r.start:
            new_prio = SOURCE_PRIORITY.get(r.source, 50)
            take = False
            if self.start is None:
                take = True
            elif r.start_rank < self.start_rank:
                # Better precision — but do not let a low-priority "exact" stamp
                # overwrite a high-priority kickoff when they disagree by >2h
                # (e.g. Reproductor Web 15:00 stamping over SportsOnline 20:00).
                delta_h = abs((r.start - self.start).total_seconds()) / 3600.0
                if new_prio <= self.start_source_prio or delta_h <= 2.0:
                    take = True
            elif r.start_rank == self.start_rank and new_prio < self.start_source_prio:
                take = True
            if take:
                self.start = r.start
                self.start_rank = r.start_rank
                self.start_source_prio = new_prio
        if r.live_hint:
            self.live_hint = True
        if r.league and not self.league:
            self.league = r.league
        if r.home and not self.home:
            self.home = r.home
        if r.away and not self.away:
            self.away = r.away
        if r.home_logo and not self.home_logo:
            self.home_logo = r.home_logo
        if r.away_logo and not self.away_logo:
            self.away_logo = r.away_logo
        if r.league_logo and not self.league_logo:
            self.league_logo = r.league_logo
        if r.image and not self.image:
            self.image = r.image
        for s in r.streams:
            if len(self.streams) >= MAX_STREAMS_PER_EVENT:
                break
            if any(x["url"] == s["url"] for x in self.streams):
                continue
            self.streams.append(s)


def merge(raws: list) -> list:
    groups: list[Group] = []
    for r in sorted(raws, key=lambda x: x.prio):
        matched = None
        if r.has_teams():
            for g in groups:
                if g.sport != r.sport:
                    continue
                if team_match(team_tokens(g.home or ""), team_tokens(r.home or "")) and \
                   team_match(team_tokens(g.away or ""), team_tokens(r.away or "")):
                    matched = g
                    break
                if team_match(team_tokens(g.home or ""), team_tokens(r.away or "")) and \
                   team_match(team_tokens(g.away or ""), team_tokens(r.home or "")):
                    matched = g
                    break
        if matched is None and r.title:
            tk = title_key(r.title)
            for g in groups:
                if g.sport == r.sport and title_key(g.title) == tk:
                    matched = g
                    break
        if matched is None:
            matched = Group(
                key=title_key(r.title) or r.title, sport=r.sport, title=r.title,
                league=r.league, home=r.home, away=r.away,
                home_logo=r.home_logo, away_logo=r.away_logo,
                league_logo=r.league_logo, image=r.image,
                start=r.start, start_rank=r.start_rank,
                start_source_prio=SOURCE_PRIORITY.get(r.source, 50),
                live_hint=r.live_hint,
            )
            groups.append(matched)
        matched.absorb(r)
    return groups


# --------------------------------------------------------------------------- popularity ranking
# Lower tier = listed first. Matches inside one tier stay in kick-off order (live ones first).
# Edit the lists below to change the order; each regex is tested against the deaccented league name.
LEAGUE_TIERS = [
    (0, r"(english|england).*premier league|^premier league$|\bepl\b"),
    (1, r"^(uefa )?champions league|world cup|\beuro(pean championship)?\b 20|copa america|africa cup|nations league"),
    (2, r"la ?liga(?! 2)|spanish la liga|primera division"),
    (3, r"bundesliga(?! 2)|german bundesliga"),
    (4, r"serie a\b|italian serie a"),
    (5, r"ligue 1|french ligue 1"),
    (6, r"europa (league|conference)|conference league"),
    (7, r"england|english|\befl\b|championship|fa cup|carabao|league (one|two)|\bwsl\b|premier league 2"),
    (8, r"spanish|spain|copa del rey|segunda|supercopa|la liga 2"),
    (9, r"french|france|coupe de france|ligue 2"),
    (10, r"german|germany|dfb|2\. ?bundesliga"),
    (11, r"portug|primeira|primeria|liga portugal|taca"),
    (12, r"italian|italy|coppa italia|serie b"),
    (13, r"eredivisie|dutch|netherlands|scottish|scotland|turkish|super lig|belgian|pro league|mls|major league soccer|saudi|"
         r"brasileir|brazil|argentin|libertadores|sudamericana|liga mx|mexic"),
]
SPORT_TIERS = [  # when the league did not match: football 30, then the other big sports
    (31, r"nba|basketball"), (32, r"nfl|american.football"), (33, r"formula|\bf1\b|motorsport|motogp"),
    (34, r"ufc|fighting|boxing|\bmma\b|wwe"), (35, r"nhl|hockey"), (36, r"mlb|baseball"),
    (37, r"tennis|tenis"), (38, r"rugby|cricket|golf|volleyball|handball|padel"),
]
COUNTRY_ORDER = ["GB", "UK", "ES", "FR", "DE", "PT", "IT", "US", "NL", "BR", "AR", "MX", "TR", "SA", "BE", "SE"]  # channel groups
CLUB_TIERS = [  # only used for football events whose league name is missing or generic
    (0, ("arsenal", "chelsea", "liverpool", "manchester city", "man city", "manchester united", "man united", "tottenham",
         "newcastle", "aston villa", "west ham", "brighton", "everton", "fulham", "crystal palace", "wolves", "brentford",
         "nottingham forest", "bournemouth", "leeds", "burnley", "sunderland")),
    (2, ("real madrid", "barcelona", "atletico madrid", "sevilla", "real sociedad", "villarreal", "athletic club", "valencia", "betis")),
    (3, ("bayern", "dortmund", "leverkusen", "leipzig", "frankfurt", "stuttgart")),
    (4, ("juventus", "inter milan", "internazionale", "ac milan", "napoli", "roma", "lazio", "atalanta", "fiorentina")),
    (5, ("paris saint", "psg", "marseille", "lyon", "monaco", "lille")),
    (11, ("benfica", "sporting cp", "sporting lisbon", "fc porto", "braga")),
]
_LEAGUE_RX = [(t, re.compile(rx, re.I)) for t, rx in LEAGUE_TIERS]
_CLUB_RX = [(t, re.compile(r"\b(?:" + "|".join(re.escape(c) for c in clubs) + r")\b")) for t, clubs in CLUB_TIERS]
_SPORT_TIER_RX = [(t, re.compile(rx, re.I)) for t, rx in SPORT_TIERS]
_GENERIC_LEAGUE = re.compile(r"^(soccer|football|futbol|deportes?.*|eventos.*|basketball|hockey)\W*$", re.I)


def popularity_tier(ev: dict) -> int:
    league = deaccent(ev.get("league") or "").lower().strip()
    sport = ev.get("sport") or "other"
    is_country_group = bool(re.fullmatch(r"[A-Z]{2}|WW", ev.get("league") or ""))
    if league and not is_country_group:
        for tier, rx in _LEAGUE_RX:
            if rx.search(league):
                return tier
    title = ev.get("title") or ""
    if "🏈" in title:   # some sources file American football under "football"
        return 32
    if "🏀" in title:
        return 31
    if sport == "football" and not is_country_group:
        teams = " ".join(deaccent(ev.get(k) or "").lower() for k in ("home", "away"))
        if teams.strip():
            for tier, rx in _CLUB_RX:
                if rx.search(teams):
                    return tier
    if sport == "football":
        return 30 if not is_country_group else 40 + _country_rank(ev.get("league"))
    for tier, rx in _SPORT_TIER_RX:
        if rx.search(f"{league} {sport}"):
            return tier
    if is_country_group:
        return 40 + _country_rank(ev.get("league"))
    return 39


def _country_rank(code: Optional[str]) -> int:
    return COUNTRY_ORDER.index(code) if code in COUNTRY_ORDER else len(COUNTRY_ORDER)


def build_event(g: Group) -> dict:
    streams = sorted(g.streams, key=lambda s: (s["source_id"] != DEFAULT_STREAM_SOURCE, s.get("type") == "embed", s["url"].startswith("http://"), SOURCE_PRIORITY.get(s["source_id"], 50), s.get("label") or ""))  # DEFAULT_STREAM_SOURCE (SportsOnline) is the default server; then direct video, https before http, then web pages
    start_ms = int(g.start.timestamp() * 1000) if g.start else None
    duration = DURATION_MIN.get(g.sport, 150)
    return {
        "id": hashlib.sha1(f"{g.sport}|{g.title}|{start_ms}".encode()).hexdigest()[:12],
        "sport": g.sport,
        "title": g.title,
        "league": g.league,
        "home": g.home,
        "away": g.away,
        "home_logo": g.home_logo,
        "away_logo": g.away_logo,
        "league_logo": g.league_logo,
        "image": g.image or g.league_logo or g.home_logo,  # always give the app one picture to show
        "start_ms": start_ms,
        "start_iso": g.start.strftime("%Y-%m-%dT%H:%M:%SZ") if g.start else None,
        "duration_min": duration,
        "live_hint": g.live_hint,
        "sources_count": len(g.sources),
        "streams": streams,
    }


def filter_embeds(streams: list) -> list:
    """Drop streams that need a WebView (type "embed") unless their source is allowed to stay."""
    if EMBED_MODE == "all":
        return streams
    allowed = EMBED_ALLOWED_SOURCES if EMBED_MODE == "allowed" else set()
    return [s for s in streams if s.get("type") != "embed" or s.get("source_id") in allowed]


LOGO_MISS_RETRY_DAYS = 7
LOGO_BUDGET_SECONDS = 150
LOGO_WORKERS = 4


def _lookup_team_logo(name: str) -> Optional[str]:
    try:
        url = f"https://www.thesportsdb.com/api/v1/json/{THESPORTSDB_KEY}/searchteams.php?t={quote(name)}"
        req = Request(url, headers={"User-Agent": "VertexStream/1.0"})
        with urlopen(req, timeout=8) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return None  # network/rate-limit error: not a real miss, retry next run
    for t in data.get("teams") or []:
        logo = t.get("strTeamBadge") or t.get("strTeamLogo")
        if logo:
            return logo
    return ""  # TheSportsDB answered but has no such team


def enrich_logos(events: list, now: datetime) -> int:
    cache, misses = {}, {}
    if LOGO_CACHE.exists():
        try:
            cache = json.loads(LOGO_CACHE.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            cache = {}
    misses = cache.pop("__misses__", {}) if isinstance(cache.get("__misses__"), dict) else {}
    cache.pop("__misses__", None)
    today = now.date()
    retry_after = timedelta(days=LOGO_MISS_RETRY_DAYS)

    def recently_missed(key):
        try:
            return today - datetime.fromisoformat(misses[key]).date() < retry_after
        except (KeyError, ValueError):
            return False

    todo = {}  # key -> original name, only teams that need a network lookup
    for ev in events:
        for side in ("home", "away"):
            name = ev.get(side)
            if not name or ev.get(f"{side}_logo"):
                continue
            key = deaccent(name).lower()
            if key not in cache and not recently_missed(key):
                todo[key] = name

    n = 0
    if todo:
        deadline = time.monotonic() + LOGO_BUDGET_SECONDS

        def work(item):
            key, name = item
            if time.monotonic() > deadline:
                return key, None
            return key, _lookup_team_logo(name)

        with ThreadPoolExecutor(max_workers=LOGO_WORKERS) as pool:
            for key, logo in pool.map(work, todo.items()):
                if logo:
                    cache[key] = logo
                    n += 1
                elif logo == "":
                    misses[key] = now.strftime("%Y-%m-%d")

    for ev in events:
        for side in ("home", "away"):
            name = ev.get(side)
            if name and not ev.get(f"{side}_logo"):
                logo = cache.get(deaccent(name).lower())
                if logo:
                    ev[f"{side}_logo"] = logo

    out = dict(cache)
    out["__misses__"] = {k: v for k, v in misses.items() if k not in cache}
    try:
        LOGO_CACHE.write_text(json.dumps(out, ensure_ascii=False), encoding="utf-8")
    except OSError:
        pass
    return n


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--now", help="ISO timestamp to treat as 'now' (UTC)")
    ap.add_argument("--no-logos", action="store_true")
    ap.add_argument("--no-stale-guard", action="store_true")
    ap.add_argument("--keep-untimed", action="store_true", help="keep events with no start time and no live hint")
    ap.add_argument("--out", default=str(OUTPUT))
    args = ap.parse_args()
    now = datetime.fromisoformat(args.now.replace("Z", "+00:00")) if args.now else datetime.now(UTC)

    raws = []
    sources_status = {}
    for parser in PARSERS:
        sid = parser.__name__.replace("parse_", "")
        if sid in DISABLED_SOURCES:
            print(f"[skip] {sid:<14} disabled")
            sources_status[sid] = {"entries": 0, "used": False, "reason": "disabled"}
            continue
        try:
            got = parser(now)
        except Exception as exc:  # one broken source must never kill the whole file
            print(f"[error] {parser.__name__}: {exc!r}", file=sys.stderr)
            got = []
        age_h, max_h, stale = source_freshness(sid, now)
        status = {"entries": len(got), "age_hours": None if age_h is None else round(age_h, 1),
                  "max_age_hours": max_h, "used": True}
        if stale and not args.no_stale_guard:
            status["used"] = False
            status["reason"] = f"stale: list last refreshed {age_h:.1f}h ago (limit {max_h}h)"
            print(f"[stale] {sid:<14} {len(got):>4} entries ignored - last refreshed {age_h:.1f}h ago (limit {max_h}h)")
            got = []
        else:
            age_txt = "age unknown" if age_h is None else f"{age_h:.1f}h old"
            print(f"[info] {sid:<14} {len(got):>4} entries ({age_txt})")
        sources_status[sid] = status
        raws.extend(got)

    events = [build_event(g) for g in merge(raws)]

    removed_by_event = {}
    for ev in events:
        kept_streams = filter_embeds(ev["streams"])
        removed_by_event[ev["id"]] = len(ev["streams"]) - len(kept_streams)
        ev["streams"] = kept_streams

    if RBTV_MODE == "fallback":
        for ev in events:  # RBTV never stands alone: without another source the event is dropped
            if all(st["source_id"] == "rbtv" for st in ev["streams"]):
                ev["streams"] = []

    kept = []
    for ev in events:
        if not ev["streams"]:
            continue
        if ev["start_ms"] is None and not ev["live_hint"] and not args.keep_untimed:
            continue  # nothing tells us when it is on
        if ev["start_ms"]:
            end = ev["start_ms"] / 1000 + (ev["duration_min"] + KEEP_AFTER_END_MIN) * 60
            if end < now.timestamp():
                continue
        kept.append(ev)
    if EMBED_MODE != "all":
        removed = sum(removed_by_event.get(ev["id"], 0) for ev in kept)
        print(f"[info] embed filter ({EMBED_MODE}, allowed: {', '.join(sorted(EMBED_ALLOWED_SOURCES)) or 'none'}): "
              f"{removed} WebView streams removed from published events")
    for ev in kept:
        ev["priority"] = popularity_tier(ev)  # 0 = England Premier League ... higher = less prominent
    kept.sort(key=lambda e: (e["priority"], e["start_ms"] is None, e["start_ms"] or 0, e.get("league") or "", e["title"]))

    if not args.no_logos:
        n = enrich_logos(kept, now)
        print(f"[info] logo lookups: {n}")

    doc = {
        "version": 1,
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "total_events": len(kept),
        "sources": sources_status,
        "events": kept,
    }
    Path(args.out).write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    multi = sum(1 for e in kept if e["sources_count"] > 1)
    print(f"[done] {len(kept)} events ({multi} with streams from 2+ sources) -> {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
