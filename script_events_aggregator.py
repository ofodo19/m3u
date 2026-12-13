#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
script_events_aggregator.py

Merges the sports playlists already produced by this repo into ONE file, events.json,
that the VertexStream app reads. One entry per real match, with every stream found for it.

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
import hashlib
import json
import re
import sys
import time
import unicodedata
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
MAX_STREAMS_PER_EVENT = 14
THESPORTSDB_KEY = "123"  # public test key of TheSportsDB (free tier)

DURATION_MIN = {
    "football": 120, "basketball": 150, "american-football": 200, "hockey": 165,
    "baseball": 200, "cricket": 240, "tennis": 180, "fighting": 240, "golf": 360,
    "motorsport": 150, "rugby": 110, "volleyball": 120, "handball": 100, "padel": 120,
    "other": 150,
}

SOURCE_NAMES = {
    "fancode": "FanCode", "ppv": "PPV", "ak47": "AK47", "streamed": "Streamed",
    "sportsonline": "SportsOnline", "rbtv": "RBTV", "playtorrio": "PlayTorrio",
}
# Lower = shown first. Direct HLS sources first, then embed pages.
SOURCE_PRIORITY = {
    "rbtv": 1, "fancode": 2, "ppv": 3, "streamed": 4, "sportsonline": 5,
    "ak47": 6, "playtorrio": 7,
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
    if "@" in parts.netloc:  # strip user@ marker, it only confuses players
        url = urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))
    path = urlsplit(url).path.lower()
    kind = "hls" if ".m3u8" in path else "dash" if path.endswith(".mpd") else "embed"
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
    if best is None:  # outside the window: fall back to the closest day
        cands = [datetime((now + timedelta(days=o)).year, (now + timedelta(days=o)).month,
                          (now + timedelta(days=o)).day, hh, mm, tzinfo=UTC) for o in (-1, 0, 1)]
        best = min(cands, key=lambda c: abs(c - now))
    return best


WEEKDAYS = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"]


def resolve_weekday(day_name: str, hh: int, mm: int, now: datetime) -> Optional[datetime]:
    day_name = day_name.strip().upper()
    if day_name not in WEEKDAYS:
        return None
    target = WEEKDAYS.index(day_name)
    best = None
    for off in range(-3, 4):
        d = (now + timedelta(days=off)).date()
        if d.weekday() == target:
            cand = datetime(d.year, d.month, d.day, hh, mm, tzinfo=UTC)
            if best is None or abs(cand - now) < abs(best - now):
                best = cand
    return best


def ms_to_dt(ms) -> Optional[datetime]:
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=UTC)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


# --------------------------------------------------------------------------- source parsers

def build_raw(source, e, info, sport_default, league=None, group_hint=None, **kw) -> Raw:
    sport = detect_sport(group_hint, info.get("prefix"), " ".join(info["tags"]), league, default=sport_default)
    prefix = info.get("prefix")
    if prefix and prefix.lower() in SPORT_WORDS:
        prefix = None
    raw = Raw(
        source=source, sport=sport, title=info["core"],
        league=league or prefix or None,
        home=info["home"], away=info["away"], live_hint=info["live"] or kw.pop("live_hint", False),
        **kw,
    )
    return raw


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


def parse_streamed(now):
    out = []
    for e in parse_m3u(ROOT / "lista_streamed.m3u"):
        a = e["attrs"]
        info = parse_title(a.get("tvg-name") or e["title"])
        if not info["core"]:
            continue
        start = ms_to_dt(a.get("x-start"))
        home = a.get("x-home") or info["home"]
        away = a.get("x-away") or info["away"]
        s = make_stream(e["url"], "streamed", label=info["label"], lang=info["lang"], quality=info["quality"])
        if not s:
            continue
        sport = detect_sport(a.get("group-title"), " ".join(info["tags"]), default="other")
        r = Raw(source="streamed", sport=sport, title=info["core"], home=home, away=away,
                home_logo=a.get("x-home-logo") or None, away_logo=a.get("x-away-logo") or None,
                image=a.get("tvg-logo") or None, start=start, start_rank=0 if start else 9, streams=[s])
        out.append(r)
    return out


PPV_GROUPS = {"baloncesto": "basketball", "fútbol": "football", "futbol": "football",
              "fútbol americano": "american-football", "hockey hielo": "hockey", "hockey": "hockey",
              "lucha libre": "fighting", "boxeo": "fighting", "béisbol": "baseball", "beisbol": "baseball",
              "tenis": "tennis", "motor": "motorsport", "mma": "fighting"}


def parse_ppv(now):
    out = []
    for e in parse_m3u(ROOT / "lista_ppv.m3u"):
        a = e["attrs"]
        group = a.get("group-title", "")
        if "24/7" in group:
            continue
        info = parse_title(a.get("tvg-name") or e["title"])
        s = make_stream(e["url"], "ppv", label="PPV", headers=e["headers"])
        if not s or not info["core"]:
            continue
        if ppv_token_expired(s["url"], now):
            continue  # signed link already expired
        sport = PPV_GROUPS.get(group.strip().lower()) or detect_sport(group, " ".join(info["tags"]), default="other")
        league = next((t for t in info["tags"] if t.lower() not in SPORT_WORDS), None)
        out.append(Raw(source="ppv", sport=sport, title=info["core"], league=league,
                       home=info["home"], away=info["away"], live_hint=True, streams=[s]))
    return out


def parse_fancode(now):
    out = []
    for e in parse_m3u(ROOT / "lista_fancode.m3u"):
        a = e["attrs"]
        info = parse_title(a.get("tvg-name") or e["title"])
        s = make_stream(e["url"], "fancode", label="FanCode", lang=info["lang"], headers=e["headers"])
        if not s or not info["core"]:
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


PARSERS = [parse_rbtv, parse_sportsonline, parse_streamed, parse_ppv, parse_fancode, parse_ak47, parse_playtorrio]


# --------------------------------------------------------------------------- merging

@dataclass
class Group:
    members: list
    h: list
    a: list
    tkey: str


def sport_compatible(x: str, y: str) -> bool:
    return x == y or "other" in (x, y)


def starts_compatible(x: Raw, y: Raw) -> bool:
    if not (x.start and y.start):
        return True
    if x.start_rank == 2 or y.start_rank == 2:  # HH:MM guess: the day may be off, compare time of day
        a = x.start.hour * 60 + x.start.minute
        b = y.start.hour * 60 + y.start.minute
        diff = abs(a - b)
        return min(diff, 1440 - diff) <= 150
    return abs(x.start - y.start) <= timedelta(minutes=150)


def same_event(g: Group, r: Raw) -> bool:
    ref = g.members[0]
    if not sport_compatible(ref.sport, r.sport):
        return False
    if not any(starts_compatible(m, r) for m in g.members):
        return False
    if g.h and g.a and r.has_teams():
        rh, ra = team_tokens(r.home), team_tokens(r.away)
        return ((team_match(g.h, rh) and team_match(g.a, ra)) or
                (team_match(g.h, ra) and team_match(g.a, rh)))
    if not g.h and not r.has_teams():
        return bool(g.tkey) and SequenceMatcher(None, g.tkey, title_key(r.title)).ratio() >= 0.92
    return False


def merge(raws: list) -> list:
    groups = []
    for r in sorted(raws, key=lambda x: (x.prio, x.start is None)):
        placed = False
        for g in groups:
            if same_event(g, r):
                g.members.append(r)
                placed = True
                break
        if not placed:
            groups.append(Group([r], team_tokens(r.home) if r.has_teams() else [],
                                team_tokens(r.away) if r.has_teams() else [], title_key(r.title)))
    return groups


def first(values):
    for v in values:
        if v:
            return v
    return None


def build_event(g: Group) -> dict:
    ms = sorted(g.members, key=lambda m: m.prio)
    sport = first(m.sport for m in ms if m.sport != "other") or "other"
    timed = sorted((m for m in ms if m.start), key=lambda m: (m.start_rank, m.prio))
    start = timed[0].start if timed else None
    teams_src = [m for m in ms if m.has_teams()]
    home = first(m.home for m in teams_src)
    away = first(m.away for m in teams_src)

    def logo_for(side_tokens):
        """Logo of the team `side_tokens`, whichever side each source listed it on."""
        for m in teams_src:
            if team_match(side_tokens, team_tokens(m.home)) and m.home_logo:
                return m.home_logo
            if team_match(side_tokens, team_tokens(m.away)) and m.away_logo:
                return m.away_logo
        return None

    home_logo = logo_for(g.h) if home else None
    away_logo = logo_for(g.a) if away else None
    streams, seen = [], set()
    for m in ms:
        for s in m.streams:
            if s["url"] in seen:
                continue
            seen.add(s["url"])
            streams.append(s)
    streams.sort(key=lambda s: (0 if s["type"] in ("hls", "dash") else 1,
                                SOURCE_PRIORITY.get(s["source_id"], 50)))
    streams = streams[:MAX_STREAMS_PER_EVENT]
    title = f"{home} vs {away}" if home and away else ms[0].title
    key_parts = sorted([" ".join(g.h), " ".join(g.a)]) if home and away else [g.tkey]
    day = start.strftime("%Y%m%d") if start else "x"
    ev_id = hashlib.sha1(f"{sport}|{'|'.join(key_parts)}|{day}".encode()).hexdigest()[:12]
    ev = {
        "id": ev_id,
        "sport": sport,
        "league": first(m.league for m in ms),
        "league_logo": first(m.league_logo for m in ms),
        "title": title,
        "home": {"name": home, "logo": home_logo} if home else None,
        "away": {"name": away, "logo": away_logo} if away else None,
        "image": first(m.image for m in ms),
        "start": start.strftime("%Y-%m-%dT%H:%M:%SZ") if start else None,
        "start_ms": int(start.timestamp() * 1000) if start else None,
        "duration_min": DURATION_MIN.get(sport, DURATION_MIN["other"]),
        "live_hint": any(m.live_hint for m in ms),
        "sources_count": len({s["source_id"] for s in streams}),
        "streams": streams,
    }
    return {k: v for k, v in ev.items() if v is not None or k in ("start", "start_ms", "home", "away")}


# --------------------------------------------------------------------------- optional logo enrichment

TSDB_SPORT = {"football": "Soccer", "basketball": "Basketball", "american-football": "American Football",
              "hockey": "Ice Hockey", "baseball": "Baseball", "rugby": "Rugby", "cricket": "Cricket",
              "handball": "Handball", "volleyball": "Volleyball"}


def tsdb_lookup(name: str, sport: str) -> Optional[str]:
    url = f"https://www.thesportsdb.com/api/v1/json/{THESPORTSDB_KEY}/searchteams.php?t={quote(name)}"
    req = Request(url, headers={"User-Agent": "m3u-events-aggregator/1.0"})
    with urlopen(req, timeout=12) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    want = TSDB_SPORT.get(sport)
    toks = team_tokens(name)
    best = None
    for t in data.get("teams") or []:
        if want and t.get("strSport") != want:
            continue
        if not team_match(toks, team_tokens(t.get("strTeam", ""))):
            continue
        badge = t.get("strBadge") or t.get("strTeamBadge")
        if badge:
            best = badge
            break
    return best


def enrich_logos(events: list, now: datetime, max_lookups: int = 40) -> int:
    try:
        cache = json.loads(LOGO_CACHE.read_text(encoding="utf-8")) if LOGO_CACHE.exists() else {}
    except json.JSONDecodeError:
        cache = {}
    lookups = 0
    for ev in events:
        if ev["sport"] not in TSDB_SPORT:
            continue
        for side in ("home", "away"):
            team = ev.get(side)
            if not team or team.get("logo"):
                continue
            key = f"{ev['sport']}|{' '.join(team_tokens(team['name']))}"
            entry = cache.get(key)
            if entry and entry.get("logo"):
                team["logo"] = entry["logo"]
                continue
            if entry and now.timestamp() - entry.get("ts", 0) < 7 * 86400:
                continue  # looked up recently, nothing found
            if lookups >= max_lookups:
                continue
            lookups += 1
            try:
                logo = tsdb_lookup(team["name"], ev["sport"])
            except Exception as exc:  # network / rate limit: try again next run
                print(f"[logos] {team['name']}: {exc}", file=sys.stderr)
                continue
            cache[key] = {"logo": logo or "", "ts": int(now.timestamp())}
            if logo:
                team["logo"] = logo
            time.sleep(2.2)  # free tier: ~30 requests / minute
    LOGO_CACHE.write_text(json.dumps(cache, ensure_ascii=False, indent=0, sort_keys=True), encoding="utf-8")
    return lookups


# --------------------------------------------------------------------------- main

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--now", help="override current time (ISO, UTC) for testing")
    ap.add_argument("--no-logos", action="store_true", help="skip TheSportsDB logo lookups")
    ap.add_argument("--no-stale-guard", action="store_true",
                    help="use every list even if its scraper has not run for a long time")
    ap.add_argument("--keep-untimed", action="store_true",
                    help="keep events that have no start time and are not known to be live")
    ap.add_argument("--out", default=str(OUTPUT))
    args = ap.parse_args()
    now = datetime.fromisoformat(args.now.replace("Z", "+00:00")) if args.now else datetime.now(UTC)

    raws = []
    sources_status = {}
    for parser in PARSERS:
        sid = parser.__name__.replace("parse_", "")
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
    kept.sort(key=lambda e: (e["start_ms"] is None, e["start_ms"] or 0, e.get("league") or "", e["title"]))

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
