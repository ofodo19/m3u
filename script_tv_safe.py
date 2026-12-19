#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Genera listas "TV-safe": solo entradas que un reproductor puede abrir SIN WebView.

Contexto: en Android TV (y en cualquier dispositivo sin WebView funcional) las
URLs que son paginas web/embeds (.php, /embed/, player/?name=...) obligan a la
app a abrir un navegador oculto para extraer el stream, y eso cierra la app.
Este script filtra esas entradas a nivel de repositorio, sin tocar la app:

  * Se conservan las URLs de stream directo (.m3u8, .ts, .mpd, acestream,
    proxys HLS, udp/rtp/rtmp...).
  * Se descartan las paginas/embeds, EXCEPTO los hosts de `allow_page_hosts`
    (SportsOnline, que funciona en la app).

Salida (carpeta tv/):
  tv/lista_tv_safe.m3u   lista combinada y sin duplicados (usar en la TV)
  tv/<fuente>.m3u        una lista filtrada por cada fuente que tenga entradas
  tv/REPORT.md           resumen de entradas conservadas / descartadas

Uso:
  python script_tv_safe.py
  python script_tv_safe.py --probe --probe-seconds 600   # descarta streams muertos
"""

import argparse
import concurrent.futures
import glob
import json
import os
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_RULES = os.path.join(HERE, "tv_safe_rules.json")
OUT_DIR_NAME = "tv"
COMBINED_NAME = "lista_tv_safe.m3u"

MEDIA_EXT = (".m3u8", ".m3u", ".ts", ".mp4", ".mkv", ".mpd", ".flv", ".aac", ".mp3")
PAGE_EXT = (".php", ".html", ".htm", ".asp", ".aspx", ".jsp")
RAW_SCHEMES = ("rtmp", "rtmps", "rtsp", "rtp", "udp", "mms", "srt")
LOCAL_HOSTS = ("127.0.0.1", "localhost", "0.0.0.0")

DIRECT = "direct"
ALLOWED_PAGE = "allowed-page"
PAGE = "page"


# --------------------------------------------------------------------------
# Rules
# --------------------------------------------------------------------------
def load_rules(path=DEFAULT_RULES):
    rules = {
        "allow_page_hosts": [],
        "block_hosts": [],
        "skip_sources": [],
        "keep_localhost_in_combined": False,
    }
    if os.path.exists(path):
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        for key in rules:
            if key in data:
                rules[key] = data[key]
    return rules


def _host_matches(host, needles):
    host = (host or "").lower()
    return any(n.lower() in host for n in needles)


# --------------------------------------------------------------------------
# Classification
# --------------------------------------------------------------------------
def strip_url_options(url):
    """`https://x/a.m3u8|User-Agent=..&Referer=..` -> base url."""
    return url.split("|", 1)[0].strip()


def is_localhost(url):
    host = (urlparse(strip_url_options(url)).hostname or "").lower()
    return host in LOCAL_HOSTS


def classify(url, rules):
    """Devuelve DIRECT, ALLOWED_PAGE o PAGE.

    Ante la duda en una URL sin extension reconocible se considera DIRECT
    (suelen ser streams IPTV crudos tipo http://ip:puerto/canal), pero toda
    URL que parezca una pagina (php/html, /embed, /player) se considera PAGE.
    """
    base = strip_url_options(url)
    low = base.lower()
    parsed = urlparse(base)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    path = (parsed.path or "").lower()

    if scheme in RAW_SCHEMES:
        return DIRECT

    if _host_matches(host, rules["allow_page_hosts"]):
        return ALLOWED_PAGE

    if _host_matches(host, rules["block_hosts"]):
        return PAGE

    # Acestream engine local, proxys locales, etc.
    if host in LOCAL_HOSTS:
        return DIRECT

    # Cualquier .m3u8/.mpd/... en la ruta o en el query (p.ej. ?file=x.m3u8)
    if path.endswith(MEDIA_EXT) or ".m3u8" in low or ".mpd" in low:
        return DIRECT

    if path.endswith(PAGE_EXT) or "/embed" in path or "/iframe" in path or "/player" in path:
        return PAGE

    # Endpoints HLS sin extension (p.ej. /api/proxy/playlist?token=...)
    if "/playlist" in path or "/hls/" in path or "/getstream" in path:
        return DIRECT

    return DIRECT


# --------------------------------------------------------------------------
# Parsing / writing
# --------------------------------------------------------------------------
class Entry:
    __slots__ = ("meta", "url", "source", "kind")

    def __init__(self, meta, url, source, kind):
        self.meta = meta      # lineas '#EXTINF', '#EXTVLCOPT', '#EXTGRP'...
        self.url = url
        self.source = source
        self.kind = kind


def parse_m3u(path):
    """Devuelve [(meta_lines, url)] preservando EXTINF/EXTVLCOPT/EXTGRP."""
    entries = []
    meta = []
    with open(path, encoding="utf-8", errors="ignore") as fh:
        for raw in fh:
            line = raw.strip()
            if not line:
                continue
            if line.startswith("#"):
                if line.upper().startswith("#EXTM3U"):
                    continue
                if line.upper().startswith("#EXTINF"):
                    meta = [line]          # una nueva EXTINF reinicia el bloque
                elif line.upper().startswith("#EXT"):
                    meta.append(line)
                continue                   # comentarios libres se ignoran
            entries.append((meta, line))
            meta = []
    return entries


def write_m3u(path, entries):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("#EXTM3U\n")
        for e in entries:
            for m in e.meta:
                fh.write(m + "\n")
            fh.write(e.url + "\n")


# --------------------------------------------------------------------------
# Optional liveness probe (opt-in; off by default to avoid false negatives)
# --------------------------------------------------------------------------
def _headers_for(entry):
    headers = {"User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36"}
    if "|" in entry.url:
        for pair in entry.url.split("|", 1)[1].split("&"):
            if "=" in pair:
                k, v = pair.split("=", 1)
                headers[k.strip()] = v.strip()
    for m in entry.meta:
        low = m.lower()
        if low.startswith("#extvlcopt:http-referrer="):
            headers["Referer"] = m.split("=", 1)[1]
        elif low.startswith("#extvlcopt:http-origin="):
            headers["Origin"] = m.split("=", 1)[1]
        elif low.startswith("#extvlcopt:http-user-agent="):
            headers["User-Agent"] = m.split("=", 1)[1]
    return headers


def _is_alive(entry, timeout=6):
    """Solo se descarta ante errores claros (404/410/5xx, DNS, timeout).
    401/403 se conservan: suelen ser tokens/cabeceras, no streams muertos."""
    url = strip_url_options(entry.url)
    if urlparse(url).scheme not in ("http", "https"):
        return True
    req = urllib.request.Request(url, headers=_headers_for(entry))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp.read(256)
            return True
    except urllib.error.HTTPError as exc:
        return exc.code in (401, 403, 405, 429)
    except Exception:
        return False


def probe(entries, budget_seconds, workers=48):
    """Devuelve (vivos, muertos). Las entradas no comprobadas a tiempo se conservan."""
    deadline = time.time() + budget_seconds
    todo = [e for e in entries if not is_localhost(e.url)]
    dead = set()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {}
        for e in todo:
            futures[pool.submit(_is_alive, e)] = e
        for fut in concurrent.futures.as_completed(futures):
            if time.time() > deadline:
                for f in futures:
                    f.cancel()
                break
            try:
                if not fut.result():
                    dead.add(id(futures[fut]))
            except Exception:
                pass
    alive = [e for e in entries if id(e) not in dead]
    return alive, [e for e in entries if id(e) in dead]


# --------------------------------------------------------------------------
# Main build
# --------------------------------------------------------------------------
def build(root, rules, do_probe=False, probe_seconds=600):
    out_dir = os.path.join(root, OUT_DIR_NAME)
    sources = sorted(
        p for p in glob.glob(os.path.join(root, "*.m3u"))
        if os.path.basename(p) not in rules["skip_sources"]
    )

    per_source = {}
    stats = {}
    combined, seen = [], set()

    for path in sources:
        name = os.path.basename(path)
        kept, dropped = [], 0
        for meta, url in parse_m3u(path):
            kind = classify(url, rules)
            if kind == PAGE:
                dropped += 1
                continue
            kept.append(Entry(meta, url, name, kind))
        per_source[name] = kept
        stats[name] = {"kept": len(kept), "dropped_page": dropped, "dead": 0}

    if do_probe:
        for name, kept in per_source.items():
            alive, dead = probe(kept, probe_seconds)
            per_source[name] = alive
            stats[name]["kept"] = len(alive)
            stats[name]["dead"] = len(dead)

    # limpiar salida anterior (solo .m3u/.md generados por este script)
    if os.path.isdir(out_dir):
        for old in glob.glob(os.path.join(out_dir, "*.m3u")) + glob.glob(os.path.join(out_dir, "REPORT.md")):
            os.remove(old)

    for name, kept in per_source.items():
        if kept:
            write_m3u(os.path.join(out_dir, name), kept)
        for e in kept:
            key = strip_url_options(e.url)
            if key in seen:
                continue
            if is_localhost(e.url) and not rules["keep_localhost_in_combined"]:
                continue
            seen.add(key)
            combined.append(e)

    write_m3u(os.path.join(out_dir, COMBINED_NAME), combined)
    write_report(os.path.join(out_dir, "REPORT.md"), stats, len(combined), do_probe)
    return stats, combined


def write_report(path, stats, combined_count, probed):
    lines = [
        "# TV-safe playlists",
        "",
        f"Combined list `{COMBINED_NAME}`: **{combined_count}** unique entries "
        f"(probe {'on' if probed else 'off'}).",
        "",
        "| Source | Kept | Dropped (needs WebView) | Dead |",
        "|---|---:|---:|---:|",
    ]
    for name, s in sorted(stats.items()):
        lines.append(f"| {name} | {s['kept']} | {s['dropped_page']} | {s['dead']} |")
    lines.append("")
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root", default=HERE, help="carpeta con las listas .m3u")
    ap.add_argument("--rules", default=DEFAULT_RULES)
    ap.add_argument("--probe", action="store_true", help="descartar streams que responden 404/5xx/timeout")
    ap.add_argument("--probe-seconds", type=int, default=600)
    args = ap.parse_args(argv)

    stats, combined = build(args.root, load_rules(args.rules), args.probe, args.probe_seconds)
    kept = sum(s["kept"] for s in stats.values())
    dropped = sum(s["dropped_page"] for s in stats.values())
    print(f"[tv-safe] {len(combined)} entradas unicas en {OUT_DIR_NAME}/{COMBINED_NAME} "
          f"({kept} conservadas, {dropped} descartadas por necesitar WebView)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
