import importlib.util
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "agg", Path(__file__).resolve().parent.parent / "script_events_aggregator.py")
agg = importlib.util.module_from_spec(spec)
sys.modules["agg"] = agg  # dataclasses need the module registered
spec.loader.exec_module(agg)

NOW = datetime(2026, 12, 11, 20, 34, 24, tzinfo=timezone.utc)  # a Friday


class TitleParsing(unittest.TestCase):
    def test_at_sign_swaps_home_and_away(self):
        i = agg.parse_title("[00:00] NFL: Vikings @ Patriots [HD1 - ENGLISH]")
        self.assertEqual((i["home"], i["away"]), ("Patriots", "Vikings"))
        self.assertEqual(i["prefix"], "NFL")
        self.assertEqual((i["label"], i["lang"]), ("HD1", "English"))

    def test_spanish_x_separator_and_streamed_tail(self):
        i = agg.parse_title("Cruz Azul x Guadalajara (Football) - Opción 2 [SPANISH] [HD]")
        self.assertEqual((i["home"], i["away"]), ("Cruz Azul", "Guadalajara"))
        self.assertEqual((i["label"], i["lang"], i["quality"]), ("Option 2", "Spanish", "HD"))

    def test_ak47_channel_tail(self):
        i = agg.parse_title("Boxing : Diaz vs Chaves --- CH 2")
        self.assertEqual((i["home"], i["away"], i["label"]), ("Diaz", "Chaves", "CH 2"))

    def test_no_teams_for_single_title_events(self):
        i = agg.parse_title("Day 5 - World Feed")
        self.assertIsNone(i["home"])


class Matching(unittest.TestCase):
    def tm(self, a, b):
        return agg.team_match(agg.team_tokens(a), agg.team_tokens(b))

    def test_accents_and_suffixes(self):
        self.assertTrue(self.tm("Wisła Płock", "Wisla Plock"))
        self.assertTrue(self.tm("FC Schalke 04", "Schalke 04"))
        self.assertTrue(self.tm("Hamburger SV", "Hamburg"))
        self.assertTrue(self.tm("Minnesota Timberwolves", "Minnesota"))
        self.assertTrue(self.tm("LA Clippers", "Los Angeles Clippers"))

    def test_different_teams_do_not_match(self):
        self.assertFalse(self.tm("Sporting CP", "Sporting Braga"))
        self.assertFalse(self.tm("Real Madrid", "Real Sociedad"))

    def test_womens_team_is_not_the_mens_team(self):
        self.assertFalse(self.tm("Arsenal", "Arsenal Women"))
        self.assertTrue(self.tm("Arsenal (W)", "Arsenal Women"))

    def test_merge_same_match_from_two_sources(self):
        s = agg.make_stream("https://x.test/a.php", "sportsonline")
        a = agg.Raw("rbtv", "football", "t", home="Elche CF", away="Sevilla FC", streams=[s],
                    start=datetime(2026, 12, 11, 20, 0, tzinfo=timezone.utc), start_rank=0)
        b = agg.Raw("sportsonline", "football", "t", home="Elche", away="Sevilla", streams=[s],
                    start=datetime(2026, 12, 11, 20, 0, tzinfo=timezone.utc), start_rank=1)
        c = agg.Raw("rbtv", "football", "t", home="Elche", away="Sevilla", streams=[s],
                    start=datetime(2026, 12, 12, 20, 0, tzinfo=timezone.utc), start_rank=0)
        self.assertEqual(len(agg.merge([a, b])), 1)
        self.assertEqual(len(agg.merge([a, c])), 2)  # same teams, next day = different match


class TimeAndStreams(unittest.TestCase):
    def test_weekday_resolves_to_nearest_date(self):
        thu = agg.resolve_weekday("THURSDAY", 0, 30, NOW)
        fri = agg.resolve_weekday("FRIDAY", 19, 30, NOW)
        sat = agg.resolve_weekday("SATURDAY", 12, 0, NOW)
        self.assertEqual((thu.day, fri.day, sat.day), (10, 11, 12))

    def test_hhmm_window(self):
        self.assertEqual(agg.resolve_hhmm(19, 30, NOW).day, 11)   # started an hour ago
        self.assertEqual(agg.resolve_hhmm(2, 0, NOW).day, 12)     # tonight, after midnight

    def test_unplayable_links_are_dropped(self):
        self.assertIsNone(agg.make_stream("http://127.0.0.1:6878/ace/getstream?id=abc", "x"))
        self.assertIsNone(agg.make_stream("acestream://abc", "x"))

    def test_pipe_headers_and_userinfo(self):
        s = agg.make_stream("https://paco@h.test/a/index.m3u8|User-Agent=UA/1&Referer=https://r.test/", "fancode")
        self.assertEqual(s["url"], "https://h.test/a/index.m3u8")
        self.assertEqual(s["type"], "hls")
        self.assertEqual(s["headers"], {"User-Agent": "UA/1", "Referer": "https://r.test/"})


class StaleGuard(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = Path(tempfile.mkdtemp())
        self._root = agg.ROOT
        agg.ROOT = self.tmp

    def tearDown(self):
        agg.ROOT = self._root

    def write_log(self, name, *lines):
        (self.tmp / name).write_text("\n".join(lines) + "\n", encoding="utf-8")

    def test_log_last_run_uses_last_dated_line(self):
        self.write_log("lista_fancode.log",
                       "2026-10-23 22:40:00,001 [INFO] start",
                       "2026-10-23 22:50:31,170 [INFO] done",
                       "trailing line without a date")
        ts = agg.log_last_run(self.tmp / "lista_fancode.log")
        self.assertEqual(ts, datetime(2026, 10, 23, 22, 50, 31, tzinfo=timezone.utc))

    def test_live_only_source_goes_stale_after_3_hours(self):
        self.write_log("lista_fancode.log", "2026-12-11 16:00:00,000 [INFO] done")
        age, limit, stale = agg.source_freshness("fancode", NOW)   # NOW = 20:34 -> 4.6h old
        self.assertEqual(limit, 3)
        self.assertTrue(stale)
        recent = datetime(2026, 12, 11, 17, 0, tzinfo=timezone.utc)  # 1h old
        self.assertFalse(agg.source_freshness("fancode", recent)[2])

    def test_timed_source_tolerates_a_day(self):
        self.write_log("lista_sportsonline.log", "2026-12-10 21:00:00,000 [INFO] done")  # ~23.5h old
        age, limit, stale = agg.source_freshness("sportsonline", NOW)
        self.assertEqual(limit, 36)
        self.assertFalse(stale)

    def test_unknown_age_is_not_stale(self):
        self.assertEqual(agg.source_freshness("streamed", NOW)[2], False)   # no log file at all

    def test_ppv_token_expiry(self):
        past = "https://x.test/secure/tok/1796947200/1796976000/index.m3u8"   # ends 2026-12-11 08:00 UTC
        future = "https://x.test/secure/tok/1797000000/1797100000/index.m3u8"
        self.assertTrue(agg.ppv_token_expired(past, NOW))
        self.assertFalse(agg.ppv_token_expired(future, NOW))
        self.assertFalse(agg.ppv_token_expired("https://x.test/live/index.m3u8", NOW))


class EmbedFilterAndDefaultStream(unittest.TestCase):
    STREAMS = [
        {"type": "embed", "url": "https://embed.st/embed/x/1", "source_id": "streamed"},
        {"type": "embed", "url": "https://sportsonliinne.click/channels/hd/hd1.php", "source_id": "sportsonline"},
        {"type": "hls", "url": "https://cdn.example/a.m3u8", "source_id": "ppv"},
    ]

    def run_mode(self, mode, allowed=("sportsonline",)):
        old = (agg.EMBED_MODE, agg.EMBED_ALLOWED_SOURCES)
        agg.EMBED_MODE, agg.EMBED_ALLOWED_SOURCES = mode, set(allowed)
        try:
            return [s["source_id"] for s in agg.filter_embeds(list(self.STREAMS))]
        finally:
            agg.EMBED_MODE, agg.EMBED_ALLOWED_SOURCES = old

    def test_default_keeps_only_sportsonline_embeds(self):
        self.assertEqual(self.run_mode("allowed"), ["sportsonline", "ppv"])

    def test_none_drops_all_embeds(self):
        self.assertEqual(self.run_mode("none"), ["ppv"])

    def test_all_keeps_everything(self):
        self.assertEqual(self.run_mode("all"), ["streamed", "sportsonline", "ppv"])

    def test_sportsonline_is_default_stream(self):
        g = agg.Group(key="k", sport="football", title="A vs B", home="A", away="B")
        for sid, typ, url in [("ppv", "hls", "https://cdn.example/a.m3u8"),
                              ("daddylive", "hls", "https://x.example/b.m3u8"),
                              ("sportsonline", "embed", "https://sportsonliinne.click/channels/hd/hd1.php")]:
            g.streams.append({"type": typ, "url": url, "source_id": sid, "source": sid})
        ev = agg.build_event(g)
        self.assertEqual(ev["streams"][0]["source_id"], "sportsonline")


if __name__ == "__main__":
    unittest.main()
