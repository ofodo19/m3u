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


if __name__ == "__main__":
    unittest.main()
