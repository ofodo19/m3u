import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import script_tv_safe as tv

RULES = tv.load_rules()


class ClassifyTests(unittest.TestCase):
    def kind(self, url):
        return tv.classify(url, RULES)

    def test_direct_streams_kept(self):
        for url in [
            "https://s7.zicotv.cc/espnu/index.m3u8?token=abc",
            "https://dai-fancode.pages.dev/a/index.m3u8|User-Agent=x&Referer=https://fancode.com/",
            "http://127.0.0.1:6878/ace/getstream?id=abc",
            "http://125.125.125.125:8888/proxy?url=https://chunk.tvnow247.today/api/proxy/playlist?token=e",
            "https://takeoff.jetstre.am/?account=A&file=X/playlist.m3u8&output=playlist.m3u8",
            "http://46.151.196.223:14244",
            "udp://@239.0.0.1:1234",
        ]:
            self.assertEqual(self.kind(url), tv.DIRECT, url)

    def test_webview_pages_dropped(self):
        for url in [
            "https://embed.st/embed/golf/2610/1",
            "https://strmfree.st/embed/soccer/x1080p",
            "https://cdnlivetv.tv/api/v1/channels/player/?name=M4&code=hu",
            "https://pirlotv.la/eventoshd.php?r=abc",
            "https://golxu.st/eventos.html?r=abc",
            "https://www.fctv33go.help/football/x/y.html?icg=RVM",
            "https://unknown.example/global1.php",
            "https://unknown.example/player/1/126",
            "https://player.smotrim.ru/iframe/stream/live_id/3e95",
        ]:
            self.assertEqual(self.kind(url), tv.PAGE, url)

    def test_sportsonline_allowed(self):
        for url in [
            "https://sportsonliinne.click/channels/hd/hd8.php",
            "https://sportsoonline.click/channels/pt/sporttv1.php",
        ]:
            self.assertEqual(self.kind(url), tv.ALLOWED_PAGE, url)


class BuildTests(unittest.TestCase):
    def test_build_filters_and_dedupes(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "a.m3u").write_text(
                "#EXTM3U\n"
                '#EXTINF:-1 group-title="X",One\n#EXTVLCOPT:http-referrer=https://r/\nhttps://h/one.m3u8\n'
                '#EXTINF:-1,Page\nhttps://embed.st/embed/x/1/1\n'
                '#EXTINF:-1,Ace\nhttp://127.0.0.1:6878/ace/getstream?id=1\n'
            )
            (root / "b.m3u").write_text(
                "#EXTM3U\n#EXTINF:-1,Dup\nhttps://h/one.m3u8\n"
                "#EXTINF:-1,SO\nhttps://sportsonliinne.click/channels/hd/hd1.php\n"
            )
            stats, combined = tv.build(str(root), tv.load_rules())
            urls = [e.url for e in combined]
            self.assertEqual(urls, ["https://h/one.m3u8", "https://sportsonliinne.click/channels/hd/hd1.php"])
            self.assertEqual(stats["a.m3u"]["dropped_page"], 1)
            out = (root / "tv" / "a.m3u").read_text()
            self.assertIn("#EXTVLCOPT:http-referrer=https://r/", out)
            self.assertIn("127.0.0.1:6878", out)          # per-source keeps Ace
            self.assertNotIn("embed.st", out)
            combined_txt = (root / "tv" / tv.COMBINED_NAME).read_text()
            self.assertNotIn("127.0.0.1", combined_txt)    # combined omits localhost


if __name__ == "__main__":
    unittest.main()
