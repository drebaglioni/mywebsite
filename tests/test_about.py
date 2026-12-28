import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PAGE = (ROOT / "about.html").read_text(encoding="utf-8")
SCRIPT = (ROOT / "scripts" / "about.js").read_text(encoding="utf-8")
STYLE = (ROOT / "assets" / "about.css").read_text(encoding="utf-8")


class AboutTest(unittest.TestCase):
    def test_every_local_file_exists(self):
        named = re.findall(r'(?:src|href)="(?!https?:)([^"?#]+)', PAGE)
        named += ["assets/" + path for path in re.findall(r'url\("((?:fonts|images)/[^"]+)"\)', STYLE)]
        self.assertGreater(len(named), 30)
        for path in named:
            self.assertTrue((ROOT / path).is_file(), path)

    def test_page_reads_the_same_without_the_typing(self):
        """Visitors without scripts get the words that are typed for everyone else."""
        written = re.sub(r"<[^>]+>", "", re.search(r'<p id="t">(.*?)</p>', PAGE, re.S).group(1))
        script = SCRIPT[SCRIPT.index("const script = ["):SCRIPT.index("];", SCRIPT.index("const script = ["))]
        script = re.sub(r"\{ x: \"[^\"]*\" \}", "", script)
        script = re.sub(r"pick\(\[(\"[^\"]*\")[^\]]*\]\)", r"\1", script)
        self.assertEqual(written, "".join(re.findall(r'"([^"]*)"', script)))

    def test_tape_controls_are_there(self):
        for part in ("rewind", "forward", "place", "start", "menu", "clock", "box"):
            self.assertIn(f'id="{part}"', PAGE)
            self.assertIn(f"byId('{part}')", SCRIPT)


if __name__ == "__main__":
    unittest.main()
