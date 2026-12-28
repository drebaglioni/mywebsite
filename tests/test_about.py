import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PAGE = (ROOT / "about.html").read_text(encoding="utf-8")
SCRIPT = (ROOT / "scripts" / "about.js").read_text(encoding="utf-8")
LAND = (ROOT / "scripts" / "land.js").read_text(encoding="utf-8")
STYLE = (ROOT / "assets" / "about.css").read_text(encoding="utf-8")


class AboutTest(unittest.TestCase):
    def test_every_local_file_exists(self):
        named = re.findall(r'(?:src|href|srcset)="(?!https?:)([^"?#]+)', PAGE)
        named += ["assets/" + path for path in re.findall(r'url\("(fonts/[^"]+)"\)', STYLE)]
        places = re.findall(r"\{ name: '(\w+)'", LAND)
        self.assertEqual(places, ["artegna", "wales", "princeton", "bay"])
        for place in places:
            named += [f"assets/land/{place}.webp", f"assets/land/{place}-heights.webp"]
        self.assertGreater(len(named), 25)
        for path in named:
            self.assertTrue((ROOT / path).is_file(), path)

    def test_page_reads_the_same_without_the_typing(self):
        """Visitors without scripts get the words that are typed for everyone else."""
        written = re.sub(r"<[^>]+>", "", re.search(r'<p id="t">(.*?)</p>', PAGE, re.S).group(1))
        script = SCRIPT[SCRIPT.index("const script = ["):SCRIPT.index("];", SCRIPT.index("const script = ["))]
        script = re.sub(r"\{ x: \"[^\"]*\" \}", "", script)
        script = re.sub(r"pick\(\[(\"[^\"]*\")[^\]]*\]\)", r"\1", script)
        self.assertEqual(written, "".join(re.findall(r'"([^"]*)"', script)))

    def test_flight_turns_where_the_story_does(self):
        turns = re.findall(r"\{ go: '(\w+)' \}", SCRIPT)
        self.assertEqual(turns, ["wales", "princeton", "bay", "evening", "days"])

    def test_every_hour_has_its_colours(self):
        hours = re.findall(r"^        (\w+): \{ top: \[", LAND, re.M)
        colours = dict(re.findall(r"^        (\w+): '([0-9a-f]+)'", LAND, re.M))
        self.assertEqual(len(hours), 9)
        for hour in hours:
            self.assertEqual(len(colours[hour]), 40 * 6, hour)

    def test_tape_controls_are_there(self):
        for part in ("rewind", "forward", "place", "route", "player"):
            self.assertIn(f'id="{part}"', PAGE)
            self.assertIn(f"byId('{part}')", SCRIPT)


if __name__ == "__main__":
    unittest.main()
