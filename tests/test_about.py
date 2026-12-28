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
        named += [f"assets/land/{place}.webp" for place in places]
        named += [f"assets/land/{place}-heights.webp" for place in re.findall(r"\{ name: '(\w+)', low:", LAND)]
        self.assertGreater(len(named), 22)
        for path in named:
            self.assertTrue((ROOT / path).is_file(), path)

    def test_page_reads_the_same_without_the_typing(self):
        """Visitors without scripts get the words that are typed for everyone else."""
        written = re.sub(r"<[^>]+>", "", re.search(r'<p id="t">(.*?)</p>', PAGE, re.S).group(1))
        script = SCRIPT[SCRIPT.index("const script = ["):SCRIPT.index("];", SCRIPT.index("const script = ["))]
        script = re.sub(r"\{ x: \"[^\"]*\" \}", "", script)
        self.assertEqual(written, "".join(re.findall(r'"([^"]*)"', script)))

    def test_buildings_lie_inside_their_pictures(self):
        """Each layer of the castle and the hall is found by its row in the file, so the two have to agree."""
        for name, layers in re.findall(r"\{ name: '(\w+)', eye:(.*?)\n        \{ name:", LAND, re.S):
            head = (ROOT / "assets" / "land" / f"{name}.webp").read_bytes()[:30]
            self.assertEqual(head[12:16], b"VP8X")
            wide, tall = (int.from_bytes(head[at:at + 3], "little") + 1 for at in (24, 27))
            rows = [tuple(map(int, row)) for row in re.findall(r"size: \[(\d+), (\d+)\], row: (\d+)", layers)]
            self.assertEqual(len(rows), 4, name)
            for (_, high, row), after in zip(rows, rows[1:]):
                self.assertEqual(row + high, after[2], name)
            self.assertEqual(rows[-1][1] + rows[-1][2], tall, name)
            self.assertEqual(max(row[0] for row in rows), wide, name)

    def test_photographers_are_credited(self):
        self.assertIn('href="assets/land/CREDITS.txt"', PAGE)
        credits = (ROOT / "assets" / "land" / "CREDITS.txt").read_text(encoding="utf-8")
        for name in ("John Wilson", "Ray Jones", "Rohit Hirway", "John Phelan"):
            self.assertIn(name, credits)

    def test_journey_turns_where_the_story_does(self):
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
