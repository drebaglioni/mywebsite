import re
import unittest
from pathlib import Path


class ProjectsPageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.repository = Path(__file__).resolve().parents[1]
        cls.html = (cls.repository / "projects.html").read_text(encoding="utf-8")
        cls.css = (cls.repository / "assets/projects.css").read_text(encoding="utf-8")

    def test_every_project_has_a_preview_that_can_be_shown(self):
        nodes = set(re.findall(r'data-project="([^"]+)"', self.html))
        previews = set(re.findall(r'data-preview="([^"]+)"', self.html))
        shown = set(
            re.findall(
                r'\.figure-field\[data-active="([^"]+)"\] \[data-preview="\1"\]',
                self.css,
            )
        )

        self.assertEqual(nodes, {"gambit", "mind", "vault", "half"})
        self.assertEqual(nodes, previews)
        self.assertEqual(nodes, shown)

    def test_every_image_exists(self):
        for source in re.findall(r'src="(assets/images/[^"]+)"', self.html):
            self.assertTrue((self.repository / source).is_file(), source)

    def test_fly_gambit_links_to_page_and_uses_real_screenshot(self):
        self.assertRegex(
            self.html,
            r'class="project-node gambit"[^>]+href="fly-gambit\.html"',
        )
        self.assertIn(
            'src="assets/images/projects/preview-fly-gambit.png"',
            self.html,
        )
        self.assertTrue(
            (self.repository / "assets/images/projects/preview-fly-gambit.png").is_file()
        )


if __name__ == "__main__":
    unittest.main()
