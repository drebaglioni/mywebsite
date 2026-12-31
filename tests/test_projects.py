import re
import unittest
from pathlib import Path


class ProjectsPageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.repository = Path(__file__).resolve().parents[1]
        cls.html = (cls.repository / "projects.html").read_text(encoding="utf-8")

    def test_every_project_node_has_a_picture_and_animation_state(self):
        nodes = set(re.findall(r'data-project="([^"]+)"', self.html))
        pictures = dict(
            re.findall(
                r'\.project-node\.([a-z]+) \{[^}]*--picture: url\("([^"]+)"\)',
                self.html,
            )
        )
        animation_states = set(
            re.findall(r"^\s{12}([a-z]+): \{ x:", self.html, flags=re.MULTILINE)
        )

        self.assertEqual(nodes, set(pictures))
        self.assertEqual(nodes, animation_states)
        for picture in pictures.values():
            self.assertTrue((self.repository / picture).is_file(), picture)

    def test_every_shape_of_every_picture_exists(self):
        pictures = re.findall(r'--picture: url\("([^"]+)"\)', self.html)
        self.assertIn("assets/images/projects/preview-swag-tall.webp", pictures)
        self.assertIn("assets/images/projects/preview-swag-square.webp", pictures)
        for picture in pictures:
            self.assertTrue((self.repository / picture).is_file(), picture)

    def test_cinema_project_links_to_page_and_uses_local_preview(self):
        self.assertRegex(
            self.html,
            r'class="project-node cinema"[^>]+href="cinema\.html"',
        )
        self.assertIn(
            'url("assets/images/projects/preview-cinema.webp")',
            self.html,
        )
        self.assertTrue(
            (self.repository / "assets/images/projects/preview-cinema.webp").is_file()
        )

    def test_fly_gambit_links_to_page_and_uses_real_screenshot(self):
        self.assertRegex(
            self.html,
            r'class="project-node gambit"[^>]+href="fly-gambit\.html"',
        )
        self.assertIn(
            'url("assets/images/projects/preview-fly-gambit.webp")',
            self.html,
        )
        self.assertTrue(
            (self.repository / "assets/images/projects/preview-fly-gambit.webp").is_file()
        )


if __name__ == "__main__":
    unittest.main()
