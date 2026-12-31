import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class DeployTests(unittest.TestCase):
    def test_env_example_matches_config(self):
        source = (ROOT / "app" / "config.py").read_text()
        used = set(re.findall(r'(?:text|number|key|env\.get)\("([A-Z][A-Z0-9_]+)"', source))
        listed = set(re.findall(r"^#?([A-Z][A-Z0-9_]+)=",
                                (ROOT / ".env.example").read_text(), re.MULTILINE))
        self.assertEqual(used, listed)

    def test_requirements_are_pinned(self):
        for line in (ROOT / "requirements.txt").read_text().split():
            self.assertRegex(line, r"^[a-z0-9-]+==[\w.]+$")


if __name__ == "__main__":
    unittest.main()
