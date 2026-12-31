"""Build under a nested project path, just like GitHub Pages."""
from html.parser import HTMLParser
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest
from urllib.parse import urljoin, urlsplit

from build import build, read_strings, SOURCE


class Page(HTMLParser):
    def __init__(self, path):
        super().__init__()
        self.ids = []
        self.controls = {}
        self.references = []
        self.alternates = {}
        self.feed(path.read_text(encoding="utf-8"))

    def handle_starttag(self, tag, attrs):
        data = dict(attrs)
        if "id" in data:
            self.ids.append(data["id"])
        if tag == "button" and "aria-controls" in data:
            self.controls[data["aria-controls"]] = data
        if tag == "html":
            self.language = data["lang"]
        if data.get("rel") == "alternate":
            self.alternates[data["hreflang"]] = data["href"]
        if data.get("rel") == "canonical":
            self.canonical = data["href"]
        if "data-lang-link" in data:
            self.switch = data["href"]
        if "data-doc" in data:
            self.guide = data["href"]
        for key in ("href", "src"):
            if key in data:
                self.references.append(data[key])


class SiteTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.out = Path(folder.name).resolve() / "project"
        self.home = "https://example.org/projects/queue/"
        build(self.out, "example/queue", self.home.rstrip("/"))

    def test_pages(self):
        for lang, path, other, guide in (
            ("en", "", "zh-CN/", "README.md"),
            ("zh-CN", "zh-CN/", "", "docs/guide.zh-CN.md"),
        ):
            with self.subTest(lang=lang):
                file = self.out / path / "index.html"
                page = Page(file)
                self.assertEqual(page.language, lang)
                self.assertEqual(page.canonical, self.home + path)
                self.assertEqual(page.alternates, {
                    "en": self.home, "zh-CN": self.home + "zh-CN/", "x-default": self.home,
                })
                self.assertEqual(urljoin(page.canonical, page.switch), self.home + other + "index.html")
                self.assertEqual(page.guide, "https://github.com/example/queue/blob/main/" + guide)
                self.assertEqual(len(page.ids), len(set(page.ids)))
                self.assertTrue({"glass-hero", "pause-sand", "demo"} <= set(page.ids))
                self.assertFalse({"gallery", "scenario", "play"} & set(page.ids))
                html = file.read_text(encoding="utf-8")
                self.assertNotIn("{{", html)
                self.assertIn(read_strings()[lang]["leadFirst"], html)
                for ref in page.references:
                    url = urlsplit(ref)
                    if url.scheme:
                        self.assertEqual(url.scheme, "https")
                    elif url.path:
                        asset = (file.parent / url.path).resolve()
                        self.assertTrue(asset.is_relative_to(self.out) and asset.is_file(), ref)
                    elif url.fragment:
                        self.assertIn(url.fragment, page.ids)

    def test_interactive_views(self):
        for path in ("index.html", "zh-CN/index.html"):
            with self.subTest(path=path):
                page = Page(self.out / path)
                for targets in page.controls:
                    for target in targets.split():
                        self.assertIn(target, page.ids)
                for group in (("examples", "orders"), ("timeout", "payment", "retry", "crash")):
                    selected = [name for name in group if page.controls[name]["aria-pressed"] == "true"]
                    self.assertEqual(selected, [group[0]])
                for step in ("read", "exit", "claim"):
                    button = page.controls[f"detail-{step} diagram-{step}"]
                    self.assertEqual(button["id"], f"step-{step}")

    def test_assets(self):
        logo = self.out / "assets/delayq-logo.png"
        self.assertEqual(logo.read_bytes(), (SOURCE.parent / logo.name).read_bytes())
        for css in self.out.rglob("*.css"):
            for ref in re.findall(r"url\(([^)]+)\)", css.read_text(encoding="utf-8")):
                ref = ref.strip("'\" ")
                if not ref.startswith("data:"):
                    self.assertTrue((css.parent / ref).is_file(), ref)
        self.assertTrue((self.out / "assets/NOTICE.txt").is_file())
        self.assertFalse(list(self.out.rglob("*.py")))

    def test_translations(self):
        # The language switch binds a rendered text node to its original key.
        for lang, values in read_strings().items():
            texts = {s.strip() for s in values.values()}
            self.assertEqual(len(texts), len(values), lang)
            self.assertIn("fail-me", values["sampleBody"])
        scripts = "\n".join(path.read_text(encoding="utf-8") for path in SOURCE.glob("*.js"))
        template = (SOURCE / "index.html").read_text(encoding="utf-8")
        for key in read_strings()["en"]:
            self.assertTrue("{{" + key + "}}" in template or "'" + key + "'" in scripts, key)


if __name__ == "__main__":
    unittest.main()
