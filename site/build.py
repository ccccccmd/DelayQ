"""Render the English and Simplified Chinese sites with the Python standard library."""
import argparse
from html import escape
import json
from pathlib import Path
import re
import shutil
from urllib.parse import urlsplit

SOURCE = Path(__file__).resolve().parent
REPO = "ccccccmd/DelayQ"
TOKEN = re.compile(r"{{(\w+)}}")
PUBLIC = ("style.css", "locale.js", "demo.js", "ink.js", "page.js")


def read_strings():
    def unique(pairs):
        result = {}
        for key, text in pairs:
            if key in result or not isinstance(text, str) or not text.strip():
                raise ValueError(f"Invalid or repeated translation: {key}")
            result[key] = text
        return result

    languages = {}
    for lang, file in (("en", "en.json"), ("zh-CN", "zh.json")):
        content = (SOURCE / file).read_text(encoding="utf-8")
        languages[lang] = json.loads(content, object_pairs_hook=unique)
    missing = languages["en"].keys() ^ languages["zh-CN"].keys()
    if missing:
        raise ValueError(f"Translation keys do not match: {sorted(missing)}")
    return languages


def build(out, repository=REPO, site_url=None):
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", repository):
        raise ValueError("Expected owner/repository")
    owner, name = repository.split("/")
    home = (site_url or f"https://{owner}.github.io/{name}").rstrip("/") + "/"
    parts = urlsplit(home)
    if parts.scheme not in ("http", "https") or not parts.netloc or parts.query or parts.fragment:
        raise ValueError("Expected an absolute site URL without a query or fragment")

    template = (SOURCE / "index.html").read_text(encoding="utf-8")
    languages = read_strings()
    for lang, strings in languages.items():
        en = lang == "en"
        page = out if en else out / "zh-CN"
        values = dict(
            strings, lang=lang, base="./" if en else "../", home=home,
            canonical=home if en else home + "zh-CN/",
            otherLang="zh-CN" if en else "en", switchText="简体中文" if en else "English",
            switchUrl="zh-CN/index.html" if en else "../index.html",
            repo=f"https://github.com/{repository}",
            guide="README.md" if en else "docs/guide.zh-CN.md",
        )
        html = TOKEN.sub(lambda m: escape(values[m[1]]), template)
        page.mkdir(parents=True, exist_ok=True)
        (page / "index.html").write_text(html, encoding="utf-8", newline="\n")

    # Shared files live at the project root, including when mounted below /DelayQ/.
    for file in PUBLIC:
        shutil.copyfile(SOURCE / file, out / file)
    assets = out / "assets"
    assets.mkdir(exist_ok=True)
    for file in (SOURCE / "assets").iterdir():
        if file.suffix in (".css", ".svg", ".woff2") or file.name == "NOTICE.txt":
            shutil.copyfile(file, assets / file.name)
    shutil.copyfile(SOURCE.parent / "delayq-logo.png", assets / "delayq-logo.png")
    strings = json.dumps(languages, ensure_ascii=False, indent=2)
    (out / "strings.js").write_text("window.DelayStrings = " + strings + ";\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("dist/site"))
    parser.add_argument("--repository", default=REPO)
    parser.add_argument("--site-url")
    args = parser.parse_args()
    build(args.out, args.repository, args.site_url)
