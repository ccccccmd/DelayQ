"""Validate the CI package, create a draft, stage its upload, or publish the release."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.request
from xml.etree import ElementTree as ET
from zipfile import ZipFile


REPOSITORY = "https://github.com/ccccccmd/DelayQ"
FRAMEWORKS = {"net8.0", "net9.0", "net10.0", "net11.0"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def run(*args):
    return subprocess.check_output(args, text=True, encoding="utf-8").strip()


def version():
    project = ET.parse("src/DelayQ/DelayQ.csproj")
    number = project.findtext("./PropertyGroup/Version")
    require(re.fullmatch(r"(?:0|[1-9]\d*)(?:\.(?:0|[1-9]\d*)){2}", number), "Expected X.Y.Z")
    return number


def notes(number):
    log = Path("CHANGELOG.md").read_text(encoding="utf-8")
    parts = re.split(r"^## " + re.escape(number) + r"[ \t]*$", log, flags=re.M)
    require(len(parts) == 2, f"Expected one changelog section for {number}")
    body = re.split(r"^## ", parts[1], maxsplit=1, flags=re.M)[0].strip()
    require(body, f"Empty release notes for {number}")
    # A GitHub release has no repository-relative base URL for Markdown links.
    def link(match):
        path = match[1]
        if path.startswith("#"):
            path = "CHANGELOG.md" + path
        view = "tree" if path == "samples/WorkerServiceSample" else "blob"
        return f"]({REPOSITORY}/{view}/v{number}/{path})"

    return re.sub(r"\]\(((?:README[^/)]*\.md|docs/|samples/|src/)[^)]*|#[^)]*)\)", link, body)


def contents(package, number, commit):
    with ZipFile(package) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), "Duplicate file in package")
        files = {n: archive.read(n) for n in names if n != ".signature.p7s"}
    meta = ET.fromstring(files["DelayQ.nuspec"]).find("{*}metadata")
    require(meta.findtext("{*}id") == "DelayQ" and meta.findtext("{*}version") == number,
            "Package ID or version mismatch")
    repo = meta.find("{*}repository")
    require(repo.get("commit") == commit and repo.get("url") == REPOSITORY,
            "Package repository or commit mismatch")
    libs = {name for name in files if name.startswith("lib/")}
    require(libs == {f"lib/{tfm}/DelayQ.dll" for tfm in FRAMEWORKS}, "Unexpected target frameworks")
    require(meta.findtext("{*}license") == "MIT", "Missing MIT license")
    for name in ("README.md", "delayq-logo.png", "LICENSE", *libs):
        require(files.get(name), f"Missing or empty {name}")
    return {name: hashlib.sha256(data).digest() for name, data in files.items()}


def validate_tag(number, tag):
    require(tag == f"v{number}", "Tag must match the project version")
    ref = f"refs/tags/{tag}"
    require(run("git", "cat-file", "-t", ref) == "tag", "Use an annotated tag")
    commit = run("git", "rev-parse", ref + "^{commit}")
    require(commit == run("git", "rev-parse", "HEAD"), "Tag must point to the checked-out commit")
    require(commit == run("git", "rev-parse", "origin/main"), "Tag must point to the tip of main")
    return commit


def verify_draft(folder, tag, number, commit, expected):
    require(re.fullmatch(r"[0-9a-fA-F]{64}", expected), "Specify the reviewed package SHA-256")
    name = f"DelayQ.{number}.nupkg"
    draft = json.loads(run("gh", "release", "view", tag, "--json", "isDraft,tagName,assets"))
    require(draft["isDraft"] and draft["tagName"] == tag, "Expected a draft for this tag")
    require(sorted(a["name"] for a in draft["assets"]) == [name, "SHA256SUMS.txt"],
            "Review the draft assets")
    run("gh", "release", "download", tag, "--dir", str(folder))
    package = folder / name
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    require(digest == expected.lower(), "Draft differs from the reviewed package")
    require((folder / "SHA256SUMS.txt").read_text().strip() == f"{digest}  {name}",
            "Checksum file mismatch")
    return contents(package, number, commit)


def publish(folder, tag, number, commit, expected):
    checked = verify_draft(folder, tag, number, commit, expected)
    # NuGet.org signs packages on ingestion. Compare each original entry instead of the ZIP bytes.
    url = f"https://api.nuget.org/v3-flatcontainer/delayq/{number}/delayq.{number}.nupkg"
    public = folder / "nuget.org.nupkg"
    with urllib.request.urlopen(url, timeout=30) as response:
        public.write_bytes(response.read())
    require(checked == contents(public, number, commit), "NuGet.org and the draft differ")
    run("gh", "release", "edit", tag, "--draft=false", "--latest")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "draft", "stage", "publish"))
    parser.add_argument("--tag", default="")
    parser.add_argument("--sha256", default="")
    args = parser.parse_args()
    number = version()
    body = notes(number)
    commit = run("git", "rev-parse", "HEAD")
    if args.action != "check":
        validate_tag(number, args.tag)
    if args.action == "stage":
        folder = Path("dist/nuget")
        folder.mkdir(parents=True, exist_ok=False)
        verify_draft(folder, args.tag, number, commit, args.sha256)
        return
    if args.action == "publish":
        with tempfile.TemporaryDirectory() as folder:
            publish(Path(folder), args.tag, number, commit, args.sha256)
        return

    package = Path("dist/package") / f"DelayQ.{number}.nupkg"
    contents(package, number, commit)
    digest = hashlib.sha256(package.read_bytes()).hexdigest()
    print(f"{digest}  {package.name}")
    if args.action == "draft":
        sums = package.parent / "SHA256SUMS.txt"
        sums.write_text(f"{digest}  {package.name}\n", encoding="ascii", newline="\n")
        notes_file = package.parent / "notes.md"
        notes_file.write_text(body + "\n", encoding="utf-8")
        run("gh", "release", "create", args.tag, "--draft", "--verify-tag",
            "--title", f"DelayQ {number}", "--notes-file", str(notes_file),
            str(package), str(sums))


if __name__ == "__main__":
    main()
