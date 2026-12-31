"""Exercise publication gates with synthetic packages. Never call GitHub or NuGet."""
import hashlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import release


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.number = "1.2.3"
        self.tag = "v" + self.number
        self.sha = "a" * 40
        self.name = f"DelayQ.{self.number}.nupkg"
        self.package = self.folder / self.name
        self.files = {
            "DelayQ.nuspec": f"""<package xmlns="urn:test"><metadata>
                <id>DelayQ</id><version>{self.number}</version><license>MIT</license>
                <repository url="{release.REPOSITORY}" commit="{self.sha}"/>
                </metadata></package>""",
            "README.md": "guide", "LICENSE": "license", "delayq-logo.png": b"icon",
            **{f"lib/net{i}.0/DelayQ.dll": bytes([i]) for i in range(8, 12)},
        }
        self.package.write_bytes(self.archive(self.files))
        self.digest = hashlib.sha256(self.package.read_bytes()).hexdigest()
        (self.folder / "SHA256SUMS.txt").write_text(f"{self.digest}  {self.name}\n")
        self.draft = {"isDraft": True, "tagName": self.tag,
                      "assets": [{"name": self.name}, {"name": "SHA256SUMS.txt"}]}

    @staticmethod
    def archive(files):
        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as z:
            for key, value in files.items():
                z.writestr(key, value)
        return buffer.getvalue()

    def test_wrong_version_commit_or_framework(self):
        for version, commit in [("1.2.4", self.sha), (self.number, "b" * 40)]:
            with self.assertRaises(ValueError):
                release.contents(self.package, version, commit)
        del self.files["lib/net11.0/DelayQ.dll"]
        self.package.write_bytes(self.archive(self.files))
        with self.assertRaisesRegex(ValueError, "framework"):
            release.contents(self.package, self.number, self.sha)

    def test_tag_validation(self):
        with patch.object(release, "run", return_value="commit"):
            with self.assertRaisesRegex(ValueError, "annotated"):
                release.validate_tag(self.number, self.tag)
            with self.assertRaisesRegex(ValueError, "version"):
                release.validate_tag(self.number, "v1.2.4")
        with patch.object(release, "run", side_effect=["tag", self.sha, self.sha, "b" * 40]):
            with self.assertRaisesRegex(ValueError, "tip of main"):
                release.validate_tag(self.number, self.tag)

    def test_stage_only_accepts_the_reviewed_draft(self):
        args = (self.folder, self.tag, self.number, self.sha)
        for change in ({"isDraft": False}, {"tagName": "v1.0.0"}, {"assets": []}):
            with self.subTest(change=change), patch.object(
                    release, "run", return_value=json.dumps({**self.draft, **change})) as gh:
                with self.assertRaises(ValueError):
                    release.verify_draft(*args, self.digest)
                gh.assert_called_once()
        with patch.object(release, "run", return_value=json.dumps(self.draft)) as gh:
            with self.assertRaisesRegex(ValueError, "reviewed package"):
                release.verify_draft(*args, "0" * 64)
            checked = release.verify_draft(*args, self.digest)
            self.assertIn("lib/net11.0/DelayQ.dll", checked)
            (self.folder / "SHA256SUMS.txt").write_text("invalid")
            with self.assertRaisesRegex(ValueError, "Checksum"):
                release.verify_draft(*args, self.digest)
            self.assertEqual({call.args[2] for call in gh.call_args_list}, {"view", "download"})

    def test_promotion(self):
        draft = json.dumps(self.draft)
        cases = [
            ("wrong digest", "0" * 64, self.files, False),
            ("modified library", self.digest, {**self.files, "lib/net11.0/DelayQ.dll": "other"}, False),
            ("signed package", self.digest, {**self.files, ".signature.p7s": "signature"}, True),
        ]
        for title, expected, files, publish in cases:
            with self.subTest(title=title), patch.object(release, "run", return_value=draft) as gh, \
                    patch("urllib.request.urlopen", return_value=io.BytesIO(self.archive(files))):
                args = (self.folder, self.tag, self.number, self.sha, expected)
                if publish:
                    release.publish(*args)
                else:
                    with self.assertRaises(ValueError):
                        release.publish(*args)
                edits = [call for call in gh.call_args_list if call.args[2] == "edit"]
                self.assertEqual(len(edits), int(publish))


if __name__ == "__main__":
    unittest.main()
