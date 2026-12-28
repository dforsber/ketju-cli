"""Offline regression suite. Optionally pass a public-fixtures directory after the binary."""
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

CLI = Path(sys.argv.pop(1)).absolute()
FIXTURES = Path(sys.argv.pop(1)) if len(sys.argv) > 1 else None
spec = importlib.util.spec_from_file_location("slack_import", Path(__file__).parents[1] / "src/slack_import.py")
imp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(imp)


class ExportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.source = self.root / "source.zip"
        self.output = self.root / "bundle.zip"
        self.data = {"users.json": [{"id": "U1", "team_id": "T1"}],
                     "channels.json": [{"id": "C1", "name": "general", "members": ["U1"]}]}

    def write(self):
        with zipfile.ZipFile(self.source, "w") as z:
            for k, v in self.data.items():
                z.writestr(k, v if isinstance(v, bytes) else json.dumps(v))

    def run_cli(self, *args, ok=True):
        result = subprocess.run([CLI, "import", "slack", self.source, "--output", self.output, *args],
                                capture_output=True, text=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr)
        if ok:
            return json.loads(result.stdout)

    def test_channels_history_files_and_archive(self):
        self.data.update({
            "groups.json": [{"id": "G1", "name": "private", "members": ["U1"]}],
            "dms.json": [{"id": "D1", "members": ["U1","U2"]}],
            "mpims.json": [{"id": "G2", "name": "group", "members": ["U1","U2","U3"]}],
            "workspace_settings.json": {"arbitrary": 1},
            "files/F1": b"file1",
        })
        def post(ts, **kwargs):
            return dict(type="message", ts=ts, user="U1", text="before", **kwargs)
        original = "1700000000.000001"
        deleted = "1700000000.000002"
        self.data["private/2024-01-01.json"] = [
            post(original), post(deleted),
            dict(type="message", subtype="message_changed", original_ts=original,
                 ts="1700000001.000009", text="after", reactions=[dict(name="wave", count=4, users=["U1","U2"])]),
            dict(type="message", subtype="message_deleted", original_ts=deleted, ts="1700000002.000009"),
            post("1700000003.000003", thread_ts=original, files=[
                dict(id="F1", size=5, name="hello"), dict(id="F2", size=3, name="two"),
                dict(id="F3", size=4), dict(id="F4", size=8)]),
        ]
        self.data["D1/2024-01-01.json"] = [post(original, file=dict(id="F1", size=5))]
        self.data["group/2024-01-01.json"] = [post(original, thread_ts="1700000000.222222")]
        (self.root / "F2").write_bytes(b"two")
        (self.root / "F3").write_bytes(b"wrong length")
        self.write()
        report = self.run_cli("--files-dir", self.root)
        self.assertEqual((report["conversations"], report["records"], report["files"], report["collected"]),
                         (4, 7, 4, 2))
        self.assertEqual(report["file_status"], {"collected": 2, "exported size mismatch": 1, "missing": 1})
        self.assertEqual(report["reaction_total"], 4)
        self.assertEqual(report["named_reactions"], 2)
        self.assertEqual(report["gaps"]["missing_thread_parent"], 1)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        with zipfile.ZipFile(self.output) as z:
            self.assertEqual(z.read("source.zip"), self.source.read_bytes())
            self.assertEqual(z.read("originals/F1"), b"file1")
            self.assertEqual(z.read("originals/F2"), b"two")
            (self.root / "index").write_bytes(z.read("index.sqlite3"))
            with sqlite3.connect(self.root / "index") as db:
                self.assertEqual(db.execute("select sha256 from files where id='F1'").fetchone()[0],
                                 hashlib.sha256(b"file1").hexdigest())
            events = list(map(json.loads, z.read("history.ndjson").splitlines()))
            self.assertEqual(len(events), 6)
            self.assertFalse(any(x["source_occurred_at"] == "1700000000000002" for x in events))
            edit, = [e for e in events if e.get("body") == "after"]
            reply, = [e for e in events if len(e.get("attachments", [])) == 2]
            self.assertEqual(reply["thread_root_id"], edit["message_id"])
            self.assertEqual(edit["source_occurred_at"], "1700000000000001")
            self.assertEqual(len({e["event_id"] for e in events}), len(events))
            self.assertEqual(len({e["channel_id"] for e in events}), 3)
        before = self.output.read_bytes()
        self.run_cli(ok=False)
        self.assertEqual(before, self.output.read_bytes())

    def test_invalid_export_is_atomic(self):
        self.data["../outside"] = b"invalid"
        self.write()
        self.run_cli(ok=False)
        self.assertFalse(self.output.exists())

    def test_wrong_team_and_unmapped_directory(self):
        self.data["unknown/2024-01-01.json"] = [{"text": "held"}]
        self.write()
        self.run_cli("--team-id", "T2", ok=False)
        report = self.run_cli()
        self.assertEqual(report["records"], 0)
        self.assertEqual(report["gaps"]["unresolved_conversation"], 1)

    def test_download_contract(self):
        seen = []
        class Reply(io.BytesIO):
            status = 200
            class headers:
                get_content_type = staticmethod(lambda: "application/octet-stream")
        class Https:
            def __init__(self, host, timeout):
                self.host = host
            def request(self, method, path, headers):
                self.path = path
                seen.append((self.host, path, headers))
            def getresponse(self):
                data = {"/api/auth.test": b'{"ok":true,"team_id":"T1"}',
                        "/api/files.info?file=F1": b'{"ok":true,"file":{"id":"F1","size":3,"url_private":"https://files.slack.com/file"}}',
                        "/file": b"abc"}
                return Reply(data[self.path])
            def close(self):
                pass
        with patch.dict(os.environ, SLACK_TOKEN="fixture"), patch.object(imp.http.client, "HTTPSConnection", Https):
            source = imp.SlackFiles("T1")
            with source.original("F1", None, 3) as (stream, size):
                self.assertEqual((stream.read(),size), (b"abc",3))
            self.assertEqual([x[0] for x in seen], ["slack.com","slack.com","files.slack.com"])
            with self.assertRaises(imp.ImportProblem):
                imp.SlackFiles("T2")

    @unittest.skipUnless(FIXTURES, "pass the pinned Zulip fixture directory")
    def test_public_fixtures(self):
        for name, digest, counts in [
            ("test_slack_importer", "601627e925c77d7d784bd7899655f74dce8ba785c78da3d01f2f92a4a9312159",
             (4,2,91,2,2)),
            ("test_unicode_slack_importer", "98077bb21ca8d088e8bcd51929e73e205a43e788a0b7f1a4428f44e0c65a75c1",
             (1,3,5,0,0)),
        ]:
            with self.subTest(name=name):
                self.source = FIXTURES / (name + ".zip")
                self.output = self.root / (name + ".bundle.zip")
                self.assertEqual(hashlib.sha256(self.source.read_bytes()).hexdigest(), digest)
                report = self.run_cli()
                self.assertEqual(tuple(report[k] for k in ("people","conversations","records","replies","files")), counts)
                self.assertNotIn("unresolved_conversation", report["gaps"])
                with zipfile.ZipFile(self.output) as z:
                    self.assertEqual(z.read("source.zip"), self.source.read_bytes())

unittest.main()
