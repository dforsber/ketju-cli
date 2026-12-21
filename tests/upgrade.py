"""Upgrade a local broker before admitting the persona. Exercise both outcomes."""
import concurrent.futures
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid


def check(mode):
    with tempfile.TemporaryDirectory() as work:
        root = Path(work)
        persona = dict(profile="alpha", handle="buddy", persona=str(uuid.uuid4()), owner=str(uuid.uuid4()),
                       tenant=1, catalog=str(uuid.uuid4()), channel=str(uuid.uuid4()), access="delegated",
                       connect="on-demand")
        profile = root / "alpha.json"
        profile.write_text(json.dumps(persona))
        profile.chmod(0o600)
        os.mkfifo(root / "alpha")
        (root / "old-host").write_text(mode)
        events = root / "events"
        events.touch()
        fixture = str(Path(__file__).with_name("peer.py").resolve())
        args = [sys.argv[1], "run", "codex", "--profile-dir", work, "--profile", "alpha",
                "--mcp-bin", fixture, "--codex-bin", fixture]
        with subprocess.Popen(args, stdin=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              env=dict(os.environ, KETJU_TEST_DIR=work, KETJU_TEST_DM="1")) as proc:
            try:
                if mode == "once":
                    end = time.monotonic() + 30
                    while '"dm_wait"' not in events.read_text():
                        if time.monotonic() > end or proc.poll() is not None:
                            raise AssertionError("fresh host did not start listening")
                        time.sleep(.05)
                    _, log = proc.communicate("/quit\n", timeout=5)
                    assert proc.returncode == 0
                else:
                    _, log = proc.communicate(timeout=30)
                    assert proc.returncode != 0 and "does not support the required channel, thread and owner DM feeds" in log
                calls = [json.loads(s) for s in events.read_text().splitlines()]
                assert sum("legacy" in r for r in calls) == (1 if mode == "once" else 2)
                assert sum("admission" in r for r in calls) == (1 if mode == "once" else 0)
                assert not any("sent" in r or "private_post" in r for r in calls)
            finally:
                if proc.poll() is None:
                    proc.kill()


with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
    list(pool.map(check, ("once", "busy")))
