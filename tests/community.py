"""Drive the real ketju binary through two isolated, deterministic channel assignments."""
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path


def check(directory):
    fixture = str(Path(__file__).with_name("peer.py").resolve())
    owner, persona, catalog = (str(uuid.uuid4()) for _ in range(3))
    events = directory / "events"
    events.touch()
    for room in ("alpha", "beta"):
        profile = dict(profile=room, owner=owner, persona=persona, handle="buddy", catalog=catalog,
                       channel=str(uuid.uuid4()), tenant=1, access="delegated", connect="on-demand", wake="mentions")
        path = directory / (room + ".json")
        path.write_text(json.dumps(profile))
        path.chmod(0o600)
        os.mkfifo(directory / room)

    def history():
        return [json.loads(row) for row in events.read_text().splitlines() if row]

    def wait(key, value, count=1):
        end = time.monotonic() + 8
        while time.monotonic() < end:
            rows = [r for r in history() if r.get(key) == value]
            if len(rows) >= count:
                return rows[count - 1]
            time.sleep(.015)
        raise AssertionError((key, value, count, history()))

    def push(room, body, mention=False, sender=owner, kind="human", private=False, **metadata):
        row = dict(id=str(uuid.uuid4()), sender_id=sender, sender_name="visitor",
                   sender_kind=kind, body=body, mentioned=mention, owner_dm=private, **metadata)
        with (directory / room).open("w") as pipe:
            pipe.write(json.dumps(row) + "\n")
        return row["id"]

    args = [sys.argv[1], "run", "codex", "--profile-dir", str(directory), "--profile", "alpha",
            "--profile", "beta", "--mcp-bin", fixture, "--codex-bin", fixture, "--initiative", "Help with open questions"]
    env = dict(os.environ, KETJU_TEST_DIR=str(directory), KETJU_TEST_DM="1", KETJU_TEST_TYPING="1")
    terminal = directory / "terminal"
    with terminal.open("w") as log, subprocess.Popen(args, env=env, stdin=subprocess.PIPE, stderr=log, text=True) as proc:
        def command(line):
            proc.stdin.write(line + "\n")
            proc.stdin.flush()
        try:
            command("/join general")
            for room in ("alpha", "beta"):
                wait("wait", room)
                push(room, "ordinary " + room)
                wait("wait", room, 2)
            locked = subprocess.run(args, env=env, capture_output=True, timeout=4)
            assert locked.returncode != 0 and b"already follows" in locked.stderr
            assert not any("sent" in r for r in history())
            assert not any("typing" in r for r in history())
            command("/join #alpha")
            command("/status alpha")
            wait("permission_status", "alpha")
            command("/inbox alpha")
            wait("private_history", "alpha")
            command("/say alpha refused")
            wait("refused", "alpha")
            first = push("alpha", "@buddy slow", True)
            # Ensure the slower room's turn has actually started.
            until = time.monotonic() + 4
            while not any(r.get("prompt", {}).get("event", {}).get("mention", {}).get("id") == first for r in history()):
                assert time.monotonic() < until
                time.sleep(.01)
            second = push("beta", "@buddy quick", True)
            assert wait("sent", "beta")["post"]["reply_to"] == second
            assert wait("sent", "alpha")["post"]["reply_to"] == first
            sends = [r for r in history() if "sent" in r]
            assert [r["sent"] for r in sends] == ["beta", "alpha"]
            assert all(r["post"]["mention_ids"] == [owner] for r in sends)
            push("alpha", "question after introduction")
            assert wait("sent", "alpha", 2)["post"]["body"] == "Following up."
            push("alpha", "another question")
            push("beta", "@buddy own echo", True, persona)
            command("/say beta uncertain")
            wait("sent", "beta", 2)
            command("/ask alpha leave beta")
            # A local leave is complete when a new Ketju process can acquire beta.
            # Queue the next operator command after observing the supervisor's status.
            until = time.monotonic() + 4
            while not any(r.get("prompt", {}).get("event", {}).get("operator_goal") == "leave beta" for r in history()):
                assert time.monotonic() < until
                time.sleep(.01)
            command("/ask alpha join beta")
            wait("join", "beta", 2)
            wait("wait", "beta", 4)
            command("/say alpha fence")
            wait("sent", "alpha", 3)
            ordinary = [r["prompt"] for r in history() if "channel_message" in r.get("prompt",{}).get("event",{})]
            assert {p["event"]["channel_message"]["body"] for p in ordinary} >= {"ordinary alpha","ordinary beta","another question"}
            assert all(p["initiative_goal"] == "Help with open questions" for p in ordinary)
            followup = push("alpha", "can you explain?", thread_root=first, thread_reply=True)
            assert wait("sent", "alpha", 4)["post"]["reply_to"] == followup
            turns = [r for r in history() if "turn" in r]
            assert len({r["turn"] for r in turns if r["prompt"]["room"] == "alpha"}) == 1
            assert len({r["turn"] for r in turns}) == 2
            assert sum(r.get("post", {}).get("body") == "uncertain" for r in history()) == 1
            for r in turns:
                other = "alpha" if r["prompt"]["room"] == "beta" else "beta"
                assert f"ordinary {other}" not in str(r["prompt"])
                assert f"history in {other}" not in str(r["prompt"])
            with (directory / "alpha").open("w") as pipe:
                changes = [{"member_id":owner,"action":action} for action in ("joined","left")]
                for change in changes:
                    pipe.write(json.dumps({"membership":change}) + "\n")
            end = time.monotonic() + 4
            while time.monotonic() < end and len([change for row in history() if row.get("roster") == "alpha" for change in row["changes"]]) < 2:
                time.sleep(.025)
            assert [change for row in history() if row.get("roster") == "alpha" for change in row["changes"]] == changes
            leader = [r["dm_open"] for r in history() if "dm_open" in r][-1]
            push(leader, "own echo", sender=persona, private=True)
            push(leader, "other actor", sender=str(uuid.uuid4()), private=True)
            push(leader, "private question", private=True)
            push(leader, "uncertain", private=True)
            assert wait("private_post", leader, 1)["private_text"] == "private answer private question"
            assert wait("private_post", leader, 2)["private_text"] == "private answer uncertain"
            public_before = sum(r.get("sent") == leader for r in history())
            followup_id = push(leader, "public followup", True)
            assert wait("sent", leader, public_before+1)["post"]["reply_to"] == followup_id
            assert any(r.get("writing") and r["dm"] for r in history())
            assert any(r.get("writing") and not r["dm"] for r in history())
            assert any(r.get("writing") is False for r in history())
            private_turns = [r for r in history() if "owner_dm" in r.get("prompt", {}).get("event", {})]
            before = len([r for r in history() if r.get("sent") == "alpha"])
            push(leader, "Post to #alpha: Public hello!", private=True)
            assert wait("sent", "alpha", before+1)["post"]["body"] == "Public hello!"
            assert wait("private_post", leader, 3)["private_text"] == "Posted in #alpha."
            push(leader, "Post a welcome message in #alpha.", private=True)
            assert wait("sent", "alpha", before+2)["post"]["body"] == "Welcome, everyone!"
            assert wait("private_post", leader, 4)["private_text"] == "Posted in #alpha."
            push(leader, "/say #general do not send", private=True)
            assert "couldn't confirm" in wait("private_post", leader, 5)["private_text"]
            push(leader, "/say #alpha refused", private=True)
            assert "couldn't confirm" in wait("private_post", leader, 6)["private_text"]
            push(leader, "Post to #alpha: uncertain", private=True)
            assert wait("sent","alpha",before+3)["post"]["body"] == "uncertain"
            assert "couldn't confirm" in wait("private_post", leader, 7)["private_text"]
            # Force a private 403 after a successful public write. Neither side is replayed.
            push(leader, "Post to #alpha: receipt will fail", private=True)
            assert wait("sent", "alpha", before+4)["post"]["body"] == "receipt will fail"
            assert wait("private_post", leader, 8)["private_text"] == "Posted in #alpha."
            push(leader, "Laitatko videon https://example.org/demo.mp4 myös alpha kanavalle", private=True)
            shared = wait("sent", "alpha", before+5)["post"]
            assert shared["body"] == "https://example.org/demo.mp4" and "reply_to" not in shared
            assert wait("private_post", leader, 9)["private_text"] == "Viesti lähetetty kanavalle #alpha."
            # A public request can open a fresh top-level post even from within a thread.
            push("alpha", "@buddy publish outside this thread", True, thread_root=first, thread_reply=True)
            root_post = wait("sent", "alpha", before+6)["post"]
            assert root_post["body"] == "Standalone announcement" and "reply_to" not in root_post
            push(leader, "Share https://example.org/file?X-Amz-Signature=synthetic in #alpha", private=True)
            assert "public link" in wait("private_post", leader, 10)["private_text"]
            assert not any("X-Amz-Signature=" in r.get("post",{}).get("body","") for r in history())
            push(leader, "Publish to alpha a message with media https://example.org/demo.jpg https://example.org/demo.mp3 https://example.org/demo.mp4", private=True)
            media = wait("sent", "alpha", before+7)["post"]
            assert "reply_to" not in media and all(ext in media["body"] for ext in (".jpg",".mp3",".mp4"))
            assert wait("private_post", leader, 11)["private_text"] == "Posted in #alpha."
            for n, (request, expected) in enumerate([
                ("Share media without a public link in the alpha channel", "Which image"),
                ("Post to #alpha: https://example.org/a?X-Amz-Signature=synthetic", "public link"),
                ("Can you explain how I could post in the alpha channel?", "private answer"),
                ("Publish the wrong destination fixture to alpha", "couldn't prepare"),
            ], start=12):
                push(leader, request, private=True)
                assert expected in wait("private_post", leader, n)["private_text"]
            assert sum(r.get("sent")=="alpha" for r in history()) == before+7
            assert not any(r.get("post",{}).get("body")=="Welcome, everyone!" and r.get("sent")=="beta" for r in history())
            push(leader, "Post to #alpha: impostor", sender=str(uuid.uuid4()), private=True)
            assert not any(r.get("post",{}).get("body") in ("do not send","impostor") for r in history())
            assert len(private_turns) == 2 and len({r["turn"] for r in private_turns}) == 1
            assert any(row["body"]=="older private message" for row in private_turns[0]["prompt"]["recent_private_context"])
            assert private_turns[0]["turn"] not in {r["turn"] for r in turns}
            assert all("private question" not in str(r) for r in history()
                       if "sent" in r or ("prompt" in r and r["prompt"].get("room") != "owner_dm"))
            assert not any("other actor" in str(r["prompt"]) for r in private_turns)
            widget = str(uuid.uuid4())
            count = sum(r.get("private_post") == leader for r in history())
            payloads = ["Ketju widget v1\n" + json.dumps(dict(block="food", item=food, active=True)) for food in ["thai", "pizza", "soup"]]
            for body in payloads:
                push(leader, body, private=True, thread_root=widget, widget_thread=widget)
            for i, body in enumerate(payloads, start=1):
                received = wait("private_post", leader, count + i)
                assert received["thread_root"] == widget and received["private_text"].endswith(body)
            assert all(wait("private_post", leader, n)["thread_root"] is None for n in [1,2])

            # Lose the MCP subprocess while both remote reads are parked.
            # Use beta so the alpha admission assertions still cover isolation.
            before = sum(r.get("join") == "beta" for r in history())
            private_before = sum("private_post" in r for r in history())
            public_before = sum("sent" in r for r in history())
            with (directory / "beta").open("w") as pipe:
                pipe.write(json.dumps({"disconnect_fixture": True}) + "\n")
            wait("join", "beta", before + 1)
            wait("admission", "beta", before + 1)
            # The replacement transport takes its own posting decision.
            command("/status beta")
            command("/say beta fresh after recovery")
            until = time.monotonic() + 8
            while not any(r.get("post", {}).get("body") == "fresh after recovery" for r in history()):
                assert time.monotonic() < until, terminal.read_text()
                time.sleep(.02)
            assert sum("private_post" in r for r in history()) == private_before
            assert sum("sent" in r for r in history()) == public_before + 1
            leader = [r["dm_wait"] for r in history() if "dm_wait" in r][-1]
            count = sum(r.get("private_post") == leader for r in history())
            push(leader, "fresh DM after recovery", private=True)
            assert wait("private_post", leader, count + 1)["private_text"] == "private answer fresh DM after recovery"

            command("/quit")
            assert proc.wait(timeout=3) == 0
            diagnostic = terminal.read_text()
            assert "--profile ROOM=PROFILE" in diagnostic
            assert not any(r.get("join") == "general" for r in history())
            assert "[alpha] already joined" in diagnostic and "Public channel reader: ready." in diagnostic
            assert sum(r.get("admission")=="alpha" for r in history()) == 1
            assert "Public posting approval: approved." in diagnostic and "Public posting: enabled" in diagnostic
            assert "[owner DM] you: older private message" in diagnostic
            assert "read-only conversation; check /status ROOM" in diagnostic
            assert "[owner DM] delivery unconfirmed (HTTP 403, binding_expired, 2026-12-22T19:00:00.000Z, event_id " in diagnostic
            assert diagnostic.count("received a new message") == 16 + len(payloads)
            assert "[owner DM] public post status delivery: delivery unconfirmed (HTTP 403" in diagnostic
            assert sum(r.get("post", {}).get("body") == "receipt will fail" for r in history()) == 1
        finally:
            if proc.poll() is None:
                proc.kill()

    workspace_args = [sys.argv[1], "run", "codex", "--profile-dir", str(directory), "--profile", "alpha",
                      "--mcp-bin", fixture, "--codex-bin", fixture, "--workspace", str(directory)]
    # First run an explicitly interactive thread, then resume it unattended.
    env["KETJU_TEST_LIVE_ONLY"] = "1"
    env["KETJU_TEST_LAYOUT"] = "1"
    for interactive in (True, False):
        events.write_text("")
        args = workspace_args + (["--", "-c", 'approval_policy="on-request"'] if interactive else [])
        with terminal.open("w") as log, subprocess.Popen(args, env=env, stdin=subprocess.PIPE, stderr=log, text=True) as proc:
            try:
                wait("dm_wait", "alpha")
                push("alpha", "Check my workspace", private=True)
                if interactive:
                    notice = wait("private_post", "alpha")["private_text"]
                    assert "request 1" in notice and "LOCAL_ONLY" not in notice
                    assert not any("local_denial" in row or "sent" in row for row in history())
                    proc.stdin.write("/deny 1\n")
                    proc.stdin.flush()
                assert wait("private_post", "alpha", 2 if interactive else 1)["private_text"] == "Understood."
                assert sum("layout" in r for r in history()) == 1
                assert sum("suggest" in r for r in history()) == int(interactive)
                assert sum("local_denial" in r for r in history()) == 1
                assert sum("admission" in r for r in history()) == 1
                assert not any("private_history" in r for r in history())
                assert terminal.read_text().count("echo LOCAL_ONLY") == int(interactive)
                assert ("Local decision:" in terminal.read_text()) == interactive
                assert not any("sent" in r for r in history())
                if not interactive:
                    progress_root = str(uuid.uuid4())
                    push("alpha","Progress fixture",private=True,thread_root=progress_root,widget_thread=progress_root)
                    deadline=time.monotonic()+18
                    while len([r for r in history() if "private_post" in r]) < 3:
                        assert time.monotonic()<deadline
                        time.sleep(.05)
                    assert [r["private_text"] for r in history() if "private_post" in r][-2:]==["Step 1 · Running a command.","Finished."]
                    assert all(r["thread_root"] == progress_root for r in [r for r in history() if "private_post" in r][-2:])
                    assert not any("PRIVATE SENTINEL" in r.get("private_text","") or "PRIVATE COMMAND" in r.get("private_text","") or "sent" in r for r in history())
                proc.stdin.write("/quit\n")
                proc.stdin.flush()
                assert proc.wait(timeout=4) == 0
            finally:
                if proc.poll() is None:
                    proc.kill()


with tempfile.TemporaryDirectory() as work:
    check(Path(work))
