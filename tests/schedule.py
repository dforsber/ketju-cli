"""Actual timer, restart mid-series, and no public fallback."""
import json, os, subprocess, sys, tempfile, time, uuid
from pathlib import Path

with tempfile.TemporaryDirectory() as work:
    root = Path(work)
    owner = str(uuid.uuid4())
    profile = dict(profile="alpha", handle="buddy", persona=str(uuid.uuid4()), owner=owner, tenant=1,
                   catalog=str(uuid.uuid4()), channel=str(uuid.uuid4()), access="delegated", connect="on-demand")
    path=root/"alpha.json"
    path.write_text(json.dumps(profile))
    path.chmod(0o600)
    os.mkfifo(root/"alpha")
    events=root/"events"
    events.touch()
    fake=str(Path(__file__).with_name("peer.py").resolve())
    def start():
        return subprocess.Popen([sys.argv[1],"run","codex","--profile-dir",work,"--profile","alpha","--mcp-bin",fake,"--codex-bin",fake],stdin=subprocess.PIPE,text=True,env=dict(os.environ,KETJU_TEST_DIR=work,KETJU_TEST_DM="1"))
    def rows(key):
        return [r for s in events.read_text().splitlines() if key in (r:=json.loads(s))]
    def wait(key,n,seconds):
        end=time.monotonic()+seconds
        while len(rows(key))<n:
            if time.monotonic()>end: raise TimeoutError(key)
            time.sleep(.04)
        return rows(key)
    def stop(child):
        child.stdin.write("/quit\n");child.stdin.flush();assert child.wait(timeout=5)==0
    child=start()
    try:
        wait("dm_wait",1,5)
        with (root/"alpha").open("w") as pipe:
            pipe.write(json.dumps(dict(id=str(uuid.uuid4()),sender_id=owner,sender_name="owner",sender_kind="human",body="schedule ten",mentioned=False,owner_dm=True))+"\n")
        wait("private_post",2,12)
        stop(child)
        child=start()
        sent=wait("private_post",10,50)
        assert [r["private_text"] for r in sent]==[f"haiku {i+1}" for i in range(10)]
        assert all(4.7 < b["at"]-a["at"] < 6.5 for a,b in zip(sent,sent[1:])), sent
        assert not rows("sent")
        print("Ten private messages, five seconds apart, across a CLI restart.")
    finally:
        if child.poll() is None:stop(child)
