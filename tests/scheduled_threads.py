"""Public /ask through the real CLI, model decision schema, persistent queue and MCP stdio."""
import json, os, subprocess, sys, tempfile, time, uuid
from pathlib import Path

with tempfile.TemporaryDirectory() as work:
    root = Path(work)
    peer = str(Path(__file__).with_name("peer.py").resolve())
    profile = dict(profile="agents", handle="buddy", persona=str(uuid.uuid4()), owner=str(uuid.uuid4()),
                   tenant=1,catalog=str(uuid.uuid4()), channel=str(uuid.uuid4()), access="delegated", connect="on-demand")
    path = root / "agents.json"
    path.write_text(json.dumps(profile))
    path.chmod(0o600)
    os.mkfifo(root / "agents")
    events = root / "events"
    events.touch()
    def start(exact=False):
        return subprocess.Popen([sys.argv[1],"run","codex","--profile-dir",work,"--profile","agents",
            "--mcp-bin",peer,"--codex-bin",peer], stdin=subprocess.PIPE, text=True,
            env=dict(os.environ,KETJU_TEST_DIR=work,KETJU_TEST_THREADS="1",KETJU_TEST_RETAINED="1",KETJU_TEST_EXACT="1" if exact else ""))
    def cmd(child,line):
        child.stdin.write(line+"\n"); child.stdin.flush()
    def wait(key,n):
        end=time.monotonic()+(250 if os.environ.get("KETJU_TEST_TWO_MINUTES") else 12)
        while time.monotonic()<end:
            rows=[r for line in events.read_text().splitlines() if key in (r:=json.loads(line))]
            if len(rows)>=n: return rows
            time.sleep(.025)
        raise AssertionError((key,n,events.read_text()))
    child=start()
    try:
        wait("wait",1)
        cmd(child,"/ask agents root A,root B,root C")
        wait("sent",2)
        cmd(child,"/quit"); assert child.wait(timeout=5)==0
        child=start(exact=True)
        sent=wait("sent",6)
        for i in range(0,6,2):
            parent, reply = sent[i:i+2]
            assert "reply_to" not in parent["post"]
            assert reply["post"]["reply_to"] == parent["mid"]
            assert reply["post"]["body"] == parent["post"]["body"]+" detail"
        assert [r["post"]["body"] for r in sent[::2]] == ["root A","root B","root C"]
        assert all(b["at"]-a["at"]>=(119.9 if os.environ.get("KETJU_TEST_TWO_MINUTES") else .90) for a,b in zip(sent[::2],sent[2::2]))
        cmd(child,"/ask agents missing,wrong actor,deleted,ack only,final")
        sent=wait("sent",12)
        assert [r["post"]["body"] for r in sent[6:]] == ["missing","wrong actor","deleted","ack only","final","final detail"]
        assert sent[-1]["post"]["reply_to"] == sent[-2]["mid"]
        assert len(wait("exact",6)) >= 6
        assert len({r["post"]["request_id"] for r in sent}) == 12
        def activity(roots, last="reply"):
            rows=[dict(id=str(uuid.uuid4()),sender_id=profile["owner"],sender_kind="human",sender_name="User",mentioned=False,
                       thread_reply=True,thread_root=parent,body=last if n==1 else "reply") for n,parent in enumerate(roots)]
            with (root/"agents").open("w") as pipe: pipe.write(json.dumps({"batch":rows})+"\n")
            return rows
        first, second = sent[0]["mid"], sent[2]["mid"]
        same = activity([first,first])
        assert wait("sent",13)[-1]["post"]["reply_to"] == same[0]["id"]
        mixed = activity([first,second])
        deadline=time.monotonic()+8
        while not any(r.get("prompt",{}).get("event",{}).get("channel_messages",[{}])[-1].get("id")==mixed[-1]["id"]
                      for r in map(json.loads,events.read_text().splitlines())):
            if time.monotonic()>deadline: raise TimeoutError("mixed thread decision")
            time.sleep(.025)
        cmd(child,"/say agents marker")
        wait("sent",14)
        selected = activity([first,second],"selected")
        latest = wait("sent",15)
        assert [r["post"]["body"] for r in latest[12:]] == ["batch answer","marker","batch answer"]
        assert latest[-1]["post"]["reply_to"] == selected[-1]["id"]
        assert not any("private_post" in line for line in events.read_text().splitlines())
        cmd(child,"/ask agents preflight")
        wait("preflight",1)
        deadline=time.monotonic()+3
        while not any("preflight" in f.read_text() for f in (root/"ketju").glob("*.schedule")):
            if time.monotonic()>deadline: raise AssertionError("unsent schedule lost")
            time.sleep(.01)
        cmd(child,"/quit"); assert child.wait(timeout=5)==0
        child=start(exact=True)
        recovered=wait("sent",17)
        assert [r["post"]["body"] for r in recovered[15:]]==["preflight","preflight detail"]
        assert recovered[-1]["post"]["reply_to"]==recovered[-2]["mid"]
        print("PASS scheduled channel roots, exact thread routing across restart, lost ACK, absent/foreign/deleted echo, no duplicates or fallback")
    finally:
        if child.poll() is None: cmd(child,"/quit"); child.wait(timeout=5)
