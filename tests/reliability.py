"""Private owner isolation and reader replacement using only local stdio peers."""
import json, os, subprocess, sys, tempfile, time, uuid
from pathlib import Path

def exercise(case):
    with tempfile.TemporaryDirectory() as work:
        root=Path(work)
        peer=str(Path(__file__).with_name("peer.py").resolve())
        uid=lambda: str(uuid.uuid4())
        owner, channel=uid(),uid()
        profile=dict(profile="alpha",owner=owner,persona=uid(),handle="buddy",catalog=uid(),channel=channel,tenant=1,access="delegated",connect="on-demand",wake="mentions")
        path=root/"alpha.json"
        path.write_text(json.dumps(profile))
        path.chmod(0o600)
        os.mkfifo(root/"alpha")
        events=root/"events"
        events.touch()
        def rows(key):
            return [r for s in events.read_text().splitlines() if key in (r:=json.loads(s))]
        def wait(key,n=1,timeout=6):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                found=rows(key)
                if len(found)>=n:return found[n-1]
                time.sleep(.015)
            raise AssertionError((case,key,n))
        def push(body="",**extra):
            row=dict(id=uid(),sender_id=owner,sender_name="owner",sender_kind="human",body=body,mentioned=False,owner_dm=True)
            row.update(extra)
            with (root/"alpha").open("w") as f:f.write(json.dumps(row)+"\n")
            return row["id"]
        args=[sys.argv[1],"run","codex","--profile-dir",work,"--profile","alpha","--mcp-bin",peer,"--codex-bin",peer]
        if case=="workspace":args+=["--workspace",work]
        env=dict(os.environ,KETJU_TEST_DIR=work,KETJU_TEST_DM="1",KETJU_TEST_WRITABLE="1",KETJU_AUDIT=case)
        with subprocess.Popen(args,stdin=subprocess.PIPE,text=True,env=env) as proc:
            try:
                wait("dm_wait")
                if case in ("workspace","private"):
                    push("Post to #alpha: Hello. But don't send yet.")
                    wait("private_post")
                    assert not rows("sent"),"draft was published"
                    push("Was the post in #alpha successful?")
                    wait("private_post",2)
                    assert not rows("sent"),"question authorized publication"
                    push("Post to #alpha: partial",truncated=True)
                    wait("private_post",3)
                    assert not rows("sent")
                    push("Post to #alpha: Ready!")
                    assert wait("sent")["post"]["body"]=="Ready!"
                    wait("private_post",4)
                    push("Post a welcome message in #alpha.")
                    assert wait("sent",2)["post"]["body"]=="Welcome, everyone!"
                    assert wait("private_post",5)["private_text"]=="Posted in #alpha."
                    assert len(rows("sent"))==2
                    if case=="workspace":
                        assert [a["attempted"] for a in rows("attempted")]==[False,False,True]
                elif case=="changed":
                    push("slow private")
                    wait("turn")
                    (root/"changed-dm").touch()
                    push(disconnect_fixture=True)
                    wait("join",2)
                    wait("dm_wait",3)
                    push("new binding")
                    assert wait("private_post")["private_text"]=="private answer new binding"
                    assert len(rows("private_post"))==1
                elif case=="disconnect":
                    first=push("slow private")
                    wait("turn")
                    second=push("second pending")
                    wait("dm_wait",3)
                    push(disconnect_fixture=True)
                    wait("join",2)
                    wait("dm_wait",4)
                    wait("private_post",2)
                    push("slow private",id=first)
                    push("second pending",id=second)
                    push("new")
                    wait("private_post",3)
                    assert [r["private_text"] for r in rows("private_post")]==["private answer "+s for s in ["slow private","second pending","new"]]
                    assert len(rows("turn"))==3
                elif case=="thread":
                    push("plain")
                    prompt=wait("turn")["prompt"]
                    assert prompt["recent_private_context"][0]["thread_root"]==channel
                elif case=="delay":
                    push("plain")
                    wait("private_history")
                    wait("private_post",timeout=1.5)
                proc.stdin.write("/quit\n")
                proc.stdin.flush()
                assert proc.wait(timeout=4)==0
            finally:
                if proc.poll() is None:proc.kill()
    print("PASS",case)

for case in sys.argv[2:] or ["private","workspace","thread","delay","disconnect","changed"]:exercise(case)
