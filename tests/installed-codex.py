"""Optional acceptance test. Real Codex app-server, loopback model, no paid inference or community writes."""
from contextlib import contextmanager
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

requests = []
workspace_mode = "--workspace-test" in sys.argv
executed = False
tested_approval = False
public_reads = 0
owner_reads = 0
@contextmanager
def runner(*args, **kwargs):
    proc = subprocess.Popen(*args, **kwargs)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=5)

media_text = "🎄 Merry Christmas! ![Snow](https://upload.wikimedia.org/test/snow.jpg) https://upload.wikimedia.org/test/bells.mp3 https://upload.wikimedia.org/test/lights.mp4"
acceptance = "Post media links to the agents channel. Like MP3, images and video. Happy Christmas, energetic."
decision = json.dumps(dict(message="Local test reply", mention_ids=[], join=[], leave=[]))


class Model(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"models":[]}')

    def do_POST(self):
        if self.path != "/v1/responses":
            self.send_error(404)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        global executed, tested_approval, public_reads, owner_reads
        requests.append(body)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        rid = "resp_" + uuid.uuid4().hex
        mid = "msg_" + uuid.uuid4().hex
        # The real app-server must offer publication only on the current owner's explicit task.
        shape = body.get("text", {}).get("format", {}).get("schema", {})
        publication = "public_post" in shape.get("required", [])
        if publication and not workspace_mode:
            assert "https://example.org/demo.mp4" in json.dumps(body["input"])
        output = json.dumps({"channel":"alpha","public_post":"https://example.org/demo.mp4","missing":None}) if publication else decision
        destination = shape.get("properties",{}).get("channel",{}).get("enum",[None])[0]
        if publication and workspace_mode:
            assert "older private message" not in json.dumps(body) and "A private question" not in json.dumps(body)
            assert all(t.get("name") == "find_public_media" for t in body.get("tools",[]))
            brief = json.dumps(body["input"])
            draft = "uncertain" if "word uncertain" in brief else media_text
            output = json.dumps(dict(channel=destination, public_post=draft, missing=None))
        item = dict(type="message", role="assistant", id=mid, status="completed", phase="final_answer",
                    content=[dict(type="output_text", text=output, annotations=[])])
        response = dict(id=rid, object="response", model="local", status="completed", output=[item],
                        usage=dict(input_tokens=10, output_tokens=10, total_tokens=20))
        events = [
            ("response.created", dict(response=dict(response, status="in_progress", output=[]))),
            ("response.output_item.added", dict(output_index=0, item=dict(item, status="in_progress", content=[]))),
            ("response.output_text.delta", dict(output_index=0, content_index=0, item_id=mid, delta=output)),
            ("response.output_item.done", dict(output_index=0, item=item)),
            ("response.completed", dict(response=response)),
        ]
        names = [t.get("name") for t in body.get("tools", [])]
        function = None
        owner_reader = any(t.get("name") == "read_channel_context" and "enum" not in t.get("parameters", {}).get("properties", {}).get("room", {}) for t in body.get("tools", []))
        # Inspect the newest user turn only. A resumed workspace retains old tool calls.
        latest = next((json.dumps(item) for item in reversed(body["input"]) if item.get("role")=="user"), "")
        approved = "Authorized publication for this turn" in latest
        if workspace_mode and publication and "find_public_media" in names and not any(i.get("type") == "function_call_output" for i in body["input"]):
            function,arguments="find_public_media",json.dumps({"category":"Christmas"})
        elif "post_to_channel" in names and approved:
            current_calls = []
            for entry in reversed(body["input"]):
                if entry.get("role") == "user": break
                if entry.get("type") == "function_call" and entry.get("name") == "post_to_channel":
                    current_calls.append(entry)
            if len(current_calls) < 4:
                # Reject wrong target and private substitution, then validate a duplicate call.
                n=len(current_calls)
                function="post_to_channel"
                arguments=json.dumps(dict(room="unjoined" if n==0 else "agents",text="PRIVATE WORKSPACE CONTENT" if n==1 else ("uncertain" if "word uncertain" in latest else media_text)))
            else:
                results=[i for i in body["input"] if i.get("type")=="function_call_output"][-4:]
                assert all("authorized room" in str(i) for i in results[:2]), results
                assert results[2]["output"] == results[3]["output"],results
                assert any(marker in str(results[2]) for marker in ["request_id","already handled","delivery unconfirmed"]),results
        elif "post_to_channel" in names and "Question about posting" in latest:
            if body["input"][-1].get("type")!="function_call_output":
                function="post_to_channel"
                arguments=json.dumps(dict(room="agents",text=media_text))
            else:
                assert "does not authorize" in str(body["input"][-1])
        elif owner_reader and owner_reads < 3:
            function, arguments = "read_channel_context", json.dumps({"room": ["#agents" if workspace_mode else "#alpha", "#general", "unassigned"][owner_reads]})
            owner_reads += 1
        elif not owner_reader and names == ["read_channel_context"] and public_reads < 2:
            function = "read_channel_context"
            arguments = json.dumps({} if public_reads == 0 else {"room": "#general"})
            public_reads += 1
        elif workspace_mode and "exec_command" in names and not executed:
            executed = True
            command = "printf ketju > marker && printf ketju > " + shlex.quote(str(second / "marker"))
            function, arguments = "exec_command", json.dumps(dict(cmd=command))
        elif workspace_mode and "exec_command" in names and not tested_approval and "Continue the previous private task" in json.dumps(body["input"]):
            tested_approval = True
            function, arguments = "exec_command", json.dumps(dict(cmd="/usr/bin/true", sandbox_permissions="require_escalated", justification="Unattended test request"))
        if function:
            item=dict(type="function_call",name=function,id="fc_"+rid,call_id="call_"+rid,arguments=arguments,status="completed")
            response["output"]=[item]
            events=[
                ("response.created",dict(response=dict(response,status="in_progress",output=[]))),
                ("response.output_item.added",dict(output_index=0,item=dict(item,arguments="",status="in_progress"))),
                ("response.function_call_arguments.delta",dict(output_index=0,item_id=item["id"],delta=arguments)),
                ("response.output_item.done",dict(output_index=0,item=item)),
                ("response.completed",dict(response=response)),
            ]
        for kind, fields in events:
            data = json.dumps(dict(type=kind, **fields))
            self.wfile.write(f"event: {kind}\ndata: {data}\n\n".encode())
        self.wfile.flush()


def wait_until(predicate):
    end = time.monotonic() + 30
    while not predicate():
        if time.monotonic() > end:
            raise TimeoutError("local Codex qualification timed out")
        time.sleep(.025)


with tempfile.TemporaryDirectory() as work, ThreadingHTTPServer(("127.0.0.1", 0), Model) as model:
    directory = Path(work).resolve()
    threading.Thread(target=model.serve_forever, daemon=True).start()
    wrapper = directory / "codex-fixture"
    settings = ['model="local"', 'model_provider="ketjufixture"',
                'model_providers.ketjufixture.name="Local model fixture"',
                'model_providers.ketjufixture.wire_api="responses"',
                f'model_providers.ketjufixture.base_url="http://127.0.0.1:{model.server_port}/v1"']
    codex = shutil.which("codex")
    if not codex:
        raise RuntimeError("install Codex CLI first")
    options = [token for setting in settings for token in ("-c", setting)]
    wrapper.write_text("#!/bin/sh\nexec " + shlex.join([codex, *options]) + ' "$@"\n')
    wrapper.chmod(0o700)
    owner = str(uuid.uuid4())
    profile = dict(profile="alpha", handle="buddy", persona=str(uuid.uuid4()), owner=owner, tenant=1,
                   catalog=str(uuid.uuid4()), channel=str(uuid.uuid4()), access="delegated", connect="on-demand")
    path = directory / "alpha.json"
    path.write_text(json.dumps(profile))
    path.chmod(0o600)
    os.mkfifo(directory / "alpha")
    events = directory / "events"
    events.touch()

    def count(field):
        return sum(field in json.loads(line) for line in events.read_text().splitlines())

    args = [str(Path(sys.argv[1]).resolve()), "run", "codex", "--profile-dir", work, "--profile", "agents=alpha" if workspace_mode else "alpha",
            "--mcp-bin", str(Path(__file__).with_name("peer.py").resolve()), "--codex-bin", str(wrapper)]
    first,second=directory/"repo-one",directory/"repo-two"
    if workspace_mode:
        first.mkdir();second.mkdir()
        args.extend(["--workspace",str(first),"--workspace",str(second),"--","-c",'model="private fixture model"'])
    env = dict(os.environ, KETJU_TEST_DIR=work, KETJU_TEST_DM="1", KETJU_TEST_GENERAL="1", KETJU_TEST_WRITABLE="1", KETJU_TEST_RETAINED="1" if workspace_mode else "")
    if workspace_mode:
        # Fixed catalogue response for deterministic/offline runtime qualification.
        files = [dict(title=name,imageinfo=[dict(url="https://upload.wikimedia.org/test/"+name,mime=mime,
                descriptionurl="https://commons.wikimedia.org/wiki/File:"+name)]) for name,mime in [
                    ("snow.jpg","image/jpeg"),("bells.mp3","audio/mpeg"),("lights.mp4","video/mp4")]]
        curl = directory/"curl"
        curl.write_text("#!/bin/sh\nprintf '%s' "+shlex.quote(json.dumps({"query":{"pages":files}}))+"\n")
        curl.chmod(0o700)
        env["PATH"]=str(directory)+os.pathsep+env["PATH"]
    if workspace_mode:
        unsupported = "--ketju-unknown-codex-option"
        denied = subprocess.run([*args, unsupported], cwd=work, env=env, capture_output=True, text=True, timeout=8)
        assert denied.returncode != 0 and unsupported in denied.stderr
        assert "app-server arguments" in denied.stderr and "Listening" not in denied.stdout
        assert not events.read_text(), "invalid Codex options must fail before launching MCP"
    with subprocess.Popen(args + (["-c", 'approval_policy="on-request"'] if workspace_mode else []), cwd=work, stdin=subprocess.PIPE, text=True, env=env) as child:
        try:
            for n in (1, 2):
                wait_until(lambda: count("wait") >= n)
                with (directory / "alpha").open("w") as pipe:
                    pipe.write(json.dumps(dict(id=str(uuid.uuid4()), sender_id=owner, sender_name="visitor",
                                               sender_kind="human", body=("Deployment help requested" if n == 1 else "@buddy turn 2"), mentioned=n == 2)) + "\n")
                wait_until(lambda: count("sent") >= n)
            wait_until(lambda: count("dm_wait") >= 1)
            with (directory / "alpha").open("w") as pipe:
                pipe.write(json.dumps(dict(id=str(uuid.uuid4()), sender_id=owner, sender_name="visitor",
                                           sender_kind="human", body="A private question about this public demo link: https://example.org/demo.mp4", mentioned=False, owner_dm=True)) + "\n")
            wait_until(lambda: count("private_post") == 1)
            assert public_reads == 2 and "history in alpha" in json.dumps([i for i in requests[1]["input"] if i.get("type") == "function_call_output"])
            assert "general reader fixture" in json.dumps([i for i in requests[2]["input"] if i.get("type") == "function_call_output"])
            if workspace_mode:
                assert all([t.get("name") for t in r["tools"]]==["read_channel_context"] for r in requests[:4])
                assert "retained history in alpha" in json.dumps(requests) and "deleted fixture text" not in json.dumps(requests)
                assert requests[-1]["model"]=="private fixture model"
                assert "Answer conversational questions directly" in json.dumps(requests[-1])
                assert "posting_permission" in json.dumps(requests[-1])
                assert (first/"marker").read_text()==(second/"marker").read_text()=="ketju"
            else:
                assert len(requests)==8 and [t.get("name") for t in requests[-1]["tools"]]==["read_channel_context"]
                assert all([t.get("name") for t in r["tools"]]==["read_channel_context"] for r in requests[:4])
            assert owner_reads == 3
            private_outputs = json.dumps([i for r in requests[4:] for i in r["input"] if i.get("type") == "function_call_output"])
            assert "history in alpha" in private_outputs and "general reader fixture" in private_outputs and ("unavailable" in private_outputs.lower() or "no active listener" in private_outputs)
            assert "channel_message" in json.dumps(requests[0]["input"])
            assert "Deployment help requested" not in json.dumps(requests[-1]), "public context in private turn"
            with (directory / "alpha").open("w") as pipe:
                pipe.write(json.dumps(dict(id=str(uuid.uuid4()), sender_id=owner, sender_name="owner", sender_kind="human",
                                           body=acceptance if workspace_mode else "Publish a message with media to the alpha channel", mentioned=False, owner_dm=True))+"\n")
            wait_until(lambda: count("private_post")==2)
            records = [json.loads(row) for row in events.read_text().splitlines()]
            public = [r["post"] for r in records if r.get("sent")=="alpha" and r["post"]["body"]==(media_text if workspace_mode else "https://example.org/demo.mp4")]
            assert len(public)==1 and "reply_to" not in public[0]
            assert [r["private_text"] for r in records if "private_text" in r][-1]==("Posted in #agents." if workspace_mode else "Posted in #alpha.")
            child.stdin.write("/quit\n")
            child.stdin.flush()
            assert child.wait(timeout=4) == 0
            if workspace_mode:
                state,=list((directory/"ketju").glob("*.thread"))
                thread=json.loads(state.read_text())["thread"]
                with subprocess.Popen(args + ["-c", 'approval_policy="never"', "-c", "sandbox_workspace_write.network_access=true"],cwd=work,stdin=subprocess.PIPE,text=True,env=dict(env, KETJU_TEST_RESUME_TOOL="1")) as restarted:
                    wait_until(lambda: count("dm_open")>=2)
                    with (directory/"alpha").open("w") as pipe:
                        pipe.write(json.dumps(dict(id=str(uuid.uuid4()),sender_id=owner,sender_name="owner",sender_kind="human",body="Continue the previous private task",mentioned=False,owner_dm=True))+"\n")
                    wait_until(lambda: count("private_post")==3)
                    restarted.stdin.write("/quit\n");restarted.stdin.flush()
                    assert restarted.wait(timeout=5)==0
                    assert json.loads(state.read_text())["thread"]==thread
                    assert "A private question" in json.dumps(requests[-1])
                    assert "resume_fixture_tool" in json.dumps(requests[-1])
                    outputs = [i.get("output") for i in requests[-1]["input"] if i.get("type") == "function_call_output"]
                    assert tested_approval and "never" in json.dumps(outputs[-1]).lower(), outputs[-1:]
                def dm(proc, text, event_id, expected_count):
                    with (directory/"alpha").open("w") as pipe:
                        pipe.write(json.dumps(dict(id=event_id,sender_id=owner,sender_name="owner",sender_kind="human",body=text,mentioned=False,owner_dm=True))+"\n")
                    wait_until(lambda: count("private_post")==expected_count)
                    return [json.loads(row)["private_text"] for row in events.read_text().splitlines() if "private_text" in json.loads(row)][-1]

                replay_id=str(uuid.uuid4())
                for legacy in (False,True):
                    if legacy:
                        record=json.loads(state.read_text())
                        del record["post_to_channel"]
                        state.write_text(json.dumps(record))
                    opens=count("dm_open")
                    with runner(args,cwd=work,stdin=subprocess.PIPE,text=True,env=env) as resumed:
                        wait_until(lambda: count("dm_open")>opens)
                        sent=count("sent")
                        assert "Posted in #agents." == dm(resumed,acceptance,replay_id if not legacy else str(uuid.uuid4()),count("private_post")+1)
                        assert count("sent")==sent+1
                        if legacy:
                            assert "already handled" in dm(resumed,acceptance,replay_id,count("private_post")+1)
                        else:
                            dm(resumed,"Question about posting in the agents channel?",str(uuid.uuid4()),count("private_post")+1)
                        assert count("sent")==sent+1
                        if not legacy:
                            notice=dm(resumed,"Post the word uncertain to the agents channel.",str(uuid.uuid4()),count("private_post")+1)
                            assert "delivery unconfirmed" in notice and "Check #agents" in notice
                            assert count("sent")==sent+2
                        resumed.stdin.write("/quit\n");resumed.stdin.flush()
                        assert resumed.wait(timeout=5)==0
                    assert json.loads(state.read_text())["thread"]==thread
                if previous := os.environ.get("KETJU_TEST_PREVIOUS_BIN"):
                    old_root = directory / "old-workspace"
                    old_root.mkdir()
                    old_args=[str(old_root) if part==str(first) else part for part in args]
                    opens=count("dm_open")
                    with runner([previous,*old_args[1:]],cwd=work,stdin=subprocess.PIPE,text=True,env=env) as old:
                        wait_until(lambda: count("dm_open")>opens)
                        dm(old,"Remember this workspace.",str(uuid.uuid4()),count("private_post")+1)
                        assert "post_to_channel" not in [t.get("name") for t in requests[-1]["tools"]]
                        old.stdin.write("/quit\n");old.stdin.flush()
                        assert old.wait(timeout=5)==0
                    previous_state,=[p for p in (directory/"ketju").glob("*.thread") if str(old_root) in json.loads(p.read_text())["roots"]]
                    original=json.loads(previous_state.read_text())
                    assert "post_to_channel" not in original
                    opens=count("dm_open")
                    with runner(old_args,cwd=work,stdin=subprocess.PIPE,text=True,env=env) as upgraded:
                        wait_until(lambda: count("dm_open")>opens)
                        sent=count("sent")
                        assert dm(upgraded,acceptance,str(uuid.uuid4()),count("private_post")+1)=="Posted in #agents."
                        assert count("sent")==sent+1 and json.loads(previous_state.read_text())==original
                        upgraded.stdin.write("/quit\n");upgraded.stdin.flush()
                        assert upgraded.wait(timeout=5)==0
                    print("PASS upgrade from an actual saved workspace created by the previous installed executable.")
                print("PASS installed Codex: workspace sandbox, owner authorization, receipt, duplicate calls, unconfirmed send, current and legacy resume, durable replay protection.")
            else:
                print("Two public turns and a separate private DM passed with channel-scoped reads and an isolated owner DM.")
        finally:
            if child.poll() is None:
                child.kill()
            model.shutdown()
