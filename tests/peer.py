#!/usr/bin/env python3
"""Stdio fixtures for the public room connector and the streaming Codex provider."""
import json
import os
import selectors
import sys
import time
import uuid
from pathlib import Path

directory = Path(os.environ["KETJU_TEST_DIR"])


def record(**data):
    with (directory / "events").open("a") as sink:
        sink.write(json.dumps(data) + "\n")


def output(obj):
    print(json.dumps(obj), flush=True)


def mcp(path):
    profile = json.loads(Path(path).read_text())
    room, channel = profile["profile"], profile["channel"]
    record(join=room)
    sel = selectors.DefaultSelector()
    sel.register(sys.stdin, selectors.EVENT_READ)
    pipe = os.fdopen(os.open(directory / room, os.O_RDWR), "r")
    sel.register(pipe, selectors.EVENT_READ)
    can_send = bool(os.environ.get("KETJU_TEST_THREADS") or os.environ.get("KETJU_TEST_WRITABLE"))
    echoes = {}
    arrived = []
    waiter = None
    private_rows, private_queue, private_waiter = [], [], None
    dm = str(uuid.uuid5(uuid.NAMESPACE_URL, profile["persona"]))
    if (directory/"changed-dm").exists(): dm=str(uuid.uuid4())
    general = "f9ee65ba-551d-88ca-98af-630c9930466a"
    sent_confirmations = 0
    supports_dm = os.environ.get("KETJU_TEST_DM") == "1"


    def reply(rid, **data):
        output(dict(jsonrpc="2.0", id=rid, result=data))

    def frames():
        buffers = {pipe: b"", sys.stdin: b""}
        while True:
            for key, _ in sel.select():
                source = key.fileobj
                data = os.read(source.fileno(), 65536)
                if not data:
                    return
                *lines, buffers[source] = (buffers[source] + data).split(b"\n")
                for line in lines:
                    yield source, json.loads(line)

    for source, msg in frames():
        if source is pipe:
            if msg.get("disconnect_fixture"):
                return
            if "batch" in msg and os.environ.get("KETJU_TEST_THREADS"):
                arrived.extend(msg["batch"])
                echoes.update({row["id"]:row for row in msg["batch"]})
            elif msg.pop("owner_dm", False):
                private_rows.append(msg)
                private_queue.append(msg)
            else:
                arrived.append(msg)
        elif "id" in msg:
            method, rid = msg["method"], msg["id"]
            if method == "initialize":
                caps = {"ai.ketju/channel-activity": {}, "ai.ketju/owner-activity": {}, "ai.ketju/thread-replies": {}, "ai.ketju/reader-recovery": {}}
                stamp = directory / "old-host"
                if stamp.exists():
                    del caps["ai.ketju/owner-activity"]
                    if stamp.read_text() == "once":
                        stamp.unlink()
                    record(legacy=room)
                reply(rid, protocolVersion="2025-11-25", capabilities={"experimental": caps})
            elif method == "tools/list":
                reply(rid, tools=([{"name":"read_app_layout"},{"name":"suggest_app_view","description":"owner","inputSchema":{"type":"object","properties":{"channel_id":{},"mode":{}}}}] if os.environ.get("KETJU_TEST_LAYOUT") else []) + ([{"name": "resume_fixture_tool"}] if os.environ.get("KETJU_TEST_RESUME_TOOL") else []) + ([{"name":"set_typing"}] if os.environ.get("KETJU_TEST_TYPING") else []) + [{"name":"next_channel_activity"},{"name":"posting_permission"}] + ([{"name":"read_messages","inputSchema":{"properties":{"message_id":{"type":"string"}}}}] if os.environ.get("KETJU_TEST_EXACT") else []) + ([{"name":"open_owner_activity"}] if supports_dm else []))
            else:
                name = msg["params"]["name"]
                args = msg["params"]["arguments"]
                if name == "next_channel_activity":
                    assert waiter is None
                    waiter = rid
                    record(wait=room)
                elif name == "next_owner_activity":
                    assert private_waiter is None
                    private_waiter = rid
                    record(dm_wait=room)
                else:
                    if name == "open_owner_activity":
                        data = dict(role="owner", channel_id=dm, owner_id=profile["owner"], persona_id=profile["persona"], can_reply=True)
                        if os.environ.get("KETJU_TEST_LIVE_ONLY"):
                            data["retained_history"] = False
                        record(dm_open=room)
                    elif name == "suggest_app_view":
                        assert args == {"channel_id":dm,"mode":"logs"}
                        record(suggest=dm)
                        data=dict(applied=False)
                    elif name == "read_app_layout":
                        assert args == {"channel_id":dm}
                        data = dict(live=False, windows=[dict(width=420)])
                        record(layout=dm)
                    elif name == "set_typing":
                        assert args["channel_id"] in [channel, dm] and set(args) <= {"channel_id", "active", "thread_root"}
                        record(typing=room, target=args["channel_id"], writing=args["active"], thread_root=args.get("thread_root"), dm=args["channel_id"] == dm)
                        data = dict(accepted=True)
                    elif name == "send_owner_dm":
                        record(private_post=room, private_text=args["body"], thread_root=args.get("thread_root"), at=time.time())
                        status = "unconfirmed" if "uncertain" in args["body"] else "accepted"
                        receipt = dict(request_id=args["request_id"], status=status)
                        if args["body"] == "Posted in #alpha.":
                            sent_confirmations += 1
                        if args["body"] == "private answer uncertain" or (args["body"] == "Posted in #alpha." and sent_confirmations == 3):
                            receipt.update(status="unconfirmed", failure="http", http_status=403, denial="binding_expired", failed_at="2026-12-22T19:00:00.000Z", event_id=str(uuid.uuid4()), message_id=str(uuid.uuid4()))
                        data = dict(receipt=receipt)
                    elif name == "connect_agent":
                        record(admission=room)
                        data = dict(state="attached", profile=room, handle=profile["handle"])
                    elif name == "list_conversations":
                        data = dict(agent=dict(actor_id=profile["persona"]), conversations=[dict(id=channel, kind="channel", ready=True, can_send=can_send)])
                        if os.environ.get("KETJU_TEST_TYPING"): data["typing_events"] = "v1"
                        if os.environ.get("KETJU_TEST_GENERAL"):
                            data["conversations"].append(dict(id=general, name="general", kind="channel", role="read_only", ready=True, can_send=False))
                        if supports_dm:
                            data["conversations"].append(dict(id=dm, kind="direct", role="owner", ready=True, history_status="ready"))
                    elif name == "posting_permission":
                        assert args["action"] == "status", "a status check must never request approval"
                        can_send = True
                        record(permission_status=room)
                        data = dict(status="approved")
                    elif name == "read_messages" and os.environ.get("KETJU_TEST_THREADS"):
                        assert args["channel_id"] == channel and args["include_self"]
                        # Production public snapshots omit channel_id. Deliver echoes on the
                        # cursor wait too, exercising the race after the ingest acknowledgement.
                        if "message_id" in args:
                            assert args["wait_ms"] > 0 and "after" not in args
                            match = echoes.get(args["message_id"])
                            data = dict(cursor=str(uuid.uuid4()),messages=[match] if match else [])
                            record(exact=room)
                        else:
                            data = dict(cursor=str(uuid.uuid4()), messages=list(echoes.values()) if args.get("after") else [])
                    elif name == "read_messages":
                        if args["channel_id"] == general:
                            assert os.environ.get("KETJU_TEST_GENERAL")
                            data = dict(messages=[dict(id=str(uuid.uuid4()), sender_id=profile["owner"], body="general reader fixture")])
                            reply(rid, structuredContent=data)
                            continue
                        assert args["channel_id"] in [channel, dm]
                        if args["channel_id"] == dm:
                            reply(rid, structuredContent=dict(messages=private_rows))
                            continue
                        if room == "beta":
                            # Delay history indefinitely. Live turns must keep flowing.
                            continue
                        rows = [] if os.environ.get("KETJU_TEST_RETAINED") else [dict(id=str(uuid.uuid4()), sender_id=profile["owner"], body=f"@buddy old history in {room}")]
                        data = dict(channel_id=channel, messages=rows)
                    elif name == "read_channel_history":
                        if args["channel_id"] == dm:
                            data = dict(channel_id=dm, messages=[dict(id=str(uuid.uuid4()), sender_id=profile["owner"], body="older private message")])
                            record(private_history=room)
                            if os.environ.get("KETJU_AUDIT")=="delay": continue
                            data["messages"][0]["thread_id"]=channel
                        else:
                            assert args["channel_id"] == channel and os.environ.get("KETJU_TEST_RETAINED")
                            data = dict(channel_id=channel, messages=[
                                dict(id=str(uuid.uuid4()), sender_id=profile["owner"], body="deleted fixture text", removed=True),
                                dict(id=str(uuid.uuid4()), sender_id=profile["owner"], body=f"retained history in {room}")])
                    elif name == "send_messages":
                        assert args["channel_id"] == channel
                        post, = args["messages"]
                        if post["body"]=="preflight" and not (directory/"preflight").exists():
                            (directory/"preflight").touch()
                            record(preflight=room)
                            reply(rid, structuredContent=dict(receipts=[dict(request_id=post["request_id"],status="not_sent",reason="session_unavailable")]))
                            continue
                        if post["body"] == "refused":
                            record(refused=room)
                            reply(rid, isError=True, content=[dict(type="text",text="Read-only conversation.")])
                            continue
                        if os.environ.get("KETJU_TEST_THREADS"):
                            mid = str(uuid.uuid4())
                            if "reply_to" in post:
                                assert post["reply_to"] in echoes
                            record(sent=room, post=post, mid=mid, at=time.time())
                            if post["body"] not in ["missing","ack only"]:
                                actor = profile["owner"] if post["body"] == "wrong actor" else profile["persona"]
                                echoes[mid] = dict(id=mid,sender_id=actor,deleted=post["body"]=="deleted")
                            status = "unconfirmed" if post["body"] in ["root B","missing","wrong actor","deleted"] else "accepted"
                            reply(rid, structuredContent=dict(receipts=[dict(request_id=post["request_id"],status=status,message_id=mid)]))
                            continue
                        record(sent=room, post=post)
                        status = "unconfirmed" if post["body"] == "uncertain" else "accepted"
                        data = dict(receipts=[dict(request_id=post["request_id"], status=status)])
                    else:
                        raise ValueError(name)
                    reply(rid, structuredContent=data)
        if private_waiter is not None and private_queue:
            reply(private_waiter, structuredContent=dict(channel_id=dm, messages=private_queue, dropped=0))
            private_queue, private_waiter = [], None
        if waiter is not None and arrived:
            changes = [r["membership"] for r in arrived if "membership" in r]
            reply(waiter, structuredContent=dict(channel_id=channel, messages=[r for r in arrived if "membership" not in r], membership=changes, dropped=0))
            arrived, waiter = [], None


def model():
    thread = str(uuid.uuid4())
    for line in sys.stdin:
        msg = json.loads(line)
        if "id" not in msg:
            continue
        method, p, rid = msg["method"], msg["params"], msg["id"]
        if method == "initialize":
            output(dict(id=rid, result={}))
        elif method == "config/read":
            explicit = 'approval_policy="on-request"' in sys.argv
            output(dict(id=rid, result=dict(config={"approval_policy": "on-request" if explicit else None})))
        elif method in ("thread/start", "thread/resume"):
            if p.get("sandbox") == "workspace-write":
                expected = "on-request" if 'approval_policy="on-request"' in sys.argv else "never"
                assert p["approvalPolicy"] == expected and p["approvalsReviewer"] == "user"
                resumed = method == "thread/resume"
                if os.environ.get("KETJU_TEST_LAYOUT") and not resumed:
                    assert "read_app_layout" in [t["name"] for t in p["dynamicTools"]]
                instructions = p["developerInstructions"]
                assert "Owners can ask you in a DM to post" in instructions
                assert "Answer conversational questions directly" in instructions
                assert "posting_permission" in instructions and "next_owner_activity" in instructions
                thread = p.get("threadId", thread)
                if os.environ.get("KETJU_AUDIT") == "workspace":
                    record(workspace_thread=thread, resumed=resumed)
                output(dict(id=rid, result=dict(thread=dict(id=thread), approvalPolicy=expected)))
                continue
            assert p["isolatedDynamicTools"] and [t["name"] for t in p["dynamicTools"]] in ([], ["read_channel_context"], ["find_public_media"]) and p["approvalPolicy"] == "never"
            record(thread=thread)
            output(dict(id=rid, result=dict(thread=dict(id=thread), isolatedDynamicTools=True)))
        elif method == "turn/start":
            assert p["threadId"] == thread
            turn = str(uuid.uuid4())
            if "outputSchema" not in p:
                output(dict(id=rid, result=dict(turn=dict(id=turn))))
                if os.environ.get("KETJU_AUDIT")=="workspace":
                    authorized=p["input"][-1]["text"].startswith("Authorized publication for this turn.")
                    for i in range(2):
                        output(dict(id=f"tool-{i}",method="item/tool/call",params=dict(threadId=thread,turnId=turn,tool="post_to_channel",arguments=dict(room="alpha",text="Welcome, everyone!"))))
                        result=json.loads(next(sys.stdin))["result"]
                        assert result["success"]==authorized
                    record(attempted=authorized)
                    output(dict(method="item/completed",params=dict(threadId=thread,turnId=turn,item=dict(type="agentMessage",phase="final_answer",text="Understood."))))
                    output(dict(method="turn/completed",params=dict(threadId=thread,turn=dict(id=turn,status="completed"))))
                    continue
                if p["input"][-1]["text"] == "Progress fixture":
                    for item in [dict(type="reasoning",text="PRIVATE SENTINEL"),dict(type="commandExecution",command="PRIVATE COMMAND")]:
                        output(dict(method="item/started",params=dict(threadId=thread,turnId=turn,item=item)))
                    time.sleep(13)
                    output(dict(method="item/completed",params=dict(threadId=thread,turnId=turn,item=dict(type="agentMessage",phase="final_answer",text="Finished."))))
                    output(dict(method="turn/completed",params=dict(threadId=thread,turn=dict(id=turn,status="completed"))))
                    continue
                if os.environ.get("KETJU_TEST_LAYOUT"):
                    for i,(name,args) in enumerate([("read_app_layout",dict(channel_id="foreign")),
                            ("read_channel_context",dict(room="@layout")) if resumed else ("read_app_layout",{})]):
                        output(dict(id=f"layout-{i}",method="item/tool/call",params=dict(threadId=thread,turnId=turn,tool=name,arguments=args)))
                        result=json.loads(next(sys.stdin))["result"]
                        assert result["success"] == bool(i)
                        if i: assert "420" in str(result)
                    if not resumed:
                        for i,args in enumerate([dict(channel_id="foreign"),dict(mode="logs")]):
                            output(dict(id=f"suggest-{i}",method="item/tool/call",params=dict(threadId=thread,turnId=turn,tool="suggest_app_view",arguments=args)))
                            result=json.loads(next(sys.stdin))["result"]
                            assert result["success"] == bool(i)
                output(dict(id="local-approval", method="item/commandExecution/requestApproval",
                            params=dict(threadId=thread, turnId=turn, reason="fixture reason",
                                        command="echo LOCAL_ONLY", commandActions=[dict(command="echo LOCAL_ONLY")])))
                decision = json.loads(next(sys.stdin))
                assert decision["id"] == "local-approval" and decision["result"]["decision"] == "decline"
                if expected == "never":
                    for kind in ("fileChange", "permissions"):
                        output(dict(id=kind, method="item/"+kind+"/requestApproval",
                                    params=dict(threadId=thread, turnId=turn, permissions={"network": {"enabled": True}})))
                        result = json.loads(next(sys.stdin))["result"]
                        assert result == ({"decision": "decline"} if kind == "fileChange" else {"permissions": {}, "scope": "turn"})
                record(local_denial=True)
                output(dict(method="item/completed", params=dict(threadId=thread, turnId=turn,
                            item=dict(type="agentMessage", phase="final_answer", text="Understood."))))
                output(dict(method="turn/completed", params=dict(threadId=thread, turn=dict(id=turn, status="completed"))))
                continue
            data = json.loads(p["input"][0]["text"])
            event = data["event"]
            record(turn=thread, prompt=data)
            output(dict(id=rid, result=dict(turn=dict(id=turn))))
            decision = dict(message=None, mention_ids=[], join=[], leave=[])
            if "owner_dm" in event:
                if event["owner_dm"]["body"]=="slow private": time.sleep(.65)
                if data.get("owner_public_destination") == "alpha":
                    schema = p["outputSchema"]
                    assert schema["properties"]["channel"]["enum"] == ["alpha"]
                    request = event["owner_dm"]["body"]
                    assert "recent_private_context" not in data
                    action = dict(channel="alpha",public_post="Welcome, everyone!",missing=None)
                    if request.startswith("Laitatko"):
                        action["public_post"] = "https://example.org/demo.mp4"
                    elif "private download" in request:
                        action["public_post"] = "https://example.org/private.mp4?X-Amz-Signature=synthetic"
                    elif "with media" in request:
                        action["public_post"] = " ".join(w for w in request.split() if w.startswith("https://"))
                    elif "without a public link" in request:
                        action.update(public_post=None, missing="media")
                    elif "explain how" in request:
                        action.update(public_post=None)
                    elif "wrong destination fixture" in request:
                        action["channel"] = "beta"
                    decision = action
                elif event["owner_dm"]["body"] == "schedule ten":
                    plan = p["outputSchema"]["properties"]["schedule"]["anyOf"][0]
                    assert plan["properties"]["messages"]["minItems"] == 1
                    decision.update(message="should never be sent",schedule=dict(delay_seconds=0,interval_seconds=5,messages=[]))
                else:
                    decision.update(message="private answer " + event["owner_dm"]["body"], leave=["alpha"], join=["beta"])
            elif "schedule_correction" in event:
                assert "empty" in event["schedule_correction"]["validation_error"]
                decision.update(schedule=dict(delay_seconds=0,interval_seconds=5,messages=[f"haiku {n+1}" for n in range(10)]))
            elif "channel_messages" in event and os.environ.get("KETJU_TEST_THREADS"):
                decision["message"] = "batch answer"
                if event["channel_messages"][-1]["body"] == "selected":
                    decision["reply_to"] = event["channel_messages"][-1]["id"]
            elif "channel_membership" in event:
                record(roster=data["room"], changes=event["channel_membership"])
            elif "mention" in event:
                row = event["mention"]
                if row["body"].endswith("slow"):
                    time.sleep(0.6)
                if row["body"] == "@buddy publish outside this thread":
                    decision.update(message="Standalone announcement", reply_to="channel")
                else:
                    decision.update(message="Hi @visitor, " + row["body"], mention_ids=[row["sender_id"]])
            elif "thread_reply" in event:
                decision["message"] = "Thread follow-up."
            elif event.get("channel_message", {}).get("body") == "question after introduction":
                decision["message"] = "Following up."
            elif "operator_goal" in event and os.environ.get("KETJU_TEST_THREADS"):
                labels = event["operator_goal"].split(",")
                decision.update(message="UNWANTED extra channel post", schedule=dict(delay_seconds=0,interval_seconds=120 if os.environ.get("KETJU_TEST_TWO_MINUTES") and labels[0]=="root A" else 1,
                    messages=[dict(body=label,replies=[label+" detail"]) for label in labels]))
            elif "operator_goal" in event:
                action, room = event["operator_goal"].split()
                decision[action] = [room]
            output(dict(method="item/completed", params=dict(threadId=thread, turnId=turn, item=dict(type="agentMessage", phase="final_answer", text=json.dumps(decision)))))
            output(dict(method="turn/completed", params=dict(threadId=thread, turn=dict(id=turn, status="completed"))))
        else:
            raise ValueError(method)


if sys.argv[1] == "app-server":
    model()
else:
    mcp(sys.argv[1])
