"""Private, offline-first Slack migration bundles. Embedded by the ketju binary."""
import argparse
import collections
import contextlib
import hashlib
import http.client
import itertools
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import tempfile
import time
import urllib.parse
import uuid
import zipfile

CHUNK = 1024 * 1024
JSON_LIMIT = 64 * CHUNK
DIRECTORIES = {"channels": "workspace", "groups": "private", "dms": "dm",
               "mpims": "group_dm", "file_conversations": "file_comments"}
FILE_ID = re.compile(r"F[A-Z0-9]{1,39}")
TIMESTAMP = re.compile(r"[0-9]{1,12}\.[0-9]{6}")
DAY = re.compile(r"([^/]+)/(\d{4}-\d{2}-\d{2})\.json")
SCHEMA = """
pragma user_version=1;
create table people(id text primary key not null, data text not null);
create table conversations(id text primary key not null, kind text, name text, data text not null);
create table records(id integer primary key, conversation text not null, ts text,
    message_key text, parent_key text, actor text, subtype text, data text not null);
create index records_by_message on records(conversation,message_key);
create table reactions(record integer, emoji text, reported_count integer, people text);
create table files(id text primary key, bytes integer, status text, sha256 text, origin text, export_url text);
create table file_refs(record integer, source text, file_id text);
create table gaps(source text, reason text);
"""


class ImportProblem(ValueError):
    pass


def require(ok, message):
    if not ok:
        raise ImportProblem(message)


def dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def copy_stream(src, dest, limit):
    digest, size = hashlib.sha256(), 0
    while True:
        chunk = src.read(CHUNK)
        if not chunk:
            return size, digest.hexdigest()
        size += len(chunk)
        require(size <= limit, "file exceeds its declared size")
        dest.write(chunk)
        digest.update(chunk)


def entry_names(z):
    entries = {}
    require(len(z.infolist()) <= 500_000, "too many ZIP entries")
    for item in z.infolist():
        name = item.orig_filename
        if not item.flag_bits & 0x800:
            # Some Slack ZIPs store UTF-8 bytes without setting the UTF-8 flag.
            try:
                name = name.encode("cp437").decode("utf-8")
            except UnicodeError:
                pass
        parts = name.rstrip("/").split("/")
        require(all(p not in ("", ".", "..") for p in parts) and
                not re.search(r"[\\\x00-\x1f]", name), "invalid ZIP member name")
        require(not stat.S_ISLNK(item.external_attr >> 16), "ZIP contains a symbolic link")
        if not item.is_dir():
            require(name not in entries, "ambiguous ZIP member name")
            entries[name] = item
    require("users.json" in entries and any(k + ".json" in entries for k in DIRECTORIES),
            "expected one workspace JSON export with top-level user and conversation lists")
    require(not any(k.startswith("teams/") for k in entries), "split Enterprise Grid by workspace first")
    return entries


def array(z, entry):
    require(entry.file_size <= JSON_LIMIT, "JSON member exceeds 64 MiB")
    data = json.loads(z.read(entry))
    require(isinstance(data, list) and all(isinstance(x, dict) for x in data),
            "expected a JSON list of objects")
    return data


def file_refs(db, value, record, source):
    """Include nested previous versions, legacy file shares and modern file arrays."""
    if isinstance(value, list):
        for item in value:
            file_refs(db, item, record, source)
    elif isinstance(value, dict):
        file_id = value.get("id")
        if isinstance(file_id, str) and FILE_ID.fullmatch(file_id):
            size = value.get("size")
            require(size is None or type(size) is int and 0 <= size < 2**63,
                    "invalid exported file size")
            db.execute("insert or ignore into files(id,bytes,status) values(?,?,'missing')",
                       (file_id, size))
            db.execute("""update files set status='conflicting_sizes'
                        where id=? and bytes!=?""", (file_id, size))
            db.execute("update files set bytes=coalesce(bytes,?) where id=?", (size, file_id))
            url = value.get("url_private_download") or value.get("url_private")
            if isinstance(url, str):
                parsed = urllib.parse.urlsplit(url)
                if (parsed.scheme == "https" and parsed.netloc == "files.slack.com" and
                        re.match(r"^/files-pri/T[A-Z0-9]+-" + file_id + r"/", parsed.path) and
                        urllib.parse.parse_qs(parsed.query).get("t")):
                    db.execute("update files set export_url=coalesce(export_url,?) where id=?", (url, file_id))
            db.execute("insert into file_refs values(?,?,?)", (record, source, file_id))
        for child in value.values():
            if isinstance(child, (dict, list)):
                file_refs(db, child, record, source)


def message_key(team, cid, ts):
    if isinstance(ts, str) and TIMESTAMP.fullmatch(ts):
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"slack:{team}/{cid}/{ts}"))
    return None


def index_export(db, z, entries, team):
    people = array(z, entries["users.json"])
    teams = {p["team_id"] for p in people if p.get("team_id")}
    if team is None:
        require(len(teams) == 1, "supply --team-id for an ambiguous workspace")
        team = next(iter(teams))
    require(re.fullmatch(r"T[A-Z0-9]{1,39}", team) and (not teams or team in teams),
            "Slack team ID disagrees with the user directory")
    for p in people:
        db.execute("insert into people values(?,?)", (p["id"], dump(p)))
    aliases = collections.defaultdict(set)
    for directory, kind in DIRECTORIES.items():
        name = directory + ".json"
        if name not in entries:
            continue
        for c in array(z, entries[name]):
            cid = c["id"]
            db.execute("insert into conversations values(?,?,?,?)", (cid, kind, c.get("name"), dump(c)))
            for alias in (cid, c.get("name")):
                if alias:
                    aliases[alias].add(cid)
    for name, entry in entries.items():
        day = DAY.fullmatch(name)
        if not day:
            if name in ("canvases.json", "lists.json", "files.json"):
                file_refs(db, array(z, entry), None, name)
            elif name not in ("users.json", *(k + ".json" for k in DIRECTORIES)):
                db.execute("insert into gaps values(?,?)", (name, "preserved_in_source_only"))
            continue
        rooms = aliases[day[1]]
        if len(rooms) != 1:
            db.execute("insert into gaps values(?,?)", (name, "unresolved_conversation"))
            continue
        cid, = rooms
        for obj in array(z, entry):
            sub = obj.get("subtype")
            ts = obj.get("ts")
            target = ts
            if sub in ("message_changed", "message_deleted"):
                target = (obj.get("original_ts") or obj.get("deleted_ts") or obj.get("message", {}).get("ts")
                          or obj.get("previous_message", {}).get("ts"))
            historical_key = message_key(team, cid, target)
            thread = obj.get("thread_ts") or obj.get("message", {}).get("thread_ts")
            row = db.execute("insert into records values(null,?,?,?,?,?,?,?)",
                             (cid, ts, historical_key, message_key(team, cid, thread), obj.get("user") or obj.get("bot_id"),
                              sub, dump(obj))).lastrowid
            if not historical_key:
                db.execute("insert into gaps values(?,?)", (name, "missing_message_timestamp"))
            for reaction in obj.get("reactions", []):
                db.execute("insert into reactions values(?,?,?,?)",
                           (row, reaction["name"], reaction["count"], dump(reaction.get("users", []))))
            file_refs(db, obj, row, name)
    return team


class SlackFiles:
    """Resolve file IDs through Slack. Never use a URL from the input ZIP with a token."""
    def __init__(self, team):
        self.token = os.environ.get("SLACK_TOKEN")
        if self.token:
            require(self.api("auth.test").get("team_id") == team, "Slack token workspace mismatch")

    @contextlib.contextmanager
    def get(self, host, path, authenticated=True):
        conn = http.client.HTTPSConnection(host, timeout=30)
        try:
            for attempt in range(3):
                headers = {"Authorization": "Bearer " + self.token} if authenticated else {}
                conn.request("GET", path, headers=headers)
                response = conn.getresponse()
                if response.status != 429 or attempt == 2:
                    break
                delay = response.getheader("Retry-After", "")
                require(delay.isdigit() and 0 < int(delay) <= 60, "rate limited; collect again later")
                conn.close()
                time.sleep(int(delay))
            require(response.status == 200, f"Slack HTTP {response.status}")
            yield response
        finally:
            conn.close()

    def api(self, method):
        with self.get("slack.com", "/api/" + method) as response:
            data = response.read(CHUNK + 1)
        require(len(data) <= CHUNK, "Slack metadata too large")
        obj = json.loads(data)
        require(obj.get("ok") is True, "Slack denied file or token access")
        return obj

    @contextlib.contextmanager
    def original(self, fid, export_url, size):
        if export_url and size is not None:
            url = urllib.parse.urlsplit(export_url)
            with self.get("files.slack.com", url.path + "?" + url.query, authenticated=False) as response:
                require(response.headers.get_content_type() != "text/html", "export link returned HTML")
                yield response, size
            return
        require(self.token, "needs Slack token or original file")
        info = self.api("files.info?file=" + fid).get("file", {})
        require(info.get("id") == fid and not info.get("is_external"), "unavailable Slack original")
        url = urllib.parse.urlsplit(info.get("url_private_download") or info.get("url_private") or "")
        require(url.scheme == "https" and url.netloc == "files.slack.com", "unsupported file host")
        size = info.get("size")
        require(type(size) is int and size >= 0, "missing Slack byte length")
        with self.get(url.netloc, url.path + ("?" + url.query if url.query else "")) as response:
            require(response.headers.get_content_type() != "text/html" or info.get("mimetype") == "text/html",
                    "unexpected HTML download")
            yield response, size


def collect_files(db, z, entries, args, team, bundle, scratch):
    slack = SlackFiles(team) if args.download_files else None
    embedded = collections.defaultdict(list)
    for name in entries:
        match = re.fullmatch(r"(?:files|__uploads|bulk-export-attachments)/(F[A-Z0-9]{1,39})(?:/[^/]+)?", name)
        if match:
            embedded[match[1]].append(name)
    for fid, size, state, export_url in db.execute("select id,bytes,status,export_url from files order by id"):
        if state == "conflicting_sizes":
            continue
        with contextlib.ExitStack() as stack:
            packed = embedded[fid]
            if len(packed) > 1:
                db.execute("update files set status='ambiguous_embedded_files' where id=?", (fid,))
                continue
            original = None
            if packed:
                item = entries[packed[0]]
                original, length, origin = stack.enter_context(z.open(item)), item.file_size, "embedded"
            elif args.files_dir:
                try:
                    fd = os.open(args.files_dir / fid, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                except FileNotFoundError:
                    pass
                else:
                    original = stack.enter_context(os.fdopen(fd, "rb"))
                    metadata = os.fstat(fd)
                    require(stat.S_ISREG(metadata.st_mode), "attachment must be a regular file")
                    length, origin = metadata.st_size, "sidecar"
            try:
                if original is None:
                    if not slack:
                        continue
                    original, length = stack.enter_context(slack.original(fid, export_url, size))
                    origin = "slack"
                require(size is None or size == length, "exported size mismatch")
                with tempfile.TemporaryFile(dir=scratch) as staged:
                    actual, digest = copy_stream(original, staged, length)
                    require(actual == length, "short file")
                    staged.seek(0)
                    with bundle.open("originals/" + fid, "w", force_zip64=True) as out:
                        copy_stream(staged, out, actual)
            except (ImportProblem, http.client.HTTPException, TimeoutError, ConnectionError) as exc:
                reason = str(exc) if isinstance(exc, ImportProblem) else "file transfer interrupted"
                db.execute("update files set status=? where id=?", (reason, fid))
                continue
            db.execute("update files set bytes=?,status='collected',sha256=?,origin=? where id=?",
                       (actual, digest, origin, fid))


def archive_uuid(*parts):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, dump(["ketju-slack-archive-v1", *parts])))


def preview_history(db, bundle, team):
    """Produce final-state drafts for the Ketju v2 codec, scoped to synthetic archive identities."""
    counts = collections.Counter()
    workspace = archive_uuid(team)
    rows = db.execute("""select message_key,conversation,id,data from records
                         where message_key is not null order by message_key,ts,id""")
    with bundle.open("history.ndjson", "w", force_zip64=True) as out:
        for mid, versions in itertools.groupby(rows, key=lambda row: row[0]):
            creation = latest = root = None
            deleted = ambiguous = False
            for _, cid, row, encoded in versions:
                obj = json.loads(encoded)
                subtype = obj.get("subtype")
                if subtype in ("message_deleted", "tombstone"):
                    deleted = True
                elif subtype == "message_changed":
                    latest = obj.get("message", obj)
                elif obj.get("type") == "message" and not obj.get("hidden"):
                    ambiguous |= creation is not None
                    creation = latest = obj
                    root = obj.get("thread_ts")
            if deleted:
                counts["deleted_messages"] += 1
                continue
            if ambiguous or creation is None:
                db.execute("insert into gaps values(?,?)", (mid, "ambiguous_or_missing_creation"))
                continue
            author = creation.get("user") or creation.get("bot_id")
            body = latest.get("text")
            if not isinstance(author, str) or not author or not isinstance(body, str):
                db.execute("insert into gaps values(?,?)", (mid, "missing_author_or_text"))
                continue
            ts = creation["ts"]
            actor = archive_uuid(team, "author", author)
            channel = archive_uuid(team, "conversation", cid)
            occurred = str(int(ts.replace(".", "")))
            base = dict(workspace_id=workspace, channel_id=channel, message_id=mid,
                        source_actor_id=actor, source_occurred_at=occurred, occurred_at=occurred)
            event = dict(base, event_type="message.created", actor_id=actor,
                         event_id=archive_uuid(mid, "creation"), logical_clock="1",
                         body=body, body_format="plain", attachments=[])
            if root and ts != root and TIMESTAMP.fullmatch(root):
                parent = message_key(team, cid, root)
                event.update(thread_root_id=parent, reply_to_id=parent)
                if not db.execute("select 1 from records where message_key=? limit 1", (parent,)).fetchone():
                    db.execute("insert into gaps values(?,?)", (mid, "missing_thread_parent"))
            files = list(latest.get("files", []))
            if isinstance(latest.get("file"), dict):
                files.append(latest["file"])
            linked = set()
            for f in files:
                fid = f.get("id")
                if not isinstance(fid, str) or fid in linked:
                    continue
                linked.add(fid)
                collected = db.execute("select bytes from files where id=? and status='collected'",
                                       (fid,)).fetchone()
                if collected:
                    event["attachments"].append(dict(attachment_id=archive_uuid(team, cid, fid),
                        storage_ref="slack-archive:" + fid, name=f.get("name") or fid,
                        mime_type=f.get("mimetype") or "application/octet-stream", size_bytes=str(collected[0]),
                        duration_ms=None, width=None, height=None, thumbnail_ref=None))
            # Reserve envelope overhead below the codec's 64 KiB logical event bound.
            if (len(dump(event).encode()) > 60 * 1024 or len(event["attachments"]) > 16 or
                    any(len(a[k].encode()) > 256 for a in event["attachments"] for k in ("name", "mime_type"))):
                db.execute("insert into gaps values(?,?)", (mid, "exceeds_chat_event_limits"))
                continue
            out.write((dump(event) + "\n").encode())
            counts["preview_messages"] += 1
            reacted = set()
            for r in latest.get("reactions", []):
                emoji = r["name"]
                for person in r.get("users", []):
                    if (person, emoji) in reacted:
                        continue
                    reacted.add((person, emoji))
                    if not emoji or len(emoji.encode()) > 256:
                        db.execute("insert into gaps values(?,?)", (mid, "unsupported_reaction"))
                        continue
                    # Slack supplies a snapshot of reactions, not their times.
                    reaction = dict(base, event_type="reaction.set", actor_id=archive_uuid(team, "author", person),
                                    logical_clock="2", event_id=archive_uuid(mid, "reaction", person, emoji),
                                    emoji=emoji, reaction_active=True)
                    out.write((dump(reaction) + "\n").encode())
                    counts["preview_named_reactions"] += 1
    return dict(counts)


def run(args):
    require(not os.path.lexists(args.output), "output already exists")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(dir=args.output.parent, prefix=".ketju-import-") as root:
        scratch = Path(root)
        # Work from one immutable snapshot even if the input path is replaced.
        with args.archive.open("rb") as src, (scratch / "source.zip").open("xb") as dst:
            _, digest = copy_stream(src, dst, 2**63-1)
        index = scratch / "index.sqlite3"
        package = scratch / "bundle.zip"
        with zipfile.ZipFile(scratch / "source.zip") as z, zipfile.ZipFile(package, "w") as bundle, \
                contextlib.closing(sqlite3.connect(index)) as db:
            entries = entry_names(z)
            db.executescript(SCHEMA)
            team = index_export(db, z, entries, args.team_id)
            collect_files(db, z, entries, args, team, bundle, scratch)
            db.execute("update files set export_url=null")
            preview = preview_history(db, bundle, team)
            db.commit()
            def count(sql):
                return db.execute(sql).fetchone()[0]
            report = dict(format="ketju-slack-archive-v1", team_id=team, source_sha256=digest,
                          destination="local_archive", preview=preview, people=count("select count(*) from people"),
                          conversations=count("select count(*) from conversations"),
                          records=count("select count(*) from records"),
                          replies=count("select count(*) from records where parent_key!=message_key"),
                          reaction_total=count("select coalesce(sum(reported_count),0) from reactions"),
                          named_reactions=count("select coalesce(sum(json_array_length(people)),0) from reactions"),
                          files=count("select count(*) from files"),
                          collected=count("select count(*) from files where status='collected'"),
                          gaps=dict(db.execute("select reason,count(*) from gaps group by reason")),
                          file_status=dict(db.execute("select status,count(*) from files group by status")))
            bundle.write(scratch / "source.zip", "source.zip")
            bundle.write(index, "index.sqlite3", compress_type=zipfile.ZIP_DEFLATED)
            bundle.writestr("report.json", json.dumps(report, indent=2))
        with package.open("rb") as completed:
            os.fsync(completed.fileno())
        os.link(package, args.output)  # Atomic, fails if another invocation won.
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--team-id")
    parser.add_argument("--files-dir", type=Path)
    parser.add_argument("--download-files", action="store_true")
    try:
        run(parser.parse_args())
    except ImportProblem as err:
        sys.exit(str(err))
    except (OSError, sqlite3.Error, zipfile.BadZipFile, ValueError, KeyError, TypeError,
            AttributeError, RuntimeError, http.client.HTTPException) as err:
        sys.exit("Slack import failed (" + type(err).__name__ + "); check the export format, disk and input files.")
