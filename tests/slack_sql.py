"""Run against DuckDB CLI 2.0. Argument 2 optionally checks both extracted public datasets."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile

cli = sys.argv[1]
views = (Path(__file__).parents[1] / "sql/slack_export.sql").read_text()


def quote(s):
    return "'" + str(s).replace("'", "''") + "'"


def query(root, sql):
    script = f"SET VARIABLE slack_root = {quote(root)};\n{views}\n{sql}"
    return subprocess.run([cli, "-batch", "-bail", "-init", "/dev/null", "-csv", ":memory:"],
                          input=script, text=True, capture_output=True, check=True).stdout.splitlines()


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp) / "owner's export"
    root.mkdir()
    def write(path, data):
        file = root / path
        file.parent.mkdir(exist_ok=True)
        file.write_text(json.dumps(data))
    write("users.json",[{"id":"U1"}])
    write("channels.json",[{"id":"C1","name":"general"},{"id":"C2","name":"empty"}])
    write("groups.json",[{"id":"G1","name":"秘密","members":["U1","U2"]}])
    write("dms.json",[{"id":"D1","members":["U1","U2"]}])
    write("mpims.json",[{"id":"G2","name":"multi","members":["U1","U2","U3"]}])
    write("settings.json",{"mode":"retained"})
    assert query(root,"select count(*) from slack_messages;")[-1] == "0"
    ts = "1700000000.000001"
    gone = "1700000000.000002"
    write("general/2024-01-01.json",[
        {"type":"message","ts":"1700000002.000001","subtype":"message_deleted","original_ts":gone},
        {"type":"message","ts":gone,"user":"U1","text":"gone"},
        {"type":"message","ts":"1700000002.000002","subtype":"message_changed","original_ts":ts,"text":"edited"},
        {"type":"message","ts":ts,"user":"U1","text":"original","file":{"id":"F1","size":0}},
    ])
    write("D1/2024-01-01.json",[
        {"type":"message","ts":ts,"user":"U2","text":"private","reactions":[{"name":"wave","count":5,"users":["U1"]}]},
        {"type":"message","ts":gone,"user":"U2","thread_ts":ts,"files":[{"id":"F2","size":1}],"text":"reply"},
    ])
    write("秘密/2024-01-02.json",[
        {"type":"message","subtype":"message_changed","ts":"1700000009.000001",
         "message":{"ts":ts,"user":"U1","text":"nested edit"}},
        {"type":"message","ts":ts,"user":"U1","text":"v1"}])
    write("unmapped/2024-01-01.json",[{"type":"message","ts":ts,"text":"held"}])
    parquet = quote(root / "messages.parquet")
    sql = f"""
    COPY (SELECT * FROM slack_current_messages) TO {parquet} (FORMAT PARQUET);
    SELECT count(*),count(DISTINCT conversation_id),count(parent_ts),
           count(*) FILTER (WHERE body IN ('edited','nested edit')),
           count(*) FILTER (WHERE body='gone'),
           min(epoch_us(message_time)) FROM read_parquet({parquet});
    SELECT count(*) FROM slack_members;
    SELECT count(*) FROM slack_unresolved;
    SELECT count(*) FROM slack_file_refs;
    SELECT reported_count,named_count FROM slack_reactions;
    SELECT data->>'mode' FROM slack_documents WHERE document='settings.json';
    """
    lines = query(root,sql)
    assert '4,3,1,2,0,1700000000000001' in lines and all(s in lines for s in ['7','1','2','5,1','retained']), lines
if len(sys.argv)>2:
    for name, result in [('test_slack_importer','4,2,91,2,2,0'),('test_unicode_slack_importer','1,3,5,0,0,0')]:
        lines = query(Path(sys.argv[2])/name,"""SELECT (SELECT count(*) FROM slack_users),
            (SELECT count(*) FROM slack_conversations), count(*),count(parent_ts),
            (SELECT count(*) FROM slack_file_refs),(SELECT count(*) FROM slack_unresolved) FROM slack_current_messages;""")
        assert lines[-1] == result,lines
print("DuckDB Slack JSON and Parquet checks passed")
