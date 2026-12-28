# Slack exports

## Read a Slack JSON export in DuckDB

Start DuckDB from the repository root. Use DuckDB 2.0 and extract one workspace JSON ZIP into a private directory. Preserve the original folder names, including Unicode. In one local DuckDB connection, set the root and read the view definitions. The checkout includes the SQL. An installed CLI also prints the same SQL with `ketju import slack-sql`.

```sql
SET VARIABLE slack_root = '/path/to/extracted/export';
.read sql/slack_export.sql
SELECT name, kind, archived FROM slack_conversations ORDER BY name;
SELECT c.name, m.author_ref, m.message_ts, m.body, m.parent_ts
FROM slack_current_messages m JOIN slack_conversations c USING (conversation_id)
ORDER BY m.message_time, m.conversation_id;
SELECT * FROM slack_unresolved;
```

The views are session-local. To persist selected results in a private local DuckDB database, use `CREATE TABLE saved_messages AS SELECT * FROM slack_current_messages`. For a portable file, use `COPY (SELECT * FROM slack_current_messages) TO '/absolute/output/messages.parquet' (FORMAT PARQUET)`. Keep `slack_messages` for the event log, including edits and deletions. The current view requires an identifiable creation and omits recorded deletions. The original workspace, conversation ID and timestamp string together identify a Slack message. File links, memberships and source metadata can be sensitive.

| View | Contents |
| --- | --- |
| `slack_documents` | All top-level JSON documents, including workspace settings present in the export |
| `slack_users`, `slack_conversations`, `slack_members` | Source identities, conversation types and listed memberships |
| `slack_records`, `slack_messages` | Daily array records, exact source file/index, timestamp keys, author, reply parent, subtype and raw JSON |
| `slack_current_messages` | Latest visible text inferred from the supplied records |
| `slack_reactions`, `slack_file_refs` | Reaction snapshots with reported and named counts, and modern or legacy file references |
| `slack_unresolved` | Records with ambiguous or missing conversation bindings or invalid timestamps |

Each query scans the relevant local source files. For repeated analysis of a large workspace, materialize the needed views once. A date-filtered export may omit a thread parent or prior edit. Single-user TXT and multi-workspace Enterprise archives require separate handling.

## Collect attachments and preserve the original export

Run `ketju import slack EXPORT.zip --output NEW-BUNDLE.zip` with Python 3.9+ on PATH. The private bundle contains the exact input ZIP, a SQLite index, final-state chat drafts in NDJSON, available attachment originals, and a count and gap report. Use `--files-dir DIRECTORY` for separately collected originals named by Slack file ID. Use `--download-files` for supported signed Slack file links or set the workspace's files:read Slack token in `SLACK_TOKEN` for private downloads. The command checks the token's workspace and the file size and records SHA-256. Counts distinguish collected bytes from missing originals. Rebuilding requires a new output path.

These are operator archives. They may include deleted text, file links with tokens, private messages and identities. The chat drafts use stable archive identities, local attachment references and source creation time as an ordering placeholder for untimed reaction snapshots. They need destination bindings before publication. The command writes to local storage only. The current managed BoilStream product attachment opens read-only.
