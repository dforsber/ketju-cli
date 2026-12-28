-- DuckDB 2.0. In the SAME connection set slack_root to one extracted workspace.
-- Example: SET VARIABLE slack_root = '/absolute/path/to/extracted-workspace';
-- The views retain the original JSON and are private to this connection.
-- Source files must stay in place while querying. Use COPY to take a snapshot.
SELECT CASE WHEN getvariable('slack_root') IS NULL OR
    NOT EXISTS (SELECT 1 FROM glob(getvariable('slack_root') || '/users.json'))
    THEN error('Set slack_root to the extracted workspace directory containing users.json')
    ELSE 'Slack workspace found' END AS source_check;

CREATE OR REPLACE TEMP MACRO slack_micros(s) AS
    CASE WHEN regexp_full_match(s, '[0-9]{1,12}\.[0-9]{6}')
         THEN try_cast(replace(s, '.', '') AS BIGINT) END;

-- Root documents can be arrays OR objects. Keep the whole document for settings,
-- integration logs, canvases, lists and future export types.
CREATE OR REPLACE TEMP VIEW slack_documents AS
SELECT parse_filename(filename) AS document, content::JSON AS data
FROM read_text(getvariable('slack_root') || '/*.json');

CREATE OR REPLACE TEMP VIEW slack_users AS
SELECT j.value->>'id' AS user_id, j.value->>'team_id' AS team_id,
       j.value->>'name' AS username, j.value->>'real_name' AS real_name,
       j.value->>'$.profile.display_name' AS display_name,
       (j.value->>'deleted')::BOOLEAN AS deactivated, j.value AS raw
FROM slack_documents d, LATERAL json_each(d.data) j
WHERE d.document = 'users.json';

CREATE OR REPLACE TEMP VIEW slack_conversations AS
SELECT j.value->>'id' AS conversation_id, j.value->>'name' AS name,
       CASE d.document WHEN 'channels.json' THEN 'public_channel'
            WHEN 'groups.json' THEN 'private_channel' WHEN 'dms.json' THEN 'dm'
            WHEN 'mpims.json' THEN 'group_dm' ELSE 'file_comments' END AS kind,
       j.value->>'$.topic.value' AS topic, j.value->>'$.purpose.value' AS purpose,
       (j.value->>'is_archived')::BOOLEAN AS archived, j.value AS raw
FROM slack_documents d, LATERAL json_each(d.data) j
WHERE d.document IN ('channels.json','groups.json','dms.json','mpims.json','file_conversations.json');

CREATE OR REPLACE TEMP VIEW slack_members AS
SELECT c.conversation_id, j.value->>'$' AS user_id
FROM slack_conversations c, LATERAL json_each(c.raw->'members') j;

-- A directory can be named by ID or by name. Ambiguity leaves the ID null.
CREATE OR REPLACE TEMP VIEW slack_folders AS
WITH aliases AS (
    SELECT conversation_id, name AS folder FROM slack_conversations WHERE name IS NOT NULL
    UNION
    SELECT conversation_id, conversation_id FROM slack_conversations
)
SELECT folder, CASE WHEN count(*) = 1 THEN min(conversation_id) END AS conversation_id
FROM aliases GROUP BY folder;

-- One raw row per array element. (source_file, source_index) identifies the
-- export record even when an edit or deletion refers to a different message.
CREATE OR REPLACE TEMP VIEW slack_records AS
WITH days AS (
    SELECT filename, parse_filename(parse_dirpath(filename)) AS folder,
           CASE WHEN json_type(content::JSON) = 'ARRAY' THEN content::JSON
                ELSE error('Expected an array in a daily Slack file') END AS data
    FROM read_text(getvariable('slack_root') || '/*/????-??-??.json')
    WHERE regexp_full_match(parse_filename(filename), '[0-9]{4}-[0-9]{2}-[0-9]{2}\.json')
)
SELECT d.filename AS source_file, j.key::BIGINT AS source_index, d.folder,
       f.conversation_id, j.value AS raw
FROM days d LEFT JOIN slack_folders f USING (folder), LATERAL json_each(d.data) j;

-- An event log, including edits, deletions and system subtypes. Retain the
-- original ts string for joins and make the display timestamp with integer math.
CREATE OR REPLACE TEMP VIEW slack_messages AS
WITH classified AS (
    SELECT *, raw->>'type' AS record_type, raw->>'subtype' AS subtype, raw->>'ts' AS event_ts,
           CASE WHEN (raw->>'subtype') = 'message_changed' AND json_type(raw->'message') = 'OBJECT'
                THEN raw->'message' ELSE raw END AS payload
    FROM slack_records
), keyed AS (
    SELECT *, CASE WHEN subtype IN ('message_changed','message_deleted')
              THEN coalesce(raw->>'original_ts',raw->>'deleted_ts',raw->>'$.message.ts',
                            raw->>'$.previous_message.ts')
              ELSE event_ts END AS message_ts
    FROM classified
)
SELECT source_file, source_index, folder, conversation_id, record_type, subtype, event_ts,
       message_ts, make_timestamptz(slack_micros(message_ts)) AS message_time,
       payload->>'thread_ts' AS thread_ts,
       coalesce(payload->>'user',payload->>'bot_id') AS author_ref,
       coalesce(raw->>'editor_id',payload->>'$.edited.user') AS editor_ref,
       payload->>'text' AS body, payload, raw
FROM keyed;

-- A snapshot per reaction per export record. A missing user list does not
-- reduce the reported count. Do not sum repeated snapshots across edit logs.
CREATE OR REPLACE TEMP VIEW slack_reactions AS
SELECT m.source_file, m.source_index, m.conversation_id, m.message_ts,
       r.value->>'name' AS emoji, (r.value->>'count')::BIGINT AS reported_count,
       r.value->'users' AS users, json_array_length(r.value->'users') AS named_count
FROM slack_messages m, LATERAL json_each(m.payload->'reactions') r;

-- Modern files[] and legacy file objects are references. Message attachments[]
-- often contains rich cards or link previews, retained in the original JSON.
CREATE OR REPLACE TEMP VIEW slack_file_refs AS
WITH refs AS (
    SELECT source_file, source_index, conversation_id, message_ts, f.value AS file
    FROM slack_messages m, LATERAL json_each(m.payload->'files') f
    UNION ALL
    SELECT source_file, source_index, conversation_id, message_ts, payload->'file'
    FROM slack_messages WHERE json_type(payload->'file') = 'OBJECT'
)
SELECT source_file, source_index, conversation_id, message_ts, file->>'id' AS file_id,
       file->>'name' AS name, file->>'mimetype' AS mime_type,
       (file->>'size')::BIGINT AS declared_bytes, file AS raw
FROM refs;

CREATE OR REPLACE TEMP VIEW slack_unresolved AS
SELECT source_file, source_index, folder, event_ts, message_ts,
       CASE WHEN conversation_id IS NULL THEN 'unknown or ambiguous folder'
            WHEN slack_micros(event_ts) IS NULL THEN 'invalid event timestamp'
            ELSE 'missing or invalid message timestamp' END AS reason
FROM slack_messages
WHERE conversation_id IS NULL OR slack_micros(event_ts) IS NULL OR slack_micros(message_ts) IS NULL;

-- Visible text as of this export, independent of file or array order. An edit
-- with no original creation stays in the event log. A recorded deletion wins.
CREATE OR REPLACE TEMP VIEW slack_current_messages AS
WITH history AS (
    SELECT *,
        count(*) FILTER (WHERE coalesce(subtype,'') NOT IN ('message_changed','message_deleted','tombstone')
                         AND NOT coalesce((raw->>'hidden')::BOOLEAN,false)) OVER msg AS creations,
        bool_or(coalesce(subtype,'') IN ('message_deleted','tombstone')) OVER msg AS deleted,
        row_number() OVER (PARTITION BY conversation_id, message_ts ORDER BY
            greatest(slack_micros(event_ts), slack_micros(payload->>'$.edited.ts')) DESC,
            CASE WHEN subtype='message_changed' THEN 1 ELSE 0 END DESC, source_file DESC, source_index DESC) AS position
    FROM slack_messages
    WHERE conversation_id IS NOT NULL AND slack_micros(message_ts) IS NOT NULL AND record_type='message'
      AND (subtype IN ('message_changed','message_deleted','tombstone')
           OR NOT coalesce((raw->>'hidden')::BOOLEAN,false))
    WINDOW msg AS (PARTITION BY conversation_id, message_ts)
), originals AS (
    SELECT conversation_id, message_ts, author_ref, thread_ts
    FROM slack_messages
    WHERE record_type='message' AND coalesce(subtype,'') NOT IN ('message_changed','message_deleted','tombstone')
      AND NOT coalesce((raw->>'hidden')::BOOLEAN,false)
)
SELECT h.conversation_id, h.message_ts, h.message_time, o.author_ref, o.thread_ts,
       nullif(o.thread_ts,h.message_ts) AS parent_ts, h.body, h.payload
FROM history h JOIN originals o USING(conversation_id,message_ts)
WHERE h.creations=1 AND NOT h.deleted AND h.position=1;
