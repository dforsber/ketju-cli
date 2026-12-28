use crate::{profile::Profile, rpc::Peer};
use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::process::Command;
use uuid::Uuid;

/// Forward only the conversation-bound tools that this client understands.
pub(crate) fn app_tool(name: &str) -> bool {
    matches!(
        name,
        "widget_catalog"
            | "read_widget"
            | "pin_widget"
            | "act_on_widget"
            | "restore_widget"
            | "publish_artifact"
            | "update_artifact"
            | "list_artifacts"
            | "read_artifact"
            | "restore_artifact"
            | "archive_artifact"
            | "set_artifact_pin"
    )
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub struct Arrival {
    pub id: Uuid,
    pub sender_id: Uuid,
    pub sender_name: String,
    pub sender_kind: String,
    pub body: String,
    pub mentioned: bool,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub thread_root: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub widget_thread: Option<Uuid>,
    #[serde(default)]
    pub thread_reply: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spoken_locale: Option<String>,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MemberAction {
    Joined,
    Left,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub struct MemberChange {
    pub member_id: Uuid,
    pub action: MemberAction,
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub enum RoomActivity {
    Message(Arrival),
    Membership(MemberChange),
}

#[derive(Deserialize)]
pub struct ActivityBatch {
    pub messages: Vec<Arrival>,
    #[serde(default)]
    pub membership: Vec<MemberChange>,
}
pub struct Channel {
    peer: Peer,
    pub(crate) id: Uuid,
    persona: Uuid,
    pub(crate) connector_tools: String,
    pub(crate) view_tool: Option<Value>,
    pub(crate) widget_tools: Vec<Value>,
    exact_lookup: bool,
    pub(crate) typing_events: bool,
    pub(crate) owner_activity: bool,
    pub(crate) owner_listening: std::sync::atomic::AtomicBool,
    posting_control: bool,
    posting_enabled: std::sync::atomic::AtomicBool,
    reply_only: std::sync::atomic::AtomicBool,
}
#[derive(Debug)]
pub(crate) struct RetryRead;
impl std::fmt::Display for RetryRead {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("reader connection interrupted")
    }
}
impl std::error::Error for RetryRead {}

pub(crate) fn transient_reader(error: &anyhow::Error) -> bool {
    use std::io::ErrorKind::*;
    error.is::<RetryRead>()
        || error.is::<tokio::time::error::Elapsed>()
        || error.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                BrokenPipe | ConnectionReset | ConnectionAborted | TimedOut | UnexpectedEof
            )
        })
}
fn transient_admission(status: &Value) -> bool {
    matches!(
        status["reason"].as_str(),
        Some("transport_unavailable" | "request_timeout")
    ) || (matches!(status["reason"].as_str(), Some("session_unavailable"))
        && matches!(
            status["operation"].as_str(),
            Some("discovery" | "resume" | "conversations" | "recover")
        )
        && matches!(status["http_status"].as_u64(), Some(500 | 502 | 503 | 504)))
}

fn owner_status(listing: &Value) -> &'static str {
    match listing["conversation_status"].as_str() {
        Some("owner_pair_unavailable") => {
            "unavailable: the server could not confirm the owner–persona pair"
        }
        Some("unauthorized") => "unavailable: the server rejected private session authorization",
        Some("unsupported_conversations") => {
            "unavailable: the server does not support private discovery"
        }
        Some("slow_down") => "unavailable: the server asked this session to wait",
        Some("session_unavailable") => "unavailable: private discovery did not complete",
        Some("discovering") => "discovering the private conversation",
        Some("ready") => "awaiting the private stream",
        _ => "no private conversation reported by this connector",
    }
}

/// Select only the ready public binding advertised for this persona by its own connector.
fn public_binding(listing: &Value, persona: Uuid, primary: Uuid, query: &str) -> Option<Uuid> {
    let name = query.strip_prefix('#').unwrap_or(query);
    if name.is_empty()
        || name.len() > 256
        || name.chars().any(char::is_control)
        || listing["agent"]["actor_id"] != persona.to_string()
    {
        return None;
    }
    let rooms = listing["conversations"].as_array()?;
    // Only the connector can grant a reader. Labels are lookup hints, and
    // ambiguous names or IDs must never silently select another conversation.
    let mut candidates = rooms
        .iter()
        .filter(|room| room["kind"] == "channel" && (room["name"] == name || room["id"] == name));
    let room = candidates.next()?;
    let id = Uuid::parse_str(room["id"].as_str()?).ok()?;
    let role_matches = if id == primary {
        room["role"].is_null() || room["role"] == "primary"
    } else {
        room["role"] == "read_only"
    };
    (role_matches
        && !id.is_nil()
        && id.to_string() == room["id"].as_str()?
        && (room.get("visibility").is_none() || room["visibility"] == "public")
        && room["ready"] == true
        && candidates.next().is_none()
        && rooms
            .iter()
            .filter(|r| r["id"].as_str().and_then(|v| Uuid::parse_str(v).ok()) == Some(id))
            .count()
            == 1)
        .then_some(id)
}

fn admission_error(status: &Value) -> String {
    let code = status["reason"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "pairing_rejected"
                    | "pairing_required"
                    | "invalid_grant"
                    | "permission_denied"
                    | "slow_down"
                    | "session_limit"
                    | "owner_pair_unavailable"
                    | "unsupported_conversations"
                    | "unauthorized"
                    | "protocol_error"
                    | "session_unavailable"
                    | "grant_expired"
                    | "scope_mismatch"
                    | "refresh_unconfirmed"
                    | "conflict"
                    | "request_timeout"
                    | "transport_unavailable"
                    | "connector_unavailable"
            )
        })
        .unwrap_or("connector_unavailable");
    let operation = status["operation"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "discovery"
                    | "credential"
                    | "refresh"
                    | "attach"
                    | "recover"
                    | "resume"
                    | "conversations"
            )
        })
        .unwrap_or("admission");
    let http = status["http_status"]
        .as_u64()
        .filter(|v| (100..600).contains(v))
        .map(|v| format!(", HTTP {v}"))
        .unwrap_or_default();
    if code == "grant_expired" {
        return "Machine approval expired (grant_expired). Run the MCP connector with the original profile and --pair, approve in KetjuAI → Agents → Connect an agent, then restart Ketju.".into();
    }
    format!("MCP {operation} failed ({code}{http})")
}

impl Channel {
    async fn handshake(bin: &Path, profile: &Path) -> Result<(Peer, bool)> {
        let (peer, _) = Peer::spawn(Command::new(bin).arg(profile), true)?;
        let result = peer
            .call(
                "initialize",
                json!({
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"experimental": {"ai.ketju/channel-activity": {}}},
                    "clientInfo": {"name": "ketju", "version": env!("CARGO_PKG_VERSION")}
                }),
            )
            .await?;
        ensure!(
            matches!(
                result["protocolVersion"].as_str(),
                Some("2025-11-25" | "2025-06-18" | "2025-03-26")
            ),
            "unsupported MCP protocol"
        );
        let caps = &result["capabilities"]["experimental"];
        Ok((
            peer,
            caps["ai.ketju/channel-activity"].is_object()
                && caps["ai.ketju/owner-activity"].is_object()
                && caps["ai.ketju/thread-replies"].is_object()
                && caps["ai.ketju/reader-recovery"].is_object(),
        ))
    }

    pub async fn connect(bin: &Path, dir: &Path, p: &Profile) -> Result<Arc<Self>> {
        let path = dir.join(format!("{}.json", p.profile));
        let (mut peer, current) = Self::handshake(bin, &path).await?;
        if !current {
            // A resident host can outlive an upgrade. Close only our local
            // pre-admission client. Its last socket retires the idle host after
            // ten seconds, plus up to four seconds for a previous session release.
            drop(peer);
            eprintln!(
                "[{}] upgrading the local MCP connection; waiting for the older host to retire",
                p.profile
            );
            tokio::time::sleep(Duration::from_secs(15)).await;
            let (fresh, current) = Self::handshake(bin, &path).await?;
            ensure!(
                current,
                "the running MCP host does not support the required channel, thread and owner DM feeds (including reconnect support). Close clients using the old connector and relaunch with the updated companion."
            );
            peer = fresh;
        }
        peer.notify("notifications/initialized").await?;
        let mut channel = Self {
            peer,
            id: p.channel,
            persona: p.persona,
            connector_tools: String::new(),
            view_tool: None,
            widget_tools: Vec::new(),
            exact_lookup: false,
            typing_events: false,
            owner_activity: false,
            owner_listening: false.into(),
            posting_control: false,
            posting_enabled: false.into(),
            reply_only: false.into(),
        };
        let mut status = channel.tool("connect_agent", json!({})).await?;
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut prompted = false;
        loop {
            match status["state"].as_str() {
                Some("attached") => {
                    ensure!(
                        status["profile"] == p.profile && status["handle"] == p.handle,
                        "unexpected MCP persona"
                    );
                    let listing = channel.tool("list_conversations", json!({})).await?;
                    ensure!(
                        listing["agent"]["actor_id"] == p.persona.to_string(),
                        "unexpected posting identity"
                    );
                    if let Some(room) = listing["conversations"]
                        .as_array()
                        .and_then(|v| v.iter().find(|r| r["id"] == p.channel.to_string()))
                    {
                        ensure!(
                            room["kind"] == "channel"
                                && (room["role"].is_null() || room["role"] == "primary"),
                            "expected the assigned public channel"
                        );
                        if let Some(reason) = room["reader_error"].as_str() {
                            if reason == "transport_unavailable" {
                                return Err(RetryRead.into());
                            }
                            bail!("channel reader refused; check the grant or connector version");
                        }
                        if room["ready"] == true {
                            let tools = channel.peer.call("tools/list", json!({})).await?;
                            let offered =
                                tools["tools"].as_array().context("missing MCP tool list")?;
                            let has = |name: &str| offered.iter().any(|tool| tool["name"] == name);
                            ensure!(
                                has("next_channel_activity"),
                                "MCP channel reader unavailable"
                            );
                            channel.typing_events =
                                listing["typing_events"] == "v1" && has("set_typing");
                            channel.owner_activity = has("open_owner_activity");
                            channel.exact_lookup = offered.iter().any(|tool| {
                                tool["name"] == "read_messages"
                                    && tool["inputSchema"]["properties"]["message_id"].is_object()
                            });
                            let scoped = offered.iter().filter_map(|tool| {
                                let name = tool["name"].as_str()?;
                                if !app_tool(name) && name != "suggest_app_view" {return None;}
                                let mut schema = tool["inputSchema"].clone();
                                schema["properties"].as_object_mut()?.remove("channel_id");
                                if let Some(fields)=schema["required"].as_array_mut() {
                                    fields.retain(|f| f!="channel_id");
                                }
                                Some(json!({"type":"function","name":name,"description":tool["description"],"inputSchema":schema}))
                            });
                            for tool in scoped {
                                if tool["name"] == "suggest_app_view" {
                                    channel.view_tool = Some(tool);
                                } else {
                                    channel.widget_tools.push(tool);
                                }
                            }
                            channel.connector_tools = offered
                                .iter()
                                .filter_map(|tool| tool["name"].as_str())
                                .filter(|name| {
                                    !name.is_empty()
                                        && name.len() <= 128
                                        && name.bytes().all(|c| {
                                            c.is_ascii_alphanumeric()
                                                || matches!(c, b'_' | b'-' | b'.')
                                        })
                                })
                                .collect::<Vec<_>>()
                                .join(", ");
                            channel.posting_control = has("posting_permission");
                            channel.set_posting(room);
                            let posting = if room["can_send"] == true {
                                "enabled"
                            } else if room["checking_posting"] == true {
                                "restoring"
                            } else {
                                "read-only"
                            };
                            eprintln!("[{}] public posting: {posting}", p.profile);
                            return Ok(Arc::new(channel));
                        }
                    }
                }
                Some("approval_required") => {
                    if !prompted {
                        eprintln!(
                            "{} needs pairing. Use the connector’s --show-code in your terminal and approve in Agents.",
                            p.profile
                        );
                        prompted = true;
                    }
                }
                Some("connecting") => {}
                _ if transient_admission(&status) => {
                    return Err(anyhow::Error::new(RetryRead).context(admission_error(&status)));
                }
                _ => bail!("{}", admission_error(&status)),
            }
            if Instant::now() >= deadline {
                if prompted {
                    bail!("pairing was not completed");
                }
                return Err(anyhow::Error::new(RetryRead)
                    .context("timed out waiting for channel admission"));
            }
            tokio::time::sleep(Duration::from_millis(750)).await;
            status = channel.tool("connection_status", json!({})).await?;
        }
    }
    fn unpack(mut value: Value, name: &str) -> Result<Value> {
        if value["isError"] == true {
            if matches!(
                name,
                "next_channel_activity" | "next_owner_activity" | "open_owner_activity"
            ) && matches!(
                value["structuredContent"]["reason"].as_str(),
                Some("transport_unavailable" | "request_timeout")
            ) {
                return Err(RetryRead.into());
            }
            let reason = value["content"][0]["text"].as_str().unwrap_or("");
            // Only fixed connector diagnostics are safe for the terminal.
            let reason = match reason {
                "Read-only conversation." => {
                    "read-only conversation; check /status ROOM for posting permission"
                }
                "Posting unavailable. Check connection and server support before requesting permission." => {
                    "posting unavailable for this session; check /status ROOM"
                }
                "Conversation unavailable or synchronizing."
                | "Checking posting permission."
                | "Conversation changed."
                | "Reply target unavailable in this conversation."
                | "Mention recipient unavailable in this conversation."
                | "Owner DM unavailable on this session." => reason,
                _ => "check the conversation and its permissions",
            };
            bail!("{name} refused: {reason}");
        }
        value
            .get_mut("structuredContent")
            .map(Value::take)
            .context("missing structured MCP result")
    }
    pub(crate) async fn widget(&self, name: &str, mut args: Value, target: Uuid) -> Result<Value> {
        ensure!(
            self.widget_tools.iter().any(|t| t["name"] == name),
            "widget or artifact tool unavailable"
        );
        ensure!(
            args.is_object() && args.get("channel_id").is_none(),
            "app target must be this conversation"
        );
        if name != "widget_catalog" {
            args["channel_id"] = json!(target);
        }
        let request = args["request_id"].as_str().map(str::to_owned);
        let result = self.tool(name, args).await?;
        if !matches!(
            name,
            "widget_catalog" | "read_widget" | "list_artifacts" | "read_artifact"
        ) {
            checked_receipt(
                &result["receipts"][0],
                request.as_deref().context("missing request ID")?,
            )?;
        }
        Ok(result)
    }
    pub(crate) async fn tool(&self, name: &str, args: Value) -> Result<Value> {
        Self::unpack(
            self.peer
                .call("tools/call", json!({"name":name,"arguments":args}))
                .await?,
            name,
        )
    }
    pub async fn recent(&self) -> Result<Vec<Value>> {
        let live = self.context(self.id, 0).await?;
        if !live.is_empty() {
            return Ok(live);
        }
        Ok(self.retained(self.id, None).await?.0)
    }
    /// The MCP returns retained history newest first. Expose one bounded
    /// chronological page and leave further paging to an explicit reader.
    pub async fn retained(&self, id: Uuid, before: Option<&Value>) -> Result<(Vec<Value>, Value)> {
        let mut args = json!({"channel_id":id});
        if let Some(cursor) = before.filter(|x| !x.is_null()) {
            args["before"] = cursor.clone()
        }
        let page = self.tool("read_channel_history", args).await?;
        ensure!(
            page["channel_id"] == id.to_string(),
            "retained history binding changed"
        );
        let messages = page["messages"]
            .as_array()
            .context("missing retained messages")?;
        ensure!(messages.len() <= 16, "invalid history page");
        let rows = messages
            .iter()
            .rev()
            .filter(|m| m["deleted"] != true && m["removed"] != true)
            .map(|m| {
                json!({
                    "id": m["id"], "sender_id": m["sender_id"], "thread_root": m["thread_id"].as_str().filter(|s| !s.is_empty()).or_else(||m["thread_root"].as_str()),
                    "body": m["body"].as_str().unwrap_or("").chars().take(4000).collect::<String>()
                })
            })
            .collect();
        Ok((rows, page["next"].clone()))
    }
    pub(crate) async fn context(&self, id: Uuid, wait_ms: u32) -> Result<Vec<Value>> {
        let page = self
            .tool(
                "read_messages",
                json!({"channel_id":id,"limit":12,"include_self":true,"wait_ms":wait_ms}),
            )
            .await?;
        let messages = page["messages"]
            .as_array()
            .context("missing channel messages")?;
        Ok(messages
            .iter()
            .filter(|m| m["deleted"] != true && m["removed"] != true)
            .take(12)
            .map(|m| {
                json!({
                    "id": m["id"], "sender_id": m["sender_id"],
                    "thread_root": m["thread_root"], "images":m["images"], "body": m["body"].as_str().unwrap_or("").chars().take(2000).collect::<String>()
                })
            })
            .collect())
    }
    pub async fn forward(
        &self,
        tool: &'static str,
        target: Uuid,
        incoming: std::sync::Arc<crate::inbox::Inbox>,
    ) -> Result<()> {
        loop {
            let batch = self.next(tool, target).await?;
            for row in batch.messages {
                incoming.push(RoomActivity::Message(row))?;
            }
            for change in batch.membership {
                incoming.push(RoomActivity::Membership(change))?;
            }
        }
    }

    pub(crate) async fn next(&self, tool: &str, target: Uuid) -> Result<ActivityBatch> {
        let result = self
            .peer
            .wait("tools/call", json!({"name":tool,"arguments":{}}))
            .await?;
        let data = Self::unpack(result, tool)?;
        ensure!(
            data["channel_id"] == target.to_string(),
            "activity channel mismatch"
        );
        if data["dropped"].as_u64().unwrap_or(0) > 0 {
            eprintln!("Channel activity exceeded the bounded queue. Some events were skipped.");
        }
        let batch: ActivityBatch = serde_json::from_value(data)?;
        ensure!(
            batch.membership.len() <= 25
                && (target == self.id || batch.membership.is_empty())
                && batch.messages.len() <= 25
                && batch
                    .messages
                    .iter()
                    .all(|r| r.body.len() <= 32768 && r.sender_name.len() <= 512),
            "invalid activity batch"
        );
        Ok(batch)
    }
    pub async fn post(&self, text: &str, reply: Option<Uuid>, targets: &[Uuid]) -> Result<()> {
        self.post_rich(text, reply, targets, None, None).await
    }
    pub async fn post_rich(
        &self,
        text: &str,
        reply: Option<Uuid>,
        targets: &[Uuid],
        format: Option<&str>,
        image: Option<Uuid>,
    ) -> Result<()> {
        let (receipt, request) = self
            .submit_post(text, reply, targets, format, image)
            .await?;
        self.confirm_post(&receipt, &request, false)
            .await
            .map(|_| ())
    }
    pub async fn publish_once(&self, text: &str) -> Result<Value> {
        let (receipt, request) = self.submit_post(text, None, &[], None, None).await?;
        self.confirm_post(&receipt, &request, false).await?;
        Ok(json!({"status":"accepted","request_id":request,
            "message_id":receipt["message_id"].as_str().and_then(|id| Uuid::parse_str(id).ok())}))
    }

    pub async fn scheduled_post(
        &self,
        text: &str,
        parent: Option<Uuid>,
        needs_parent: bool,
    ) -> Result<Option<Uuid>> {
        let (receipt, request) = self.submit_post(text, parent, &[], None, None).await?;
        self.confirm_post(&receipt, &request, needs_parent).await
    }
    async fn confirm_post(
        &self,
        receipt: &Value,
        request: &str,
        needs_parent: bool,
    ) -> Result<Option<Uuid>> {
        ensure!(receipt["request_id"] == request, "unmatched send receipt");
        let uncertain = receipt["status"] == "unconfirmed";
        if !uncertain {
            checked_receipt(receipt, request)?;
        }
        if !uncertain && !needs_parent {
            return Ok(None);
        }
        let message = receipt["message_id"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok());
        if let Some(id) = message {
            let found = tokio::time::timeout(Duration::from_secs(5), self.observe_post(id)).await;
            if matches!(found, Ok(Ok(true))) {
                return Ok(Some(id));
            }
        }
        if uncertain {
            checked_receipt(receipt, request)?;
        }
        if let Some(id) = message {
            bail!("parent {id} accepted but not visible in this room; thread replies withheld");
        }
        bail!("parent accepted without a message ID; thread replies withheld")
    }
    async fn observe_post(&self, id: Uuid) -> Result<bool> {
        let mut query = json!({"channel_id":self.id,"include_self":true,"limit":25});
        if self.exact_lookup {
            query["message_id"] = json!(id);
            query["wait_ms"] = json!(4000);
        }
        let expected = id.to_string();
        let author = self.persona.to_string();
        for _ in 0..8 {
            let page = self.tool("read_messages", query.clone()).await?;
            ensure!(
                page.get("channel_id").is_none() || page["channel_id"] == self.id.to_string(),
                "unexpected receipt conversation"
            );
            let rows = page["messages"]
                .as_array()
                .context("missing receipt history")?;
            ensure!(rows.len() <= 25, "invalid receipt history page");
            if rows.iter().any(|row| {
                row["id"] == expected
                    && row["sender_id"] == author
                    && row["deleted"] != true
                    && row["removed"] != true
            }) {
                return Ok(true);
            }
            if self.exact_lookup || (query.get("after").is_some() && rows.is_empty()) {
                break;
            }
            let cursor = page["cursor"].as_str().context("missing receipt cursor")?;
            query["after"] = json!(cursor);
            query["wait_ms"] = json!(4000);
        }
        Ok(false)
    }
    async fn submit_post(
        &self,
        text: &str,
        reply: Option<Uuid>,
        targets: &[Uuid],
        format: Option<&str>,
        image: Option<Uuid>,
    ) -> Result<(Value, String)> {
        ensure!(
            !text.trim().is_empty() && text.encode_utf16().count() <= 8192 && targets.len() <= 16,
            "invalid outbound message"
        );
        let request = Uuid::new_v4().to_string();
        let mut post = json!({"request_id":request,"body":text});
        rich_args(&mut post, format, image)?;
        if let Some(id) = reply {
            post["reply_to"] = json!(id);
        }
        if !targets.is_empty() {
            post["mention_ids"] = json!(targets);
        }
        let result = self
            .tool(
                "send_messages",
                json!({"channel_id":self.id,"messages":[post]}),
            )
            .await?;
        let receipts = result["receipts"]
            .as_array()
            .context("missing posting receipt")?;
        ensure!(receipts.len() == 1, "unmatched posting receipt");
        Ok((receipts[0].clone(), request))
    }
    pub fn can_post(&self) -> bool {
        self.posting_enabled
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    pub fn replies_only(&self) -> bool {
        self.reply_only.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn set_posting(&self, room: &Value) {
        self.reply_only.store(
            room["posting_mode"] == "reply",
            std::sync::atomic::Ordering::Relaxed,
        );
        let enabled = room["can_send"] == true;
        self.posting_enabled
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }
    pub async fn status(&self, alias: &str) -> Result<()> {
        // An owner can approve on another device. Only an explicit status
        // check asks the connector to refresh the decision on this session.
        if self.posting_control
            && let Err(e) = self.posting_decision("status", alias).await
        {
            eprintln!("Public posting approval: {e:#}");
        }
        self.read_status().await
    }

    pub async fn public_reader(&self, query: &str) -> Result<Uuid> {
        let listing = self.tool("list_conversations", json!({})).await?;
        public_binding(&listing, self.persona, self.id, query)
            .context("public reader unavailable or ambiguous on this session")
    }

    pub async fn read_status(&self) -> Result<()> {
        let listing = self.tool("list_conversations", json!({})).await?;
        let rooms = listing["conversations"]
            .as_array()
            .context("missing conversation status")?;
        let public = rooms
            .iter()
            .find(|r| r["id"] == self.id.to_string())
            .context("public channel unavailable")?;
        self.set_posting(public);
        let posting = if public["can_send"] == true {
            "enabled"
        } else if public["checking_posting"] == true {
            "restoring"
        } else {
            "read-only"
        };
        let owner = if rooms
            .iter()
            .any(|r| r["role"] == "owner" && r["kind"] == "direct" && r["ready"] == true)
        {
            if self
                .owner_listening
                .load(std::sync::atomic::Ordering::Relaxed)
            {
                "connected and listening"
            } else {
                "stream ready; no active DM listener on this room"
            }
        } else {
            owner_status(&listing)
        };
        let reading = if public["ready"] == true {
            "ready"
        } else {
            "unavailable or connecting"
        };
        eprintln!("Public channel reader: {reading}.");
        for room in rooms.iter().filter(|r| r["role"] == "read_only") {
            if let Some(name) = room["name"].as_str()
                && public_binding(&listing, self.persona, self.id, name).is_some()
            {
                eprintln!("#{name} reader: ready.");
            }
        }
        eprintln!("Public posting: {posting}. Owner DM stream: {owner}.");
        Ok(())
    }

    pub async fn posting(&self, alias: &str) -> Result<()> {
        self.posting_decision("request", alias).await
    }

    async fn posting_decision(&self, action: &str, alias: &str) -> Result<()> {
        let decision = self
            .tool("posting_permission", json!({"action":action}))
            .await?;
        if action == "status" && decision["status"] == "no_saved_approval" {
            eprintln!("No saved public posting approval. Request it with /approve {alias}.");
            return Ok(());
        }
        let state = decision["status"]
            .as_str()
            .filter(|s| {
                matches!(
                    *s,
                    "pending" | "approved" | "denied" | "cancelled" | "revoked" | "expired"
                )
            })
            .unwrap_or("unavailable");
        eprintln!("Public posting approval: {state}.");
        if state == "pending"
            && let Some(reference) = decision["reference"]
                .as_str()
                .filter(|s| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            eprintln!("Review request {reference} in KetjuAI → Agents.");
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct NotSubmitted(String);
impl std::fmt::Display for NotSubmitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for NotSubmitted {}

pub(crate) fn checked_receipt(receipt: &Value, request: &str) -> Result<()> {
    ensure!(receipt["request_id"] == request, "unmatched send receipt");
    match receipt["status"].as_str() {
        Some("accepted") => return Ok(()),
        Some("unconfirmed") => {
            let failure = receipt["failure"]
                .as_str()
                .filter(|s| matches!(*s, "http" | "transport" | "invalid_receipt"))
                .unwrap_or("missing acknowledgement");
            let mut detail = failure.to_owned();
            if let Some(status) = receipt["http_status"]
                .as_u64()
                .filter(|s| (100..600).contains(s))
            {
                detail = if failure == "http" {
                    format!("HTTP {status}")
                } else {
                    format!("{failure}, HTTP {status}")
                };
            }
            if receipt["http_status"] == 403
                && let Some(
                    reason @ ("binding_required"
                    | "binding_expired"
                    | "message_write_denied"
                    | "topic_denied"),
                ) = receipt["denial"].as_str()
            {
                detail.push_str(&format!(", {reason}"));
            }
            if receipt["denial"].is_null()
                && let Some(
                    code @ ("unauthorized"
                    | "permission_denied"
                    | "resource_unavailable"
                    | "conflict"
                    | "message_too_large"
                    | "rate_limited"
                    | "upstream_unavailable"),
                ) = receipt["code"].as_str()
            {
                detail.push_str(&format!(", {code}"));
            }
            if let Some(time) = receipt["failed_at"].as_str()
                && time.len() == 24
                && time
                    .bytes()
                    .zip(b"0000-00-00T00:00:00.000Z")
                    .all(|(byte, pattern)| {
                        if *pattern == b'0' {
                            byte.is_ascii_digit()
                        } else {
                            byte == *pattern
                        }
                    })
            {
                detail.push_str(&format!(", {time}"));
            }
            for field in ["event_id", "message_id"] {
                if let Some(id) = receipt[field]
                    .as_str()
                    .and_then(|s| Uuid::parse_str(s).ok())
                {
                    detail.push_str(&format!(", {field} {id}"));
                }
            }
            if failure == "http"
                && receipt["http_status"] == 403
                && receipt["denial"] == "binding_required"
            {
                bail!(
                    "writer binding required ({detail}); this message was not replayed; a new message can establish the binding"
                )
            }
            bail!("delivery unconfirmed ({detail}); check the conversation")
        }
        Some("not_sent") => (),
        _ => bail!("invalid send receipt"),
    }
    let reason = receipt["reason"]
        .as_str()
        .filter(|s| {
            matches!(
                *s,
                "permission_denied"
                    | "transport_unavailable"
                    | "request_timeout"
                    | "grant_expired"
                    | "invalid_grant"
                    | "scope_mismatch"
                    | "refresh_unconfirmed"
                    | "conflict"
                    | "protocol_error"
                    | "session_limit"
                    | "session_unavailable"
                    | "owner_pair_unavailable"
                    | "unauthorized"
                    | "slow_down"
                    | "unsupported_conversations"
            )
        })
        .unwrap_or("check the connection and permissions");
    // Only the matched pre-submission receipt can return this error.
    // Timeouts, lost replies and ambiguous server responses never qualify.
    if matches!(
        reason,
        "session_unavailable" | "transport_unavailable" | "slow_down"
    ) && (receipt["http_status"].is_null()
        || matches!(receipt["http_status"].as_u64(), Some(429 | 503)))
    {
        return Err(NotSubmitted(format!("message was not sent ({reason})")).into());
    }
    if let Some(status) = receipt["http_status"]
        .as_u64()
        .filter(|s| (100..600).contains(s))
    {
        if receipt["operation"] == "bind" {
            bail!(
                "server could not prepare the sender (HTTP {status} at /h2/bind, {reason}); no message data was submitted"
            );
        }
        bail!("message was not sent (HTTP {status}, {reason})");
    }
    bail!("message was not sent ({reason})")
}

pub(crate) fn rich_args(args: &mut Value, format: Option<&str>, image: Option<Uuid>) -> Result<()> {
    if let Some(format) = format {
        ensure!(matches!(format, "plain" | "html"), "unknown message format");
        args["format"] = json!(format)
    }
    if let Some(id) = image {
        args["image_id"] = json!(id)
    }
    Ok(())
}

#[cfg(test)]
mod status_tests {
    use super::*;

    #[test]
    fn expired_consent_needs_operator_pairing_instead_of_transport_retries() {
        let status = json!({"operation":"credential","reason":"grant_expired"});
        assert!(!transient_admission(&status));
        let message = admission_error(&status);
        assert!(message.contains("--pair"));
        assert!(message.contains("Connect an agent"));
        assert!(!message.contains("--forget"));
    }
    #[test]
    fn distinguishes_private_authority_from_reader_startup() {
        for (status, detail) in [
            ("owner_pair_unavailable", "owner–persona pair"),
            ("unauthorized", "rejected"),
            ("slow_down", "wait"),
            ("session_unavailable", "did not complete"),
            ("discovering", "discovering"),
            ("ready", "awaiting"),
        ] {
            assert!(owner_status(&json!({"conversation_status":status})).contains(detail));
        }
    }
}

#[cfg(test)]
mod public_grant_tests {
    use super::*;
    #[test]
    fn resolves_renamed_reader_without_a_starter_channel() {
        let actor = Uuid::from_u128(11);
        let primary = Uuid::from_u128(12);
        let other = Uuid::from_u128(13);
        let room =
            json!({"id":other,"kind":"channel","role":"read_only","name":"design","ready":true});
        let lookup = |name, rows| {
            public_binding(
                &json!({"agent":{"actor_id":actor},"conversations":rows}),
                actor,
                primary,
                name,
            )
        };
        assert_eq!(lookup("design", json!([room])), Some(other));
        assert_eq!(lookup("general", json!([room])), None);
        assert_eq!(
            lookup(
                "design",
                json!([room,{"id":primary,"kind":"channel","name":"design","role":"primary","ready":true}])
            ),
            None
        );
        assert_eq!(
            lookup(
                "design",
                json!([room,{"id":other,"kind":"direct","role":"owner"}])
            ),
            None
        );
        assert_eq!(
            lookup(
                "design",
                json!([{ "visibility":"private", "id":other,"kind":"channel","role":"read_only","name":"design","ready":true}])
            ),
            None
        );
    }

    #[test]
    fn supplemental_reader_requires_one_ready_role_for_this_persona() {
        let actor = Uuid::new_v4();
        let primary = Uuid::new_v4();
        let id = Uuid::parse_str("f9ee65ba-551d-88ca-98af-630c9930466a").unwrap();
        let row =
            json!({"id":id,"kind":"channel","role":"read_only","name":"general","ready":true});
        let listing = |rows: Value| json!({"agent":{"actor_id":actor},"conversations":rows});
        assert_eq!(
            public_binding(&listing(json!([row])), actor, primary, "general"),
            Some(id)
        );
        assert_eq!(
            public_binding(
                &listing(json!([row])),
                Uuid::from_u128(4),
                primary,
                "general"
            ),
            None
        );
        for (field, wrong) in [
            ("kind", json!("direct")),
            ("role", json!("owner")),
            ("ready", json!(false)),
            ("name", json!("another")),
            ("id", json!(primary)),
        ] {
            let mut mutated = row.clone();
            mutated[field] = wrong;
            assert_eq!(
                public_binding(&listing(json!([mutated])), actor, primary, "general"),
                None
            );
        }
        assert_eq!(
            public_binding(&listing(json!([row, row])), actor, primary, "general"),
            None
        );
        assert_eq!(
            public_binding(
                &listing(json!([row,{"id":id,"kind":"direct","role":"owner"}])),
                actor,
                primary,
                "general"
            ),
            None
        );
    }
}

#[cfg(test)]
mod submission_tests {
    use super::*;
    #[test]
    fn only_a_matching_transient_preflight_can_restore_a_scheduled_post() {
        let receipt = json!({"status":"not_sent","reason":"session_unavailable","request_id":"r"});
        let safe = |r: &Value| checked_receipt(r, "r").unwrap_err().is::<NotSubmitted>();
        assert!(safe(&receipt));
        for (field, value) in [
            ("status", json!("unconfirmed")),
            ("request_id", json!("other")),
            ("http_status", json!(403)),
            ("reason", json!("request_timeout")),
            ("reason", json!("permission_denied")),
        ] {
            let mut changed = receipt.clone();
            changed[field] = value;
            assert!(!safe(&changed));
        }
    }
}
