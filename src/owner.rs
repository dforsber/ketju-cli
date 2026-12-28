use crate::{
    channel::Channel,
    codex::Codex,
    community::Options,
    profile::{Profile, owner_lock},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc};
use uuid::Uuid;

pub(crate) fn participants_only(rows: Vec<Value>, profile: &Profile) -> Vec<Value> {
    let owner = profile.owner.to_string();
    let persona = profile.persona.to_string();
    rows.into_iter()
        .filter(|m| m["sender_id"] == owner || m["sender_id"] == persona)
        .collect()
}

pub async fn show_inbox(channel: &Channel, profile: &Profile) -> Result<()> {
    let listing = channel.tool("list_conversations", json!({})).await?;
    let rooms = listing["conversations"]
        .as_array()
        .context("missing conversation status")?;
    let mut owners = rooms
        .iter()
        .filter(|r| r["role"] == "owner" && r["kind"] == "direct");
    let room = owners
        .next()
        .context("this session has no authorized owner DM")?;
    ensure!(
        owners.next().is_none() && room["ready"] == true,
        "owner DM is not ready"
    );
    let id: Uuid = serde_json::from_value(room["id"].clone())?;
    ensure!(id != channel.id, "invalid owner DM binding");
    let mut rows = participants_only(channel.context(id, 5000).await?, profile);
    // A previous reader may already have checkpointed the latest received DM.
    // The operator explicitly asked for the inbox, so one private page is appropriate.
    if rows.is_empty()
        && room["history_status"]
            .as_str()
            .is_some_and(|s| s != "live_only")
    {
        rows = participants_only(channel.retained(id, None).await?.0, profile);
    }
    if rows.is_empty() {
        eprintln!("[owner DM] no recent messages available in this session");
    }
    for message in rows {
        let label = if message["sender_id"] == profile.owner.to_string() {
            "you"
        } else {
            &profile.handle
        };
        let text: String = message["body"]
            .as_str()
            .unwrap_or("")
            .chars()
            .filter(|c| {
                !c.is_control() && !matches!(*c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
            })
            .collect();
        eprintln!("[owner DM] {label}: {text}");
    }
    Ok(())
}

// One authenticated conversation owns the queue and model across reader generations.
// Dropping the last room closes this worker, including any parked private replies.
pub type Shared = Arc<tokio::sync::Mutex<Option<Worker>>>;
pub struct Worker {
    dm: Uuid,
    inbox: Arc<crate::inbox::Inbox>,
    link: tokio::sync::watch::Sender<Option<Session>>,
    task: tokio::task::JoinHandle<Result<()>>,
    _lock: std::fs::File,
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}
#[derive(Clone)]
pub struct Session {
    pub channel: Arc<Channel>,
    primary: String,
    retained_history: bool,
    typing: Arc<crate::typing::Typing>,
}
pub type Link = tokio::sync::watch::Receiver<Option<Session>>;
pub async fn connected(link: &mut Link) -> Result<Session> {
    link.wait_for(Option::is_some)
        .await?
        .clone()
        .context("private listener closed")
}

pub async fn follow(
    channel: Arc<Channel>,
    profile: &Profile,
    opts: &Arc<Options>,
    primary: &str,
    state: &mut Option<Worker>,
) -> Result<()> {
    let mut lock = if state.is_none() {
        Some(owner_lock(&opts.profile_dir, profile)?)
    } else {
        None
    };
    let binding = channel.tool("open_owner_activity", json!({})).await?;
    let dm: Uuid = serde_json::from_value(binding["channel_id"].clone())?;
    ensure!(
        dm != channel.id
            && binding["role"] == "owner"
            && binding["persona_id"] == profile.persona.to_string()
            && binding["owner_id"] == profile.owner.to_string(),
        "unexpected owner DM binding"
    );
    if state
        .as_ref()
        .is_some_and(|w| w.dm != dm || w.task.is_finished())
    {
        *state = None;
        lock = Some(owner_lock(&opts.profile_dir, profile)?);
    }
    if binding["can_reply"] != true {
        *state = None;
        anyhow::bail!("private conversation is read only")
    }
    let session = Session {
        primary: primary.to_owned(),
        retained_history: binding["retained_history"].as_bool().unwrap_or(true),
        typing: Arc::new(crate::typing::Typing::new(&channel, dm)),
        channel: channel.clone(),
    };
    if let Some(worker) = state.as_ref() {
        worker.link.send_replace(Some(session));
    } else {
        let (link, rx) = tokio::sync::watch::channel(Some(session));
        let inbox = Arc::new(crate::inbox::Inbox::default());
        let task = tokio::spawn(serve(profile.clone(), opts.clone(), dm, inbox.clone(), rx));
        *state = Some(Worker {
            dm,
            inbox,
            link,
            task,
            _lock: lock.context("missing listener lock")?,
        });
    }
    let worker = state.as_mut().unwrap();
    struct Listener<'a>(&'a Channel, &'a tokio::sync::watch::Sender<Option<Session>>);
    impl Drop for Listener<'_> {
        fn drop(&mut self) {
            self.0
                .owner_listening
                .store(false, std::sync::atomic::Ordering::Relaxed);
            self.1.send_replace(None);
            crate::stream_agent::status("disconnected");
        }
    }
    let _listening = Listener(&channel, &worker.link);
    channel
        .owner_listening
        .store(true, std::sync::atomic::Ordering::Relaxed);
    crate::stream_agent::status("listening");
    eprintln!(
        "[owner DM] listening as @{} (private replies enabled)",
        profile.handle
    );
    tokio::select! {
        result=channel.forward("next_owner_activity",dm,worker.inbox.clone())=>result,
        result=&mut worker.task=>result?,
    }
}

async fn serve(
    profile: Profile,
    opts: Arc<Options>,
    dm: Uuid,
    inbox: Arc<crate::inbox::Inbox>,
    mut link: Link,
) -> Result<()> {
    let opts = &*opts;
    let profile = &profile;
    let schedule = crate::schedule::Schedule::open(
        &opts.profile_dir,
        profile,
        dm,
        crate::schedule::Target::Private(link.clone()),
    )
    .await?;
    let mut stream_session = None;
    let mut model = None;
    let mut coding = None;
    let mut publications = tokio::task::JoinSet::new();
    let mut seen = VecDeque::new();
    loop {
        let batch = inbox.receive(false).await?;
        for item in batch {
            let crate::channel::RoomActivity::Message(message) = item else {
                continue;
            };
            if message.sender_id != profile.owner || seen.contains(&(dm, message.id)) {
                continue;
            }
            if seen.len() == 512 {
                seen.pop_front();
            }
            seen.push_back((dm, message.id));
            // An owner turn can execute tools before a DM receipt exists.
            // Reserve it before invoking any provider, even across a restart.
            if std::env::var_os("KETJU_MANAGED_RUN").is_some() {
                let key = format!(
                    "{}-{}-{}-{}-{dm}-{}.turn",
                    profile.owner, profile.tenant, profile.catalog, profile.persona, message.id
                );
                if !crate::coding::reserve_once(&opts.profile_dir, key).await? {
                    continue;
                }
            }
            eprintln!("[owner DM] received a new message");
            let Session {
                channel,
                typing,
                primary,
                retained_history,
            } = connected(&mut link).await?;
            let primary = primary.as_str();
            let root = message.widget_thread.or(message.thread_root);
            if message.truncated {
                if let Err(e) = reply(
                    &channel,
                    root,
                    "The message was shortened. Please send a shorter request.",
                )
                .await
                {
                    eprintln!("[owner DM] truncation notice: {e:#}");
                }
                continue;
            }
            if let Some(kind) = opts.stream {
                let _typing = typing.start(root);
                let result = crate::stream_agent::turn(
                    &mut stream_session,
                    kind,
                    opts,
                    profile,
                    dm,
                    &message.body,
                )
                .await;
                let text = result.unwrap_or_else(|_| {
                    stream_session = None;
                    crate::stream_agent::status("provider_error");
                    "The local AI CLI could not finish this turn. Check its login and permissions on the host. The request was not repeated.".into()
                });
                if let Err(e) = reply(&connected(&mut link).await?.channel, root, &text).await {
                    eprintln!("[owner DM] {e:#}; no retry");
                }
                continue;
            }
            use crate::owner_post::Intent;
            let intent = if message.widget_thread.is_none() {
                crate::owner_post::authorize(&message.body, &opts.live_rooms.names())
            } else {
                None
            };
            if let Some(Intent::Literal(post)) = intent {
                if let Err(e) =
                    crate::coding::claim_publication(&opts.profile_dir, dm, message.id).await
                {
                    if let Err(error) = reply(
                        &channel,
                        root,
                        &format!("No new send to #{}. {e}", post.room),
                    )
                    .await
                    {
                        eprintln!("[owner DM] publication status: {error:#}; no retry");
                    }
                    continue;
                }
                dispatch(
                    post,
                    &mut publications,
                    &channel,
                    &opts.live_rooms,
                    &message,
                )
                .await;
                continue;
            }
            let destination = match intent {
                Some(Intent::Compose(room)) => Some(room),
                _ => None,
            };
            let _writing = typing.start(root);
            let progress = crate::progress::Progress::new(
                &channel,
                root,
                opts.workspace.is_some() && !opts.quiet_progress,
                finnish(&message),
            );
            if destination.is_some() {
                progress.record("draft");
            }
            let mut context = Vec::new();
            if model.is_none() && coding.is_none() && destination.is_none() {
                // Both sources are optional. A blocked history service must not
                // hold a live owner request until the 60-second RPC deadline.
                let budget = std::time::Duration::from_millis(250);
                let (past, live) = tokio::join!(
                    tokio::time::timeout(budget, async {
                        if retained_history {
                            channel.retained(dm, None).await.map(|p| p.0)
                        } else {
                            Ok(Vec::new())
                        }
                    }),
                    tokio::time::timeout(budget, channel.context(dm, 0))
                );
                let mut ids = std::collections::HashSet::new();
                for rows in [past, live].into_iter().flatten().flatten() {
                    for row in participants_only(rows, profile) {
                        if row["id"] == message.id.to_string() {
                            break;
                        }
                        if let Some(id) = row["id"].as_str()
                            && ids.insert(id.to_owned())
                        {
                            context.push(row);
                        }
                    }
                }
            }
            if model.is_none() && opts.workspace.is_none() && destination.is_none() {
                match Codex::start(
                    &opts.codex,
                    &opts.codex_args,
                    &profile.handle,
                    profile.instructions.as_deref(),
                    crate::codex::ReadScope::Owner {
                        dm,
                        rooms: opts.live_rooms.clone(),
                        primary: primary.to_owned(),
                    },
                )
                .await
                {
                    Ok(thread) => model = Some(thread),
                    Err(e) => {
                        eprintln!("[owner DM] Codex unavailable: {e:#}");
                        continue;
                    }
                }
            }
            let input = || json!({"room":"owner_dm","primary_public_room":primary,"joined_public_rooms":opts.live_rooms.names(),"last_observed_writable_channels":opts.live_rooms.writable_names(),"recent_private_context":context,"event":{"owner_dm":message}});
            let mut publication = None;
            if let Some(room) = destination {
                if crate::owner_post::has_private_download(&message.body) {
                    if let Err(e) = reply(
                        &channel,
                        root,
                        &crate::owner_post::Missing::PrivateMedia
                            .question(&room, finnish(&message)),
                    )
                    .await
                    {
                        eprintln!("[owner DM] media status delivery: {e:#}; no retry");
                    }
                    continue;
                }
                let bound = opts.live_rooms.get(&room);
                let action = {
                    // A fresh public writer has no private transcript, workspace, persona
                    // instructions or history tools. Its draft is the only publishable body.
                    let mut brief = json!({"owner_public_destination":room,"event":{"owner_dm":{"body":message.body}}});
                    if crate::owner_post::refers_to_media(&message.body)
                        && crate::public_media::links(&message.body).next().is_none()
                    {
                        let rows = tokio::time::timeout(
                            std::time::Duration::from_millis(250),
                            channel.context(dm, 0),
                        )
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .unwrap_or_default();
                        let rows = participants_only(rows, profile);
                        let current = rows
                            .iter()
                            .position(|row| row["id"] == message.id.to_string())
                            .unwrap_or(0);
                        let selected = rows[..current]
                            .iter()
                            .rev()
                            .filter_map(|row| row["body"].as_str())
                            .find(|body| crate::public_media::links(body).next().is_some())
                            .map(crate::owner_post::selected_links)
                            .unwrap_or_default();
                        if selected.is_empty() {
                            if let Err(e) = reply(
                                &channel,
                                root,
                                &crate::owner_post::Missing::Media
                                    .question(&room, finnish(&message)),
                            )
                            .await
                            {
                                eprintln!("[owner DM] media selection: {e:#}; no retry");
                            }
                            continue;
                        }
                        brief["selected_public_links"] = json!(selected);
                    }
                    match Codex::start(
                        &opts.codex,
                        &opts.codex_args,
                        &profile.handle,
                        None,
                        crate::codex::ReadScope::PublicDraft {
                            media: crate::owner_post::requests_media(&message.body),
                        },
                    )
                    .await
                    {
                        Ok(mut writer) => writer.publication(brief, &room).await,
                        Err(e) => Err(e),
                    }
                };
                match action {
                    Ok(proposal) => {
                        if let Some(text) = proposal.public_post {
                            if opts.workspace.is_some() {
                                match bound {
                                    Ok(channel) => {
                                        publication = Some(crate::coding::Publication::new(
                                            room.clone(),
                                            text,
                                            channel,
                                        ))
                                    }
                                    Err(_) => {
                                        reply(
                                            &channel,
                                            root,
                                            &format!(
                                                "Channel #{room} is no longer joined. Check /rooms."
                                            ),
                                        )
                                        .await?;
                                        continue;
                                    }
                                }
                            } else {
                                if let Err(e) = crate::coding::claim_publication(
                                    &opts.profile_dir,
                                    dm,
                                    message.id,
                                )
                                .await
                                {
                                    eprintln!("[owner DM] no new publication: {e:#}");
                                    continue;
                                }
                                dispatch(
                                    crate::owner_post::Request { room, text },
                                    &mut publications,
                                    &channel,
                                    &opts.live_rooms,
                                    &message,
                                )
                                .await;
                                continue;
                            }
                        }
                        if publication.is_none() && proposal.missing.is_none() {
                            if let Err(error) = reply(
                                &channel,
                                root,
                                if finnish(&message) {
                                    "En julkaissut viestiä."
                                } else {
                                    "No channel message was published."
                                },
                            )
                            .await
                            {
                                eprintln!("[owner DM] {error:#}");
                            }
                            continue;
                        }
                        if let Some(missing) = proposal.missing {
                            if let Err(e) =
                                reply(&channel, root, &missing.question(&room, finnish(&message)))
                                    .await
                            {
                                eprintln!("[owner DM] publication question: {e:#}; no retry");
                            }
                            continue;
                        }
                    }
                    Err(e) => {
                        eprintln!("[owner DM] incomplete publication turn: {e:#}");
                        model = None;
                        let notice = if finnish(&message) {
                            format!("En voinut valmistella viestiä kanavalle #{room}.")
                        } else {
                            format!("I couldn't prepare the message for #{room}.")
                        };
                        if let Err(e) = reply(&channel, root, &notice).await {
                            eprintln!("[owner DM] {e:#}; no retry");
                        }
                        continue;
                    }
                }
            }
            if let Some(workspace) = &opts.workspace {
                if coding.is_none() {
                    match crate::coding::Coding::open(opts, profile, dm, workspace, &channel).await
                    {
                        Ok(c) => coding = Some(c),
                        Err(e) => {
                            crate::stream_agent::status("provider_error");
                            eprintln!("[owner DM · workspace] {e:#}");
                            continue;
                        }
                    }
                }
                let session = coding.as_mut().unwrap();
                let result = session
                    .turn(
                        &message,
                        context,
                        crate::coding::OwnerConversation {
                            channel: &channel,
                            profile,
                            id: dm,
                            workspace,
                            primary,
                            rooms: &opts.live_rooms,
                            schedule: &schedule,
                            state_dir: &opts.profile_dir,
                            progress: &progress,
                        },
                        publication.as_mut(),
                    )
                    .await;
                crate::stream_agent::status(if result.is_ok() {
                    "ready"
                } else {
                    "provider_error"
                });
                let channel = connected(&mut link).await?.channel;
                if let Some(post) = publication {
                    if let Err(e) = result {
                        eprintln!("[owner DM] workspace publication: {e:#}; turn not replayed");
                        coding = None;
                    }
                    if let Err(e) = reply(&channel, root, &post.notice(finnish(&message))).await {
                        eprintln!("[owner DM] public posting status: {e:#}; no retry");
                    }
                    continue;
                }
                match result {
                    Ok(answer) => {
                        if let Err(e) = reply_parts(&channel, root, &answer).await {
                            eprintln!("[owner DM] {e:#}; no retry")
                        }
                    }
                    Err(e) => {
                        eprintln!("[owner DM · workspace] {e:#}; turn not replayed");
                        coding = None
                    }
                }
                continue;
            }
            let decision = match model
                .as_mut()
                .expect("private thread started")
                .decide(input())
                .await
            {
                Ok(value) => value,
                Err(e) => {
                    eprintln!("[owner DM] incomplete Codex turn: {e:#}");
                    model = None;
                    continue;
                }
            };
            let channel = connected(&mut link).await?.channel;
            if let Some(plan) = decision.schedule
                && let Err(e) = schedule.add_at(plan, root).await
            {
                eprintln!("[owner DM] schedule refused: {e:#}");
                let notice = match message.spoken_locale.as_deref() {
                    Some("fi") => "Viestien ajastusta ei voitu vahvistaa.",
                    _ => "I couldn’t confirm the message schedule.",
                };
                if let Err(error) = reply(&channel, root, notice).await {
                    eprintln!("[owner DM] schedule status delivery failed: {error:#}; no retry");
                }
                continue;
            }
            // Only private text is actionable. A model cannot choose the destination.
            if let Some(text) = decision.message {
                match reply_rich(
                    &channel,
                    root,
                    &text,
                    decision.format.as_deref(),
                    decision.image_id,
                )
                .await
                {
                    Ok(()) => eprintln!("[owner DM] private reply accepted"),
                    Err(e) => eprintln!("[owner DM] {e:#}; no retry"),
                }
            }
        }
    }
}

pub(crate) fn finnish(message: &crate::channel::Arrival) -> bool {
    match message.spoken_locale.as_deref() {
        Some("fi") => true,
        Some("en") => false,
        _ => {
            let text = message.body.trim_start().to_lowercase();
            [
                "kirjoit", "lähet", "julkais", "voitko", "voisitko", "onko", "laita", "jaa", "tee ",
            ]
            .iter()
            .any(|prefix| text.starts_with(prefix))
        }
    }
}

async fn dispatch(
    post: crate::owner_post::Request,
    publications: &mut tokio::task::JoinSet<()>,
    channel: &Arc<Channel>,
    rooms: &crate::codex::LiveRooms,
    message: &crate::channel::Arrival,
) {
    let fi = finnish(message);
    let root = message.widget_thread.or(message.thread_root);
    // Do not hold up the private inbox while the public model composes.
    while publications.try_join_next().is_some() {}
    if publications.len() >= 8 {
        let notice = if fi {
            "Julkisten viestien jono on täynnä."
        } else {
            "The public posting queue is full."
        };
        if let Err(e) = reply(channel, root, notice).await {
            eprintln!("[owner DM] queue status delivery: {e:#}; no retry");
        }
        return;
    }
    let rooms = rooms.clone();
    let private = channel.clone();
    publications.spawn(async move { post.publish(&rooms, &private, root, fi).await });
}

pub(crate) async fn reply(channel: &Channel, root: Option<Uuid>, text: &str) -> Result<()> {
    reply_rich(channel, root, text, None, None).await
}
pub(crate) async fn reply_rich(
    channel: &Channel,
    root: Option<Uuid>,
    text: &str,
    format: Option<&str>,
    image: Option<Uuid>,
) -> Result<()> {
    ensure!(
        !text.trim().is_empty() && text.encode_utf16().count() <= 8192,
        "invalid private reply"
    );
    let request = Uuid::new_v4().to_string();
    let mut args = json!({"request_id":request,"body":text});
    if let Some(root) = root {
        args["thread_root"] = json!(root);
    }
    crate::channel::rich_args(&mut args, format, image)?;
    let result = channel.tool("send_owner_dm", args).await?;
    crate::channel::checked_receipt(&result["receipt"], &request)
}

async fn reply_parts(channel: &Channel, root: Option<Uuid>, text: &str) -> Result<()> {
    let mut start = 0;
    let mut count = 0;
    for (pos, c) in text.char_indices() {
        if count + c.len_utf16() > 8192 {
            reply(channel, root, &text[start..pos]).await?;
            start = pos;
            count = 0;
        }
        count += c.len_utf16();
    }
    if !text[start..].trim().is_empty() {
        reply(channel, root, &text[start..]).await?
    }
    Ok(())
}
