use crate::{channel::Channel, codex::Codex, profile::Profile};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{collections::VecDeque, path::PathBuf, sync::Arc};
use tokio::{sync::mpsc, task::JoinSet};
use uuid::Uuid;

pub struct Options {
    pub stream: Option<crate::stream_agent::Kind>,
    pub quiet_progress: bool,
    pub workspace: Option<crate::workspace::Workspace>,
    pub rooms: Vec<String>,
    pub joined: std::sync::Mutex<std::collections::BTreeSet<String>>,
    pub live_rooms: crate::codex::LiveRooms,
    pub mcp: PathBuf,
    pub profile_dir: PathBuf,
    pub codex: PathBuf,
    pub codex_args: Vec<std::ffi::OsString>,
    pub initiative: Option<String>,
}
pub enum Input {
    Goal(String),
    Say(String),
    Posting,
    Status,
    ReadStatus,
    Inbox,
}
pub struct Membership {
    pub source: String,
    pub generation: Uuid,
    pub room: String,
    pub join: bool,
}

pub async fn follow(
    alias: String,
    profile: Profile,
    opts: Arc<Options>,
    owner: crate::owner::Shared,
    mut commands: mpsc::Receiver<Input>,
    changes: mpsc::Sender<Membership>,
    generation: Uuid,
) -> Result<()> {
    let mut seen = VecDeque::new();
    let mut ceiling = std::time::Duration::from_secs(2);
    loop {
        let started = tokio::time::Instant::now();
        let result = attached(
            alias.clone(),
            profile.clone(),
            opts.clone(),
            owner.clone(),
            &mut commands,
            &mut seen,
            (changes.clone(), generation),
        )
        .await;
        opts.live_rooms.remove(&alias);
        crate::stream_agent::status("disconnected");
        let Err(error) = result else { return Ok(()) };
        if !crate::channel::transient_reader(&error) {
            return Err(error);
        }
        // Only a failed reader is reopened. A completed command or send is never
        // queued by this supervisor. Leaving the room cancels the entire task.
        if started.elapsed() >= std::time::Duration::from_secs(60) {
            ceiling = std::time::Duration::from_secs(2);
        }
        let half = ceiling.as_millis() as u64 / 2;
        let jitter = Uuid::new_v4().as_u128() % u128::from(half);
        let delay = std::time::Duration::from_millis(half + jitter as u64);
        eprintln!(
            "[{alias}] reader disconnected ({error:#}); reconnecting in {:.1}s",
            delay.as_secs_f32()
        );
        let next = tokio::time::sleep(delay);
        tokio::pin!(next);
        loop {
            tokio::select! {
                _ = &mut next => break,
                input = commands.recv() => {
                    if input.is_none() { return Ok(()); }
                    eprintln!("[{alias}] reconnecting; command was not run");
                }
            }
        }
        ceiling = (ceiling * 2).min(std::time::Duration::from_secs(30));
    }
}

async fn attached(
    alias: String,
    profile: Profile,
    opts: Arc<Options>,
    owner: crate::owner::Shared,
    commands: &mut mpsc::Receiver<Input>,
    seen: &mut VecDeque<Uuid>,
    (changes, generation): (mpsc::Sender<Membership>, Uuid),
) -> Result<()> {
    let channel = Channel::connect(&opts.mcp, &opts.profile_dir, &profile).await?;
    opts.live_rooms.register(&alias, &channel);
    let schedule = crate::schedule::Schedule::open(
        &opts.profile_dir,
        &profile,
        channel.id,
        crate::schedule::Target::Public(channel.clone()),
    )
    .await?;
    let inbox = Arc::new(crate::inbox::Inbox::default());
    let incoming = inbox.clone();
    let mut feed = JoinSet::new();
    let reader = channel.clone();
    feed.spawn(async move {
        reader
            .forward("next_channel_activity", reader.id, incoming)
            .await
    });
    // A public room and its private conversation progress independently.
    let mut private = JoinSet::new();
    if channel.owner_activity {
        let (reader, profile, opts, primary) = (
            channel.clone(),
            profile.clone(),
            opts.clone(),
            alias.clone(),
        );
        private.spawn(async move {
            let mut worker = owner.lock().await;
            if let Err(e) =
                crate::owner::follow(reader.clone(), &profile, &opts, &primary, &mut worker).await
            {
                if crate::channel::transient_reader(&e) {
                    return Err(e);
                }
                eprintln!("[owner DM] stopped: {e:#}");
                if let Err(status) = reader.read_status().await {
                    eprintln!("[{primary}] could not read session status: {status:#}");
                }
            }
            Ok(())
        });
    } else {
        eprintln!(
            "[{alias}] the connector supports owner DMs, but this session has no retained owner conversation binding. Public channel listening continues."
        );
    }
    eprintln!("[{alias}] following as @{}", profile.handle);
    let mut recent = VecDeque::<Value>::new();
    let mut history = Box::pin(channel.recent());
    let mut awaiting_history = opts.stream.is_none();
    let typing = crate::typing::Typing::new(&channel, channel.id);
    let mut model = None;
    let mut updates = VecDeque::<Value>::new();
    loop {
        let (trigger, reply, candidates, allow_other_leaves, widget_thread) = tokio::select! {
            Some(result) = private.join_next(), if !private.is_empty() => {
                result.context("owner DM listener failed")??;
                continue;
            }
            failure = feed.join_next() => {
                let reader = failure.context("reader ended")?.context("reader task failed")?;
                reader?;
                bail!("reader ended")
            }
            page = &mut history, if awaiting_history => {
                awaiting_history = false;
                if let Ok(rows) = page {
                    for row in rows.into_iter().rev() {
                        if recent.len() >= 12 { break; }
                        if !recent.iter().any(|known| known["id"] == row["id"]) {
                            if model.is_some() {
                                if updates.len() >= 12 { updates.pop_back(); }
                                updates.push_front(row.clone());
                            }
                            recent.push_front(row);
                        }
                    }
                }
                continue;
            }
            cmd = commands.recv() => match cmd {
                None => return Ok(()),
                Some(Input::ReadStatus) => {
                    if let Err(e) = channel.read_status().await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Status) => {
                    if let Err(e) = channel.status(&alias).await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Inbox) => {
                    if let Err(e) = crate::owner::show_inbox(&channel, &profile).await { eprintln!("[owner DM] {e:#}"); }
                    continue;
                }
                Some(Input::Posting) => {
                    if let Err(e) = channel.posting(&alias).await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Say(text)) => {
                    if let Err(e) = channel.post(&text, None, &[]).await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Goal(goal)) => (json!({"operator_goal": goal}), None, Vec::new(), true, None),
            },
            batch = inbox.receive(channel.replies_only()) => {
                let batch = batch?;
                if opts.stream.is_some() {continue;}
                let mut rows = Vec::new();
                let mut membership = Vec::new();
                for item in batch {
                    match item {
                        crate::channel::RoomActivity::Message(row) => rows.push(row),
                        crate::channel::RoomActivity::Membership(change) => membership.push(change),
                    }
                }
                rows.retain(|row| {
                    if row.sender_id == profile.persona || seen.contains(&row.id) { return false; }
                    if seen.len() == 512 { seen.pop_front(); }
                    seen.push_back(row.id);
                    true
                });
                if rows.is_empty() && membership.is_empty() { continue; }
                for row in &rows {
                    if recent.len() >= 12 { recent.pop_front(); }
                    recent.push_back(json!({"id":row.id,"sender_id":row.sender_id,"thread_root":row.thread_root,
                        "body":row.body.chars().take(2000).collect::<String>()}));
                }
                if channel.replies_only() && !rows.iter().any(|r| r.mentioned || r.thread_reply || r.widget_thread.is_some()) {
                    continue;
                }
                let ids = rows.iter().flat_map(|r| [Some(r.id),r.thread_root].into_iter().flatten()).collect();
                let (mut event, parent) = match rows.as_slice() {
                    [] => (json!({}), None),
                    [one] if one.mentioned => (json!({"mention":one}), Some(one.id)),
                    [one] if one.thread_reply && one.sender_kind == "human" =>
                        (json!({"thread_reply":one}), Some(one.id)),
                    [one] => (json!({"channel_message":one}), Some(one.id)),
                    _ => (json!({"channel_messages":rows}), None),
                };
                if !membership.is_empty() {
                    event["channel_membership"] = json!(membership);
                }
                // Bursts of replies to the same thread still have a clear destination.
                let parent = parent.or_else(|| {
                    let root = rows.first()?.thread_root?;
                    rows.iter().all(|row| row.thread_root == Some(root)).then(|| rows[0].id)
                });
                let widget_thread = rows.first().and_then(|row| row.widget_thread);
                (event, parent, ids, false, widget_thread)
            }
        };
        // An unattended private coding process must never consume public input.
        if opts.stream.is_some() {
            continue;
        }
        let addressed = trigger
            .get("mention")
            .or_else(|| trigger.get("thread_reply"));
        let _writing = (channel.can_post()
            && (widget_thread.is_some()
                || addressed.is_some()
                || trigger.get("operator_goal").is_some()))
        .then(|| {
            typing.start(widget_thread.or_else(|| {
                addressed
                    .and_then(|m| m["thread_root"].as_str())
                    .and_then(|id| Uuid::parse_str(id).ok())
            }))
        });
        let starting = model.is_none();
        let context = if starting { &recent } else { &updates };
        let input = json!({"room":alias,"public_posting_last_observed":channel.can_post(),"text_replies_only":channel.replies_only(),"initiative_goal":opts.initiative,"configured_rooms":opts.rooms,"followed_rooms": *opts.joined.lock().expect("room state"),"recent_channel_context":context,"event":trigger});
        if starting {
            match Codex::start(
                &opts.codex,
                &opts.codex_args,
                &profile.handle,
                profile.instructions.as_deref(),
                crate::codex::ReadScope::Room(channel.clone()),
            )
            .await
            {
                Ok(thread) => model = Some(thread),
                Err(e) => {
                    eprintln!("[{alias}] Codex unavailable: {e:#}");
                    continue;
                }
            }
        }
        let decision = match model
            .as_mut()
            .expect("started room thread")
            .decide(input)
            .await
        {
            Ok(decision) => decision,
            Err(e) => {
                eprintln!("[{alias}] incomplete Codex turn: {e:#}");
                model = None;
                continue;
            }
        };
        updates.clear();
        let contains_thread = trigger["channel_messages"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|r| r["thread_root"].is_string()));
        let reply = match decision.reply_to {
            _ if widget_thread.is_some() => widget_thread,
            Some(crate::codex::ReplyTarget::Channel) if channel.replies_only() => reply,
            Some(crate::codex::ReplyTarget::Channel) => None,
            Some(crate::codex::ReplyTarget::Message(target))
                if candidates.contains(&target) || trigger.get("operator_goal").is_some() =>
            {
                Some(target)
            }
            Some(_) => {
                eprintln!("[{alias}] reply target outside the current event");
                continue;
            }
            None if contains_thread
                && reply.is_none()
                && (decision.message.is_some() || decision.schedule.is_some()) =>
            {
                eprintln!("[{alias}] multiple reply destinations; channel post withheld");
                continue;
            }
            None => reply,
        };
        if channel.replies_only() && reply.is_none() {
            continue;
        }
        let threaded = decision.schedule.as_ref().is_some_and(|p| p.threaded());
        if !channel.replies_only()
            && let Some(plan) = decision.schedule
            && let Err(e) = schedule.add_at(plan, reply).await
        {
            eprintln!("[{alias}] schedule refused: {e:#}");
            continue;
        }
        if let Some(text) = decision.message
            && !threaded
        {
            match channel
                .post_rich(
                    &text,
                    reply,
                    &decision.mention_ids,
                    decision.format.as_deref(),
                    decision.image_id,
                )
                .await
            {
                Ok(()) => eprintln!("[{alias}] message accepted"),
                Err(e) => eprintln!("[{alias}] {e:#}; no retry"),
            }
        }
        if channel.replies_only() {
            continue;
        }
        for (join, rooms) in [(true, decision.join), (false, decision.leave)] {
            for room in rooms {
                if !opts.rooms.contains(&room) || (!join && room != alias && !allow_other_leaves) {
                    continue;
                }
                changes
                    .send(Membership {
                        source: alias.clone(),
                        generation,
                        room,
                        join,
                    })
                    .await
                    .context("session ended")?;
            }
        }
    }
}
