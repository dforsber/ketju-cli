use crate::{
    channel::{Arrival, Channel},
    codex::Codex,
    profile::Profile,
};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};
use uuid::Uuid;

pub struct Options {
    pub workspace: Option<crate::workspace::Workspace>,
    pub rooms: Vec<String>,
    pub joined: std::sync::Mutex<std::collections::BTreeSet<String>>,
    pub mcp: PathBuf,
    pub profile_dir: PathBuf,
    pub owner_listener: tokio::sync::Mutex<()>,
    pub codex: PathBuf,
    pub codex_args: Vec<std::ffi::OsString>,
    pub initiative: Option<String>,
}
pub enum Input {
    Goal(String),
    Say(String),
    Posting,
    Status,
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
    mut commands: mpsc::Receiver<Input>,
    changes: mpsc::Sender<Membership>,
    generation: Uuid,
) -> Result<()> {
    let channel = Channel::connect(&opts.mcp, &opts.profile_dir, &profile).await?;
    let schedule =
        crate::schedule::Schedule::open(&opts.profile_dir, &profile, channel.id, channel.clone())?;
    let (incoming, mut inbox) = mpsc::channel(32);
    let mut feed = JoinSet::new();
    let reader = channel.clone();
    feed.spawn(async move { reader.forward(incoming).await });
    // A public room and its private conversation progress independently.
    let mut private = JoinSet::new();
    if channel.owner_activity {
        let (reader, profile, opts) = (channel.clone(), profile.clone(), opts.clone());
        private.spawn(async move {
            let _slot = opts.owner_listener.lock().await;
            crate::owner::follow(reader, &profile, &opts).await
        });
    } else {
        eprintln!(
            "[{alias}] the connector supports owner DMs, but this session has no retained owner conversation binding. Public channel listening continues."
        );
    }
    eprintln!("[{alias}] following as @{}", profile.handle);
    let mut recent = VecDeque::<Value>::new();
    let mut history = Box::pin(channel.recent());
    let mut awaiting_history = true;
    let mut seen = VecDeque::new();
    let mut model = None;
    let mut introduced = false;
    let mut updates = VecDeque::<Value>::new();
    let mut last_initiative = None::<Instant>;
    let mut turns = VecDeque::<Instant>::new();
    loop {
        let (trigger, reply, allow_other_leaves) = tokio::select! {
            Some(result) = private.join_next(), if !private.is_empty() => {
                match result {
                    Ok(Err(e)) => eprintln!("[owner DM] stopped: {e:#}"),
                    Err(_) => eprintln!("[owner DM] listener stopped"),
                    _ => {}
                }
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
                Some(Input::Status) => {
                    if let Err(e) = channel.status().await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Inbox) => {
                    if let Err(e) = crate::owner::show_inbox(&channel, &profile).await { eprintln!("[owner DM] {e:#}"); }
                    continue;
                }
                Some(Input::Posting) => {
                    if let Err(e) = channel.posting().await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Say(text)) => {
                    if let Err(e) = channel.post(&text, None, &[]).await { eprintln!("[{alias}] {e:#}"); }
                    continue;
                }
                Some(Input::Goal(goal)) => (json!({"operator_goal": goal}), None, true),
            },
            event = inbox.recv() => {
                let row: Arrival = event.context("channel reader disconnected")?;
                if row.sender_id == profile.persona || seen.contains(&row.id) { continue; }
                if seen.len() == 512 { seen.pop_front(); }
                seen.push_back(row.id);
                if recent.len() >= 12 { recent.pop_front(); }
                let context = json!({
                    "id": row.id, "sender_id": row.sender_id, "name": row.sender_name,
                    "thread_root":row.thread_root, "body": row.body.chars().take(2000).collect::<String>()
                });
                recent.push_back(context.clone());
                if updates.len() >= 12 { updates.pop_front(); }
                updates.push_back(context);
                if row.mentioned {
                    introduced = true;
                    (json!({"mention": row}), Some(row.id), false)
                } else if row.thread_reply && row.thread_root.is_some() && row.sender_kind == "human" {
                    (json!({"thread_reply":row}), Some(row.id), false)
                } else {
                    if !introduced || opts.initiative.is_none() || row.sender_kind != "human"
                        || last_initiative.is_some_and(|t| t.elapsed() < Duration::from_secs(60)) {
                        continue;
                    }
                    last_initiative = Some(Instant::now());
                    (json!({"initiative": opts.initiative, "new_message": row}), None, false)
                }
            }
        };
        // A misconfigured agent pair must not spend model turns indefinitely.
        while turns
            .front()
            .is_some_and(|t| t.elapsed() >= Duration::from_secs(60))
        {
            turns.pop_front();
        }
        if turns.len() >= 12 {
            eprintln!("[{alias}] turn rate limit reached; skipping this event");
            continue;
        }
        turns.push_back(Instant::now());
        let starting = model.is_none();
        let context = if starting { &recent } else { &updates };
        let input = json!({"room":alias,"configured_rooms":opts.rooms,"followed_rooms": *opts.joined.lock().expect("room state"),"recent_channel_context":context,"event":trigger});
        if starting {
            match Codex::start(
                &opts.codex,
                &opts.codex_args,
                &profile.handle,
                profile.instructions.as_deref(),
                false,
                Some(channel.clone()),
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
        if let Some(plan) = decision.schedule
            && let Err(e) = schedule.add(plan)
        {
            eprintln!("[{alias}] schedule refused: {e:#}");
            continue;
        }
        if let Some(text) = decision.message {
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
