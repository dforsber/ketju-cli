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

pub async fn follow(
    channel: Arc<Channel>,
    profile: &Profile,
    opts: &Options,
    primary: &str,
) -> Result<()> {
    let _lock = owner_lock(&opts.profile_dir, profile)?;
    let binding = channel.tool("open_owner_activity", json!({})).await?;
    let dm: Uuid = serde_json::from_value(binding["channel_id"].clone())?;
    ensure!(
        dm != channel.id
            && binding["role"] == "owner"
            && binding["persona_id"] == profile.persona.to_string()
            && binding["owner_id"] == profile.owner.to_string(),
        "unexpected owner DM binding"
    );
    let can_reply = binding["can_reply"] == true;
    eprintln!(
        "[owner DM] listening as @{} ({})",
        profile.handle,
        if can_reply {
            "private replies enabled"
        } else {
            "read only"
        }
    );
    let schedule =
        crate::schedule::Schedule::open(&opts.profile_dir, profile, dm, channel.clone())?;
    let typing = crate::typing::Typing::new(&channel, dm);
    let mut model = None;
    let mut coding = None;
    let mut publications = tokio::task::JoinSet::new();
    let mut seen = VecDeque::new();
    loop {
        for message in channel.next("next_owner_activity", dm).await?.messages {
            if message.sender_id != profile.owner || seen.contains(&message.id) {
                continue;
            }
            if seen.len() == 512 {
                seen.pop_front();
            }
            seen.push_back(message.id);
            eprintln!("[owner DM] received a new message");
            if !can_reply {
                continue;
            }
            if let Some(post) = crate::owner_post::parse(&message.body) {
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
            let destination =
                crate::owner_post::named_destination(&message.body, &opts.live_rooms.names());
            let _writing = typing.start(None);
            let mut context = Vec::new();
            if model.is_none() && (coding.is_none() || destination.is_some()) {
                // Latest-first retained pages do not require the triggering live event
                // to have reached cold storage. Only the live feed starts work.
                let past = channel.retained(dm, None).await;
                let live = channel.context(dm, 0).await;
                let mut ids = std::collections::HashSet::new();
                for rows in [past.map(|page| page.0), live] {
                    match rows {
                        Ok(rows) => {
                            for row in participants_only(rows, profile) {
                                if row["id"] == message.id.to_string() {
                                    break;
                                }
                                if let Some(id) = row["id"].as_str()
                                    && ids.insert(id.to_owned())
                                {
                                    context.push(row)
                                }
                            }
                        }
                        Err(e) => eprintln!("[owner DM] history source unavailable: {e:#}"),
                    }
                }
            } else if destination.is_some() {
                // A workspace turn may have shared a link since this chat thread last ran.
                if let Ok(rows) = channel.context(dm, 0).await {
                    context = participants_only(rows, profile)
                        .into_iter()
                        .filter(|row| row["id"] != message.id.to_string())
                        .collect();
                }
            }
            if model.is_none() && (opts.workspace.is_none() || destination.is_some()) {
                match Codex::start(
                    &opts.codex,
                    &opts.codex_args,
                    &profile.handle,
                    profile.instructions.as_deref(),
                    crate::codex::ReadScope::Owner {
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
            if let Some(room) = destination {
                let mut prompt = input();
                prompt["owner_public_destination"] = json!(room);
                let action = model
                    .as_mut()
                    .expect("private thread started")
                    .publication(prompt, &room)
                    .await;
                match action {
                    Ok(proposal) => {
                        if let Some(text) = proposal.public_post {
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
                        if let Some(missing) = proposal.missing {
                            if let Err(e) =
                                reply(&channel, &missing.question(&room, finnish(&message))).await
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
                        if let Err(e) = reply(&channel, &notice).await {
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
                            eprintln!("[owner DM · workspace] {e:#}");
                            continue;
                        }
                    }
                }
                let session = coding.as_mut().unwrap();
                match session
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
                        },
                    )
                    .await
                {
                    Ok(answer) => {
                        if let Err(e) = reply_parts(&channel, &answer).await {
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
            if let Some(plan) = decision.schedule
                && let Err(e) = schedule.add(plan)
            {
                eprintln!("[owner DM] schedule refused: {e:#}");
                let notice = match message.spoken_locale.as_deref() {
                    Some("fi") => "Viestien ajastusta ei voitu vahvistaa.",
                    _ => "I couldn’t confirm the message schedule.",
                };
                if let Err(error) = reply(&channel, notice).await {
                    eprintln!("[owner DM] schedule status delivery failed: {error:#}; no retry");
                }
                continue;
            }
            // Only private text is actionable. A model cannot choose the destination.
            if let Some(text) = decision.message {
                match reply_rich(
                    &channel,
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
    // Do not hold up the private inbox while the public model composes.
    while publications.try_join_next().is_some() {}
    if publications.len() >= 8 {
        let notice = if fi {
            "Julkisten viestien jono on täynnä."
        } else {
            "The public posting queue is full."
        };
        if let Err(e) = reply(channel, notice).await {
            eprintln!("[owner DM] queue status delivery: {e:#}; no retry");
        }
        return;
    }
    let rooms = rooms.clone();
    let private = channel.clone();
    publications.spawn(async move { post.publish(&rooms, &private, fi).await });
}

pub(crate) async fn reply(channel: &Channel, text: &str) -> Result<()> {
    reply_rich(channel, text, None, None).await
}
pub(crate) async fn reply_rich(
    channel: &Channel,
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
    crate::channel::rich_args(&mut args, format, image)?;
    let result = channel.tool("send_owner_dm", args).await?;
    crate::channel::checked_receipt(&result["receipt"], &request)
}

async fn reply_parts(channel: &Channel, text: &str) -> Result<()> {
    let mut start = 0;
    let mut count = 0;
    for (pos, c) in text.char_indices() {
        if count + c.len_utf16() > 8192 {
            reply(channel, &text[start..pos]).await?;
            start = pos;
            count = 0;
        }
        count += c.len_utf16();
    }
    if !text[start..].trim().is_empty() {
        reply(channel, &text[start..]).await?
    }
    Ok(())
}
