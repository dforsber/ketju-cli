//! Per-conversation outbox. The worker sleeps until the earliest due entry
//! or a queue change. Removing a message durably before sending prevents replay.
use crate::{channel::Channel, owner, profile::Profile};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, Notify},
    task::JoinHandle,
};
use uuid::Uuid;

#[derive(Clone, Deserialize, Serialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub delay_seconds: u64,
    pub interval_seconds: u64,
    pub messages: VecDeque<ScheduledPost>,
}
#[derive(Clone, Deserialize, Serialize, Debug)]
#[serde(untagged, deny_unknown_fields)]
pub enum ScheduledPost {
    Text(String),
    Thread { body: String, replies: Vec<String> },
}
impl ScheduledPost {
    fn parts(&self) -> (&str, &[String]) {
        match self {
            Self::Text(body) => (body, &[]),
            Self::Thread { body, replies } => (body, replies),
        }
    }
}

pub const SCHEDULING_GUIDANCE: &str = "When asked to use several or many messages, choose a short series and a natural interval yourself if the owner gives no numbers. For a request to talk for a duration, continue the current topic as spoken segments covering approximately that duration. For five minutes, for example, use ten roughly thirty-second segments, about 55–70 words each, starting now at thirty-second intervals. Adjust for the requested topic, language, length and pace. Each entry is one complete message. Put the actual content in the entries; a single acknowledgement or one combined text does not fulfill the request. Default brevity applies to ordinary replies.";

const MAX_MESSAGES: usize = 32;
const MAX_DELAY: u64 = 30 * 86400;
const MAX_INTERVAL: u64 = 86400;

impl Plan {
    pub fn threaded(&self) -> bool {
        self.messages
            .iter()
            .any(|post| matches!(post, ScheduledPost::Thread { .. }))
    }
    fn deliveries(&self) -> usize {
        self.messages.iter().map(|m| 1 + m.parts().1.len()).sum()
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.messages.is_empty(),
            "schedule is empty; provide the text of each message"
        );
        ensure!(
            self.deliveries() <= MAX_MESSAGES,
            "schedule contains {} messages; the limit is {MAX_MESSAGES}",
            self.deliveries()
        );
        ensure!(
            self.delay_seconds <= MAX_DELAY
                && self.interval_seconds <= MAX_INTERVAL
                && (self.messages.len() == 1 || self.interval_seconds >= 1),
            "invalid schedule interval or delay"
        );
        ensure!(
            self.messages.iter().all(|post| {
                let (body, replies) = post.parts();
                (!matches!(post, ScheduledPost::Thread { .. }) || !replies.is_empty())
                    && std::iter::once(body)
                        .chain(replies.iter().map(String::as_str))
                        .all(|text| !text.trim().is_empty() && text.encode_utf16().count() <= 8192)
            }),
            "invalid scheduled message"
        );
        Ok(())
    }
    fn check_destination(&self, public: bool) -> Result<()> {
        self.validate()?;
        ensure!(
            public || !self.threaded(),
            "thread schedules require a public room"
        );
        Ok(())
    }
    pub fn schema(public: bool) -> Value {
        let text = json!({"type":"string","minLength":1,"maxLength":8192});
        let item = if public {
            json!({"anyOf":[text, {"type":"object", "properties":{"body":text,"replies":{"type":"array","minItems":1,"maxItems":31,"items":text}}, "required":["body","replies"], "additionalProperties":false}]})
        } else {
            text
        };
        json!({
            "type": "object",
            "properties": {
                "delay_seconds": {"type":"integer", "minimum":0, "maximum":MAX_DELAY},
                "interval_seconds": {"type":"integer", "minimum":0, "maximum":MAX_INTERVAL},
                "messages": {
                    "type":"array", "minItems":1, "maxItems":MAX_MESSAGES,
                    "description":"One fully written text per delivery, in sending order.",
                    "items":item
                }
            },
            "required":["delay_seconds","interval_seconds","messages"],
            "additionalProperties":false
        })
    }
}
#[derive(Clone, Deserialize, Serialize)]
struct Series {
    id: Uuid,
    due_ms: u64,
    #[serde(default)]
    attempts: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply_to: Option<Uuid>,
    plan: Plan,
}
#[derive(Clone, Default)]
struct Queue {
    series: Vec<Series>,
    // Reserve the claimed message and its children
    // until the receipt resolves, so a concurrent add cannot displace them.
    reserved: usize,
}
impl Queue {
    fn available(&self) -> usize {
        64usize.saturating_sub(
            self.reserved
                + self
                    .series
                    .iter()
                    .map(|s| s.plan.deliveries())
                    .sum::<usize>(),
        )
    }
}
struct State {
    path: PathBuf,
    queue: Arc<Mutex<Queue>>,
    changed: Notify,
}
pub struct Schedule {
    state: Arc<State>,
    worker: JoinHandle<()>,
    public: bool,
}
impl Drop for Schedule {
    fn drop(&mut self) {
        self.worker.abort()
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub enum Target {
    Public(Arc<Channel>),
    Private(owner::Link),
}
impl State {
    async fn change<T: Send + 'static>(
        &self,
        edit: impl FnOnce(&mut Queue) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut state = self.queue.clone().lock_owned().await;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let mut updated = state.clone();
            let result = edit(&mut updated)?;
            let dir = path.parent().context("missing queue directory")?;
            let mut file = tempfile::NamedTempFile::new_in(dir)?;
            serde_json::to_writer(&mut file, &updated.series)?;
            file.flush()?;
            file.as_file().sync_all()?;
            file.persist(&path)?;
            fs::File::open(dir)?.sync_all()?;
            *state = updated;
            Ok(result)
        })
        .await?
    }
}
impl Schedule {
    pub async fn open(
        dir: &Path,
        p: &Profile,
        target: Uuid,
        mut destination: Target,
    ) -> Result<Self> {
        let path = dir.join("ketju").join(format!(
            "{}-{}-{}-{}-{target}.schedule",
            p.owner, p.tenant, p.catalog, p.persona
        ));
        let source = path.clone();
        let series: Vec<Series> = tokio::task::spawn_blocking(move || -> Result<_> {
            Ok(match fs::read(source) {
                Ok(bytes) => serde_json::from_slice(&bytes)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![],
                Err(e) => return Err(e.into()),
            })
        })
        .await??;
        ensure!(
            series.iter().map(|s| s.plan.deliveries()).sum::<usize>() <= 64,
            "invalid persisted queue"
        );
        let public = matches!(destination, Target::Public(_));
        for s in &series {
            s.plan.check_destination(public)?
        }
        let state = Arc::new(State {
            path,
            queue: Arc::new(Mutex::new(Queue {
                series,
                reserved: 0,
            })),
            changed: Notify::new(),
        });
        let queue = state.clone();
        let worker = tokio::spawn(async move {
            loop {
                let earliest = queue
                    .queue
                    .lock()
                    .await
                    .series
                    .iter()
                    .min_by_key(|s| s.due_ms)
                    .map(|s| (s.id, s.due_ms));
                let Some((id, due)) = earliest else {
                    queue.changed.notified().await;
                    continue;
                };
                let remaining = due.saturating_sub(now());
                if remaining > 0 {
                    tokio::select! { _=tokio::time::sleep(Duration::from_millis(remaining))=>{}, _=queue.changed.notified()=>{} }
                    continue;
                }
                let channel = match &mut destination {
                    Target::Public(ch) => ch.clone(),
                    Target::Private(link) => match owner::connected(link).await {
                        Ok(session) => session.channel,
                        Err(_) => return,
                    },
                };
                let message = queue
                    .change(move |state| {
                        let series = &mut state.series;
                        let index = series
                            .iter()
                            .position(|s| s.id == id)
                            .context("schedule disappeared")?;
                        let group = &mut series[index];
                        let original = group.clone();
                        group.attempts = 0;
                        let post = group.plan.messages.pop_front().context("schedule empty")?;
                        if group.plan.messages.is_empty() {
                            series.remove(index);
                        } else {
                            group.due_ms = now() + group.plan.interval_seconds * 1000
                        }
                        state.reserved = 1 + post.parts().1.len();
                        Ok((post, original))
                    })
                    .await;
                let (post, mut original) = match message {
                    Ok(text) => text,
                    Err(e) => {
                        eprintln!("Scheduled delivery paused: {e:#}");
                        return;
                    }
                };
                let (body, replies) = post.parts();
                let result = if public {
                    channel
                        .scheduled_post(body, original.reply_to, !replies.is_empty())
                        .await
                } else {
                    owner::reply(&channel, original.reply_to, body)
                        .await
                        .map(|_| None)
                };
                let root = match result {
                    Err(e) if e.is::<crate::channel::NotSubmitted>() => {
                        // This request never entered the write path. Restore the entire
                        // group atomically so subsequent entries cannot overtake it.
                        original.attempts = original.attempts.saturating_add(1);
                        let floor = 1000u64 << original.attempts.min(5);
                        original.due_ms =
                            now() + floor + (Uuid::new_v4().as_u128() % u128::from(floor)) as u64;
                        if let Err(error) = queue
                            .change(move |state| {
                                state.reserved = 0;
                                state.series.retain(|s| s.id != id);
                                state.series.push(original);
                                Ok(())
                            })
                            .await
                        {
                            eprintln!("Could not restore unsent schedule {id}: {error:#}");
                            return;
                        }
                        eprintln!("Scheduled send {id} deferred: {e:#}");
                        continue;
                    }
                    Err(e) => {
                        queue.queue.lock().await.reserved = 0;
                        eprintln!("Scheduled send {id}: {e:#}; no retry");
                        continue;
                    }
                    Ok(root) => root,
                };
                if let Some(root) = root
                    && !replies.is_empty()
                {
                    let replies = replies.to_vec();
                    // Persist dependent replies before attempting the first one.
                    // A restart can resume only unsent children of this exact parent.
                    if let Err(e) = queue
                        .change(move |state| {
                            state.reserved = 0;
                            let series = &mut state.series;
                            let due_ms = now();
                            for reply in replies {
                                series.push(Series {
                                    id: Uuid::new_v4(),
                                    due_ms,
                                    attempts: 0,
                                    reply_to: Some(root),
                                    plan: Plan {
                                        delay_seconds: 0,
                                        interval_seconds: 0,
                                        messages: VecDeque::from([ScheduledPost::Text(
                                            reply.clone(),
                                        )]),
                                    },
                                });
                            }
                            Ok(())
                        })
                        .await
                    {
                        eprintln!(
                            "Could not persist thread replies for {id}: {e:#}; delivery paused"
                        );
                        return;
                    }
                } else {
                    queue.queue.lock().await.reserved = 0;
                }
            }
        });
        Ok(Self {
            state,
            worker,
            public,
        })
    }
    pub async fn add_at(&self, plan: Plan, reply_to: Option<Uuid>) -> Result<Uuid> {
        plan.check_destination(self.public)?;
        ensure!(!self.worker.is_finished(), "scheduled delivery stopped");
        let id = Uuid::new_v4();
        self.state
            .change(move |state| {
                ensure!(
                    plan.deliveries() <= state.available(),
                    "conversation schedule is full"
                );
                state.series.push(Series {
                    id,
                    reply_to,
                    attempts: 0,
                    due_ms: now() + plan.delay_seconds * 1000,
                    plan,
                });
                Ok(())
            })
            .await?;
        self.state.changed.notify_one();
        Ok(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_queue_is_readable_and_private_schedules_cannot_gain_public_threads() {
        let series: Series = serde_json::from_value(json!({"id":Uuid::new_v4(),"due_ms":12,
          "plan":{"delay_seconds":0,"interval_seconds":120,"messages":["first","second"]}}))
        .unwrap();
        assert!(series.reply_to.is_none());
        assert!(series.plan.check_destination(false).is_ok());
        let plan: Plan = serde_json::from_value(json!({"delay_seconds":0,"interval_seconds":120,
            "messages":[{"body":"public","replies":["detail"]}]}))
        .unwrap();
        assert!(plan.check_destination(false).is_err());
        assert!(plan.check_destination(true).is_ok());
    }
    #[test]
    fn in_flight_dependents_keep_their_reserved_queue_capacity() {
        let queue = Queue {
            series: vec![
                serde_json::from_value(json!({"id":Uuid::new_v4(),"due_ms":0,
                "plan":{"delay_seconds":0,"interval_seconds":1,"messages":vec!["new";32]}}))
                .unwrap(),
            ],
            reserved: 31,
        };
        assert_eq!(queue.available(), 1);
    }
    #[test]
    fn counts_all_deliveries_and_validates_each_reply_before_sending() {
        let plan = |replies: Vec<&str>| {
            serde_json::from_value::<Plan>(json!({"delay_seconds":0,"interval_seconds":120,
            "messages":[{"body":"root","replies":replies}]}))
            .unwrap()
        };
        assert!(plan(vec!["detail"; 31]).validate().is_ok());
        assert!(plan(vec!["detail"; 32]).validate().is_err());
        assert!(plan(vec![]).validate().is_err());
        assert!(plan(vec!["ok", "  "]).validate().is_err());
        assert!(plan(vec![&"x".repeat(8193)]).validate().is_err());
    }
}
