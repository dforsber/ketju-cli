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
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Notify, task::JoinHandle};
use uuid::Uuid;

#[derive(Clone, Deserialize, Serialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub delay_seconds: u64,
    pub interval_seconds: u64,
    pub messages: VecDeque<String>,
}
impl Plan {
    fn validate(&self) -> Result<()> {
        ensure!(
            !self.messages.is_empty() && self.messages.len() <= 32,
            "schedule requires 1–32 messages"
        );
        ensure!(
            self.delay_seconds <= 30 * 86400
                && self.interval_seconds <= 86400
                && (self.messages.len() == 1 || self.interval_seconds >= 1),
            "invalid schedule interval or delay"
        );
        ensure!(
            self.messages
                .iter()
                .all(|s| !s.trim().is_empty() && s.encode_utf16().count() <= 8192),
            "invalid scheduled message"
        );
        Ok(())
    }
    pub fn schema() -> Value {
        json!({"type":"object","properties":{"delay_seconds":{"type":"integer"},"interval_seconds":{"type":"integer"},"messages":{"type":"array","items":{"type":"string"}}},"required":["delay_seconds","interval_seconds","messages"],"additionalProperties":false})
    }
}
#[derive(Clone, Deserialize, Serialize)]
struct Series {
    id: Uuid,
    due_ms: u64,
    plan: Plan,
}
struct State {
    path: PathBuf,
    series: Mutex<Vec<Series>>,
    changed: Notify,
}
pub struct Schedule {
    state: Arc<State>,
    worker: JoinHandle<()>,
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
impl State {
    fn change<T>(&self, edit: impl FnOnce(&mut Vec<Series>) -> Result<T>) -> Result<T> {
        let mut state = self.series.lock().unwrap();
        let mut updated = state.clone();
        let result = edit(&mut updated)?;
        let dir = self.path.parent().context("missing queue directory")?;
        let mut file = tempfile::NamedTempFile::new_in(dir)?;
        serde_json::to_writer(&mut file, &updated)?;
        file.flush()?;
        file.as_file().sync_all()?;
        file.persist(&self.path)?;
        fs::File::open(dir)?.sync_all()?;
        *state = updated;
        Ok(result)
    }
}
impl Schedule {
    pub fn open(dir: &Path, p: &Profile, target: Uuid, channel: Arc<Channel>) -> Result<Self> {
        let path = dir.join("ketju").join(format!(
            "{}-{}-{}-{}-{target}.schedule",
            p.owner, p.tenant, p.catalog, p.persona
        ));
        let series: Vec<Series> = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(e.into()),
        };
        ensure!(
            series.iter().map(|s| s.plan.messages.len()).sum::<usize>() <= 64,
            "invalid persisted queue"
        );
        for s in &series {
            s.plan.validate()?
        }
        let state = Arc::new(State {
            path,
            series: Mutex::new(series),
            changed: Notify::new(),
        });
        let queue = state.clone();
        let worker = tokio::spawn(async move {
            loop {
                let earliest = queue
                    .series
                    .lock()
                    .unwrap()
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
                let message = queue.change(|series| {
                    let index = series
                        .iter()
                        .position(|s| s.id == id)
                        .context("schedule disappeared")?;
                    let group = &mut series[index];
                    let text = group.plan.messages.pop_front().context("schedule empty")?;
                    if group.plan.messages.is_empty() {
                        series.remove(index);
                    } else {
                        group.due_ms = now() + group.plan.interval_seconds * 1000
                    }
                    Ok(text)
                });
                let message = match message {
                    Ok(text) => text,
                    Err(e) => {
                        eprintln!("Scheduled delivery paused: {e:#}");
                        return;
                    }
                };
                let result = if target == channel.id {
                    channel.post(&message, None, &[]).await
                } else {
                    owner::reply(&channel, &message).await
                };
                if let Err(e) = result {
                    eprintln!("Scheduled send {id}: {e:#}; no retry")
                }
            }
        });
        Ok(Self { state, worker })
    }
    pub fn add(&self, plan: Plan) -> Result<Uuid> {
        plan.validate()?;
        ensure!(!self.worker.is_finished(), "scheduled delivery stopped");
        let id = Uuid::new_v4();
        self.state.change(|series| {
            ensure!(
                series.iter().map(|s| s.plan.messages.len()).sum::<usize>() + plan.messages.len()
                    <= 64,
                "conversation schedule is full"
            );
            series.push(Series {
                id,
                due_ms: now() + plan.delay_seconds * 1000,
                plan,
            });
            Ok(())
        })?;
        self.state.changed.notify_one();
        Ok(id)
    }
}
