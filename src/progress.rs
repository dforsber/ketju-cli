//! At most two short, private status messages on a long owner task. The stream
//! supplies operational events, never command arguments or reasoning text.
use crate::{channel::Channel, owner::reply};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep_until},
};

pub fn phase(item: &serde_json::Value) -> Option<&'static str> {
    Some(match item["type"].as_str()? {
        "commandExecution" => "command",
        "fileChange" => "files",
        "webSearch" => "search",
        "mcpToolCall" => "tool",
        "dynamicToolCall" => match item["tool"].as_str() {
            Some("read_channel_context" | "read_owner_history") => "history",
            Some("post_to_channel") => "publish",
            _ => "tool",
        },
        _ => return None,
    })
}

fn label(phase: &str, fi: bool) -> &'static str {
    match (phase, fi) {
        ("command", true) => "Suoritan komentoa.",
        ("command", false) => "Running a command.",
        ("files", true) => "Muokkaan tiedostoja.",
        ("files", false) => "Editing files.",
        ("history", true) => "Luen keskusteluhistoriaa.",
        ("history", false) => "Reading conversation history.",
        ("search", true) => "Haen julkisia lähteitä.",
        ("search", false) => "Looking up public sources.",
        ("publish", true) => "Lähetän kanavaviestiä.",
        ("publish", false) => "Submitting the channel post.",
        ("draft", true) => "Valmistelen kanavaviestiä.",
        ("draft", false) => "Preparing the channel post.",
        ("reply", true) => "Valmistelen vastausta.",
        ("reply", false) => "Preparing a reply.",
        (_, true) => "Käytän työkalua.",
        (_, false) => "Using a tool.",
    }
}

pub struct Progress {
    phase: watch::Sender<Option<(u32, &'static str)>>,
    worker: Option<JoinHandle<()>>,
}
impl Progress {
    pub fn new(channel: &Arc<Channel>, root: Option<uuid::Uuid>, enabled: bool, fi: bool) -> Self {
        let (phase, mut changes) = watch::channel(None::<(u32, &'static str)>);
        let channel = channel.clone();
        let worker = enabled.then(|| {
            tokio::spawn(async move {
                let mut last = None;
                let mut due = Instant::now() + Duration::from_secs(12);
                for _ in 0..2 {
                    sleep_until(due).await;
                    loop {
                        let current = *changes.borrow_and_update();
                        if let Some((step, phase)) = current
                            && Some(phase) != last
                        {
                            let intro = if fi { "Vaihe" } else { "Step" };
                            if reply(
                                &channel,
                                root,
                                &format!("{intro} {step} · {}", label(phase, fi)),
                            )
                            .await
                            .is_err()
                            {
                                return;
                            }
                            last = Some(phase);
                            break;
                        }
                        if changes.changed().await.is_err() {
                            return;
                        }
                    }
                    due = Instant::now() + Duration::from_secs(45);
                }
            })
        });
        Self { phase, worker }
    }
    pub fn finished(&self, phase: &'static str) {
        self.phase.send_if_modified(|active| {
            if let Some((step, current)) = active
                && *current == phase
            {
                *active = Some((*step, "reply"));
                true
            } else {
                false
            }
        });
    }

    pub fn record(&self, phase: &'static str) {
        if self.worker.is_some() {
            self.phase.send_modify(|current| {
                *current = Some((current.map_or(1, |(n, _)| n.saturating_add(1)), phase))
            });
        }
    }
}
impl Drop for Progress {
    fn drop(&mut self) {
        if let Some(t) = &self.worker {
            t.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn only_observable_activity_becomes_chat_text() {
        for kind in ["reasoning", "agentMessage", "userMessage", "unknown"] {
            assert_eq!(phase(&json!({"type":kind,"text":"sensitive"})), None);
        }
        let name=phase(&json!({"type":"commandExecution","command":"private command","aggregatedOutput":"private output"})).unwrap();
        assert_eq!(label(name, false), "Running a command.");
    }
}
