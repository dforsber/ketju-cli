use crate::channel::Channel;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
use uuid::Uuid;

// One worker per negotiated conversation. Idle workers sleep on watch; keep
// the send path independent even if a best-effort hint is refused or lost.
pub struct Typing(Option<watch::Sender<Option<Option<Uuid>>>>);
pub struct Turn<'a>(&'a Typing);

impl Typing {
    pub fn new(channel: &Arc<Channel>, destination: Uuid) -> Self {
        if !channel.typing_events {
            return Self(None);
        }
        let (tx, mut rx) = watch::channel(None);
        let channel = channel.clone();
        tokio::spawn(async move {
            let mut shown = None;
            while rx.changed().await.is_ok() {
                let mut next = *rx.borrow_and_update();
                loop {
                    if shown != next {
                        if let Some(root) = shown.take() {
                            let _ = hint(&channel, destination, root, false).await;
                        }
                    }
                    let Some(root) = next else { break };
                    if !hint(&channel, destination, root, true).await {
                        break;
                    }
                    shown = Some(root);
                    tokio::select! {
                        result = rx.changed() => {
                            if result.is_err() {
                                let _ = hint(&channel, destination, root, false).await;
                                return;
                            }
                            next = *rx.borrow_and_update();
                        }
                        _ = tokio::time::sleep(Duration::from_secs(6)) => {}
                    }
                }
            }
        });
        Self(Some(tx))
    }

    pub fn start(&self, root: Option<Uuid>) -> Turn<'_> {
        if let Some(tx) = &self.0 {
            tx.send_replace(Some(root));
        }
        Turn(self)
    }
}
impl Drop for Turn<'_> {
    fn drop(&mut self) {
        if let Some(tx) = &self.0.0 {
            tx.send_replace(None);
        }
    }
}
async fn hint(channel: &Channel, destination: Uuid, root: Option<Uuid>, active: bool) -> bool {
    let mut args = json!({"channel_id":destination,"active":active});
    if let Some(root) = root {
        args["thread_root"] = json!(root);
    }
    matches!(
        tokio::time::timeout(Duration::from_secs(3), channel.tool("set_typing", args)).await,
        Ok(Ok(_))
    )
}
