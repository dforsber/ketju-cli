// One live room, one consumer. A slow model never stalls the MCP read while
// local storage is available. Temporary spill files have no pathname.
use crate::channel::RoomActivity;
use anyhow::{Result, ensure};
use std::{collections::VecDeque, fs::File, io::Write, os::unix::fs::FileExt, sync::Mutex};
use tokio::sync::Notify;

#[derive(Default)]
pub struct Inbox {
    queue: Mutex<Queue>,
    ready: Notify,
}
#[derive(Default)]
struct Queue {
    memory: VecDeque<RoomActivity>,
    deferred: Option<RoomActivity>,
    spill: VecDeque<Segment>,
    bytes: u64,
}
struct Segment {
    file: File,
    read: u64,
    end: u64,
}
impl Inbox {
    pub fn push(&self, row: RoomActivity) -> Result<()> {
        self.queue.lock().unwrap().push(row)?;
        self.ready.notify_one();
        Ok(())
    }
    pub async fn receive(&self, separate_replies: bool) -> Result<Vec<RoomActivity>> {
        let limit = if separate_replies { 1 } else { 8 };
        loop {
            let mut rows = Vec::new();
            {
                let mut queue = self.queue.lock().unwrap();
                while rows.len() < limit {
                    let row = match queue.deferred.take() {
                        Some(row) => row,
                        None => match queue.pop()? {
                            Some(row) => row,
                            None => break,
                        },
                    };
                    if matches!(&row, RoomActivity::Message(event) if event.widget_thread.is_some())
                    {
                        if rows.is_empty() {
                            rows.push(row);
                        } else {
                            queue.deferred = Some(row);
                        }
                        break;
                    }
                    rows.push(row);
                }
            }
            if !rows.is_empty() {
                return Ok(rows);
            }
            self.ready.notified().await;
        }
    }
}
impl Queue {
    fn push(&mut self, row: RoomActivity) -> Result<()> {
        if self.spill.is_empty() && self.memory.len() < 32 {
            self.memory.push_back(row);
            return Ok(());
        }
        let bytes = serde_json::to_vec(&row)?;
        let size = bytes.len() as u64 + 4;
        ensure!(
            self.bytes + size <= 64 * 1024 * 1024,
            "channel backlog reached its 64 MiB limit"
        );
        if self.spill.back().is_none_or(|s| s.end >= 1024 * 1024) {
            self.spill.push_back(Segment {
                file: tempfile::tempfile()?,
                read: 0,
                end: 0,
            });
        }
        let segment = self.spill.back_mut().unwrap();
        segment
            .file
            .write_all(&(u32::try_from(bytes.len())?).to_le_bytes())?;
        segment.file.write_all(&bytes)?;
        segment.end += size;
        self.bytes += size;
        Ok(())
    }
    fn pop(&mut self) -> Result<Option<RoomActivity>> {
        if let Some(row) = self.memory.pop_front() {
            return Ok(Some(row));
        }
        let Some(segment) = self.spill.front_mut() else {
            return Ok(None);
        };
        let mut size = [0; 4];
        segment.file.read_exact_at(&mut size, segment.read)?;
        let mut bytes = vec![0; u32::from_le_bytes(size) as usize];
        segment.file.read_exact_at(&mut bytes, segment.read + 4)?;
        segment.read += bytes.len() as u64 + 4;
        self.bytes -= bytes.len() as u64 + 4;
        if segment.read == segment.end {
            self.spill.pop_front();
        }
        Ok(Some(serde_json::from_slice(&bytes)?))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Arrival;
    use uuid::Uuid;
    #[tokio::test]
    async fn burst_survives_slow_consumer_in_order() {
        let q = Inbox::default();
        for n in 0..400 {
            q.push(RoomActivity::Message(Arrival {
                id: Uuid::from_u128(n),
                sender_id: Uuid::nil(),
                sender_name: String::new(),
                sender_kind: "human".into(),
                body: "x".repeat(8192),
                mentioned: false,
                truncated: false,
                thread_root: None,
                widget_thread: None,
                thread_reply: false,
                spoken_locale: None,
            }))
            .unwrap();
        }
        // Each reply needs its own parent even when many visitors arrive together.
        for n in 0..8 {
            let one = q.receive(true).await.unwrap();
            assert!(
                matches!(one.as_slice(), [RoomActivity::Message(event)] if event.id == Uuid::from_u128(n))
            );
        }
        for start in (8..400).step_by(8) {
            let batch = q.receive(false).await.unwrap();
            assert!(
                batch
                    .iter()
                    .enumerate()
                    .all(|(i, r)| matches!(r, RoomActivity::Message(row) if row.id.as_u128() == start + i as u128))
            );
        }
        assert!(q.queue.lock().unwrap().spill.is_empty());
    }
}
