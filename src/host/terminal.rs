//! Only a local, private attachment can relay a keyboard. A Rust worker drains the
//! PTY even if the viewer is blocked, detached or terminated.
use super::*;
use std::{
    collections::HashMap,
    net::Shutdown,
    sync::Mutex,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
#[derive(Default)]
pub(super) struct Attachments(HashMap<Uuid, Attachment>);
struct Attachment {
    stream: UnixStream,
    access: Arc<Mutex<Access>>,
}
impl Drop for Attachment {
    fn drop(&mut self) {
        let _ = self.stream.shutdown(Shutdown::Both);
    }
}
#[derive(Default)]
struct Access {
    framed: bool,
    device: Option<Uuid>,
    until: u64,
    keyboard: Option<Instant>,
    alive: bool,
    ceiling: u64,
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    Local { text: String },
    Resize { cols: u16, rows: u16 },
    Remote { text: String },
    View { device: Uuid, until: u64 },
    Keyboard { device: Uuid },
    Release,
    Revoke,
}
impl Access {
    fn apply(&mut self, op: Input, writer: &mut impl Write) -> Result<()> {
        let now = now();
        ensure!(self.alive);
        let text = match op {
            Input::Resize { cols, rows } => {
                ensure!(self.framed && worker::valid_grid(cols, rows));
                writer.write_all(&[0, 0])?;
                writer.write_all(&cols.to_be_bytes())?;
                writer.write_all(&rows.to_be_bytes())?;
                return Ok(());
            }
            Input::View { device, until } => {
                ensure!(
                    until > now
                        && until <= now + 43200000
                        && (self.ceiling == 0 || until <= self.ceiling)
                        && self.device.is_none_or(|d| d == device)
                );
                self.device = Some(device);
                self.until = until;
                self.ceiling = until;
                self.keyboard = None;
                return Ok(());
            }
            Input::Keyboard { device } => {
                ensure!(self.device == Some(device) && self.until > now && self.keyboard.is_none());
                self.keyboard = Some(Instant::now());
                return Ok(());
            }
            Input::Release => {
                self.keyboard = None;
                return Ok(());
            }
            Input::Revoke => {
                self.device = None;
                self.until = 0;
                self.keyboard = None;
                return Ok(());
            }
            Input::Remote { text } => {
                ensure!(
                    self.device.is_some()
                        && self.until > now
                        && self
                            .keyboard
                            .is_some_and(|t| t.elapsed() < Duration::from_secs(300))
                );
                self.keyboard = Some(Instant::now());
                text
            }
            Input::Local { text } => {
                ensure!(self.keyboard.is_none());
                text
            }
        };
        ensure!(!text.is_empty() && text.len() <= 4096);
        if self.framed {
            writer.write_all(&(text.len() as u16).to_be_bytes())?;
        }
        writer.write_all(text.as_bytes())?;
        Ok(())
    }
}
impl Attachments {
    pub(super) fn count(&self) -> usize {
        self.0
            .values()
            .filter(|a| a.access.try_lock().map_or(true, |state| state.alive))
            .count()
    }
    pub(super) fn close(&mut self, id: Uuid) -> bool {
        self.0.remove(&id).is_some()
    }
    pub(super) fn devices(&self) -> Value {
        let devices=self.0.iter().filter_map(|(id,attachment)|{
            let a=attachment.access.try_lock().ok()?;
            if !a.alive||a.until<=now(){return None}
            Some(json!({"session":id,"device":a.device?,"until":a.until,"control":a.keyboard.is_some_and(|t|t.elapsed()<Duration::from_secs(300))}))
        }).collect::<Vec<_>>();
        json!({"devices":devices})
    }
    pub(super) fn open(&mut self, job: &Job, mut socket: UnixStream) -> Result<()> {
        self.0
            .retain(|_, a| a.access.try_lock().map_or(true, |a| a.alive));
        ensure!(!self.0.contains_key(&job.id));
        let (mut writer, grid) = job.attach()?;
        let mut reader = writer.try_clone()?;
        reader.set_read_timeout(None)?;
        socket.set_read_timeout(None)?;
        let mut rx = BufReader::new(socket.try_clone()?);
        let monitor = socket.try_clone()?;
        let access = Arc::new(Mutex::new(Access {
            framed: grid.is_some(),
            alive: true,
            ..Default::default()
        }));
        let reply = json!({"protocol":"ketju-host/1","attached":true,"grid":grid});
        writeln!(socket, "{reply}")?;
        socket.set_write_timeout(None)?;
        let send = Arc::new(Mutex::new(socket));
        let output = send.clone();
        self.0.insert(
            job.id,
            Attachment {
                stream: monitor,
                access: access.clone(),
            },
        );
        // Frames are length-prefixed. The zero-length frame acknowledges
        // exactly one completed operation. Nothing is replayed after EOF.
        thread::spawn(move || {
            let mut buf = [0; 8192];
            while let Ok(n) = reader.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let Ok(mut tx) = output.lock() else {
                    break;
                };
                if tx
                    .write_all(&(n as u32).to_be_bytes())
                    .and_then(|_| tx.write_all(&buf[..n]))
                    .is_err()
                {
                    break;
                }
            }
            if let Ok(tx) = output.lock() {
                let _ = tx.shutdown(Shutdown::Both);
            }
        });
        thread::spawn(move || {
            loop {
                let mut line = Vec::new();
                if (&mut rx).take(32769).read_until(b'\n', &mut line).is_err()
                    || line.len() > 32768
                    || line.pop() != Some(b'\n')
                {
                    break;
                }
                let Ok(input) = serde_json::from_slice::<Input>(&line) else {
                    break;
                };
                if !access
                    .lock()
                    .is_ok_and(|mut a| a.apply(input, &mut writer).is_ok())
                {
                    break;
                }
                if !send
                    .lock()
                    .is_ok_and(|mut tx| tx.write_all(&[0; 4]).is_ok())
                {
                    break;
                }
            }
            let _ = rx.get_ref().shutdown(Shutdown::Both);
            if let Ok(mut a) = access.lock() {
                a.alive = false;
            }
            let _ = writer.shutdown(Shutdown::Both);
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resize_never_becomes_shell_input() {
        let mut state = Access {
            alive: true,
            ..Default::default()
        };
        let mut bytes = vec![];
        let resize = |cols, rows| Input::Resize { cols, rows };
        assert!(state.apply(resize(80, 24), &mut bytes).is_err());
        state.framed = true;
        for (c, r) in [(1, 10), (90, 0), (513, 24), (90, 193)] {
            assert!(state.apply(resize(c, r), &mut bytes).is_err());
        }
        assert!(bytes.is_empty());
        state.apply(resize(138, 48), &mut bytes).unwrap();
        state
            .apply(Input::Local { text: "abc".into() }, &mut bytes)
            .unwrap();
        assert_eq!(bytes, b"\x00\x00\x00\x8a\x00\x30\x00\x03abc");
    }
    #[test]
    fn exclusive_control_expiry_and_fixed_approval() {
        let mut state = Access {
            alive: true,
            ..Default::default()
        };
        let mut output = vec![];
        let device = Uuid::new_v4();
        let until = now() + 3600000;
        let key = || Input::Remote {
            text: "Enter".into(),
        };
        assert!(state.apply(key(), &mut output).is_err());
        state
            .apply(Input::View { device, until }, &mut output)
            .unwrap();
        assert!(state.apply(key(), &mut output).is_err());
        assert!(
            state
                .apply(
                    Input::Keyboard {
                        device: Uuid::new_v4()
                    },
                    &mut output
                )
                .is_err()
        );
        state
            .apply(Input::Keyboard { device }, &mut output)
            .unwrap();
        state.apply(key(), &mut output).unwrap();
        assert!(
            state
                .apply(Input::Local { text: "x".into() }, &mut output)
                .is_err()
        );
        state.keyboard = Some(Instant::now() - Duration::from_secs(301));
        assert!(state.apply(key(), &mut output).is_err());
        state.apply(Input::Release, &mut output).unwrap();
        state
            .apply(Input::Keyboard { device }, &mut output)
            .unwrap();
        state.apply(Input::Revoke, &mut output).unwrap();
        assert!(
            state
                .apply(
                    Input::View {
                        device,
                        until: until + 1
                    },
                    &mut output
                )
                .is_err()
        );
        state
            .apply(Input::View { device, until }, &mut output)
            .unwrap();
        assert!(state.apply(key(), &mut output).is_err());
        assert_eq!(output, b"Enter");
    }
}
