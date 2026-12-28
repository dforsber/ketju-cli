//! Detached per-job PTY owner. Host is the only broker of attachments.
//! No access leases, transcripts or commands are persisted here.
use super::*;
use ghostty_vt::{
    Terminal, TerminalOptions,
    fmt::{Format, Formatter, FormatterOptions},
    terminal::ClipboardWritePolicy,
};

use portable_pty::{CommandBuilder, PtySize, native_pty_system};
use std::{io::ErrorKind, net::Shutdown, os::fd::OwnedFd, sync::Mutex};

const PROBE: u8 = 1;
const ATTACH: u8 = 2;
const END: u8 = 3;
// Only upgraded peers speak framed input. Never send control bytes to a
// legacy worker, which would interpret them as commands for the shell.
const ATTACH_GRID: u8 = 4;
const OK: u8 = 1;
const TIMEOUT: Duration = Duration::from_secs(2);

fn path(dir: &Path, id: Uuid) -> PathBuf {
    // Stay within sockaddr_un even with a long HOME. Authenticate the full
    // UUID before acting. A pathname collision must never replace a listener.
    dir.join(format!(".p{}", &id.simple().to_string()[..8]))
}
impl Job {
    pub(super) fn start(&self) -> Result<()> {
        let (mut ready, notify) = UnixStream::pair()?;
        ready.set_read_timeout(Some(TIMEOUT))?;
        let mut cmd = Exec::new(env::current_exe()?);
        clean(&mut cmd);
        cmd.args(["host", "worker", &self.id.to_string()])
            .current_dir(env::var_os("HOME").context("HOME required")?)
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(notify)))
            .stderr(Stdio::null());
        let mut child = cmd.spawn()?;
        drop(cmd);
        thread::spawn(move || {
            let _ = child.wait();
        });
        let mut ack = [0];
        ready.read_exact(&mut ack)?;
        ensure!(ack == [OK]);
        Ok(())
    }

    fn connect(&self, op: u8) -> Result<Option<UnixStream>> {
        let addr = path(&root()?, self.id);
        match addr.symlink_metadata() {
            Ok(st) => ensure!(
                st.file_type().is_socket()
                    && st.uid() == unsafe { libc::geteuid() }
                    && st.mode() & 0o077 == 0
            ),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut socket = match UnixStream::connect(&addr) {
            Ok(s) => s,
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => {
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        socket.set_read_timeout(Some(TIMEOUT))?;
        socket.set_write_timeout(Some(TIMEOUT))?;
        socket.write_all(self.id.as_bytes())?;
        socket.write_all(&[op])?;
        let mut reply = [0];
        if let Err(err) = socket.read_exact(&mut reply) {
            if op == ATTACH_GRID && err.kind() == ErrorKind::UnexpectedEof {
                return Ok(None); // pre-resize worker closed an unknown request
            }
            return Err(err.into());
        }
        ensure!(reply == [OK]);
        Ok(Some(socket))
    }
    pub(super) fn running(&self) -> Result<bool> {
        Ok(self.connect(PROBE)?.is_some())
    }
    pub(super) fn attach(&self) -> Result<(UnixStream, Option<[u16; 2]>)> {
        if let Some(mut socket) = self.connect(ATTACH_GRID)? {
            let size = [number(&mut socket)?, number(&mut socket)?];
            ensure!(valid_grid(size[0], size[1]));
            return Ok((socket, Some(size)));
        }
        Ok((self.connect(ATTACH)?.context("job ended")?, None))
    }
    pub(super) fn stop(&self) -> Result<()> {
        self.connect(END)?;
        Ok(())
    }
}

const ROWS: u16 = 28;
const COLS: u16 = 96;

pub(super) fn valid_grid(cols: u16, rows: u16) -> bool {
    (2..=512).contains(&cols) && (1..=192).contains(&rows)
}

fn number(reader: &mut UnixStream) -> std::io::Result<u16> {
    let mut bytes = [0; 2];
    reader.read_exact(&mut bytes)?;
    Ok(u16::from_be_bytes(bytes))
}

enum Event {
    Output(Vec<u8>),
    Attach(UnixStream, bool),
    Resize(u64, u16, u16, mpsc::SyncSender<()>),
    Detached(u64),
    Flushed(u64),
}

struct Viewer {
    socket: UnixStream,
    queue: mpsc::SyncSender<Vec<u8>>,
    generation: u64,
    busy: bool,
    pending: Vec<u8>,
    redraw: bool,
}
impl Viewer {
    // At most one write in flight. Batch short writes by byte count, not
    // syscall count. If a reader falls far behind, send one current screen
    // when the write completes. Never block Ghostty or discard the keyboard.
    fn push(&mut self, data: Vec<u8>) -> Result<()> {
        if !self.busy {
            self.queue.try_send(data)?;
            self.busy = true;
        } else if !self.redraw {
            if self.pending.len() + data.len() > 128 * 1024 {
                self.pending.clear();
                self.redraw = true;
            } else {
                self.pending.extend_from_slice(&data);
            }
        }
        Ok(())
    }
    fn flushed(&mut self, term: &Terminal) -> Result<()> {
        self.busy = false;
        if self.redraw {
            self.redraw = false;
            // Cancel any incomplete escape sequence before a full reset.
            let mut reset = b"\x18\x1bc".to_vec();
            reset.extend(snapshot(term)?);
            self.push(reset)?;
        } else if !self.pending.is_empty() {
            let frame = std::mem::take(&mut self.pending);
            self.push(frame)?;
        }
        Ok(())
    }
}
impl Drop for Viewer {
    fn drop(&mut self) {
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

fn terminal() -> Result<Terminal> {
    let mut term = Terminal::new(TerminalOptions {
        cols: COLS,
        rows: ROWS,
        max_scrollback: 0,
    })?;
    term.set_clipboard_write_policy(ClipboardWritePolicy::Deny);
    Ok(term)
}

fn snapshot(term: &Terminal) -> Result<Vec<u8>> {
    let options = FormatterOptions::new()
        .with_format(Format::Vt)
        .with_modes(true)
        .with_scrolling_region(true)
        .with_cursor(true)
        .with_style(true)
        .with_keyboard(true)
        .with_tabstops(true);
    let mut formatter = Formatter::new(term, options)?;
    let len = formatter.format_len()?;
    ensure!(len <= 512 * 1024);
    let mut data = vec![0; len];
    formatter.format_buf(&mut data)?;
    Ok(data)
}

type Input = Arc<Mutex<Box<dyn Write + Send>>>;

fn relay(
    mut socket: UnixStream,
    first: Vec<u8>,
    size: Option<[u16; 2]>,
    input: &Input,
    events: mpsc::SyncSender<Event>,
    generation: u64,
) -> Result<Viewer> {
    let mut keys = socket.try_clone()?;
    keys.set_read_timeout(None)?;
    let viewer = socket.try_clone()?;
    let (queue, incoming) = mpsc::sync_channel::<Vec<u8>>(1);
    queue.try_send(first)?;
    socket.write_all(&[OK])?;
    if let Some([cols, rows]) = size {
        socket.write_all(&cols.to_be_bytes())?;
        socket.write_all(&rows.to_be_bytes())?;
    }
    // A paused GUI can block this dedicated writer. Dropping the viewer
    // shuts down the socket, including any blocked write.
    socket.set_write_timeout(None)?;
    let flushed = events.clone();
    let input = input.clone();
    thread::spawn(move || {
        let mut buf = [0; 4096];
        loop {
            let n = if size.is_some() {
                let Ok(len) = number(&mut keys) else { break };
                if len == 0 {
                    let (Ok(cols), Ok(rows)) = (number(&mut keys), number(&mut keys)) else {
                        break;
                    };
                    let (done, wait) = mpsc::sync_channel(1);
                    if !valid_grid(cols, rows)
                        || events
                            .send(Event::Resize(generation, cols, rows, done))
                            .is_err()
                        || wait.recv().is_err()
                    {
                        break;
                    }
                    continue;
                }
                let n = usize::from(len);
                if n > buf.len() || keys.read_exact(&mut buf[..n]).is_err() {
                    break;
                }
                n
            } else if let Ok(n) = keys.read(&mut buf) {
                n
            } else {
                break;
            };

            if n == 0
                || !input
                    .lock()
                    .is_ok_and(|mut w| w.write_all(&buf[..n]).is_ok())
            {
                break;
            }
        }
        let _ = keys.shutdown(Shutdown::Both);
        let _ = events.send(Event::Detached(generation));
    });
    thread::spawn(move || {
        for bytes in incoming {
            if socket.write_all(&bytes).is_err()
                || flushed.send(Event::Flushed(generation)).is_err()
            {
                break;
            }
        }
        let _ = socket.shutdown(Shutdown::Both);
    });
    Ok(Viewer {
        socket: viewer,
        queue,
        generation,
        busy: true,
        pending: Vec::new(),
        redraw: false,
    })
}

// Only this thread touches Ghostty. Snapshots and live output share one
// ordering point. A slow client catches up from a bounded snapshot.
fn render(
    mut term: Terminal,
    events: mpsc::Receiver<Event>,
    notify: mpsc::SyncSender<Event>,
    input: Input,
    master: Box<dyn portable_pty::MasterPty + Send>,
) {
    // A program may write terminal queries without reading their replies.
    // Keep that backpressure off the output reader even with no viewer.
    let (respond, replies) = mpsc::sync_channel::<Vec<u8>>(8);
    let response_input = input.clone();
    thread::spawn(move || {
        for reply in replies {
            if let Ok(mut writer) = response_input.try_lock() {
                let _ = writer.write_all(&reply);
            }
        }
    });
    let mut viewer: Option<Viewer> = None;
    let mut generation = 0;
    for event in events {
        match event {
            Event::Attach(socket, framed) => {
                drop(viewer.take());
                generation += 1;
                let size = if framed {
                    let (Ok(cols), Ok(rows)) = (term.cols(), term.rows()) else {
                        continue;
                    };
                    Some([cols, rows])
                } else {
                    None
                };
                viewer = snapshot(&term)
                    .and_then(|frame| {
                        relay(socket, frame, size, &input, notify.clone(), generation)
                    })
                    .ok();
            }
            Event::Resize(token, cols, rows, done) => {
                if viewer.as_ref().is_some_and(|v| v.generation == token)
                    && term.resize(cols, rows, 0, 0).is_ok()
                    && master
                        .resize(PtySize {
                            rows,
                            cols,
                            pixel_width: 0,
                            pixel_height: 0,
                        })
                        .is_ok()
                {
                    let _ = done.send(());
                }
            }
            Event::Flushed(token) => {
                if let Some(v) = viewer.as_mut()
                    && v.generation == token
                    && v.flushed(&term).is_err()
                {
                    viewer = None;
                }
            }
            Event::Detached(token) => {
                if viewer.as_ref().is_some_and(|v| v.generation == token) {
                    viewer = None;
                }
            }
            Event::Output(bytes) => {
                term.vt_write(&bytes);
                // Discard side effects, including titles and clipboard changes.
                // The live frontend supplies its own terminal query responses.
                for event in term.events() {
                    if viewer.is_none()
                        && let ghostty_vt::Event::PtyWrite(reply) = event
                    {
                        let _ = respond.try_send(reply);
                    }
                }
                if let Some(v) = &mut viewer
                    && v.push(bytes).is_err()
                {
                    viewer = None;
                }
            }
        }
    }
}

pub(super) fn run(dir: &Path, id: Uuid) -> Result<()> {
    ensure!(unsafe { libc::setsid() } != -1);
    let addr = path(dir, id);
    let listener = UnixListener::bind(&addr)?;
    fs::set_permissions(&addr, fs::Permissions::from_mode(0o600))?;
    let term = terminal()?;
    let shell = if Path::new("/bin/zsh").is_file() {
        "/bin/zsh"
    } else {
        "/bin/bash"
    };
    let mut cmd = CommandBuilder::new(shell);
    cmd.arg("-il");
    cmd.env_clear();
    for name in ["HOME", "USER", "LOGNAME", "LANG", "PATH", "TMPDIR"] {
        if let Some(v) = env::var_os(name) {
            cmd.env(name, v);
        }
    }
    cmd.env("TERM", "xterm-256color");
    cmd.cwd(env::var_os("HOME").context("HOME required")?);
    let pair = native_pty_system().openpty(PtySize {
        rows: ROWS,
        cols: COLS,
        pixel_width: 0,
        pixel_height: 0,
    })?;
    let mut reader = pair.master.try_clone_reader()?;
    let input = Arc::new(Mutex::new(pair.master.take_writer()?));
    let mut child = pair.slave.spawn_command(cmd)?;
    drop(pair.slave);
    let mut killer = child.clone_killer();
    let ending = Arc::new(Mutex::new(None::<UnixStream>));
    let finished = ending.clone();
    thread::spawn(move || {
        let _ = child.wait();
        let _ = fs::remove_file(addr);
        if let Some(mut reply) = finished.lock().unwrap().take() {
            let _ = reply.write_all(&[OK]);
        }
        std::process::exit(0);
    });
    let (notify, events) = mpsc::sync_channel(8);
    let frames = notify.clone();
    thread::spawn(move || {
        let mut buf = [0; 8192];
        while let Ok(n) = reader.read(&mut buf) {
            if n == 0 || frames.send(Event::Output(buf[..n].to_vec())).is_err() {
                break;
            }
        }
    });
    let requests = notify.clone();
    thread::spawn(move || {
        for connection in listener.incoming().flatten() {
            let mut socket = connection;
            if socket.set_read_timeout(Some(TIMEOUT)).is_err()
                || socket.set_write_timeout(Some(TIMEOUT)).is_err()
            {
                continue;
            }
            let mut header = [0; 17];
            if socket.read_exact(&mut header).is_err() || &header[..16] != id.as_bytes() {
                continue;
            }
            match header[16] {
                PROBE => {
                    let _ = socket.write_all(&[OK]);
                }
                ATTACH | ATTACH_GRID => {
                    let _ = requests.send(Event::Attach(socket, header[16] == ATTACH_GRID));
                }
                END => {
                    let mut reply = ending.lock().unwrap();
                    *reply = Some(socket);
                    if killer.kill().is_err() {
                        reply.take();
                    }
                }
                _ => {}
            }
        }
    });
    // The host may have died after reserving the job. Keep serving it.
    let mut ready = std::io::stdout();
    let _ = ready.write_all(&[OK]).and_then(|_| ready.flush());
    render(term, events, notify, input, pair.master);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reconnect_restores_colours_unicode_and_current_fullscreen_without_side_effects() {
        let mut app = terminal().unwrap();
        app.vt_write(b"old screen\x1b[?1049h\x1b[2J\x1b[H\x1b[32m");
        for byte in "Helsinki äö 日本".as_bytes() {
            app.vt_write(&[*byte]);
        }
        app.vt_write(b"\x1b[0m\x1b]52;c;c2VjcmV0\x07\x1b[4;6H");
        let frame = snapshot(&app).unwrap();
        let text = String::from_utf8_lossy(&frame);
        assert!(
            text.contains("Helsinki äö 日本")
                && !text.contains("old screen")
                && !text.contains("c2VjcmV0"),
            "{text:?}"
        );
        let mut restored = terminal().unwrap();
        restored.vt_write(&frame);
        assert_eq!(snapshot(&restored).unwrap(), frame);
    }
}
