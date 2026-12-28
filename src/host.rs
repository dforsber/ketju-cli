//! Private per-login supervisor. No network listener, command strings, tool
//! calls or agent profiles on the control socket. Each job is owned by a detached copy of this binary.
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::{
        fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
        net::{UnixListener, UnixStream},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Command as Exec, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};
use uuid::Uuid;
mod terminal;
mod worker;

#[derive(Subcommand)]
pub enum Command {
    /// Start once. An optional MCP gateway must support ketju-mcp/1.
    Start {
        #[arg(long)]
        gateway: Option<PathBuf>,
    },
    Status,
    Sessions,
    Devices,
    /// Revoke this terminal attachment without terminating the job.
    Revoke {
        id: Uuid,
    },
    /// Explicitly end a registered terminal and its jobs, or forget an ended one.
    End {
        id: Uuid,
    },
    /// Disconnect adapters. Leave all terminal jobs running.
    Stop,
    /// Print a LaunchAgent for opt-in startup. Does not install or load it.
    LaunchAgent {
        #[arg(long)]
        gateway: PathBuf,
    },
    #[command(hide = true)]
    Worker {
        id: Uuid,
    },
    #[command(hide = true)]
    Serve {
        #[arg(long)]
        gateway: Option<PathBuf>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Status,
    Sessions,
    Devices,
    Stop,
    Open { scope: String, create: bool },
    End { scope: String, id: Uuid },
    ReplaceEnded { scope: String, id: Uuid },
    Attach { scope: String, id: Uuid },
    Revoke { id: Uuid },
    EndLocal { id: Uuid },
}

fn root() -> Result<PathBuf> {
    let dir = PathBuf::from(env::var_os("HOME").context("HOME required")?).join(".agent-channels");
    ensure!(
        dir.is_absolute() && dir.as_os_str().len() + 10 <= 102,
        "private socket path too long"
    );
    fs::DirBuilder::new()
        .mode(0o700)
        .recursive(true)
        .create(&dir)?;
    let st = dir.symlink_metadata()?;
    ensure!(
        st.is_dir() && st.uid() == unsafe { libc::geteuid() } && st.mode() & 0o077 == 0,
        "private profile directory required"
    );
    Ok(dir)
}
fn line(stream: &mut impl Read) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    BufReader::new(stream.take(8193)).read_until(b'\n', &mut buffer)?;
    ensure!(
        buffer.len() <= 8192 && buffer.pop() == Some(b'\n'),
        "invalid host protocol"
    );
    Ok(buffer)
}
fn call(path: &Path, op: &Request) -> Result<Value> {
    let mut s = UnixStream::connect(path)?;
    s.set_read_timeout(Some(Duration::from_secs(3)))?;
    writeln!(s, "{}", serde_json::to_string(op)?)?;
    let result: Value = serde_json::from_slice(&line(&mut s)?)?;
    ensure!(result["protocol"] == "ketju-host/1", "incompatible host");
    Ok(result)
}
pub fn run(command: Command) -> Result<()> {
    let dir = root()?;
    let path = dir.join(".host");
    let op = match command {
        Command::LaunchAgent { gateway } => {
            let path = |p: PathBuf| -> Result<String> {
                ensure!(p.is_absolute() && p.is_file());
                Ok(p.to_str()
                    .context("UTF-8 path required")?
                    .replace('&', "&amp;")
                    .replace('<', "&lt;")
                    .replace('>', "&gt;"))
            };
            let exe = path(env::current_exe()?)?;
            let gateway = path(gateway)?;
            let search = env::var("PATH")?
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            println!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>ai.ketju.host</string>
<key>RunAtLoad</key><true/>
<key>EnvironmentVariables</key><dict><key>PATH</key><string>{search}</string></dict>
<key>ProgramArguments</key><array><string>{exe}</string><string>host</string><string>serve</string><string>--gateway</string><string>{gateway}</string></array>
</dict></plist>"#
            );
            return Ok(());
        }
        Command::Worker { id } => return worker::run(&dir, id),
        Command::Serve { gateway } => return serve(&dir, &path, gateway),
        Command::Start { gateway } => {
            let gateway = gateway.or_else(default_gateway);
            if call(&path, &Request::Status).is_err() {
                Registry::read(dir.join(".sessions.json"))?;
                let mut cmd = Exec::new(env::current_exe()?);
                cmd.args(["host", "serve"]);
                if let Some(exe) = &gateway {
                    cmd.arg("--gateway").arg(exe);
                }
                cmd.current_dir(env::var_os("HOME").context("HOME required")?)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null());
                // Detach from the launching terminal. No inherited login tokens.
                clean(&mut cmd);
                unsafe {
                    cmd.pre_exec(|| {
                        if libc::setsid() == -1 {
                            Err(std::io::Error::last_os_error())
                        } else {
                            Ok(())
                        }
                    });
                }
                cmd.spawn()?;
            }
            for _ in 0..100 {
                if call(&path, &Request::Status).is_ok_and(|s| {
                    s["gateway_configured"] == false || s["gateway"].as_u64().unwrap_or(0) > 0
                }) {
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            Request::Status
        }
        Command::Status => Request::Status,
        Command::Sessions => Request::Sessions,
        Command::Devices => Request::Devices,
        Command::Revoke { id } => Request::Revoke { id },
        Command::End { id } => Request::EndLocal { id },
        Command::Stop => Request::Stop,
    };
    let response = call(&path, &op).context("Ketju Host unavailable")?;
    ensure!(
        response["denied"] != true,
        "Ketju Host refused this operation"
    );
    if matches!(op, Request::Status)
        && response["gateway"] == 0
        && response["gateway_configured"] != false
    {
        eprintln!(
            "Gateway unavailable. Check your ketju-mcp/1 executable and drain older adapters. Terminal jobs are independent."
        );
    }
    println!("{response}");
    Ok(())
}
// Never require Node or an MCP installation just to run a terminal.
fn default_gateway() -> Option<PathBuf> {
    env::split_paths(&env::var_os("PATH")?)
        .filter(|d| d.is_absolute())
        .map(|d| d.join("ketju-mcp"))
        .find(|p| p.is_file())
}
fn clean(cmd: &mut Exec) {
    cmd.env_clear();
    for key in [
        "HOME",
        "USER",
        "LOGNAME",
        "PATH",
        "LANG",
        "TMPDIR",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
    ] {
        if let Some(value) = env::var_os(key) {
            cmd.env(key, value);
        }
    }
}
// No idle polling. Losing Host closes the child's stdin, even after SIGKILL.
fn supervise(exe: PathBuf, pid: Arc<AtomicU32>, stop: mpsc::Receiver<()>) {
    let mut delay = 1;
    loop {
        let started = std::time::Instant::now();
        let mut cmd = Exec::new(&exe);
        clean(&mut cmd);
        if let Ok(mut child) = cmd
            .arg("--ketju-gateway")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
        {
            let (send, events) = mpsc::channel();
            let mut out = child.stdout.take().unwrap();
            thread::spawn(move || {
                if line(&mut out).is_ok_and(|b| b == b"ketju-mcp/1") {
                    let _ = send.send(());
                    let _ = std::io::copy(&mut out, &mut std::io::sink());
                }
            });
            if events.recv_timeout(Duration::from_secs(8)).is_ok() {
                pid.store(child.id(), Ordering::Release);
                // The daemon exits on Stop. EOF is delivered to its only child.
                let _ = events.recv();
                pid.store(0, Ordering::Release);
            }
            let _ = child.kill();
            let _ = child.wait();
        }
        if started.elapsed() > Duration::from_secs(60) {
            delay = 1;
        }
        if stop.recv_timeout(Duration::from_secs(delay)) != Err(mpsc::RecvTimeoutError::Timeout) {
            return;
        }
        delay = (delay * 2).min(30);
    }
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct Job {
    scope: String,
    id: Uuid,
    #[serde(default)]
    backend: String,
}
fn valid(scope: &str) -> bool {
    scope.len() == 64
        && scope
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
struct Registry {
    path: PathBuf,
    jobs: Vec<Job>,
}
impl Registry {
    fn read(path: PathBuf) -> Result<Self> {
        let jobs: Vec<Job> = match File::open(&path) {
            Ok(file) => serde_json::from_reader(file.take(16384))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => vec![],
            Err(e) => return Err(e.into()),
        };
        ensure!(
            jobs.iter().all(|job| job.backend == "pty-v1"),
            "Older terminal registrations exist. End them with the previous CLI before upgrading."
        );
        ensure!(
            jobs.len() <= 32
                && jobs
                    .iter()
                    .all(|j| valid(&j.scope) && j.id.get_version_num() == 4)
        );
        Ok(Self { jobs, path })
    }
    fn save(&self, jobs: &[Job]) -> Result<()> {
        let mut tmp = tempfile::NamedTempFile::new_in(self.path.parent().unwrap())?;
        serde_json::to_writer(&mut tmp, jobs)?;
        tmp.as_file().sync_all()?;
        tmp.persist(&self.path)?;
        Ok(())
    }
    fn open(&mut self, scope: String, create: bool) -> Result<Value> {
        ensure!(valid(&scope));
        if let Some(job) = self.jobs.iter().find(|j| j.scope == scope) {
            return Ok(json!({"id":job.id,"running":job.running()?}));
        }
        if !create {
            return Ok(json!({"missing":true}));
        }
        ensure!(self.jobs.len() < 32);
        let job = Job {
            scope,
            id: Uuid::new_v4(),
            backend: "pty-v1".into(),
        };
        // Reserve before creating. A crash can strand a reservation, never
        // create a second job on a retry or rerun a user's command.
        let mut next = self.jobs.clone();
        next.push(job.clone());
        self.save(&next)?;
        self.jobs = next;
        job.start()?;
        Ok(json!({"id":job.id,"running":true}))
    }
    // A user-confirmed fresh shell can only replace the exact dead job.
    // Reconnect and normal open must never rerun a command.
    fn replace_ended(&mut self, scope: String, id: Uuid) -> Result<Value> {
        let mut next = self.jobs.clone();
        let job = next
            .iter_mut()
            .find(|job| job.scope == scope && job.id == id)
            .context("unknown job")?;
        ensure!(!job.running()?);
        job.id = Uuid::new_v4();
        let replacement = job.clone();
        self.save(&next)?;
        self.jobs = next;
        replacement.start()?;
        Ok(json!({"id":replacement.id,"running":true}))
    }
    fn end(&mut self, scope: String, id: Uuid) -> Result<Value> {
        let job = self
            .jobs
            .iter()
            .find(|j| j.scope == scope && j.id == id)
            .context("unknown session")?;
        job.stop()?;
        let mut next = self.jobs.clone();
        next.retain(|j| j.id != id);
        self.save(&next)?;
        self.jobs = next;
        Ok(json!({"ended":true}))
    }
}
fn serve(dir: &Path, path: &Path, gateway: Option<PathBuf>) -> Result<()> {
    unsafe {
        libc::umask(0o077);
    }
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dir.join(".host.lock"))?;
    if lock.try_lock().is_err() {
        return Ok(());
    }
    if let Ok(st) = path.symlink_metadata() {
        ensure!(st.file_type().is_socket() && st.uid() == unsafe { libc::geteuid() });
        fs::remove_file(path)?;
    }
    let mut jobs = Registry::read(dir.join(".sessions.json"))?;
    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    let pid = Arc::new(AtomicU32::new(0));
    let shared = pid.clone();
    let (_stop, stopped) = mpsc::channel();
    let configured = gateway.is_some();
    if let Some(gateway) = gateway {
        thread::spawn(move || supervise(gateway, shared, stopped));
    }
    let mut attachments = terminal::Attachments::default();
    for connection in listener.incoming() {
        let mut stream = connection?;
        stream.set_read_timeout(Some(Duration::from_secs(1)))?;
        stream.set_write_timeout(Some(Duration::from_secs(1)))?;
        let Ok(op) = line(&mut stream).and_then(|b| Ok(serde_json::from_slice::<Request>(&b)?))
        else {
            continue;
        };
        if let Request::Attach { scope, id } = &op {
            if let Some(job) = jobs.jobs.iter().find(|j| j.scope == *scope && j.id == *id) {
                let _ = attachments.open(job, stream);
            }
            continue;
        }
        let quit = matches!(op, Request::Stop);
        let response = match op {
            Request::Status => Ok(
                json!({"host":std::process::id(),"terminal_backend":"pty-v1","gateway_configured":configured,"gateway":pid.load(Ordering::Acquire),"sessions":jobs.jobs.len(),"attachments":attachments.count()}),
            ),
            Request::Sessions => Ok(
                json!({"sessions":jobs.jobs.iter().map(|j|json!({"id":j.id,"running":j.running().ok()})).collect::<Vec<_>>()}),
            ),
            Request::Devices => Ok(attachments.devices()),
            Request::Revoke { id } => Ok(json!({"revoked":attachments.close(id)})),
            Request::Attach { .. } => unreachable!(),
            Request::Open { scope, create } => jobs.open(scope, create),
            Request::ReplaceEnded { scope, id } => jobs.replace_ended(scope, id),
            Request::End { scope, id } => jobs.end(scope, id).inspect(|_| {
                attachments.close(id);
            }),
            Request::EndLocal { id } => {
                let scope = jobs
                    .jobs
                    .iter()
                    .find(|job| job.id == id)
                    .map(|job| job.scope.clone());
                scope
                    .context("unknown session")
                    .and_then(|scope| jobs.end(scope, id))
                    .inspect(|_| {
                        attachments.close(id);
                    })
            }
            Request::Stop => Ok(json!({"stopping":true})),
        };
        let mut result = response.unwrap_or_else(|_| json!({"denied":true}));
        result["protocol"] = json!("ketju-host/1");
        let _ = writeln!(stream, "{result}");
        if quit {
            break;
        }
    }
    fs::remove_file(path)?;
    Ok(())
}
