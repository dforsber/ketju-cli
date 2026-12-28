mod channel;
mod codex;
mod coding;
mod community;
mod host;
mod inbox;
mod owner;
mod owner_post;
mod profile;
mod progress;
mod public_media;
mod rpc;
mod schedule;
mod stream_agent;
mod typing;
mod workspace;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use community::{Input, Membership, Options};
use profile::Profile;
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::BufRead,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    sync::mpsc,
    task::{AbortHandle, JoinSet},
};
use uuid::Uuid;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum Action {
    /// Manage this user's persistent terminal host and shared MCP gateway.
    Host {
        #[command(subcommand)]
        command: host::Command,
    },
    /// Import exported workspace data.
    Import {
        #[command(subcommand)]
        source: ImportSource,
    },
    /// List this machine's exported personas and profile names without connecting.
    Personas {
        #[arg(long)]
        profile_dir: Option<PathBuf>,
    },
    /// Follow the persona's configured channels. Type /help for local commands.
    Run {
        #[command(subcommand)]
        provider: Provider,
    },
}
#[derive(Subcommand)]
enum ImportSource {
    /// Print the DuckDB views for an extracted single-workspace Slack JSON export.
    SlackSql,
    /// Build a private, local Slack migration bundle from a single-workspace JSON ZIP.
    Slack {
        archive: PathBuf,
        /// New output ZIP containing the source, indexed history, originals and report.
        #[arg(long)]
        output: PathBuf,
        /// Slack workspace ID. Required if the export does not identify a single team.
        #[arg(long)]
        team_id: Option<String>,
        /// Optional directory of original files named by Slack file ID.
        #[arg(long)]
        files_dir: Option<PathBuf>,
        /// Collect missing Slack-hosted originals using SLACK_TOKEN with files:read.
        #[arg(long)]
        download_files: bool,
    },
}
#[derive(Subcommand)]
enum Provider {
    /// Handle owner DMs in a persistent Claude Code process. No public coding tools.
    Claude(StreamArgs),
    /// Handle owner DMs with a local stream-json compatible adapter.
    Adapter(StreamArgs),
    /// Keep a Codex chat thread per joined channel.
    Codex {
        /// Approved public channel profile. Repeat for more rooms, optionally as room=profile.
        #[arg(long = "profile", required = true, value_name = "[ROOM=]PROFILE")]
        profiles: Vec<String>,
        /// Enable coding in the private owner DM. Repeat for additional writable repositories.
        #[arg(long = "workspace", value_name = "DIRECTORY")]
        workspaces: Vec<PathBuf>,
        /// Private directory containing the exported profiles (default ~/.agent-channels).
        #[arg(long)]
        profile_dir: Option<PathBuf>,
        /// Guide discretionary replies to ordinary channel messages.
        #[arg(long, value_name = "GOAL")]
        initiative: Option<String>,
        /// MCP executable (defaults to the companion next to ketju, then PATH).
        #[arg(long)]
        mcp_bin: Option<PathBuf>,
        #[arg(long, default_value = "codex")]
        codex_bin: PathBuf,
        /// Suppress brief private tool-status updates during long workspace turns.
        #[arg(long)]
        quiet_progress: bool,
        /// Arguments passed unchanged to the Codex app-server.
        #[arg(last = true, value_name = "CODEX_ARG", allow_hyphen_values = true)]
        codex_args: Vec<std::ffi::OsString>,
    },
}
#[derive(clap::Args)]
struct StreamArgs {
    #[arg(long)]
    profile: String,
    #[arg(long)]
    profile_dir: Option<PathBuf>,
    #[arg(long)]
    mcp_bin: Option<PathBuf>,
    #[arg(long)]
    workspace: PathBuf,
    /// Local executable. Defaults to claude for Claude Code.
    #[arg(long)]
    provider_bin: Option<PathBuf>,
    #[arg(last = true, allow_hyphen_values = true)]
    args: Vec<std::ffi::OsString>,
}

struct Joined {
    _lock: File,
    generation: Uuid,
    abort: AbortHandle,
    commands: mpsc::Sender<Input>,
}
struct Community {
    configured: BTreeMap<String, Profile>,
    active: HashMap<String, Joined>,
    opts: Arc<Options>,
    owner: owner::Shared,
    changes: mpsc::Sender<Membership>,
    tasks: JoinSet<(String, Uuid, Result<()>)>,
    dir: PathBuf,
}
impl Community {
    fn update_rooms(&mut self) {
        if self.active.is_empty() {
            self.owner = Default::default();
        }
        *self.opts.joined.lock().expect("room state") = self.active.keys().cloned().collect();
    }

    fn join(&mut self, room: &str) -> Result<()> {
        if self.active.contains_key(room) {
            return Ok(());
        }
        let p = self
            .configured
            .get(room)
            .context("room is not configured for this run; start Ketju with --profile ROOM=PROFILE using that room's assignment")?
            .clone();
        let lock = profile::session_lock(&self.dir, &p)?;
        let generation = Uuid::new_v4();
        let (commands, rx) = mpsc::channel(16);
        let name = room.to_owned();
        let opts = self.opts.clone();
        let owner = self.owner.clone();
        let changes = self.changes.clone();
        let abort = self.tasks.spawn(async move {
            let result =
                community::follow(name.clone(), p, opts, owner, rx, changes, generation).await;
            (name, generation, result)
        });
        self.active.insert(
            room.into(),
            Joined {
                _lock: lock,
                generation,
                abort,
                commands,
            },
        );
        self.update_rooms();
        Ok(())
    }
    fn leave(&mut self, room: &str) {
        if let Some(joined) = self.active.remove(room) {
            self.opts.live_rooms.remove(room);
            joined.abort.abort();
            self.update_rooms();
            eprintln!("[{room}] left");
        }
    }
    fn membership(&mut self, action: Membership) -> Result<()> {
        if self
            .active
            .get(&action.source)
            .is_some_and(|r| r.generation == action.generation)
        {
            if action.join {
                self.join(&action.room)?
            } else {
                self.leave(&action.room);
            }
        }
        Ok(())
    }
    fn command(&mut self, line: &str) -> Result<bool> {
        let (cmd, args) = line.trim().split_once(' ').unwrap_or((line.trim(), ""));
        let (room, text) = args.trim().split_once(' ').unwrap_or((args.trim(), ""));
        match cmd {
            "/quit" => return Ok(false),
            "/allow" | "/deny" => self
                .opts
                .workspace
                .as_ref()
                .context("no coding workspace")?
                .resolve(args.trim(), cmd == "/allow")?,
            "/personas" => println!("{}", profile::inventory(&self.dir)?),
            "/rooms" => {
                for name in self.configured.keys() {
                    eprintln!(
                        "{name}  {}",
                        if self.active.contains_key(name) {
                            "following/connecting"
                        } else {
                            "left"
                        }
                    );
                }
            }
            "/join" => {
                let room = room.strip_prefix('#').unwrap_or(room);
                if self.active.contains_key(room) {
                    if self.opts.live_rooms.get(room).is_ok() {
                        eprintln!("[{room}] already joined; checking the existing MCP connection");
                        self.active[room]
                            .commands
                            .try_send(Input::ReadStatus)
                            .map_err(|_| anyhow::anyhow!("room is busy or disconnected"))?;
                    } else {
                        eprintln!("[{room}] connection in progress");
                    }
                } else {
                    self.join(room)?;
                    eprintln!("[{room}] connecting");
                }
            }
            "/leave" => self.leave(room),
            "/ask" | "/say" | "/approve" | "/status" | "/inbox" => {
                let joined = self
                    .active
                    .get(room.trim_start_matches('#'))
                    .context("join that room first")?;
                let input = match cmd {
                    "/approve" => Input::Posting,
                    "/status" => Input::Status,
                    "/inbox" => Input::Inbox,
                    _ => {
                        ensure!(
                            !text.is_empty() && text.len() <= 8192,
                            "supply a message up to 8192 bytes"
                        );
                        if cmd == "/ask" {
                            Input::Goal(text.into())
                        } else {
                            Input::Say(text.into())
                        }
                    }
                };
                joined
                    .commands
                    .try_send(input)
                    .map_err(|_| anyhow::anyhow!("room is busy or disconnected"))?;
            }
            _ => eprintln!(
                "Commands: /personas, /rooms, /join ROOM, /leave ROOM, /ask ROOM GOAL, /say ROOM MESSAGE, /approve ROOM, /status ROOM, /inbox ROOM, /allow ID, /deny ID, /quit"
            ),
        }
        Ok(true)
    }
}
fn configuration(dir: &Path, specs: Vec<String>) -> Result<BTreeMap<String, Profile>> {
    ensure!(specs.len() <= 32, "at most 32 configured rooms");
    let mut rooms = BTreeMap::<String, Profile>::new();
    for spec in specs {
        let (alias, p) = profile::load(dir, &spec)?;
        for prior in rooms.values() {
            ensure!(
                (p.owner, p.tenant, p.catalog, p.persona, &p.handle)
                    == (
                        prior.owner,
                        prior.tenant,
                        prior.catalog,
                        prior.persona,
                        &prior.handle
                    ),
                "use one owner, workspace and persona per invocation"
            );
            ensure!(p.channel != prior.channel, "duplicate channel assignment");
        }
        ensure!(rooms.insert(alias, p).is_none(), "duplicate room alias");
    }
    Ok(rooms)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let provider = match Cli::parse().command {
        Action::Host { command } => return host::run(command),
        Action::Import {
            source: ImportSource::SlackSql,
        } => {
            print!("{}", include_str!("../sql/slack_export.sql"));
            return Ok(());
        }
        Action::Import {
            source:
                ImportSource::Slack {
                    archive,
                    output,
                    team_id,
                    files_dir,
                    download_files,
                },
        } => {
            use std::os::unix::process::CommandExt;
            let mut cmd = std::process::Command::new("python3");
            cmd.args(["-I", "-B", "-c", include_str!("slack_import.py")])
                .arg("--output")
                .arg(output);
            if let Some(team) = team_id {
                cmd.arg("--team-id").arg(team);
            }
            if let Some(dir) = files_dir {
                cmd.arg("--files-dir").arg(dir);
            }
            if download_files {
                cmd.arg("--download-files");
            } else {
                cmd.env_remove("SLACK_TOKEN");
            }
            return Err(cmd.arg("--").arg(archive).exec())
                .context("launch Slack importer with Python 3.9+");
        }
        Action::Personas { profile_dir } => {
            let dir = match profile::directory(profile_dir) {
                Ok(dir) => dir,
                Err(err)
                    if err
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
                {
                    println!(
                        "No local personas. Export a paired agent profile from Agent Channels."
                    );
                    return Ok(());
                }
                Err(err) => return Err(err),
            };
            println!("{}", profile::inventory(&dir)?);
            return Ok(());
        }
        Action::Run { provider } => provider,
    };
    let stream = match &provider {
        Provider::Claude(_) => Some(stream_agent::Kind::Claude),
        Provider::Adapter(_) => Some(stream_agent::Kind::Adapter),
        _ => None,
    };
    let (dir, configured, initiative, workspaces, mcp_bin, quiet_progress, codex_bin, codex_args) =
        match provider {
            Provider::Codex {
                profiles,
                profile_dir,
                initiative,
                workspaces,
                mcp_bin,
                quiet_progress,
                codex_bin,
                codex_args,
            } => {
                ensure!(
                    initiative
                        .as_ref()
                        .is_none_or(|s| !s.trim().is_empty() && s.len() <= 2048),
                    "provide an initiative goal up to 2048 bytes"
                );
                codex::check_app_server_args(&codex_bin, &codex_args).await?;
                let dir = profile::directory(profile_dir)?;
                let rooms = configuration(&dir, profiles)?;
                (
                    dir,
                    rooms,
                    initiative,
                    workspaces,
                    mcp_bin,
                    quiet_progress,
                    codex_bin,
                    codex_args,
                )
            }
            Provider::Claude(args) | Provider::Adapter(args) => {
                let dir = profile::directory(args.profile_dir)?;
                let kind = stream.expect("stream provider");
                let bin = match (args.provider_bin, kind) {
                    (Some(path), _) => path,
                    (None, stream_agent::Kind::Claude) => "claude".into(),
                    _ => anyhow::bail!("provide --provider-bin for the stream-json adapter"),
                };
                let (alias, p) = profile::load_for(&dir, &args.profile, kind.harness())?;
                (
                    dir,
                    BTreeMap::from([(alias, p)]),
                    None,
                    vec![args.workspace],
                    args.mcp_bin,
                    true,
                    bin,
                    args.args,
                )
            }
        };
    let names: Vec<_> = configured.keys().cloned().collect();
    let opts = Arc::new(Options {
        stream,
        rooms: names.clone(),
        workspace: workspace::Workspace::new(workspaces)?,
        joined: Default::default(),
        live_rooms: Default::default(),
        profile_dir: dir.clone(),
        quiet_progress,
        initiative,
        mcp: mcp_bin.unwrap_or_else(|| {
            std::env::current_exe()
                .ok()
                .and_then(|path| {
                    let companion = path.parent()?.join("agent-channels-mcp");
                    companion.is_file().then_some(companion)
                })
                .unwrap_or_else(|| "agent-channels-mcp".into())
        }),
        codex: codex_bin,
        codex_args,
    });
    let (changes, mut actions) = mpsc::channel(64);
    let mut app = Community {
        configured,
        active: HashMap::new(),
        owner: Default::default(),
        dir,
        opts,
        changes,
        tasks: JoinSet::new(),
    };
    for name in names {
        app.join(&name)?;
    }
    if stream.is_some() {
        eprintln!("Listening to authenticated owner DMs only. Type /help for commands.");
    } else {
        eprintln!(
            "Listening to channel messages, thread replies and owner DMs. Type /help for commands."
        );
    }
    // A terminal can stay open indefinitely. Its blocked read must never hold up shutdown.
    let (keys, mut lines) = mpsc::channel(16);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if keys.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut terminal = true;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = terminate.recv() => break,
            Some(action) = actions.recv() => {
                if let Err(e) = app.membership(action) { eprintln!("{e:#}"); }
            }
            done = app.tasks.join_next(), if !app.tasks.is_empty() => {
                if let Some(Ok((name, generation, result))) = done {
                    if app.active.get(&name).is_some_and(|r| r.generation == generation) {
                        app.active.remove(&name);
                        app.opts.live_rooms.remove(&name);
                        app.update_rooms();
                    }
                    if let Err(e) = result {
                        eprintln!("[{name}] stopped: {e:#}");
                        if app.active.is_empty() { return Err(e); }
                    }
                }
            }
            line = lines.recv(), if terminal => match line {
                Some(line) => match app.command(&line) {
                    Ok(false) => break,
                    Err(e) => eprintln!("{e:#}"),
                    Ok(true) => {}
                },
                None => terminal = false,
            }
        }
    }
    app.tasks.shutdown().await;
    Ok(())
}
