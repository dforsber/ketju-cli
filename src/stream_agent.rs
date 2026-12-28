//! One private owner conversation, one bounded stream-json subprocess.
//! Ignore tool output, progress and intermediate text. Only a final result
//! may cross back into chat. Interrupted turns are never submitted twice.
use crate::{community::Options, profile::Profile};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{Duration, timeout},
};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Claude,
    Adapter,
}
impl Kind {
    pub fn harness(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Adapter => "other",
        }
    }
}
pub fn status(state: &str) {
    if std::env::var_os("KETJU_MANAGED_RUN").is_some() {
        println!("{}", json!({"ketju_run":state}));
    }
}

pub struct Session {
    _process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    id: Uuid,
}
impl Session {
    async fn start(kind: Kind, o: &Options, p: &Profile, dm: Uuid) -> Result<Self> {
        let workspace = o.workspace.as_ref().context("missing working directory")?;
        let mut path = workspace.state_path(&o.profile_dir, p, dm);
        path.set_extension(format!("{}.thread", kind.harness()));
        let prior = workspace.load(&path).await?;
        let id = prior.map(|s| s.0).unwrap_or_else(Uuid::new_v4);
        let mut cmd = Command::new(&o.codex);
        cmd.current_dir(&workspace.roots[0])
            .env_remove("KETJU_MANAGED_RUN");
        if kind == Kind::Claude {
            cmd.args([
                "-p",
                "--verbose",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
            ])
            .arg(if prior.is_some() {
                "--resume"
            } else {
                "--session-id"
            })
            .arg(id.to_string());
            if let Some(instructions) = &p.instructions {
                cmd.arg("--append-system-prompt").arg(instructions);
            }
        } else {
            cmd.env("KETJU_SESSION_ID", id.to_string())
                .env("KETJU_RESUME", if prior.is_some() { "1" } else { "0" });
        }
        let mut child = cmd
            .args(&o.codex_args)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(Self {
            input: child.stdin.take().context("stdin")?,
            output: BufReader::new(child.stdout.take().context("stdout")?),
            id,
            _process: child,
        })
    }

    async fn request(&mut self, body: &str) -> Result<String> {
        let mut row =
            serde_json::to_vec(&json!({"type":"user","message":{"role":"user","content":body}}))?;
        row.push(b'\n');
        self.input.write_all(&row).await?;
        self.input.flush().await?;
        loop {
            let mut line = Vec::new();
            (&mut self.output)
                .take(1024 * 1024)
                .read_until(b'\n', &mut line)
                .await?;
            ensure!(
                line.last() == Some(&b'\n'),
                "provider closed or oversized output"
            );
            let event: Value = serde_json::from_slice(&line)?;
            if event["type"] == "control_request" {
                bail!("interactive authorization required");
            }
            if event["type"] != "result" {
                continue;
            }
            ensure!(
                event["session_id"] == self.id.to_string()
                    && event["subtype"] == "success"
                    && event["is_error"] == false,
                "provider failed"
            );
            let text = event["result"].as_str().context("missing result")?;
            ensure!(!text.trim().is_empty() && text.encode_utf16().count() <= 8192);
            return Ok(text.to_owned());
        }
    }
}

pub async fn turn(
    session: &mut Option<Session>,
    kind: Kind,
    o: &Options,
    p: &Profile,
    dm: Uuid,
    body: &str,
) -> Result<String> {
    if session.is_none() {
        *session = Some(Session::start(kind, o, p, dm).await?);
    }
    let session = session.as_mut().context("missing provider")?;
    let result = timeout(Duration::from_secs(900), session.request(body)).await??;
    let workspace = o.workspace.as_ref().context("missing workspace")?;
    let path = workspace
        .state_path(&o.profile_dir, p, dm)
        .with_extension(format!("{}.thread", kind.harness()));
    workspace.save(&path, session.id).await?;
    status("ready");
    Ok(result)
}
