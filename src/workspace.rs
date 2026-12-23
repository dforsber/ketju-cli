//! Only a locally selected private workspace can run coding tools. Codex owns the
//! transcript. Ketju saves the thread ID scoped to the owner, DM and exact roots.
use crate::profile::Profile;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::oneshot;
use uuid::Uuid;

pub struct Workspace {
    pub roots: Vec<PathBuf>,
    directories: Vec<fs::File>,
    approvals: Mutex<BTreeMap<u64, oneshot::Sender<bool>>>,
    next: AtomicU64,
}
impl Workspace {
    pub fn new(paths: Vec<PathBuf>) -> Result<Option<Self>> {
        let mut roots = Vec::new();
        for path in paths {
            let path = path
                .canonicalize()
                .with_context(|| format!("open workspace {}", path.display()))?;
            ensure!(path.is_dir(), "workspace must be a directory");
            if !roots.contains(&path) {
                roots.push(path)
            }
        }
        if roots.is_empty() {
            return Ok(None);
        }
        roots[1..].sort();
        let directories = roots
            .iter()
            .map(fs::File::open)
            .collect::<std::io::Result<_>>()?;
        Ok(Some(Self {
            roots,
            directories,
            approvals: Default::default(),
            next: AtomicU64::new(1),
        }))
    }
    pub fn image(&self, path: &Path) -> Result<Value> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use rustix::fs::{Mode, OFlags, openat};
        use std::{io::Read, path::Component};
        let path = if path.is_absolute() {
            path.to_owned()
        } else {
            self.roots[0].join(path)
        };
        let (index, relative) = self
            .roots
            .iter()
            .enumerate()
            .find_map(|(i, root)| path.strip_prefix(root).ok().map(|rel| (i, rel)))
            .context("image must be inside an explicitly selected workspace")?;
        let mut dir = self.directories[index].try_clone()?;
        let mut parts = relative.components().peekable();
        while let Some(part) = parts.next() {
            let Component::Normal(name) = part else {
                anyhow::bail!("invalid image path")
            };
            let mut flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
            if parts.peek().is_some() {
                flags |= OFlags::DIRECTORY
            }
            dir = openat(&dir, name, flags, Mode::empty())?.into();
        }
        let info = dir.metadata()?;
        const LIMIT: u64 = 512 * 1024;
        ensure!(
            info.is_file() && info.len() > 0 && info.len() <= LIMIT,
            "choose a raster image up to 512 KiB"
        );
        let mut bytes = Vec::new();
        dir.take(LIMIT + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 == info.len(),
            "image changed during read"
        );
        Ok(
            json!({"filename":path.file_name().and_then(|n|n.to_str()).context("invalid image filename")?,"data":STANDARD.encode(bytes)}),
        )
    }
    pub fn params(&self, approval_policy: &Value) -> Value {
        json!({"cwd":self.roots[0], "runtimeWorkspaceRoots":self.roots, "sandbox":"workspace-write", "approvalPolicy":approval_policy, "approvalsReviewer":"user"})
    }
    pub fn state_path(&self, dir: &Path, p: &Profile, dm: Uuid) -> PathBuf {
        use std::{
            collections::hash_map::DefaultHasher,
            hash::{Hash, Hasher},
        };
        let mut h = DefaultHasher::new();
        self.roots.hash(&mut h);
        dir.join("ketju").join(format!(
            "{}-{}-{}-{}-{dm}-{:016x}.thread",
            p.owner,
            p.tenant,
            p.catalog,
            p.persona,
            h.finish()
        ))
    }
    pub async fn load(&self, path: &Path) -> Result<Option<(Uuid, bool)>> {
        let source = path.to_owned();
        let bytes = match tokio::task::spawn_blocking(move || fs::read(source)).await? {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let record: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            record["roots"] == json!(self.roots),
            "workspace roots have changed"
        );
        Ok(Some((
            serde_json::from_value(record["thread"].clone())?,
            record["post_to_channel"] == true,
        )))
    }
    pub async fn save(&self, path: &Path, thread: Uuid) -> Result<()> {
        let roots = self.roots.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut file =
                tempfile::NamedTempFile::new_in(path.parent().context("missing state directory")?)?;
            write!(
                file,
                "{}",
                json!({"roots":roots,"thread":thread,"post_to_channel":true})
            )?;
            file.as_file().sync_all()?;
            file.persist(&path)?;
            fs::File::open(path.parent().context("missing state directory")?)?.sync_all()?;
            Ok(())
        })
        .await?
    }
    pub fn resolve(&self, id: &str, allowed: bool) -> Result<()> {
        let id: u64 = id.parse().context("use the local approval number")?;
        self.approvals
            .lock()
            .unwrap()
            .remove(&id)
            .context("no pending request with that number")?
            .send(allowed)
            .map_err(|_| anyhow::anyhow!("request has ended"))
    }
    pub async fn approve(
        &self,
        method: &str,
        params: &Value,
        local_review: bool,
        notify: impl FnOnce(u64),
    ) -> Result<Value> {
        if !local_review {
            return Ok(approval_response(method, params, false));
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.approvals.lock().unwrap().insert(id, tx);
        struct Pending<'a>(&'a Workspace, u64);
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                self.0.approvals.lock().unwrap().remove(&self.1);
            }
        }
        let _pending = Pending(self, id);
        // Preserve the actual requested action, including any extra permission scope,
        // once. JSON escaping keeps untrusted commands out of terminal control sequences.
        let mut detail = params.clone();
        if let Some(fields) = detail.as_object_mut() {
            for field in [
                "threadId",
                "turnId",
                "itemId",
                "startedAtMs",
                "availableDecisions",
                "proposedExecpolicyAmendment",
            ] {
                fields.remove(field);
            }
            if fields.get("command").is_some_and(Value::is_string) {
                fields.remove("commandActions");
            }
        }
        eprintln!("[owner DM · workspace] Approval requested ({method})");
        if let Some(fields) = detail.as_object() {
            for (field, value) in fields {
                eprintln!("  {field}: {value}");
            }
        }
        eprintln!("Local decision: /allow {id} or /deny {id}");
        notify(id);
        let allowed = rx.await.unwrap_or(false);
        Ok(approval_response(method, params, allowed))
    }
}
fn approval_response(method: &str, params: &Value, allowed: bool) -> Value {
    if method == "item/permissions/requestApproval" {
        json!({"permissions":if allowed { params["permissions"].clone() } else {json!({})}, "scope":"turn"})
    } else {
        json!({"decision":if allowed {"accept"} else {"decline"}})
    }
}
