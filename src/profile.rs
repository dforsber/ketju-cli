use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::Read,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uuid::Uuid;

#[derive(Clone, Deserialize)]
pub struct Profile {
    pub profile: String,
    pub handle: String,
    pub owner: Uuid,
    pub persona: Uuid,
    pub catalog: Uuid,
    pub tenant: u32,
    pub channel: Uuid,
    pub instructions: Option<String>,
    pub audience: Option<String>,
    pub harness: Option<String>,
    connect: String,
    access: String,
}
pub fn name(s: &str) -> bool {
    (1..=31).contains(&s.len())
        && s.as_bytes()[0].is_ascii_lowercase()
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'-' | b'_'))
}
fn private(meta: &fs::Metadata) -> Result<()> {
    ensure!(
        meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "profile and state must be private to the current OS user"
    );
    Ok(())
}
pub fn directory(custom: Option<PathBuf>) -> Result<PathBuf> {
    let dir = match custom {
        Some(dir) => std::path::absolute(dir)?,
        None => PathBuf::from(std::env::var_os("HOME").context("missing home directory")?)
            .join(".agent-channels"),
    };
    let meta = dir
        .symlink_metadata()
        .context("save the agent profile in Agent Channels first")?;
    ensure!(meta.is_dir(), "invalid profile directory");
    private(&meta)?;
    Ok(dir)
}
pub fn load(dir: &Path, spec: &str) -> Result<(String, Profile)> {
    load_for(dir, spec, "codex")
}
pub fn load_for(dir: &Path, spec: &str, harness: &str) -> Result<(String, Profile)> {
    let (alias, id) = spec.split_once('=').unwrap_or((spec, spec));
    ensure!(
        name(alias) && name(id),
        "use a profile name or room=profile"
    );
    let profile = read_export(dir, id)?;
    ensure!(
        profile.audience.is_none(),
        "choose an on-demand public channel profile"
    );
    ensure!(
        profile
            .harness
            .as_deref()
            .is_none_or(|h| h == harness || (h == "other" && harness == "codex")),
        "select a matching agent profile"
    );
    Ok((alias.into(), profile))
}

fn read_export(dir: &Path, id: &str) -> Result<Profile> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(format!("{id}.json")))
        .with_context(|| format!("open saved profile {id}"))?;
    let meta = f.metadata()?;
    private(&meta)?;
    ensure!(
        meta.is_file() && meta.len() <= 32768,
        "invalid profile file"
    );
    let profile: Profile =
        serde_json::from_reader(f.take(32769)).context("invalid exported profile")?;
    ensure!(
        profile.profile == id
            && name(&profile.handle)
            && profile.persona != profile.owner
            && profile.access == "delegated"
            && profile.connect == "on-demand"
            && matches!(profile.audience.as_deref(), None | Some("owner_dm")),
        "invalid on-demand agent profile"
    );
    Ok(profile)
}

/// Listing only inspects local export files. The write and pairing grants are
/// evaluated by MCP when the operator chooses a profile to run.
pub fn inventory(dir: &Path) -> Result<String> {
    let mut groups = std::collections::BTreeMap::new();
    let mut skipped = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|v| v.to_str()) != Some("json") {
            continue;
        }
        let Some(id) = path
            .file_stem()
            .and_then(|v| v.to_str())
            .filter(|v| name(v))
        else {
            continue;
        };
        if !entry.file_type()?.is_file() {
            continue;
        }
        let Ok(profile) = read_export(dir, id) else {
            skipped += 1;
            continue;
        };
        let harness = match profile.harness.as_deref() {
            Some("codex") => "Codex",
            Some("claude") => "Claude",
            _ => "any harness",
        };
        let conversation = if profile.audience.is_some() {
            "owner DM"
        } else {
            "channel"
        };
        let key = (
            profile.handle,
            profile.owner,
            profile.tenant,
            profile.catalog,
            profile.persona,
        );
        groups
            .entry(key)
            .or_insert_with(Vec::new)
            .push(format!("  {id}  ({harness}, {conversation})"));
    }
    let mut lines = Vec::new();
    for ((handle, ..), mut profiles) in groups {
        lines.push(format!("@{handle}"));
        profiles.sort();
        lines.extend(profiles);
    }
    if lines.is_empty() {
        lines.push("No local personas. Export a paired agent profile from Agent Channels.".into());
    }
    if skipped > 0 {
        lines.push(format!(
            "Skipped {skipped} unreadable or invalid profile file(s)."
        ));
    }
    Ok(lines.join("\n"))
}

pub fn session_lock(dir: &Path, p: &Profile) -> Result<File> {
    scoped_lock(dir, p, &p.channel.to_string())
}
pub fn owner_lock(dir: &Path, p: &Profile) -> Result<File> {
    scoped_lock(dir, p, "owner-dm")
}
fn scoped_lock(dir: &Path, p: &Profile, conversation: &str) -> Result<File> {
    let scope = dir.join("ketju");
    match DirBuilder::new().mode(0o700).create(&scope) {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => return Err(e.into()),
        _ => {}
    }
    let meta = scope.symlink_metadata()?;
    ensure!(meta.is_dir(), "invalid state directory");
    private(&meta)?;
    let path = scope.join(format!(
        "{}-{}-{}-{}-{}.lock",
        p.owner, p.tenant, p.catalog, p.persona, conversation
    ));
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !f.metadata()?.is_file() {
        bail!("invalid lock file")
    }
    private(&f.metadata()?)?;
    f.try_lock()
        .context("this persona already follows that channel in another Ketju session")?;
    Ok(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs::Permissions,
        os::unix::fs::{PermissionsExt, symlink},
    };

    #[test]
    fn inventory_groups_exports_and_ignores_links_and_private_state() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let mut export = serde_json::json!({
            "profile":"day","handle":"buddy","owner":Uuid::new_v4(),"persona":Uuid::new_v4(),
            "catalog":Uuid::new_v4(),"channel":Uuid::new_v4(),"tenant":1,
            "connect":"on-demand","access":"delegated","harness":"codex","instructions":"private note"
        });
        let save = |id: &str, data: &serde_json::Value| {
            let path = dir.join(format!("{id}.json"));
            fs::write(&path, data.to_string()).unwrap();
            fs::set_permissions(path, Permissions::from_mode(0o600)).unwrap();
        };
        save("day", &export);
        export["profile"] = "night".into();
        export["audience"] = "owner_dm".into();
        export["harness"] = "claude".into();
        save("night", &export);
        symlink(dir.join("day.json"), dir.join("link.json")).unwrap();
        fs::write(dir.join(".state.json"), "private data").unwrap();
        let listing = inventory(dir).unwrap();
        assert_eq!(
            listing,
            "@buddy\n  day  (Codex, channel)\n  night  (Claude, owner DM)"
        );
        fs::set_permissions(dir.join("day.json"), Permissions::from_mode(0o644)).unwrap();
        let listing = inventory(dir).unwrap();
        assert!(!listing.contains("  day"));
        assert!(listing.contains("Skipped 1"));
    }

    #[test]
    fn only_reads_private_public_profiles_for_one_persona() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let p = dir.join("buddy.json");
        let mut profile = serde_json::json!({
            "profile":"buddy","handle":"buddy","owner":Uuid::new_v4(),"persona":Uuid::new_v4(),
            "catalog":Uuid::new_v4(),"channel":Uuid::new_v4(),"tenant":1,
            "connect":"on-demand","access":"delegated"
        });
        fs::write(&p, profile.to_string()).unwrap();
        fs::set_permissions(&p, Permissions::from_mode(0o644)).unwrap();
        assert!(load(dir, "buddy").is_err());
        fs::set_permissions(&p, Permissions::from_mode(0o600)).unwrap();
        assert!(load(dir, "../buddy").is_err());
        symlink(&p, dir.join("link.json")).unwrap();
        assert!(load(dir, "link").is_err());
        assert!(load(dir, "alpha=buddy").is_ok());
        assert!(
            crate::configuration(dir, vec!["alpha=buddy".into(), "beta=buddy".into()]).is_err()
        );
        profile["audience"] = serde_json::json!("owner_dm");
        fs::write(p, profile.to_string()).unwrap();
        assert!(load(dir, "alpha=buddy").is_err());
    }
}
