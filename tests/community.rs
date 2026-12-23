use std::{path::Path, process::Command};

#[test]
fn community_over_stdio() {
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/community.py");
    let status = Command::new("python3")
        .arg(suite)
        .arg(env!("CARGO_BIN_EXE_ketju"))
        .status()
        .expect("start community fixture");
    assert!(status.success());
}

#[test]
fn upgrade_broker_before_admission() {
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/upgrade.py");
    let status = Command::new("python3")
        .arg(suite)
        .arg(env!("CARGO_BIN_EXE_ketju"))
        .status()
        .expect("start broker upgrade fixture");
    assert!(status.success());
}

#[test]
fn scheduled_threads_over_stdio() {
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/scheduled_threads.py");
    assert!(
        Command::new("python3")
            .arg(suite)
            .arg(env!("CARGO_BIN_EXE_ketju"))
            .status()
            .expect("start scheduled thread fixture")
            .success()
    );
}

#[test]
fn private_recovery_over_stdio() {
    let suite = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/reliability.py");
    assert!(
        Command::new("python3")
            .arg(suite)
            .arg(env!("CARGO_BIN_EXE_ketju"))
            .status()
            .unwrap()
            .success()
    );
}
