use std::process::Command;

#[test]
fn slack_export_to_private_bundle() {
    assert!(
        Command::new("python3")
            .args([
                "-I",
                "-B",
                "tests/slack_import.py",
                env!("CARGO_BIN_EXE_ketju")
            ])
            .status()
            .expect("run Slack import tests")
            .success()
    );
}
