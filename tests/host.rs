//! Exercise the real binary under an empty account with no tools on PATH.
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    os::unix::net::UnixStream,
    process::Command,
    time::Duration,
};

struct Host(tempfile::TempDir);
impl Host {
    fn cli(&self, command: &str) -> Value {
        let out = Command::new(env!("CARGO_BIN_EXE_ketju"))
            .env_clear()
            .env("HOME", self.0.path())
            .env("PATH", "/usr/bin:/bin")
            .env("LANG", "en_US.UTF-8")
            .args(["host", command])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
    fn request(&self, body: Value) -> (Value, UnixStream) {
        let mut s = UnixStream::connect(self.0.path().join(".agent-channels/.host")).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        writeln!(s, "{body}").unwrap();
        let mut response = vec![];
        loop {
            let mut b = [0];
            s.read_exact(&mut b).unwrap();
            if b == [10] {
                break;
            }
            response.push(b[0]);
        }
        (serde_json::from_slice(&response).unwrap(), s)
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        if let Ok(bytes) = std::fs::read(self.0.path().join(".agent-channels/.sessions.json"))
            && let Ok(Value::Array(jobs)) = serde_json::from_slice::<Value>(&bytes)
        {
            for job in jobs {
                if let Ok(mut s) = UnixStream::connect(self.0.path().join(".agent-channels/.host"))
                {
                    let _ = writeln!(s, "{}", json!({"op":"end_local","id":job["id"]}));
                    let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
                    let _ = s.read(&mut [0]);
                }
            }
        }
        if let Ok(mut s) = UnixStream::connect(self.0.path().join(".agent-channels/.host")) {
            let _ = writeln!(s, "{}", json!({"op":"stop"}));
        }
    }
}
fn read_until(s: &mut UnixStream, needle: &str) -> String {
    let mut bytes = Vec::new();
    loop {
        let mut len = [0; 4];
        s.read_exact(&mut len).unwrap();
        let n = u32::from_be_bytes(len) as usize;
        assert!(n <= 8192);
        let start = bytes.len();
        bytes.resize(start + n, 0);
        s.read_exact(&mut bytes[start..]).unwrap();
        if String::from_utf8_lossy(&bytes[start.saturating_sub(needle.len())..]).contains(needle) {
            return String::from_utf8_lossy(&bytes).into_owned();
        }
        if bytes.len() > 128 * 1024 {
            bytes.drain(..65536);
        }
    }
}
#[test]
fn detached_ghostty_shell_survives_host_loss() {
    let dir = tempfile::Builder::new().prefix("kh").tempdir().unwrap();
    let host = Host(dir);
    let status = host.cli("start");
    assert_eq!(status["gateway_configured"], false);
    assert_eq!(status["gateway"], 0);
    assert_eq!(status["host"], host.cli("start")["host"]);
    let scope = "a".repeat(64);
    let id = host
        .request(json!({"op":"open","scope":scope,"create":true}))
        .0["id"]
        .clone();
    assert!(id.is_string());
    assert_eq!(
        host.request(json!({"op":"replace_ended","id":id,"scope":scope}))
            .0["denied"],
        true
    );
    let attach = || host.request(json!({"op":"attach","scope":scope,"id":id}));
    let (reply, mut s) = attach();
    assert_eq!(reply["attached"], true);
    assert_eq!(reply["grid"], json!([96, 28]));
    for (cols, rows) in [(165, 52), (53, 18), (174, 61)] {
        writeln!(s, "{}", json!({"op":"resize","cols":cols,"rows":rows})).unwrap();
        writeln!(s, "{}", json!({"op":"local","text":"stty size\r"})).unwrap();
        read_until(&mut s, &format!("{rows} {cols}\r\n"));
    }
    writeln!(s,"{}",json!({"op":"local","text":"echo before-$$-done; sleep 1; yes 0123456789abcdefghijklmno | head -c 4194304; echo; echo after-$$-ok; touch finished\r"})).unwrap();
    let text = read_until(&mut s, "-done\r\n");
    let pid = text
        .split("-done\r\n")
        .next()
        .unwrap()
        .rsplit("before-")
        .next()
        .unwrap()
        .parse::<u32>()
        .unwrap();
    // An unresponsive viewer cannot stall a noisy application.
    for _ in 0..400 {
        if host.0.path().join("finished").exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(host.0.path().join("finished").exists());
    std::thread::sleep(Duration::from_millis(3200));
    read_until(&mut s, &format!("after-{pid}-ok"));
    writeln!(
        s,
        "{}",
        json!({"op":"local","text":"echo recovered-$$-ok\r"})
    )
    .unwrap();
    read_until(&mut s, &format!("recovered-{pid}-ok"));
    assert_eq!(host.cli("stop")["stopping"], true);
    drop(s);
    std::thread::sleep(Duration::from_millis(100));
    assert_ne!(status["host"], host.cli("start")["host"]);
    let (reply, mut s) = attach();
    assert_eq!(reply["attached"], true);
    assert_eq!(reply["grid"], json!([174, 61]));
    read_until(&mut s, &format!("recovered-{pid}-ok"));
    writeln!(s, "{}", json!({"op":"remote","text":"denied"})).unwrap();
    let mut b = [0];
    assert_eq!(s.read(&mut b).unwrap(), 0);
    assert_eq!(
        host.request(json!({"op":"end","scope":"b".repeat(64),"id":id}))
            .0["denied"],
        true
    );
    assert_eq!(
        host.request(json!({"op":"end","scope":scope,"id":id})).0["ended"],
        true
    );
    assert_eq!(host.cli("sessions")["sessions"], json!([]));
}
