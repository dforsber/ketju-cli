// Both child protocols use one JSON object per line. Each response belongs
// to one request, including while a channel read is parked waiting for data.
use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
    task::JoinHandle,
};
#[derive(Default)]
struct Requests {
    closed: bool,
    waiting: HashMap<u64, oneshot::Sender<Value>>,
}
type Waiters = Arc<Mutex<Requests>>;
type Writer = Arc<AsyncMutex<ChildStdin>>;
pub struct Peer {
    stdin: Writer,
    waiters: Waiters,
    next: AtomicU64,
    reader: JoinHandle<()>,
    _child: Child,
    mcp: bool,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.reader.abort();
    }
}
async fn write(out: &Writer, msg: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(msg)?;
    bytes.push(b'\n');
    // Cancellation while waiting for the writer is harmless. Once writing
    // starts, finish this frame even if an optional context read times out.
    let mut pipe = out.clone().lock_owned().await;
    tokio::spawn(async move { pipe.write_all(&bytes).await })
        .await?
        .context("write child request")
}
impl Peer {
    pub fn spawn(cmd: &mut Command, mcp: bool) -> Result<(Self, mpsc::Receiver<Value>)> {
        Self::spawn_inner(cmd, mcp, false)
    }
    pub fn coding(cmd: &mut Command) -> Result<(Self, mpsc::Receiver<Value>)> {
        Self::spawn_inner(cmd, false, true)
    }
    async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        write(&self.stdin, &json!({"id":id,"result":result})).await
    }
    pub async fn answer(&self, id: &Value, result: Option<Value>) -> Result<()> {
        if let Some(result) = result {
            self.respond(id, result).await
        } else {
            write(&self.stdin,&json!({"id":id,"error":{"code":-32601,"message":"Unsupported coding client request"}})).await
        }
    }
    fn spawn_inner(
        cmd: &mut Command,
        mcp: bool,
        coding: bool,
    ) -> Result<(Self, mpsc::Receiver<Value>)> {
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| {
                let executable = std::path::Path::new(cmd.as_std().get_program()).display();
                if mcp {
                    format!("could not start MCP connector {executable}; install agent-channels-mcp on PATH or pass --mcp-bin with its executable path")
                } else {
                    format!("could not start Codex CLI {executable}; install codex on PATH or pass --codex-bin with its executable path")
                }
            })?;
        let stdin = Arc::new(AsyncMutex::new(child.stdin.take().unwrap()));
        let mut input = BufReader::new(child.stdout.take().unwrap());
        let waiters: Waiters = Default::default();
        let (events, rx) = mpsc::channel(64);
        let pending = waiters.clone();
        let replies = stdin.clone();
        let reader = tokio::spawn(async move {
            let mut line = Vec::new();
            loop {
                // read_until on its own can allocate without a limit.
                let Ok(chunk) = input.fill_buf().await else {
                    break;
                };
                if chunk.is_empty() {
                    break;
                }
                let end = chunk.iter().position(|b| *b == b'\n');
                let n = end.map_or(chunk.len(), |i| i + 1);
                if n + line.len() > 2 * 1024 * 1024 {
                    break;
                }
                line.extend_from_slice(&chunk[..n]);
                input.consume(n);
                if end.is_none() {
                    continue;
                }
                let Ok(msg) = serde_json::from_slice::<Value>(&line) else {
                    break;
                };
                line.clear();
                match (msg.get("id"), msg["method"].as_str()) {
                    (Some(_), Some(_)) if coding => {
                        if events.try_send(msg).is_err() {
                            break;
                        }
                    }
                    (Some(id), Some(_)) => {
                        let mut reject = json!({"id":id,"error":{"code":-32601,"message":"Unsupported client request"}});
                        if mcp {
                            reject["jsonrpc"] = json!("2.0");
                        }
                        if mcp && msg["method"] == "ping" {
                            reject = json!({"jsonrpc":"2.0","id":id,"result":{}});
                        }
                        if write(&replies, &reject).await.is_err() {
                            break;
                        }
                    }
                    (Some(id), None) => {
                        if let Some(tx) = id
                            .as_u64()
                            .and_then(|id| pending.lock().unwrap().waiting.remove(&id))
                        {
                            let _ = tx.send(msg);
                        }
                    }
                    (None, Some(method @ ("item/started" | "item/completed")))
                        if coding
                            && events.capacity() > 32
                            && crate::progress::phase(&msg["params"]["item"]).is_some() =>
                    {
                        let p = &msg["params"];
                        // Fixed operation labels are the only optional events queued.
                        // Leave capacity for tool calls and the authoritative turn result.
                        let _=events.try_send(json!({"method":method,"params":{"threadId":p["threadId"],"turnId":p["turnId"],"item":{"type":p["item"]["type"],"tool":p["item"]["tool"]}}}));
                    }
                    (None, Some("item/completed" | "turn/completed"))
                        if !mcp
                            && (msg["method"] == "turn/completed"
                                || msg["params"]["item"]["type"] == "agentMessage") =>
                    {
                        if events.try_send(msg).is_err() {
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let mut requests = pending.lock().unwrap();
            requests.closed = true;
            requests.waiting.clear();
        });
        Ok((
            Self {
                stdin,
                waiters,
                next: AtomicU64::new(1),
                reader,
                _child: child,
                mcp,
            },
            rx,
        ))
    }
    fn request(&self, method: &str, params: Value) -> Value {
        let mut msg = json!({"method":method,"params":params});
        if self.mcp {
            msg["jsonrpc"] = json!("2.0");
        }
        msg
    }
    pub async fn notify(&self, method: &str) -> Result<()> {
        write(&self.stdin, &self.request(method, json!({}))).await
    }
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        tokio::time::timeout(Duration::from_secs(60), self.wait(method, params))
            .await
            .with_context(|| format!("{method} timed out"))?
    }
    pub async fn wait(&self, method: &str, params: Value) -> Result<Value> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut requests = self.waiters.lock().unwrap();
            if requests.closed {
                return Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into());
            }
            requests.waiting.insert(id, tx);
        }
        struct Pending<'a>(&'a Waiters, u64);
        impl Drop for Pending<'_> {
            fn drop(&mut self) {
                self.0.lock().unwrap().waiting.remove(&self.1);
            }
        }
        let _pending = Pending(&self.waiters, id);
        let mut msg = self.request(method, params);
        msg["id"] = json!(id);
        write(&self.stdin, &msg).await?;
        let mut result = rx
            .await
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
            .context("local process disconnected")?;
        if let Some(error) = result.get("error") {
            bail!("{method} refused (code {})", error["code"])
        }
        result
            .get_mut("result")
            .map(Value::take)
            .ok_or_else(|| anyhow!("invalid {method} response"))
    }
}
