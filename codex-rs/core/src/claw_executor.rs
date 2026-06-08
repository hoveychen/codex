//! Claw remote-executor client — claw-workspace Pattern-2 transport for codex.
//!
//! When `CLAW_EXECUTOR_URL` is set, the codex tool runtimes (shell, apply_patch)
//! forward execution to a claw-workspace `claw-executor` ("the hands") over the
//! claw Executor protocol instead of running locally under bwrap/landlock. The
//! codex app-server stays the brain (LLM + auth); data + file/process ops live
//! on the executor. Unset/empty `CLAW_EXECUTOR_URL` ⇒ stock local execution
//! (zero behavior change, clean rollback). See `CLAW-REMOTE-EXECUTOR.md`.
//!
//! Wire (matches `internal/executor` in claw-workspace): WebSocket, JSON frames.
//! First frame `BindRequest{session_id?, workdir, env?}`. Then per call
//! `Request{id, tool, args}` → `Response{id, content, isError, exitCode}`.
//! Plaintext (Text) frames for the local loopback case; the remote/relay
//! E2E-crypto layer (X25519 + AES-GCM) is a later phase.

use std::collections::BTreeMap;

use futures::SinkExt;
use futures::StreamExt;
use serde::Deserialize;
use serde::Serialize;
use tokio::net::TcpStream;
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// Env var carrying the executor WebSocket URL (`ws://` loopback locally,
/// `wss://` hub relay for the remote case). Unset/empty ⇒ stock local execution.
pub const CLAW_EXECUTOR_URL_ENV: &str = "CLAW_EXECUTOR_URL";

#[derive(Debug, thiserror::Error)]
pub enum ClawExecError {
    #[error("claw-executor websocket error: {0}")]
    Ws(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("claw-executor json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("claw-executor connection closed")]
    Closed,
}

/// First frame the brain sends after dialing in. Mirrors
/// `internal/executor.BindRequest`; only the fields codex sets are present —
/// LLM/account credentials are NEVER carried here (kept on the brain).
#[derive(Serialize)]
struct BindRequest {
    #[serde(rename = "session_id", skip_serializing_if = "String::is_empty")]
    session_id: String,
    workdir: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    env: BTreeMap<String, String>,
}

/// One forwarded tool call. Mirrors `internal/executor.Request`.
#[derive(Serialize)]
struct WireRequest<'a> {
    id: u64,
    tool: &'a str,
    args: serde_json::Value,
}

/// Tool result. Mirrors `internal/executor.Response`.
#[derive(Debug, Default, Deserialize)]
pub struct Response {
    #[serde(default)]
    pub id: u64,
    #[serde(default)]
    pub content: String,
    #[serde(default, rename = "isError")]
    pub is_error: bool,
    #[serde(default, rename = "exitCode")]
    pub exit_code: i32,
}

/// A bound connection to one claw-executor session. Created via [`connect`],
/// then driven with [`call`] per tool invocation. One client ≈ one codex
/// thread/session; the caller (tool runtimes) owns its lifecycle.
pub struct ClawExecutorClient {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    next_id: u64,
}

impl ClawExecutorClient {
    /// The configured executor URL, or `None` when Pattern-2 forwarding is off.
    pub fn url_from_env() -> Option<String> {
        std::env::var(CLAW_EXECUTOR_URL_ENV)
            .ok()
            .filter(|s| !s.is_empty())
    }

    /// Dials the executor and sends the session bind. `workdir` is the sandbox
    /// root the tools operate on; `env` is injected into the executor's shell.
    pub async fn connect(
        url: &str,
        session_id: &str,
        workdir: &str,
        env: BTreeMap<String, String>,
    ) -> Result<Self, ClawExecError> {
        let (ws, _resp) = connect_async(url).await?;
        let mut client = Self { ws, next_id: 1 };
        client
            .send_json(&BindRequest {
                session_id: session_id.to_string(),
                workdir: workdir.to_string(),
                env,
            })
            .await?;
        Ok(client)
    }

    /// Forwards one tool call (e.g. `bash`, `write`, `read`) and returns its
    /// response. Reads until the frame whose `id` matches the request — the v1
    /// wire is strictly 1:1 and ordered, but stale ids are skipped defensively.
    pub async fn call(
        &mut self,
        tool: &str,
        args: serde_json::Value,
    ) -> Result<Response, ClawExecError> {
        let id = self.next_id;
        self.next_id += 1;
        self.send_json(&WireRequest { id, tool, args }).await?;
        loop {
            match self.ws.next().await {
                Some(Ok(msg)) if msg.is_text() || msg.is_binary() => {
                    let resp: Response = serde_json::from_slice(msg.into_data().as_ref())?;
                    if resp.id == id {
                        return Ok(resp);
                    }
                }
                // ping / pong / close-frame metadata: ignore and keep reading.
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
                None => return Err(ClawExecError::Closed),
            }
        }
    }

    async fn send_json<T: Serialize>(&mut self, v: &T) -> Result<(), ClawExecError> {
        let s = serde_json::to_string(v)?;
        self.ws.send(Message::text(s)).await?;
        Ok(())
    }
}

/// Per-session client slot held in `SessionServices`. Lazily connects+binds on
/// first use and caches the connection so the executor's persistent bash shell
/// (cwd / exported vars across calls) survives. On a transport error the slot is
/// reset so the next call reconnects.
pub type ClawExecutorSlot = tokio::sync::Mutex<Option<ClawExecutorClient>>;

/// Forward one tool call through the session's executor slot, connecting+binding
/// on first use. `workdir`/`session_id` are used only on the first connect.
pub async fn forward(
    slot: &ClawExecutorSlot,
    url: &str,
    session_id: &str,
    workdir: &str,
    tool: &str,
    args: serde_json::Value,
) -> Result<Response, ClawExecError> {
    let mut guard = slot.lock().await;
    if guard.is_none() {
        *guard = Some(
            ClawExecutorClient::connect(url, session_id, workdir, BTreeMap::new()).await?,
        );
    }
    match guard.as_mut().expect("client present").call(tool, args).await {
        Ok(resp) => Ok(resp),
        Err(err) => {
            *guard = None; // drop the (possibly dead) client; reconnect next call
            Err(err)
        }
    }
}

/// Build the executor `bash` command string from codex's argv. codex usually
/// passes `[shell, -lc|-c, script, …]`; pass the script through directly so it
/// runs in the executor's persistent bash. Otherwise shell-quote the argv into a
/// single command.
pub fn bash_command_from_argv(argv: &[String]) -> String {
    if argv.len() >= 3 {
        let prog = std::path::Path::new(&argv[0])
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(argv[0].as_str());
        let is_shell = matches!(prog, "bash" | "sh" | "zsh");
        let is_c = matches!(argv[1].as_str(), "-c" | "-lc" | "-ic" | "-lic");
        if is_shell && is_c {
            return argv[2].clone();
        }
    }
    argv.iter()
        .map(|a| shell_single_quote(a))
        .collect::<Vec<_>>()
        .join(" ")
}

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// Map an executor [`Response`] into codex's `ExecToolCallOutput`. The executor
/// merges stdout+stderr into `content`; we surface it as stdout + aggregated.
pub fn response_to_exec_output(
    resp: Response,
) -> codex_protocol::exec_output::ExecToolCallOutput {
    use codex_protocol::exec_output::ExecToolCallOutput;
    use codex_protocol::exec_output::StreamOutput;
    let mut out = ExecToolCallOutput::default();
    out.exit_code = resp.exit_code;
    out.stdout = StreamOutput::new(resp.content.clone());
    out.aggregated_output = StreamOutput::new(resp.content);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bash_command_passes_through_dash_lc_script() {
        let argv = vec!["bash".into(), "-lc".into(), "echo hi && ls".into()];
        assert_eq!(bash_command_from_argv(&argv), "echo hi && ls");
    }

    #[test]
    fn bash_command_passes_through_absolute_shell() {
        let argv = vec!["/bin/bash".into(), "-c".into(), "pwd".into()];
        assert_eq!(bash_command_from_argv(&argv), "pwd");
    }

    #[test]
    fn bash_command_quotes_plain_argv() {
        let argv = vec!["ls".into(), "-la".into(), "a b".into()];
        assert_eq!(bash_command_from_argv(&argv), "'ls' '-la' 'a b'");
    }

    #[test]
    fn shell_single_quote_escapes_quotes() {
        assert_eq!(shell_single_quote("a'b"), r"'a'\''b'");
    }
}
