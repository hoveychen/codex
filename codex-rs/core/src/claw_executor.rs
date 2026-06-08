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
