use std::sync::Arc;
use std::time::Duration;

use codex_config::types::NativeMemoryServiceConfig;
use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::truncate_text;
use reqwest::Client;
use reqwest::Url;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::backend::*;

/// A selected native backend remains selected even if setup or requests fail.
/// No operation in this module can open the local memory directory.
#[derive(Clone)]
pub(crate) struct NativeMemoriesBackend(Arc<Result<Connection, String>>);

impl std::fmt::Debug for NativeMemoriesBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeMemoriesBackend([credentials redacted])")
    }
}

struct Connection {
    client: Client,
    endpoint: Url,
    token: String,
    store_id: String,
}

#[derive(Deserialize)]
struct Handshake {
    protocol: u32,
    store_id: String,
    capabilities: Vec<String>,
}

impl NativeMemoriesBackend {
    pub(crate) fn from_config(config: &NativeMemoryServiceConfig) -> Self {
        let token = std::env::var(&config.bearer_token_env_var)
            .map_err(|_| "missing native memory credential".to_string());
        Self(Arc::new(
            token.and_then(|token| Connection::new(config, token)),
        ))
    }

    async fn request<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> Result<T, MemoriesBackendError> {
        let connection = self
            .0
            .as_ref()
            .as_ref()
            .map_err(|err| MemoriesBackendError::NativeService(err.clone()))?;
        let handshake: Handshake = connection.post("handshake", &serde_json::json!({})).await?;
        if handshake.protocol != 2
            || handshake.store_id != connection.store_id
            || !["native_memory_read", "native_memory_note"]
                .iter()
                .all(|required| handshake.capabilities.iter().any(|cap| cap == required))
        {
            return Err(MemoriesBackendError::NativeService(
                "incompatible service identity or capabilities".into(),
            ));
        }
        connection.post(operation, request).await
    }

    pub(crate) async fn summary(&self) -> Result<ReadMemoryResponse, MemoriesBackendError> {
        self.request("memory.summary.read", &serde_json::json!({}))
            .await
    }
}

impl Connection {
    fn new(config: &NativeMemoryServiceConfig, token: String) -> Result<Self, String> {
        let endpoint =
            Url::parse(&config.endpoint).map_err(|_| "invalid native memory endpoint")?;
        // IP literals only: no DNS rebinding, inherited proxy, URL credentials,
        // redirect, or arbitrary host/path selected by model arguments.
        if endpoint.scheme() != "http"
            || endpoint.host_str() != Some("127.0.0.1")
            || endpoint.port().is_none()
            || endpoint.path() != "/native/v2/"
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || token.len() < 32
            || token.contains(['\r', '\n'])
            || config.store_id.is_empty()
        {
            return Err("invalid native memory service configuration".into());
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| "cannot initialize native memory client")?;
        Ok(Self {
            client,
            endpoint,
            token,
            store_id: config.store_id.clone(),
        })
    }

    async fn post<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> Result<T, MemoriesBackendError> {
        let url = self
            .endpoint
            .join(operation)
            .map_err(|_| MemoriesBackendError::NativeService("invalid operation".into()))?;
        let mut response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .json(request)
            .send()
            .await
            .map_err(|_| MemoriesBackendError::NativeService("service unavailable".into()))?;
        if !response.status().is_success() {
            return Err(MemoriesBackendError::NativeService(format!(
                "request rejected (HTTP {})",
                response.status().as_u16()
            )));
        }
        if operation == "memory.note.create"
            && response
                .headers()
                .get("X-RCA-Commit-Sequence")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .is_none()
        {
            return Err(MemoriesBackendError::NativeService(
                "missing commit receipt".into(),
            ));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| MemoriesBackendError::NativeService("incomplete response".into()))?
        {
            if body.len() + chunk.len() > 2 * 1024 * 1024 {
                return Err(MemoriesBackendError::NativeService(
                    "response too large".into(),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body)
            .map_err(|_| MemoriesBackendError::NativeService("invalid response".into()))
    }
}

impl MemoriesBackend for NativeMemoriesBackend {
    async fn add_ad_hoc_note(
        &self,
        request: AddAdHocMemoryNoteRequest,
    ) -> Result<AddAdHocMemoryNoteResponse, MemoriesBackendError> {
        self.request("memory.note.create", &request).await
    }

    async fn list(
        &self,
        request: ListMemoriesRequest,
    ) -> Result<ListMemoriesResponse, MemoriesBackendError> {
        self.request("memory.list", &request).await
    }

    async fn read(
        &self,
        request: ReadMemoryRequest,
    ) -> Result<ReadMemoryResponse, MemoriesBackendError> {
        let mut response: ReadMemoryResponse = self.request("memory.read", &request).await?;
        let content = truncate_text(
            &response.content,
            TruncationPolicy::Tokens(request.max_tokens),
        );
        response.truncated |= content != response.content;
        response.content = content;
        Ok(response)
    }

    async fn search(
        &self,
        request: SearchMemoriesRequest,
    ) -> Result<SearchMemoriesResponse, MemoriesBackendError> {
        self.request("memory.search", &request).await
    }
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
