use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use codex_config::types::NativeMemoryServiceConfig;
use reqwest::Client;
use reqwest::Url;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

#[derive(Clone)]
pub(crate) struct NativeMemoryClient(Arc<Connection>);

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

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct NativeJob {
    pub(crate) job_id: String,
    pub(crate) kind: String,
    pub(crate) revision: u64,
    pub(crate) status: String,
    #[serde(default)]
    pub(crate) input_version: String,
    #[serde(default)]
    pub(crate) input_watermark: i64,
    #[serde(default)]
    pub(crate) lease_token: String,
    #[serde(default)]
    pub(crate) transaction_id: String,
    pub(crate) memory_generation: u64,
    #[serde(default)]
    pub(crate) selected_revisions: BTreeMap<String, u64>,
}

#[derive(Debug, Deserialize)]
struct NativeReceipt {
    status: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    jobs: Vec<NativeJob>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct NativeProjection {
    pub(crate) commit_sequence: u64,
    pub(crate) memory_generation: u64,
    pub(crate) jobs: Vec<NativeJob>,
    #[serde(default)]
    pub(crate) resources: Vec<NativeResource>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub(crate) struct NativeResource {
    pub(crate) domain: String,
    pub(crate) key: String,
    pub(crate) revision: u64,
    #[serde(default)]
    pub(crate) content_base64: String,
    #[serde(default)]
    pub(crate) deleted: bool,
}

impl NativeMemoryClient {
    pub(crate) fn from_config(config: &NativeMemoryServiceConfig) -> anyhow::Result<Self> {
        let token_env = config
            .background_bearer_token_env_var
            .as_deref()
            .context("missing native background credential setting")?;
        let token = std::env::var(token_env).context("missing native background credential")?;
        Self::new(config, token)
    }

    pub(crate) fn new(config: &NativeMemoryServiceConfig, token: String) -> anyhow::Result<Self> {
        let endpoint = Url::parse(&config.endpoint).context("invalid native memory endpoint")?;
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
            anyhow::bail!("invalid native memory service configuration");
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .context("cannot initialize native memory client")?;
        Ok(Self(Arc::new(Connection {
            client,
            endpoint,
            token,
            store_id: config.store_id.clone(),
        })))
    }

    pub(crate) async fn check_capabilities(&self) -> anyhow::Result<()> {
        let handshake: Handshake = self.post("handshake", &serde_json::json!({})).await?;
        if handshake.protocol != 2
            || handshake.store_id != self.0.store_id
            || !["native_memory_jobs", "native_memory_consolidation"]
                .iter()
                .all(|required| handshake.capabilities.iter().any(|cap| cap == required))
        {
            anyhow::bail!("incompatible native memory service identity or capabilities");
        }
        Ok(())
    }

    pub(crate) async fn enqueue_stage1(
        &self,
        job_id: &str,
        input_fingerprint: &str,
        input_watermark: i64,
    ) -> anyhow::Result<NativeJob> {
        let receipt = self
            .receipt(
                "memory.stage1.enqueue",
                &serde_json::json!({
                    "request_id": request_id("enqueue"),
                    "job_id": job_id,
                    "input_version": input_fingerprint,
                    "input_watermark": input_watermark,
                }),
            )
            .await?;
        one_job(receipt)
    }

    pub(crate) async fn claim(
        &self,
        job_id: &str,
        lease_seconds: u32,
    ) -> anyhow::Result<NativeJob> {
        let receipt = self
            .receipt(
                "memory.job.claim",
                &serde_json::json!({
                    "request_id": request_id("claim"),
                    "job_id": job_id,
                    "lease_seconds": lease_seconds,
                }),
            )
            .await?;
        one_job(receipt)
    }

    pub(crate) async fn commit_stage1(
        &self,
        job: &NativeJob,
        raw_memory: &str,
        rollout_summary: &str,
    ) -> anyhow::Result<()> {
        self.receipt(
            "memory.stage1.commit",
            &serde_json::json!({
                "request_id": request_id("stage1"),
                "job_id": job.job_id,
                "lease_token": job.lease_token,
                "raw_memory": raw_memory,
                "rollout_summary": rollout_summary,
            }),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn heartbeat(
        &self,
        job: &NativeJob,
        lease_seconds: u32,
    ) -> anyhow::Result<NativeJob> {
        let receipt = self
            .receipt(
                "memory.job.heartbeat",
                &serde_json::json!({
                    "request_id": request_id("heartbeat"),
                    "job_id": job.job_id,
                    "lease_token": job.lease_token,
                    "lease_seconds": lease_seconds,
                }),
            )
            .await?;
        one_job(receipt)
    }

    pub(crate) async fn fail(&self, job: &NativeJob, reason: &str) -> anyhow::Result<()> {
        self.receipt(
            "memory.job.fail",
            &serde_json::json!({
                "request_id": request_id("fail"),
                "job_id": job.job_id,
                "lease_token": job.lease_token,
                "reason": reason,
            }),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn begin_phase2(
        &self,
        lease_seconds: u32,
        max_inputs: u32,
    ) -> anyhow::Result<NativeJob> {
        let receipt = self
            .receipt(
                "memory.phase2.begin",
                &serde_json::json!({
                    "request_id": request_id("phase2-begin"),
                    "lease_seconds": lease_seconds,
                    "max_inputs": max_inputs,
                }),
            )
            .await?;
        one_job(receipt)
    }

    pub(crate) async fn commit_phase2(
        &self,
        job: &NativeJob,
        memory: &str,
        summary: &str,
    ) -> anyhow::Result<()> {
        self.receipt(
            "memory.phase2.commit",
            &serde_json::json!({
                "request_id": request_id("phase2-commit"),
                "lease_token": job.lease_token,
                "transaction_id": job.transaction_id,
                "memory": memory,
                "summary": summary,
            }),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn projection(&self) -> anyhow::Result<NativeProjection> {
        self.post(
            "memory.projection",
            &serde_json::json!({"include_resources": false}),
        )
        .await
    }

    pub(crate) async fn retain(&self, max_unused_days: i64, limit: u32) -> anyhow::Result<()> {
        self.receipt(
            "memory.retention",
            &serde_json::json!({
                "request_id": request_id("retention"),
                "max_unused_days": max_unused_days,
                "limit": limit,
            }),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn clear(&self) -> anyhow::Result<()> {
        self.receipt(
            "memory.clear",
            &serde_json::json!({"request_id": request_id("clear")}),
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn resource(
        &self,
        domain: &str,
        key: &str,
        revision: u64,
    ) -> anyhow::Result<Option<NativeResource>> {
        let url = self
            .0
            .endpoint
            .join("memory.resource.read")
            .context("invalid operation")?;
        let response = self
            .0
            .client
            .post(url)
            .bearer_auth(&self.0.token)
            .json(&serde_json::json!({
                "domain": domain,
                "key": key,
                "revision": revision,
            }))
            .send()
            .await
            .context("native memory service unavailable")?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = response
            .error_for_status()
            .context("native memory request rejected")?;
        parse_response(response).await.map(Some)
    }

    async fn receipt(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> anyhow::Result<NativeReceipt> {
        let receipt: NativeReceipt = self.post(operation, request).await?;
        if receipt.status != "committed" || !receipt.error.is_empty() {
            anyhow::bail!("native memory transaction rejected: {}", receipt.error);
        }
        Ok(receipt)
    }

    async fn post<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> anyhow::Result<T> {
        let url = self
            .0
            .endpoint
            .join(operation)
            .context("invalid operation")?;
        let response = self
            .0
            .client
            .post(url)
            .bearer_auth(&self.0.token)
            .json(request)
            .send()
            .await
            .context("native memory service unavailable")?
            .error_for_status()
            .context("native memory request rejected")?;
        parse_response(response).await
    }
}

pub async fn clear_native_memory(config: &NativeMemoryServiceConfig) -> anyhow::Result<()> {
    let client = NativeMemoryClient::from_config(config)?;
    client.check_capabilities().await?;
    client.clear().await
}

async fn parse_response<T: DeserializeOwned>(mut response: reqwest::Response) -> anyhow::Result<T> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .context("incomplete native response")?
    {
        if body.len() + chunk.len() > 2 * 1024 * 1024 {
            anyhow::bail!("native memory response too large");
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).context("invalid native memory response")
}

fn request_id(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

fn one_job(mut receipt: NativeReceipt) -> anyhow::Result<NativeJob> {
    if receipt.jobs.len() != 1 {
        anyhow::bail!("native memory response did not contain exactly one job");
    }
    Ok(receipt.jobs.swap_remove(0))
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
