use std::time::Duration;

use anyhow::Context;
use codex_config::types::NativeMemoryServiceConfig;
use codex_protocol::ThreadId;
use reqwest::Client;
use reqwest::Url;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
struct Receipt {
    status: String,
    #[serde(default)]
    error: String,
}

pub(crate) async fn record(
    config: &NativeMemoryServiceConfig,
    thread_ids: &[ThreadId],
) -> anyhow::Result<()> {
    let token_env = config
        .background_bearer_token_env_var
        .as_deref()
        .context("missing native background credential setting")?;
    let token = std::env::var(token_env).context("missing native background credential")?;
    record_with_token(config, token, thread_ids).await
}

async fn record_with_token(
    config: &NativeMemoryServiceConfig,
    token: String,
    thread_ids: &[ThreadId],
) -> anyhow::Result<()> {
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
        .context("cannot initialize native memory usage client")?;
    let job_ids = thread_ids
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut response = client
        .post(
            endpoint
                .join("memory.usage.record")
                .context("invalid native usage operation")?,
        )
        .bearer_auth(token)
        .json(&serde_json::json!({
            "request_id": format!("usage-{}", Uuid::new_v4()),
            "job_ids": job_ids,
        }))
        .send()
        .await
        .context("native memory service unavailable")?
        .error_for_status()
        .context("native memory usage rejected")?;
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .context("incomplete native usage response")?
    {
        if body.len() + chunk.len() > 2 * 1024 * 1024 {
            anyhow::bail!("native memory usage response too large");
        }
        body.extend_from_slice(&chunk);
    }
    let receipt: Receipt =
        serde_json::from_slice(&body).context("invalid native memory usage response")?;
    if receipt.status != "committed" || !receipt.error.is_empty() {
        anyhow::bail!(
            "native memory usage transaction rejected: {}",
            receipt.error
        );
    }
    Ok(())
}

#[cfg(test)]
#[path = "native_memory_usage_tests.rs"]
mod tests;
