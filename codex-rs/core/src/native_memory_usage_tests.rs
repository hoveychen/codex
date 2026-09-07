use codex_config::types::NativeMemoryServiceConfig;
use codex_protocol::ThreadId;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::body_partial_json;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

use super::*;

const TOKEN: &str = "native-usage-token-012345678901234567890";

#[tokio::test]
async fn records_cited_thread_ids_with_background_identity() {
    let server = MockServer::start().await;
    let first = ThreadId::new();
    let second = ThreadId::new();
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.usage.record"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .and(body_partial_json(json!({
            "job_ids": [first.to_string(), second.to_string()]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "committed"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let config = NativeMemoryServiceConfig {
        endpoint: format!("{}/native/v2/", server.uri()),
        bearer_token_env_var: "unused".into(),
        background_bearer_token_env_var: Some("unused".into()),
        installer_bearer_token_env_var: None,
        store_id: "store-1".into(),
    };

    record_with_token(&config, TOKEN.into(), &[first, second])
        .await
        .expect("record native usage");
}
