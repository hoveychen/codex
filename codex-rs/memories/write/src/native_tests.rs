use super::*;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::body_partial_json;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

const TOKEN: &str = "background-native-token-00000000000000000000000000000000";

fn client(server: &MockServer) -> NativeMemoryClient {
    NativeMemoryClient::new(
        &NativeMemoryServiceConfig {
            endpoint: format!("{}/native/v2/", server.uri()),
            bearer_token_env_var: "unused".into(),
            background_bearer_token_env_var: Some("unused".into()),
            installer_bearer_token_env_var: None,
            store_id: "store-1".into(),
        },
        TOKEN.into(),
    )
    .expect("valid native client")
}

#[tokio::test]
async fn handshake_requires_service_identity_capabilities_and_background_identity() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/native/v2/handshake"))
        .and(header("authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "protocol": 2,
            "store_id": "store-1",
            "capabilities": ["native_memory_jobs", "native_memory_consolidation"]
        })))
        .expect(1)
        .mount(&server)
        .await;

    client(&server)
        .check_capabilities()
        .await
        .expect("compatible service");
}

#[tokio::test]
async fn handshake_rejects_missing_capability() {
    let server = MockServer::start().await;
    Mock::given(path("/native/v2/handshake"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "protocol": 2,
            "store_id": "store-1",
            "capabilities": ["native_memory_jobs"]
        })))
        .mount(&server)
        .await;

    let error = client(&server)
        .check_capabilities()
        .await
        .expect_err("missing consolidation capability must fail closed");
    assert!(
        error
            .to_string()
            .contains("incompatible native memory service")
    );
}

#[tokio::test]
async fn claim_sends_job_and_requires_exactly_one_committed_receipt() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.job.claim"))
        .and(body_partial_json(json!({
            "job_id": "thread-1",
            "lease_seconds": 90
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "committed",
            "jobs": [{
                "job_id": "thread-1",
                "kind": "stage1",
                "revision": 2,
                "status": "leased",
                "lease_token": "lease",
                "memory_generation": 4
            }]
        })))
        .expect(1)
        .mount(&server)
        .await;

    let job = client(&server).claim("thread-1", 90).await.expect("claim");
    assert_eq!(
        job,
        NativeJob {
            job_id: "thread-1".into(),
            kind: "stage1".into(),
            revision: 2,
            status: "leased".into(),
            input_version: String::new(),
            input_watermark: 0,
            lease_token: "lease".into(),
            transaction_id: String::new(),
            memory_generation: 4,
            selected_revisions: BTreeMap::new(),
        }
    );
}

#[tokio::test]
async fn maintenance_requests_are_background_transactions() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.retention"))
        .and(body_partial_json(
            json!({"max_unused_days": 30, "limit": 100}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "committed"
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.clear"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "committed"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let client = client(&server);
    client.retain(30, 100).await.expect("retain stage1");
    client.clear().await.expect("clear memory");
}

#[tokio::test]
async fn request_rejects_http_errors_and_oversized_responses() {
    let rejected = MockServer::start().await;
    Mock::given(path("/native/v2/memory.projection"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .mount(&rejected)
        .await;
    assert!(client(&rejected).projection().await.is_err());

    let oversized = MockServer::start().await;
    Mock::given(path("/native/v2/memory.projection"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 2 * 1024 * 1024 + 1]))
        .mount(&oversized)
        .await;
    let error = client(&oversized)
        .projection()
        .await
        .expect_err("oversized response must fail closed");
    assert!(error.to_string().contains("response too large"));
}
