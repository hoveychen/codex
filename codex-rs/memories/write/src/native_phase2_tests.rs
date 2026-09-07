use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use codex_config::types::NativeMemoryServiceConfig;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::body_partial_json;
use wiremock::matchers::method;
use wiremock::matchers::path;

use super::*;

const TOKEN: &str = "background-native-token-01234567890123456789";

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
    .expect("native client")
}

async fn mount_resource(
    server: &MockServer,
    domain: &str,
    key: &str,
    revision: u64,
    content: &str,
) {
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.resource.read"))
        .and(body_partial_json(json!({
            "domain": domain,
            "key": key,
            "revision": revision
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "domain": domain,
            "key": key,
            "revision": revision.max(1),
            "content_base64": STANDARD.encode(content),
            "deleted": false
        })))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn build_input_reads_only_bound_revisions() {
    let server = MockServer::start().await;
    mount_resource(&server, "memory.artifact", "MEMORY.md", 0, "current memory").await;
    mount_resource(
        &server,
        "memory.artifact",
        "memory_summary.md",
        0,
        "v1\ncurrent summary",
    )
    .await;
    mount_resource(&server, "memory.stage1", "raw/thread.md", 2, "raw input").await;
    mount_resource(
        &server,
        "memory.stage1",
        "summary/thread.md",
        3,
        "summary input",
    )
    .await;
    let selected_revisions = BTreeMap::from([
        ("memory.stage1/raw/thread.md".into(), 2),
        ("memory.stage1/summary/thread.md".into(), 3),
    ]);
    let job = NativeJob {
        job_id: "global".into(),
        kind: "phase2".into(),
        revision: 4,
        status: "leased".into(),
        input_version: String::new(),
        input_watermark: 0,
        lease_token: "lease".into(),
        transaction_id: "transaction".into(),
        memory_generation: 8,
        selected_revisions,
    };
    let projection = NativeProjection {
        commit_sequence: 12,
        memory_generation: 8,
        jobs: vec![job.clone()],
        resources: vec![],
    };

    let input = build_input(&client(&server), &projection, &job)
        .await
        .expect("bound input");
    assert_eq!(input.current_memory, "current memory");
    assert_eq!(input.current_summary, "v1\ncurrent summary");
    assert_eq!(input.stage1.len(), 2);
    assert_eq!(input.stage1[0].key, "memory.stage1/raw/thread.md");
    assert_eq!(input.stage1[0].content, "raw input");
    assert_eq!(input.stage1[1].key, "memory.stage1/summary/thread.md");
    assert_eq!(input.stage1[1].content, "summary input");
}

#[tokio::test]
async fn build_input_rejects_changed_generation_before_reading() {
    let server = MockServer::start().await;
    let job = NativeJob {
        job_id: "global".into(),
        kind: "phase2".into(),
        revision: 1,
        status: "leased".into(),
        input_version: String::new(),
        input_watermark: 0,
        lease_token: "lease".into(),
        transaction_id: "transaction".into(),
        memory_generation: 2,
        selected_revisions: BTreeMap::new(),
    };
    let projection = NativeProjection {
        commit_sequence: 3,
        memory_generation: 4,
        jobs: vec![job.clone()],
        resources: vec![],
    };

    let error = match build_input(&client(&server), &projection, &job).await {
        Ok(_) => panic!("generation mismatch accepted"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("generation changed"));
}
