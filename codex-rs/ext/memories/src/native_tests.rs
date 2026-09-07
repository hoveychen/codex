use super::*;
use pretty_assertions::assert_eq;
use serde_json::json;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::path;

fn backend(server: &MockServer) -> NativeMemoriesBackend {
    NativeMemoriesBackend(Arc::new(Connection::new(
        &NativeMemoryServiceConfig {
            endpoint: format!("{}/native/v2/", server.uri()),
            bearer_token_env_var: "unused".into(),
            background_bearer_token_env_var: None,
            installer_bearer_token_env_var: None,
            store_id: "store".into(),
        },
        "a".repeat(64),
    )))
}

async fn handshake(server: &MockServer, identity: &str, caps: &[&str]) {
    Mock::given(path("/native/v2/handshake"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"protocol":2,"store_id":identity,"capabilities":caps})),
        )
        .mount(server)
        .await;
}

#[tokio::test]
async fn refuses_wrong_identity_and_missing_capability_before_write() {
    for (identity, caps) in [
        ("other", vec!["native_memory_read", "native_memory_note"]),
        ("store", vec!["native_memory_read"]),
    ] {
        let server = MockServer::start().await;
        handshake(&server, identity, &caps).await;
        let result = backend(&server)
            .add_ad_hoc_note(AddAdHocMemoryNoteRequest {
                call_id: "call".into(),
                filename: "2026-09-06T01-02-03-note.md".into(),
                note: "note".into(),
            })
            .await;
        assert!(result.is_err());
        assert_eq!(
            server
                .received_requests()
                .await
                .expect("test operation should succeed")
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn applies_native_token_truncation_without_sending_token_budget() {
    let server = MockServer::start().await;
    handshake(
        &server,
        "store",
        &["native_memory_read", "native_memory_note"],
    )
    .await;
    let content = "long memory line\n".repeat(200);
    Mock::given(path("/native/v2/memory.read"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"path":"MEMORY.md","start_line_number":1,"content":content,"truncated":false}),
        ))
        .mount(&server)
        .await;
    let result = backend(&server)
        .read(ReadMemoryRequest {
            path: "MEMORY.md".into(),
            line_offset: 1,
            max_lines: None,
            max_tokens: 20,
        })
        .await
        .expect("test operation should succeed");
    assert_eq!(
        result,
        ReadMemoryResponse {
            path: "MEMORY.md".into(),
            start_line_number: 1,
            content: truncate_text(&content, TruncationPolicy::Tokens(20)),
            truncated: true,
        }
    );
    let requests = server
        .received_requests()
        .await
        .expect("test operation should succeed");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[1].body)
            .expect("test operation should succeed"),
        json!({"path":"MEMORY.md","line_offset":1,"max_lines":null})
    );
}

#[tokio::test]
async fn rejects_success_without_durable_note_receipt() {
    let server = MockServer::start().await;
    handshake(
        &server,
        "store",
        &["native_memory_read", "native_memory_note"],
    )
    .await;
    Mock::given(path("/native/v2/memory.note.create"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    let result = backend(&server)
        .add_ad_hoc_note(AddAdHocMemoryNoteRequest {
            call_id: "call".into(),
            filename: "2026-09-06T01-02-03-note.md".into(),
            note: "note".into(),
        })
        .await;
    assert!(
        result
            .expect_err("missing receipt must fail")
            .to_string()
            .contains("missing commit receipt")
    );
}

#[tokio::test]
async fn unavailable_summary_never_reads_local_sentinel() {
    use codex_utils_absolute_path::test_support::PathExt;
    let server = MockServer::start().await;
    let native = backend(&server);
    drop(server);
    let home = tempfile::tempdir().expect("test operation should succeed");
    std::fs::create_dir(home.path().join("memories")).expect("test operation should succeed");
    std::fs::write(
        home.path().join("memories/memory_summary.md"),
        "LOCAL_SECRET_SENTINEL",
    )
    .expect("test operation should succeed");
    let prompt =
        crate::prompts::build_memory_tool_developer_instructions(&home.path().abs(), Some(&native))
            .await
            .expect("test operation should succeed");
    assert!(prompt.contains("unavailable"));
    assert!(!prompt.contains("LOCAL_SECRET_SENTINEL"));
}

#[test]
fn rejects_external_redirectable_or_credentialed_endpoints() {
    for endpoint in [
        "http://example.com/native/v2/",
        "http://localhost:123/native/v2/",
        "http://127.0.0.1:123/other/",
        "http://user@127.0.0.1:123/native/v2/",
        "http://127.0.0.1:123/native/v2/?q=x",
    ] {
        assert!(
            Connection::new(
                &NativeMemoryServiceConfig {
                    endpoint: endpoint.into(),
                    bearer_token_env_var: "unused".into(),
                    background_bearer_token_env_var: None,
                    installer_bearer_token_env_var: None,
                    store_id: "store".into()
                },
                "x".repeat(64)
            )
            .is_err()
        );
    }
}
