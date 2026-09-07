use anyhow::Result;
use app_test_support::TestAppServer;
use app_test_support::to_response;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::UserInput;
use core_test_support::responses;
use pretty_assertions::assert_eq;
use serde_json::json;
use tempfile::TempDir;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

const TOKEN: &str = "native-test-credential-01234567890123456789";
const BACKGROUND_TOKEN: &str = "native-background-credential-01234567890123";

#[tokio::test]
async fn native_memory_reset_commits_service_before_clearing_local_projection() -> Result<()> {
    let native = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/native/v2/handshake"))
        .and(header(
            "Authorization",
            format!("Bearer {BACKGROUND_TOKEN}"),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "protocol": 2,
            "store_id": "test-store",
            "capabilities": ["native_memory_jobs", "native_memory_consolidation"]
        })))
        .expect(1)
        .mount(&native)
        .await;
    Mock::given(method("POST"))
        .and(path("/native/v2/memory.clear"))
        .and(header(
            "Authorization",
            format!("Bearer {BACKGROUND_TOKEN}"),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "committed"
        })))
        .expect(1)
        .mount(&native)
        .await;

    let home = TempDir::new()?;
    let memory_root = home.path().join("memories");
    std::fs::create_dir(&memory_root)?;
    std::fs::write(memory_root.join("memory_summary.md"), "LOCAL_SENTINEL")?;
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            r#"
[memories.native_service]
endpoint = "{native}/native/v2/"
bearer_token_env_var = "NATIVE_TEST_TOKEN"
background_bearer_token_env_var = "NATIVE_BACKGROUND_TOKEN"
store_id = "test-store"
"#,
            native = native.uri()
        ),
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .with_env_overrides(&[
            ("NATIVE_TEST_TOKEN", Some(TOKEN)),
            ("NATIVE_BACKGROUND_TOKEN", Some(BACKGROUND_TOKEN)),
        ])
        .build()
        .await?;
    app.initialize().await?;
    let reset = app.send_raw_request("memory/reset", None).await?;
    app.read_stream_until_response_message(RequestId::Integer(reset))
        .await?;
    assert!(
        std::fs::read_dir(memory_root)?.next().is_none(),
        "native reset left a local projection"
    );
    Ok(())
}

// Exercise public RPC, native tool dispatch, and model-visible summary/output.
// The local sentinel must never be read or overwritten, including after failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_memory_tools_and_summary_fail_closed() -> Result<()> {
    let model = responses::start_mock_server().await;
    let native = MockServer::start().await;
    let calls = [
        (
            "note-1",
            "add_ad_hoc_note",
            json!({"filename":"2026-09-06T01-02-03-native.md", "note":"native note"}),
        ),
        ("list-1", "list", json!({})),
        ("read-1", "read", json!({"path":"MEMORY.md"})),
        ("search-1", "search", json!({"queries":["canonical"]})),
    ];
    let mut events = vec![responses::ev_response_created("response-1")];
    for (id, name, args) in &calls {
        events.push(responses::ev_function_call_with_namespace(
            id,
            "memories",
            name,
            &args.to_string(),
        ));
    }
    events.push(responses::ev_completed("response-1"));
    let inference = responses::mount_sse_sequence(
        &model,
        vec![
            responses::sse(events),
            responses::sse(vec![
                responses::ev_assistant_message("msg-1", "Done"),
                responses::ev_completed("response-2"),
            ]),
            responses::sse(vec![
                responses::ev_function_call_with_namespace(
                    "note-failed",
                    "memories",
                    "add_ad_hoc_note",
                    &calls[0].2.to_string(),
                ),
                responses::ev_completed("response-3"),
            ]),
            responses::sse(vec![
                responses::ev_assistant_message("msg-2", "Unavailable"),
                responses::ev_completed("response-4"),
            ]),
        ],
    )
    .await;
    for (operation, body) in [
        (
            "handshake",
            json!({"protocol":2,"store_id":"test-store","capabilities":["native_memory_read","native_memory_note"]}),
        ),
        (
            "memory.summary.read",
            json!({"path":"memory_summary.md","start_line_number":1,"content":"CANONICAL_SUMMARY","truncated":false}),
        ),
        ("memory.note.create", json!({})),
        (
            "memory.list",
            json!({"path":null,"entries":[{"path":"MEMORY.md","entry_type":"file"}],"next_cursor":null,"truncated":false}),
        ),
        (
            "memory.read",
            json!({"path":"MEMORY.md","start_line_number":1,"content":"canonical registry","truncated":false}),
        ),
        (
            "memory.search",
            json!({"queries":["canonical"],"match_mode":{"type":"any"},"path":null,"matches":[{"path":"MEMORY.md","match_line_number":1,"content_start_line_number":1,"content":"canonical registry","matched_queries":["canonical"]}],"next_cursor":null,"truncated":false}),
        ),
    ] {
        Mock::given(method("POST"))
            .and(path(format!("/native/v2/{operation}")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("X-RCA-Commit-Sequence", "7")
                    .set_body_json(body),
            )
            .mount(&native)
            .await;
    }
    let home = TempDir::new()?;
    let memory_root = home.path().join("memories");
    std::fs::create_dir(&memory_root)?;
    std::fs::write(memory_root.join("memory_summary.md"), "LOCAL_SENTINEL")?;
    std::fs::write(
        home.path().join("config.toml"),
        format!(
            r#"
model = "mock-model"
model_provider = "mock_provider"
approval_policy = "never"
[model_providers.mock_provider]
name = "Mock"
base_url = "{model}/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
[features]
memories = true
[memories]
use_memories = true
dedicated_tools = true
generate_memories = true
[memories.native_service]
endpoint = "{native}/native/v2/"
bearer_token_env_var = "NATIVE_TEST_TOKEN"
background_bearer_token_env_var = "NATIVE_BACKGROUND_TOKEN"
store_id = "test-store"
"#,
            model = model.uri(),
            native = native.uri()
        ),
    )?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .with_env_overrides(&[
            ("NATIVE_TEST_TOKEN", Some(TOKEN)),
            ("NATIVE_BACKGROUND_TOKEN", Some(TOKEN)),
        ])
        .build()
        .await?;
    app.initialize().await?;
    let id = app
        .send_thread_start_request_with_auto_env(ThreadStartParams::default())
        .await?;
    let started: ThreadStartResponse = to_response(
        app.read_stream_until_response_message(RequestId::Integer(id))
            .await?,
    )?;
    for turn in 0..2 {
        if turn == 1 {
            // Simulate service failure without a localhost replacement backend.
            native.reset().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(503))
                .mount(&native)
                .await;
        }
        let id = app
            .send_turn_start_request(TurnStartParams {
                thread_id: started.thread.id.clone(),
                input: vec![UserInput::Text {
                    text: "Remember this and consult memory".into(),
                    text_elements: vec![],
                }],
                ..Default::default()
            })
            .await?;
        app.read_stream_until_response_message(RequestId::Integer(id))
            .await?;
        app.read_stream_until_notification_message("turn/completed")
            .await?;
        if turn == 0 {
            let requests = native.received_requests().await.expect("record requests");
            let note = requests
                .iter()
                .find(|r| r.url.path().ends_with("memory.note.create"))
                .expect("native note request");
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&note.body)?,
                json!({"call_id":"note-1","filename":"2026-09-06T01-02-03-native.md","note":"native note"})
            );
            assert!(
                requests
                    .iter()
                    .any(|r| r.url.path().ends_with("memory.read"))
            );
            assert!(
                requests
                    .iter()
                    .any(|r| r.url.path().ends_with("memory.list"))
            );
            assert!(
                requests
                    .iter()
                    .any(|r| r.url.path().ends_with("memory.search"))
            );
        }
    }
    let reset = app.send_raw_request("memory/reset", None).await?;
    let error = app
        .read_stream_until_error_message(RequestId::Integer(reset))
        .await?;
    assert!(
        error
            .error
            .message
            .contains("failed to clear native memory state")
    );
    assert_eq!(
        std::fs::read_to_string(memory_root.join("memory_summary.md"))?,
        "LOCAL_SENTINEL"
    );
    let requests = inference.requests();
    assert_eq!(requests.len(), 4);
    assert!(
        requests[0]
            .body_json()
            .to_string()
            .contains("CANONICAL_SUMMARY")
    );
    assert!(
        !requests[0]
            .body_json()
            .to_string()
            .contains("LOCAL_SENTINEL")
    );
    assert!(
        requests[1]
            .function_call_output("read-1")
            .to_string()
            .contains("canonical registry")
    );
    assert!(
        requests[3]
            .function_call_output("note-failed")
            .to_string()
            .contains("native memory service")
    );
    assert_eq!(
        std::fs::read_to_string(memory_root.join("memory_summary.md"))?,
        "LOCAL_SENTINEL"
    );
    assert_eq!(std::fs::read_dir(&memory_root)?.count(), 1);
    Ok(())
}
