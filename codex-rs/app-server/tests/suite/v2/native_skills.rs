use anyhow::Result;
use app_test_support::TestAppServer;
use codex_app_server_protocol::JSONRPCError;
use codex_app_server_protocol::RequestId;
use pretty_assertions::assert_eq;
use serde_json::json;
use tempfile::TempDir;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::header;
use wiremock::matchers::method;
use wiremock::matchers::path;

const TOKEN: &str = "native-installer-token-012345678901234567890123";

#[tokio::test]
async fn native_skill_enable_failure_does_not_write_local_config() -> Result<()> {
    let native = MockServer::start().await;
    for (operation, response) in [
        (
            "handshake",
            ResponseTemplate::new(200).set_body_json(json!({
                "protocol": 2,
                "store_id": "test-store",
                "capabilities": ["native_skills_packages"]
            })),
        ),
        (
            "skills.bundled.ensure",
            ResponseTemplate::new(200).set_body_json(json!({"status": "committed"})),
        ),
        (
            "skills.package.list",
            ResponseTemplate::new(200).set_body_json(json!({
                "snapshot": 4,
                "packages": [{
                    "package_id": "demo",
                    "revision": 3,
                    "authority": "host",
                    "enabled": true,
                    "files": [{"path": "SKILL.md", "sha256": "unused"}]
                }]
            })),
        ),
    ] {
        Mock::given(method("POST"))
            .and(path(format!("/native/v2/{operation}")))
            .and(header("Authorization", format!("Bearer {TOKEN}")))
            .respond_with(response)
            .expect(1)
            .mount(&native)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/native/v2/skills.package.enable"))
        .and(header("Authorization", format!("Bearer {TOKEN}")))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&native)
        .await;

    let home = TempDir::new()?;
    let config_path = home.path().join("config.toml");
    let original = format!(
        r#"[memories.native_service]
endpoint = "{}/native/v2/"
bearer_token_env_var = "NATIVE_TEST_TOKEN"
installer_bearer_token_env_var = "NATIVE_INSTALLER_TOKEN"
store_id = "test-store"
"#,
        native.uri()
    );
    std::fs::write(&config_path, &original)?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .with_env_overrides(&[
            ("NATIVE_TEST_TOKEN", Some(TOKEN)),
            ("NATIVE_INSTALLER_TOKEN", Some(TOKEN)),
        ])
        .build()
        .await?;
    app.initialize().await?;

    let request = app
        .send_raw_request(
            "skills/config/write",
            Some(json!({"name": "demo", "enabled": false})),
        )
        .await?;
    let error: JSONRPCError = app
        .read_stream_until_error_message(RequestId::Integer(request))
        .await?;
    assert!(error.error.message.contains("native skill settings"));
    assert_eq!(std::fs::read_to_string(config_path)?, original);
    Ok(())
}
