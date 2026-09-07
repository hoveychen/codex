use std::marker::PhantomData;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use pretty_assertions::assert_eq;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::path;

use super::*;

const TOKEN: &str = "native-installer-token-012345678901234567890123";

fn provider(server: &MockServer) -> NativeSkillProvider {
    let config = NativeMemoryServiceConfig {
        endpoint: format!("{}/native/v2/", server.uri()),
        bearer_token_env_var: "unused".into(),
        background_bearer_token_env_var: None,
        installer_bearer_token_env_var: Some("unused".into()),
        store_id: "store-1".into(),
    };
    NativeSkillProvider {
        connection: Connection::new(&config, TOKEN.into()),
        bundled_skills_enabled: true,
        bundled_ready: Arc::new(OnceCell::new()),
    }
}

async fn mount_native_skill(server: &MockServer) {
    Mock::given(path("/native/v2/handshake"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "protocol": 2,
            "store_id": "store-1",
            "capabilities": ["native_skills_packages"]
        })))
        .mount(server)
        .await;
    Mock::given(path("/native/v2/skills.bundled.ensure"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "status": "committed"
        })))
        .mount(server)
        .await;
    let skill = "---\nname: demo\ndescription: Native demo.\n---\n\nUse it.\n";
    let hash = sha256_hex(skill.as_bytes());
    Mock::given(path("/native/v2/skills.package.list"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "snapshot": 9,
            "packages": [{
                "package_id": "demo",
                "revision": 7,
                "authority": "host",
                "enabled": true,
                "files": [{"path": "SKILL.md", "sha256": hash}]
            }]
        })))
        .mount(server)
        .await;
    Mock::given(path("/native/v2/skills.package.read"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "package_id": "demo",
            "revision": 7,
            "authority": "host",
            "path": "SKILL.md",
            "content_base64": STANDARD.encode(skill),
            "sha256": hash
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn catalog_and_read_bind_native_revision_and_authority() {
    let server = MockServer::start().await;
    mount_native_skill(&server).await;
    let provider = provider(&server);
    let catalog = provider
        .list(SkillListQuery {
            turn_id: "turn".into(),
            executor_roots: Vec::new(),
            resolved_executor_roots: Vec::new(),
            host_snapshot: None,
            include_host_skills: true,
            include_bundled_skills: true,
            include_orchestrator_skills: false,
            mcp_resources: None,
            executor_capability_discovery: None,
        })
        .await
        .expect("native catalog");
    assert_eq!(catalog.entries.len(), 1);
    let entry = &catalog.entries[0];
    assert_eq!(entry.id, SkillPackageId("demo".into()));
    assert_eq!(
        entry.authority,
        SkillAuthority::new(SkillSourceKind::Host, "host")
    );
    assert_eq!(
        entry.main_prompt,
        SkillResourceId::new("native-skill:host:demo:7:SKILL.md")
    );

    let result = provider
        .read(SkillReadRequest {
            _lifetime: PhantomData,
            authority: entry.authority.clone(),
            package: entry.id.clone(),
            resource: entry.main_prompt.clone(),
            resolved_executor_roots: Vec::new(),
            sandbox: None,
            host_snapshot: None,
            mcp_resources: None,
        })
        .await
        .expect("native read");
    assert_eq!(result.resource, entry.main_prompt);
    assert!(result.contents.contains("Native demo."));

    let requests = server.received_requests().await.expect("recorded requests");
    let reads = requests
        .iter()
        .filter(|request| request.url.path() == "/native/v2/skills.package.read")
        .collect::<Vec<_>>();
    assert_eq!(reads.len(), 2);
    assert!(reads.iter().all(|request| {
        serde_json::from_slice::<serde_json::Value>(&request.body)
            .is_ok_and(|body| body["revision"] == 7 && body["package_id"] == "demo")
    }));
}

#[tokio::test]
async fn read_rejects_authority_rewrite_before_network_access() {
    let server = MockServer::start().await;
    let provider = provider(&server);
    let error = provider
        .read(SkillReadRequest {
            _lifetime: PhantomData,
            authority: SkillAuthority::new(SkillSourceKind::Host, "executor"),
            package: SkillPackageId("demo".into()),
            resource: SkillResourceId::new("native-skill:host:demo:7:SKILL.md"),
            resolved_executor_roots: Vec::new(),
            sandbox: None,
            host_snapshot: None,
            mcp_resources: None,
        })
        .await
        .expect_err("rewritten authority must fail");
    assert_eq!(
        error,
        SkillProviderError::new("native skill resource does not match its authority or package")
    );
    assert_eq!(
        server
            .received_requests()
            .await
            .expect("recorded requests")
            .len(),
        0
    );
}
