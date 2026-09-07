use std::fmt::Write;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use codex_config::types::NativeMemoryServiceConfig;
use codex_skills::embedded_system_skill_packages;
use codex_skills::embedded_system_skills_fingerprint;
use codex_skills::parse_skill_frontmatter_metadata;
use reqwest::Client;
use reqwest::Url;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::Digest;
use sha2::Sha256;
use tokio::sync::OnceCell;

use crate::catalog::SkillAuthority;
use crate::catalog::SkillCatalog;
use crate::catalog::SkillCatalogEntry;
use crate::catalog::SkillPackageId;
use crate::catalog::SkillProviderError;
use crate::catalog::SkillReadResult;
use crate::catalog::SkillResourceId;
use crate::catalog::SkillSearchResult;
use crate::catalog::SkillSourceKind;
use crate::provider::SkillListQuery;
use crate::provider::SkillProvider;
use crate::provider::SkillProviderFuture;
use crate::provider::SkillReadRequest;
use crate::provider::SkillSearchRequest;

const REQUIRED_CAPABILITY: &str = "native_skills_packages";

#[derive(Clone)]
pub struct NativeSkillProvider {
    connection: Result<Connection, SkillProviderError>,
    bundled_skills_enabled: bool,
    bundled_ready: Arc<OnceCell<()>>,
}

#[derive(Clone)]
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

#[derive(Deserialize)]
struct PackageList {
    packages: Vec<PackageSummary>,
}

#[derive(Deserialize)]
struct PackageSummary {
    package_id: String,
    revision: u64,
    authority: String,
    enabled: bool,
    files: Vec<PackageFileSummary>,
}

#[derive(Deserialize)]
struct PackageFileSummary {
    path: String,
    sha256: String,
}

#[derive(Deserialize)]
struct PackageRead {
    package_id: String,
    revision: u64,
    authority: String,
    path: String,
    content_base64: String,
    sha256: String,
}

#[derive(Deserialize)]
struct Receipt {
    status: String,
    #[serde(default)]
    error: String,
}

#[derive(Serialize)]
struct BundledPackage {
    package_id: String,
    files: Vec<BundledFile>,
}

#[derive(Serialize)]
struct BundledFile {
    path: String,
    content_base64: String,
}

impl NativeSkillProvider {
    pub fn new(config: NativeMemoryServiceConfig, bundled_skills_enabled: bool) -> Self {
        let connection = config
            .installer_bearer_token_env_var
            .as_deref()
            .ok_or_else(|| SkillProviderError::new("missing native skills credential setting"))
            .and_then(|token_env| {
                std::env::var(token_env)
                    .map_err(|_| SkillProviderError::new("missing native skills credential"))
            })
            .and_then(|token| Connection::new(&config, token));
        Self {
            connection,
            bundled_skills_enabled,
            bundled_ready: Arc::new(OnceCell::new()),
        }
    }

    pub async fn set_enabled(
        &self,
        package_id: &str,
        enabled: bool,
    ) -> Result<(), SkillProviderError> {
        let connection = self.connection()?;
        self.ensure_bundled(&connection).await?;
        let list: PackageList = connection
            .post("skills.package.list", &serde_json::json!({}))
            .await?;
        let package = list
            .packages
            .into_iter()
            .find(|package| package.package_id == package_id)
            .ok_or_else(|| SkillProviderError::new("native skill package is not installed"))?;
        let receipt: Receipt = connection
            .post(
                "skills.package.enable",
                &serde_json::json!({
                    "request_id": format!("config-{}", uuid::Uuid::new_v4()),
                    "package_id": package.package_id,
                    "expected_revision": package.revision,
                    "enabled": enabled,
                }),
            )
            .await?;
        validate_receipt(receipt)
    }

    pub fn package_id_from_resource(resource: &str) -> Result<String, SkillProviderError> {
        parse_resource_id(resource).map(|(_, package, _, _)| package.to_string())
    }

    fn connection(&self) -> Result<Connection, SkillProviderError> {
        self.connection.clone()
    }

    async fn ensure_bundled(&self, connection: &Connection) -> Result<(), SkillProviderError> {
        if self.bundled_ready.get().is_some() {
            return Ok(());
        }
        connection.check_capabilities().await?;
        let packages = embedded_system_skill_packages()
            .into_iter()
            .map(|package| BundledPackage {
                package_id: package.package_id,
                files: package
                    .files
                    .into_iter()
                    .map(|file| BundledFile {
                        path: file.path,
                        content_base64: STANDARD.encode(file.contents),
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        let receipt: Receipt = connection
            .post(
                "skills.bundled.ensure",
                &serde_json::json!({
                    "request_id": format!(
                        "bundled-{}-{}",
                        embedded_system_skills_fingerprint(),
                        if self.bundled_skills_enabled { "on" } else { "off" }
                    ),
                    "enabled": self.bundled_skills_enabled,
                    "packages": packages,
                }),
            )
            .await?;
        validate_receipt(receipt)?;
        let _ = self.bundled_ready.set(());
        Ok(())
    }

    async fn catalog(&self, query: SkillListQuery) -> Result<SkillCatalog, SkillProviderError> {
        let connection = self.connection()?;
        self.ensure_bundled(&connection).await?;
        let list: PackageList = connection
            .post("skills.package.list", &serde_json::json!({}))
            .await?;
        let bundled_ids = embedded_system_skill_packages()
            .into_iter()
            .map(|package| package.package_id)
            .collect::<std::collections::HashSet<_>>();
        let mut catalog = SkillCatalog::default();
        for package in list.packages {
            if package.authority != "host" {
                return Err(SkillProviderError::new(
                    "native skill package has unexpected authority",
                ));
            }
            let is_bundled = bundled_ids.contains(&package.package_id);
            let main_hash = package
                .files
                .iter()
                .find(|file| file.path == "SKILL.md")
                .map(|file| file.sha256.as_str())
                .ok_or_else(|| SkillProviderError::new("native skill package has no SKILL.md"))?;
            let read = connection
                .read(
                    &package.authority,
                    &package.package_id,
                    package.revision,
                    "SKILL.md",
                )
                .await?;
            if read.sha256 != main_hash {
                return Err(SkillProviderError::new(
                    "native skill snapshot hash mismatch",
                ));
            }
            let contents = verified_contents(&read)?;
            let text = std::str::from_utf8(&contents)
                .map_err(|_| SkillProviderError::new("native SKILL.md is not UTF-8"))?;
            let metadata = parse_skill_frontmatter_metadata(text, || package.package_id.clone())
                .map_err(|err| SkillProviderError::new(err.to_string()))?;
            if metadata.name != package.package_id {
                return Err(SkillProviderError::new(
                    "native skill package name mismatch",
                ));
            }
            let resource = resource_id(
                &package.authority,
                &package.package_id,
                package.revision,
                "SKILL.md",
            );
            let mut entry = SkillCatalogEntry::new(
                SkillPackageId(package.package_id),
                SkillAuthority::new(SkillSourceKind::Host, package.authority),
                metadata.name,
                metadata.description,
                SkillResourceId::new(resource.clone()),
            )
            .with_short_description(metadata.short_description)
            .with_display_path(resource);
            if !package.enabled || (is_bundled && !query.include_bundled_skills) {
                entry = entry.disabled();
            }
            catalog.push_entry(entry);
        }
        Ok(catalog)
    }
}

impl SkillProvider for NativeSkillProvider {
    fn list(&self, query: SkillListQuery) -> SkillProviderFuture<'_, SkillCatalog> {
        Box::pin(async move { self.catalog(query).await })
    }

    fn read(&self, request: SkillReadRequest) -> SkillProviderFuture<'_, SkillReadResult> {
        Box::pin(async move {
            let (authority, package, revision, path) =
                parse_resource_id(request.resource.as_str())?;
            if request.authority != SkillAuthority::new(SkillSourceKind::Host, authority)
                || request.package.0 != package
            {
                return Err(SkillProviderError::new(
                    "native skill resource does not match its authority or package",
                ));
            }
            let connection = self.connection()?;
            let read = connection.read(authority, package, revision, path).await?;
            let contents = verified_contents(&read)?;
            let contents = String::from_utf8(contents)
                .map_err(|_| SkillProviderError::new("native skill resource is not UTF-8"))?;
            Ok(SkillReadResult {
                resource: request.resource,
                contents,
            })
        })
    }

    fn search(&self, _request: SkillSearchRequest) -> SkillProviderFuture<'_, SkillSearchResult> {
        Box::pin(async { Ok(SkillSearchResult::default()) })
    }
}

impl Connection {
    fn new(config: &NativeMemoryServiceConfig, token: String) -> Result<Self, SkillProviderError> {
        let endpoint = Url::parse(&config.endpoint)
            .map_err(|_| SkillProviderError::new("invalid native skills endpoint"))?;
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
            return Err(SkillProviderError::new(
                "invalid native skills service configuration",
            ));
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| SkillProviderError::new("cannot initialize native skills client"))?;
        Ok(Self {
            client,
            endpoint,
            token,
            store_id: config.store_id.clone(),
        })
    }

    async fn check_capabilities(&self) -> Result<(), SkillProviderError> {
        let handshake: Handshake = self.post("handshake", &serde_json::json!({})).await?;
        if handshake.protocol != 2
            || handshake.store_id != self.store_id
            || !handshake
                .capabilities
                .iter()
                .any(|cap| cap == REQUIRED_CAPABILITY)
        {
            return Err(SkillProviderError::new(
                "incompatible native skills service identity or capabilities",
            ));
        }
        Ok(())
    }

    async fn read(
        &self,
        authority: &str,
        package_id: &str,
        revision: u64,
        path: &str,
    ) -> Result<PackageRead, SkillProviderError> {
        let read: PackageRead = self
            .post(
                "skills.package.read",
                &serde_json::json!({
                    "package_id": package_id,
                    "revision": revision,
                    "path": path,
                }),
            )
            .await?;
        if read.authority != authority
            || read.package_id != package_id
            || read.revision != revision
            || read.path != path
        {
            return Err(SkillProviderError::new(
                "native skill service returned a mismatched resource",
            ));
        }
        Ok(read)
    }

    async fn post<T: DeserializeOwned>(
        &self,
        operation: &str,
        request: &impl Serialize,
    ) -> Result<T, SkillProviderError> {
        let url = self
            .endpoint
            .join(operation)
            .map_err(|_| SkillProviderError::new("invalid native skills operation"))?;
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .json(request)
            .send()
            .await
            .map_err(|_| SkillProviderError::new("native skills service unavailable"))?
            .error_for_status()
            .map_err(|_| SkillProviderError::new("native skills request rejected"))?;
        let body = response
            .bytes()
            .await
            .map_err(|_| SkillProviderError::new("incomplete native skills response"))?;
        if body.len() > 2 * 1024 * 1024 {
            return Err(SkillProviderError::new("native skills response too large"));
        }
        serde_json::from_slice(&body)
            .map_err(|_| SkillProviderError::new("invalid native skills response"))
    }
}

fn validate_receipt(receipt: Receipt) -> Result<(), SkillProviderError> {
    if receipt.status != "committed" || !receipt.error.is_empty() {
        return Err(SkillProviderError::new(format!(
            "native skill transaction rejected: {}",
            receipt.error
        )));
    }
    Ok(())
}

fn verified_contents(read: &PackageRead) -> Result<Vec<u8>, SkillProviderError> {
    let contents = STANDARD
        .decode(&read.content_base64)
        .map_err(|_| SkillProviderError::new("invalid native skill content encoding"))?;
    let digest = sha256_hex(&contents);
    if digest != read.sha256 {
        return Err(SkillProviderError::new(
            "native skill content hash mismatch",
        ));
    }
    Ok(contents)
}

fn sha256_hex(contents: &[u8]) -> String {
    let digest = Sha256::digest(contents);
    let mut encoded = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

fn resource_id(authority: &str, package: &str, revision: u64, path: &str) -> String {
    format!("native-skill:{authority}:{package}:{revision}:{path}")
}

fn parse_resource_id(resource: &str) -> Result<(&str, &str, u64, &str), SkillProviderError> {
    let mut parts = resource.splitn(5, ':');
    if parts.next() != Some("native-skill") {
        return Err(SkillProviderError::new("invalid native skill resource"));
    }
    let authority = parts.next().unwrap_or_default();
    let package = parts.next().unwrap_or_default();
    let revision = parts
        .next()
        .unwrap_or_default()
        .parse::<u64>()
        .map_err(|_| SkillProviderError::new("invalid native skill revision"))?;
    let path = parts.next().unwrap_or_default();
    if authority.is_empty() || package.is_empty() || revision == 0 || path.is_empty() {
        return Err(SkillProviderError::new("invalid native skill resource"));
    }
    Ok((authority, package, revision, path))
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
