use crate::MEMORY_TOOL_DEVELOPER_INSTRUCTIONS_SUMMARY_TOKEN_LIMIT;
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::truncate_text;
use codex_utils_template::Template;
use std::sync::LazyLock;
use tokio::fs;

static MEMORY_TOOL_DEVELOPER_INSTRUCTIONS_TEMPLATE: LazyLock<Template> = LazyLock::new(|| {
    parse_embedded_template(
        include_str!("../templates/memories/read_path.md"),
        "memories/read_path.md",
    )
});

fn parse_embedded_template(source: &'static str, template_name: &str) -> Template {
    match Template::parse(source) {
        Ok(template) => template,
        Err(err) => panic!("embedded template {template_name} is invalid: {err}"),
    }
}

/// Build the memory read-path prompt that is added to developer instructions.
///
/// Large `memory_summary.md` files are truncated at
/// [MEMORY_TOOL_DEVELOPER_INSTRUCTIONS_SUMMARY_TOKEN_LIMIT].
pub(crate) async fn build_memory_tool_developer_instructions(
    codex_home: &AbsolutePathBuf,
    native: Option<&crate::native::NativeMemoriesBackend>,
) -> Option<String> {
    let base_path = codex_home.join("memories");
    let memory_summary_path = base_path.join("memory_summary.md");
    let memory_summary = match native {
        Some(backend) => match backend.summary().await {
            Ok(response) => response.content,
            Err(_) => return Some("Native memory is unavailable. Use only the memories tools for memory access; do not read or write memory through filesystem or shell tools.".into()),
        },
        None => fs::read_to_string(&memory_summary_path).await.ok()?,
    };
    let memory_summary = memory_summary.trim();
    let memory_summary = truncate_text(
        &memory_summary,
        TruncationPolicy::Tokens(MEMORY_TOOL_DEVELOPER_INSTRUCTIONS_SUMMARY_TOKEN_LIMIT),
    );
    if memory_summary.is_empty() {
        return None;
    }
    let base_path = if native.is_some() {
        "memory".to_string()
    } else {
        base_path.display().to_string()
    };
    let instructions = MEMORY_TOOL_DEVELOPER_INSTRUCTIONS_TEMPLATE
        .render([
            ("base_path", base_path.as_str()),
            ("memory_summary", memory_summary.as_str()),
        ])
        .ok()?;
    if native.is_some() {
        Some(format!(
            "Memory paths below are logical paths in the native memory service. Use only memories.list/read/search/add_ad_hoc_note; never filesystem or shell tools for memory.\n\n{instructions}"
        ))
    } else {
        Some(instructions)
    }
}

#[cfg(test)]
#[path = "prompts_tests.rs"]
mod tests;
