use crate::{
    AcpLaunchSpec,
    protocol::{AcpClient, AcpConfigOption},
};
use minicore_host_protocol::{Fault, FaultKind, ReasoningPreference};
use minicore_host_runtime::tools::ToolSpec;
use std::{path::Path, time::Duration};
const CONFIG_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn build_launch_fingerprint(
    launch: &AcpLaunchSpec,
    workspace_cwd: &Path,
    system_prompt_append: &str,
    mcp_tool_specs: &[ToolSpec],
) -> String {
    let mut hash = Fnv1a64::new();
    hash.write_u64(launch.env.len() as u64);
    for (key, value) in &launch.env {
        hash.write_str(key);
        hash.write_str(value);
    }
    hash.write_str(system_prompt_append);
    hash.write_u64(mcp_tool_specs.len() as u64);
    for spec in mcp_tool_specs {
        hash.write_str(spec.name().as_str());
        hash.write_str(spec.description().as_str());
        if let Ok(schema_json) = serde_json::to_string(spec.input_schema()) {
            hash.write_str(&schema_json);
        }
    }
    format!(
        "{}|{:?}|{}|{}|{:016x}",
        launch.command,
        launch.args,
        launch.profile_name,
        workspace_cwd.display(),
        hash.finish()
    )
}

struct Fnv1a64(u64);

impl Fnv1a64 {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    fn write_u64(&mut self, v: u64) {
        self.write_bytes(&v.to_le_bytes());
    }

    fn write_str(&mut self, s: &str) {
        self.write_u64(s.len() as u64);
        self.write_bytes(s.as_bytes());
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// Strictly selects `provider_model` and optional `reasoning` on the ACP session.
/// Never falls back silently if ACP does not offer the requested model or refuses it.
pub(super) async fn apply_model_and_reasoning_strict(
    client: &AcpClient,
    session_id: &str,
    config_options: &mut Vec<AcpConfigOption>,
    provider_model: &str,
    reasoning: ReasoningPreference,
) -> Result<(), Fault> {
    let model_opt = config_options
        .iter()
        .find(|o| o.id == "model" || o.category.as_deref() == Some("model"));
    let Some(model_opt) = model_opt else {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "ACP session did not advertise a selectable model option for `{provider_model}`"
            ),
        ));
    };
    let available = model_opt.values();
    if !available.is_empty() && !available.iter().any(|v| v == provider_model) {
        return Err(Fault::new(
            FaultKind::SessionConfigInvalid,
            format!(
                "ACP does not offer model `{provider_model}` for this profile (available: {})",
                available.join(", ")
            ),
        ));
    }
    let model_config_id = model_opt.id.clone();
    if model_opt.current_value.as_deref() != Some(provider_model) {
        let updated = client
            .session_set_config_option(session_id, &model_config_id, provider_model, CONFIG_TIMEOUT)
            .await?;
        if !updated.is_empty() {
            *config_options = updated;
        }
        let actual = config_options
            .iter()
            .find(|o| o.id == model_config_id || o.category.as_deref() == Some("model"))
            .and_then(|o| o.current_value.as_deref());
        if actual != Some(provider_model) {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                format!(
                    "ACP kept model {:?} after requesting `{provider_model}`",
                    actual.unwrap_or("<unknown>")
                ),
            ));
        }
    }

    if let Some(target_effort) = reasoning_to_effort(reasoning) {
        let effort_opt = config_options
            .iter()
            .find(|o| o.category.as_deref() == Some("thought_level") || o.id == "thought_level")
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` did not advertise a selectable reasoning option for `{target_effort}`"
                    ),
                )
            })?;
        let offered = effort_opt.values();
        let matched = offered
            .iter()
            .find(|v| v.eq_ignore_ascii_case(target_effort))
            .ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP model `{provider_model}` does not support reasoning `{target_effort}` (available: {})",
                        offered.join(", ")
                    ),
                )
            })?;
        let effort_id = effort_opt.id.clone();
        if effort_opt.current_value.as_deref() != Some(matched.as_str()) {
            let updated = client
                .session_set_config_option(session_id, &effort_id, matched, CONFIG_TIMEOUT)
                .await?;
            if !updated.is_empty() {
                *config_options = updated;
            }
            let actual = config_options
                .iter()
                .find(|o| o.id == effort_id || o.category.as_deref() == Some("thought_level"))
                .and_then(|o| o.current_value.as_deref());
            if actual != Some(matched.as_str()) {
                return Err(Fault::new(
                    FaultKind::SessionConfigInvalid,
                    format!(
                        "ACP kept reasoning {:?} after requesting `{target_effort}`",
                        actual.unwrap_or("<unknown>")
                    ),
                ));
            }
        }
    }

    Ok(())
}

fn reasoning_to_effort(pref: ReasoningPreference) -> Option<&'static str> {
    match pref {
        ReasoningPreference::Auto => None,
        ReasoningPreference::Disabled => Some("disabled"),
        ReasoningPreference::Low => Some("low"),
        ReasoningPreference::Medium => Some("medium"),
        ReasoningPreference::High => Some("high"),
        ReasoningPreference::XHigh => Some("xhigh"),
        ReasoningPreference::Max => Some("max"),
        ReasoningPreference::Ultra => Some("ultra"),
    }
}
