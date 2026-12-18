//! ACP tool-call unwrapping and `session/request_permission` handling.

use super::{AcpPermissionDecision, protocol::PermissionHandler};
use minicore_host_core::{ApprovalRisk, ExternalAgentTurnSink};
use minicore_host_protocol::ApprovalMode;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util::sync::CancellationToken;

/// A single-use option must be unambiguous by both kind and ID.
fn once_option<'a>(options: &'a [Value], kind: &str) -> Option<&'a str> {
    let mut matches = options.iter().filter(|o| o["kind"] == kind);
    let id = matches.next()?["optionId"].as_str()?;
    (!id.trim().is_empty()
        && matches.next().is_none()
        && options.iter().filter(|o| o["optionId"] == id).count() == 1)
        .then_some(id)
}

impl AcpPermissionDecision {
    /// Return None only when approval must be requested from the Host.
    pub fn immediate_outcome(
        self,
        options: &[Value],
        allow_builtin_tools: bool,
        approval: ApprovalMode,
    ) -> Option<Value> {
        let allow = match self {
            Self::Cancel => return Some(json!({"outcome":{"outcome":"cancelled"}})),
            Self::Deny => false,
            Self::HostTool => once_option(options, "allow_once").is_some(),
            Self::BuiltinTool if !allow_builtin_tools => false,
            Self::BuiltinTool if approval == ApprovalMode::Auto => true,
            Self::BuiltinTool => return None,
        };
        Some(pick_permission_outcome(options, allow))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PermissionOutcome {
    Pending,
    Granted,
    HostRouted,
    Denied,
    Cancelled,
    Failed,
}

impl PermissionOutcome {
    pub fn summary(self) -> &'static str {
        match self {
            Self::Pending | Self::Granted | Self::HostRouted => unreachable!("not a local failure"),
            Self::Denied => "Local ACP permission denied",
            Self::Cancelled => "Local ACP permission cancelled",
            Self::Failed => "Local ACP approval request failed",
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct PermissionEvent {
    pub tool_call_id: String,
    pub tool_name: String,
    pub outcome: PermissionOutcome,
}

/// A grant becomes usable only after the reply is written. Dropping either
/// the decision future or the unwritten grant resolves its admission safely.
struct Delivery {
    events: UnboundedSender<PermissionEvent>,
    event: Option<PermissionEvent>,
}
impl Delivery {
    fn publish(mut self, outcome: PermissionOutcome) {
        if let Some(mut event) = self.event.take() {
            event.outcome = outcome;
            let _ = self.events.send(event);
        }
    }
}
impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(mut event) = self.event.take() {
            event.outcome = PermissionOutcome::Cancelled;
            let _ = self.events.send(event);
        }
    }
}

pub(crate) struct PermissionReply {
    pub value: Value,
    grant: Option<(Delivery, PermissionOutcome)>,
}
impl From<Value> for PermissionReply {
    fn from(value: Value) -> Self {
        Self { value, grant: None }
    }
}
impl PermissionReply {
    pub fn is_grant(&self) -> bool {
        self.grant.is_some()
    }
    pub fn delivered(self) {
        if let Some((delivery, outcome)) = self.grant {
            delivery.publish(outcome);
        }
    }
}

pub(super) fn build_permission_handler(
    approval: ApprovalMode,
    allow_builtin_tools: bool,
    classify: impl Fn(&Value) -> AcpPermissionDecision + Send + Sync + 'static,
    sink: Arc<dyn ExternalAgentTurnSink>,
    cancellation: CancellationToken,
    events: UnboundedSender<PermissionEvent>,
) -> PermissionHandler {
    Arc::new(move |params: Value, closing| {
        let decision = classify(&params);
        let sink = Arc::clone(&sink);
        let cancellation = cancellation.clone();
        let call = &params["toolCall"];
        let event = PermissionEvent {
            tool_call_id: call["toolCallId"].as_str().unwrap_or_default().to_owned(),
            tool_name: call["name"]
                .as_str()
                .and_then(|s| s.parse::<minicore_host_runtime::tools::ToolName>().ok())
                .map(|n| n.as_str().to_owned())
                .unwrap_or_else(|| "acp_tool".into()),
            outcome: PermissionOutcome::Pending,
        };
        let _ = events.send(event.clone());
        let delivery = Delivery {
            events: events.clone(),
            event: Some(event),
        };
        Box::pin(async move {
            let call = &params["toolCall"];
            let id = call["toolCallId"].as_str().unwrap_or_default();
            let name = call["name"].as_str().unwrap_or("acp_tool");
            let options = params["options"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let cancelled = || json!({"outcome":{"outcome":"cancelled"}});
            let mut failed = false;
            let reply = if cancellation.is_cancelled() || closing.is_cancelled() {
                cancelled()
            } else if let Some(reply) =
                decision.immediate_outcome(options, allow_builtin_tools, approval)
            {
                reply
            } else {
                let title = call["title"].as_str().unwrap_or(name);
                let prompt = format!("Allow ACP action `{name}`: {title}?");
                let token = cancellation.child_token();
                let _guard = token.clone().drop_guard();
                tokio::select! {
                    biased;
                    _ = closing.cancelled() => cancelled(),
                    _ = cancellation.cancelled() => cancelled(),
                    result = async { sink.request_approval(id, name, prompt, ApprovalRisk::Medium, token).await } => {
                        match result {
                            Err(_) => {
                                failed = true;
                                pick_permission_outcome(options, false)
                            }
                            Ok(_) if cancellation.is_cancelled() || closing.is_cancelled() => cancelled(),
                            Ok(approved) => pick_permission_outcome(options, approved),
                        }
                    }
                }
            };
            // Record only a local fact, before transport attempts a reply. Opaque
            // option IDs never convey policy without their unique option kind.
            let outcome = if failed {
                PermissionOutcome::Failed
            } else if reply["outcome"]["outcome"] == "cancelled" {
                PermissionOutcome::Cancelled
            } else if once_option(options, "reject_once")
                .is_some_and(|id| reply["outcome"]["optionId"] == id)
            {
                PermissionOutcome::Denied
            } else {
                let outcome = if decision == AcpPermissionDecision::HostTool {
                    PermissionOutcome::HostRouted
                } else {
                    PermissionOutcome::Granted
                };
                return PermissionReply {
                    value: reply,
                    grant: Some((delivery, outcome)),
                };
            };
            delivery.publish(outcome);
            reply.into()
        })
    })
}

fn pick_permission_outcome(options: &[Value], allow: bool) -> Value {
    // Host approves or rejects this invocation only. Never upgrade that decision
    // to a persistent rule based on option ordering or opaque option IDs.
    let kind = if allow { "allow_once" } else { "reject_once" };
    let option_id = once_option(options, kind);
    if let Some(option_id) = option_id {
        json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
    } else {
        json!({ "outcome": { "outcome": "cancelled" } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_decisions_choose_only_single_invocation_options() {
        let options = vec![
            json!({"kind": "allow_always", "optionId": "persist-allow"}),
            json!({"kind": "reject_always", "optionId": "persist-reject"}),
            json!({"kind": "allow_once", "optionId": "this-allow"}),
            json!({"kind": "reject_once", "optionId": "this-reject"}),
        ];
        for (allow, id) in [(true, "this-allow"), (false, "this-reject")] {
            assert_eq!(
                pick_permission_outcome(&options, allow),
                json!({"outcome": {"outcome": "selected", "optionId": id}}),
            );
            for untrusted in [
                options[..2].to_vec(),
                vec![json!({"kind": "custom", "optionId": "allow_once"})],
                vec![json!({"kind": "allow_once"})],
                Vec::new(),
            ] {
                assert_eq!(
                    pick_permission_outcome(&untrusted, allow),
                    json!({"outcome": {"outcome": "cancelled"}}),
                );
            }
        }
    }
}
