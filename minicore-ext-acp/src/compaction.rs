//! Manual ACP compaction: a slash command is only successful when the agent
//! reports a completed compaction entity. A prompt response alone is not proof.

use super::protocol::{AcpClient, AcpPromptResult, AcpUsage, upstream_fault};
use minicore_host_protocol::{Fault, FaultKind};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) enum AcpCompactOutcome {
    Compacted {
        compaction_id: String,
        summary: Option<String>,
    },
    Cancelled,
}

pub(super) struct AcpCompactResult {
    pub outcome: Result<AcpCompactOutcome, Fault>,
    pub usage: Option<AcpUsage>,
    pub context: Option<(u64, Option<u64>)>,
}

/// The caller owns the session slot and must terminate the process on failure
/// so an unacknowledged prompt cannot continue into the next operation.
pub(super) async fn compact(
    client: &AcpClient,
    session_id: &str,
    command: &str,
    cancellation: &CancellationToken,
    timeout: Duration,
) -> AcpCompactResult {
    let supported = tokio::select! {
        biased;
        _ = cancellation.cancelled() => return AcpCompactResult {
            outcome: Ok(AcpCompactOutcome::Cancelled), usage: None, context: None,
        },
        result = client.wait_for_command(session_id, command, timeout) => result,
    };
    if !matches!(supported, Ok(true)) {
        return AcpCompactResult {
            outcome: Err(supported.err().unwrap_or_else(|| {
                failed(&format!(
                    "ACP did not advertise the /{command} command for this session"
                ))
            })),
            usage: None,
            context: None,
        };
    }

    let (tx, mut updates) = mpsc::unbounded_channel();
    client.attach_session(
        session_id.to_owned(),
        tx,
        Arc::new(|_, _| {
            Box::pin(async { json!({ "outcome": { "outcome": "cancelled" } }).into() })
        }),
    );
    // Initial usage belongs to session setup, not the compaction result.
    while updates.try_recv().is_ok() {}
    let mut report = CompactionReport {
        preserve_rpc_errors: client.preserves_rpc_errors(),
        ..Default::default()
    };
    let mut usage = None;
    let mut cancelled_before_write = false;
    let response: Result<_, Fault> = async {
        // Do not append a team snapshot: text following a command can ask the peer to
        // continue working, which must not gain authority from this operation.
        let pending = client
            .start_session_prompt(session_id, &format!("/{command}"), || {
                if cancellation.is_cancelled() {
                    cancelled_before_write = true;
                    Err(crate::runner::cancelled())
                } else {
                    Ok(())
                }
            })
            .await?;
        let response = pending.wait(Some(timeout));
        tokio::pin!(response);
        let result = loop {
            tokio::select! {
                biased;
                result = &mut response => break result,
                _ = cancellation.cancelled() => {
                    client.session_cancel(session_id).await;
                    // Keep the reader attached for a late checkpoint and billed usage,
                    // but leave room for child cleanup in the Host cancellation grace.
                    break match tokio::time::timeout(Duration::from_secs(3), &mut response).await {
                        Ok(result) => result,
                        Err(_) => {client.force_close(); Err(crate::runner::cancelled())}
                    };
                }
                Some(update) = updates.recv() => report.observe(&update)?,
            }
        };
        usage = result
            .as_ref()
            .ok()
            .and_then(|response| response.usage.clone());
        // The reader delivers notifications before the terminal response.
        while let Ok(update) = updates.try_recv() {
            report.observe(&update)?;
        }
        Ok(result)
    }
    .await;
    client.detach_session(session_id);

    let outcome = match response {
        Err(_) if cancelled_before_write => Ok(AcpCompactOutcome::Cancelled),
        Err(error) => Err(error), // Local validation or dispatch failure.
        Ok(reply) => {
            if reply.is_err() {
                // A checkpoint can survive a broken prompt exchange; the peer cannot.
                client.force_close();
            }
            report.settle(reply)
        }
    };
    AcpCompactResult {
        outcome,
        usage,
        context: report.context,
    }
}

#[derive(Default)]
struct CompactionReport {
    preserve_rpc_errors: bool,
    entries: Vec<CompactionEntry>,
    context: Option<(u64, Option<u64>)>,
}

struct CompactionEntry {
    id: String,
    status: String,
    summary: Option<String>,
    error: Option<String>,
}

impl CompactionReport {
    fn observe(&mut self, update: &Value) -> Result<(), Fault> {
        match update.get("sessionUpdate").and_then(Value::as_str) {
            Some("compaction_update" | "compaction_summary_chunk") => {
                let id = update
                    .get("compactionId")
                    .and_then(Value::as_str)
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| failed("ACP compaction update omitted its compactionId"))?;
                let index = self
                    .entries
                    .iter()
                    .position(|entry| entry.id == id)
                    .unwrap_or_else(|| {
                        self.entries.push(CompactionEntry {
                            id: id.to_owned(),
                            status: "in_progress".to_owned(),
                            summary: None,
                            error: None,
                        });
                        self.entries.len() - 1
                    });
                if update["sessionUpdate"] == "compaction_summary_chunk" {
                    if let Some(text) = update.get("content").and_then(text_content) {
                        let entry = &mut self.entries[index];
                        entry.summary.get_or_insert_default().push_str(text);
                    }
                    return Ok(());
                }
                // A later failure can refer to an ID first seen before the
                // checkpoint. Order status changes, not summary patches.
                self.entries[index..].rotate_left(1);
                let entry = self.entries.last_mut().expect("registered compaction ID");
                entry.status = update
                    .get("status")
                    .and_then(Value::as_str)
                    .ok_or_else(|| failed("ACP compaction update omitted its status"))?
                    .to_owned();
                if entry.status == "completed" {
                    // Pre-checkpoint usage_update values belong to the old context.
                    self.context = None;
                }
                if let Some(summary) = update.get("summary") {
                    entry.summary = summary
                        .as_array()
                        .map(|blocks| blocks.iter().filter_map(text_content).collect::<String>())
                        .filter(|text| !text.is_empty());
                }
                if let Some(error) = update.get("error") {
                    entry.error = error
                        .as_str()
                        .or_else(|| error.get("message").and_then(Value::as_str))
                        .filter(|text| !text.trim().is_empty())
                        .map(str::to_owned);
                }
            }
            Some("usage_update") => {
                if let Some(used) = update.get("used").and_then(Value::as_u64) {
                    let size = update
                        .get("size")
                        .and_then(Value::as_u64)
                        .filter(|&size| size > 0);
                    self.context = Some((used, size));
                }
            }
            Some("tool_call" | "tool_call_update") => {
                return Err(failed("ACP attempted tool execution during compaction"));
            }
            _ => {}
        }
        Ok(())
    }

    fn settle(&self, response: Result<AcpPromptResult, Fault>) -> Result<AcpCompactOutcome, Fault> {
        // The latest checkpoint is authoritative, including when the prompt
        // reply itself was lost. An unfinished newer operation blocks stale IDs.
        if let Some(entry) = self.entries.last().filter(|e| e.status == "completed") {
            return Ok(AcpCompactOutcome::Compacted {
                compaction_id: entry.id.clone(),
                summary: entry.summary.clone(),
            });
        }
        if let Some(entry) = self
            .entries
            .iter()
            .rev()
            .find(|entry| entry.status == "failed")
        {
            let reason = entry.error.as_deref().unwrap_or("ACP compaction failed");
            return Err(if self.preserve_rpc_errors && entry.error.is_some() {
                upstream_fault(reason)
            } else {
                failed(reason)
            });
        }
        let response = response?;
        match self.entries.last() {
            Some(entry) if entry.status == "cancelled" => Ok(AcpCompactOutcome::Cancelled),
            _ if response.stop_reason.as_deref() == Some("cancelled") => {
                Ok(AcpCompactOutcome::Cancelled)
            }
            _ => Err(failed(
                "ACP did not confirm compaction with a completed compaction_update; the context change is unconfirmed",
            )),
        }
    }
}

fn text_content(block: &Value) -> Option<&str> {
    (block.get("type").and_then(Value::as_str) == Some("text"))
        .then(|| block.get("text").and_then(Value::as_str))
        .flatten()
}

fn failed(message: &str) -> Fault {
    Fault::new(FaultKind::SessionCompactionFailed, message)
}

#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
