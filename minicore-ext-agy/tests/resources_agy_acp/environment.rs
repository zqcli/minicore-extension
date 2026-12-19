use super::storage::{Fixture, stop, turn};
use super::*;
use futures_util::future::BoxFuture;
use minicore_ext_acp::{AcpAdapter, AcpDriver, AcpLaunchSpec};
use minicore_ext_agy::AgyAdapter;
use minicore_host_core::extensions::{
    ExtensionPackage, ExtensionRegistrar, ExternalConfigChangeEffect,
};
use std::sync::{Arc, Mutex};
use tokio::sync::Barrier;

#[derive(Default)]
struct Gate {
    prepared: Mutex<Option<Arc<Barrier>>>,
    before_spawn: Mutex<Option<ToolEnvironmentExclusions>>,
}

struct Package(Arc<Gate>);
impl ExtensionPackage for Package {
    fn id(&self) -> ExtensionId {
        "agy".parse().unwrap()
    }
    fn register(&self, registrar: &mut ExtensionRegistrar) -> Result<(), Fault> {
        registrar.register_driver(Arc::new(AcpDriver::new(self.0.clone())))
    }
}

impl AcpAdapter for Gate {
    fn id(&self) -> &ExternalAgentId {
        AgyAdapter.id()
    }
    fn capabilities(&self) -> ExternalAgentCapabilities {
        AgyAdapter.capabilities()
    }
    fn compact_command(&self) -> Option<&str> {
        AgyAdapter.compact_command()
    }
    fn normalize_config(
        &self,
        raw: Option<&ExternalAgentConfig>,
    ) -> Result<Option<ExternalAgentConfig>, Fault> {
        AgyAdapter.normalize_config(raw)
    }
    fn classify_config_change(
        &self,
        old: Option<&ExternalAgentConfig>,
        new: Option<&ExternalAgentConfig>,
    ) -> ExternalConfigChangeEffect {
        AgyAdapter.classify_config_change(old, new)
    }
    fn resolve_launch(
        &self,
        config: Option<&ExternalAgentConfig>,
        exclusions: &ToolEnvironmentExclusions,
    ) -> Result<AcpLaunchSpec, Fault> {
        AgyAdapter.resolve_launch(config, exclusions)
    }
    fn prepare_launch<'a>(
        &'a self,
        config: Option<&'a ExternalAgentConfig>,
        exclusions: &'a ToolEnvironmentExclusions,
    ) -> BoxFuture<'a, Result<AcpLaunchSpec, Fault>> {
        Box::pin(async move {
            let mut spec = AgyAdapter.prepare_launch(config, exclusions).await?;
            let barrier = self.prepared.lock().unwrap().take();
            if let Some(barrier) = barrier {
                assert_eq!(spec.env["PROXY_ALIAS"], "fixture-proxy");
                barrier.wait().await;
                barrier.wait().await;
            }
            if self.before_spawn.lock().unwrap().is_some() {
                // Force a process replacement even if a previous Turn is live.
                spec.env.insert("NEW_PROCESS".into(), "1".into());
            }
            Ok(spec)
        })
    }
    fn mcp_tool_meta(&self) -> Option<Value> {
        // Called after any previous client shutdown and MCP server setup.
        if let Some(view) = self.before_spawn.lock().unwrap().take() {
            HostResourceBuilder::builtins()
                .unwrap()
                .with_environment_exclusions(view)
                .with_excluded_env_names(["HTTPS_PROXY".into()]);
        }
        AgyAdapter.mcp_tool_meta()
    }
}

#[tokio::test]
async fn live_exclusions_guard_spawn_and_reuse() {
    if std::env::var("AGY_TEST_PROXY_CHILD").as_deref() != Ok("fixture") {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "environment::live_exclusions_guard_spawn_and_reuse",
            ])
            .env("AGY_TEST_PROXY_CHILD", "fixture")
            .env("HTTPS_PROXY", "fixture-proxy")
            .output()
            .unwrap();
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        return;
    }
    for compact in [false, true] {
        for reuse in [false, true] {
            check_launch(compact, reuse).await;
        }
    }
}

async fn check_launch(compact: bool, reuse: bool) {
    let f = Fixture::new();
    let gate = Arc::new(Gate::default());
    let prepared = HostResourceBuilder::builtins()
        .unwrap()
        .with_extension(Package(gate.clone()))
        .unwrap()
        .prepare_with_credentials(agy_host_config(&f.workspace), empty_credentials())
        .await
        .unwrap();
    let host = Host::memory_configured(prepared).unwrap();
    let connection = host.connect().unwrap();
    let caller = connection.caller();
    let mut config = agy_agent_config(
        &f.workspace,
        &f.command,
        &f.profile,
        "agy/gemini-4-hydrogen",
        &f.log,
    );
    config.session_defaults.tools.clear();
    set_env(&mut config, "PROXY_ALIAS", "$HTTPS_PROXY");
    let created = host
        .create_agent_async(
            &caller,
            AgentCreate {
                operation_id: OperationId::new().unwrap(),
                name: "launch policy".into(),
                mode: StorageMode::Memory,
                config,
                default_session: None,
                initial_message: None,
            },
        )
        .await
        .unwrap();
    let target = SessionRef {
        agent_id: created.agent_id.unwrap(),
        session_id: created.session_id.unwrap(),
    };
    let warm = compact || reuse;
    if warm {
        let rows = turn(&host, &caller, &target, "BASELINE", 1).await;
        assert!(
            matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Completed)
        );
        let events = read_log_events(&f.log);
        assert!(
            events
                .iter()
                .any(|e| e["proxy_alias"] == true && e["proxy"] == true)
        );
    }
    let barrier = Arc::new(Barrier::new(2));
    if reuse {
        *gate.prepared.lock().unwrap() = Some(barrier.clone());
    } else {
        *gate.before_spawn.lock().unwrap() = Some(host.tool_environment_exclusions());
    }
    let publish = async {
        if reuse {
            barrier.wait().await;
            host.exclude_tool_environment_variable("HTTPS_PROXY");
            barrier.wait().await;
        }
    };
    let run = async {
        if compact {
            host.session_compact(
                &caller,
                CompactRequest {
                    target: target.clone(),
                    operation_id: OperationId::new().unwrap(),
                },
            )
            .unwrap();
            let activity = compaction::finished(&host, &caller, &target).await;
            assert!(matches!(
                activity.state,
                CompactionState::Finished {
                    result: CompactionOutcome::Failed { .. }
                }
            ));
        } else {
            let rows = turn(&host, &caller, &target, "BLOCKED", usize::from(warm) + 1).await;
            assert!(
                matches!(&rows.last().unwrap().item, HistoryItemData::TurnFinished { terminal } if terminal.outcome == TurnOutcome::Failed)
            );
        }
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(publish, run);
    })
    .await
    .unwrap();
    assert!(
        host.tool_environment_exclusions()
            .names()
            .iter()
            .any(|key| key == "HTTPS_PROXY")
    );
    let events = read_log_events(&f.log);
    for method in ["initialize", "session/prompt"] {
        assert_eq!(
            events.iter().filter(|e| e["event"] == method).count(),
            usize::from(warm)
        );
    }
    stop(&host, &caller).await;
}
