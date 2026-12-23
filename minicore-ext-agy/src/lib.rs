//! Antigravity process extension for MiniCore.
mod adapter;
pub mod permissions;
pub mod profile;

pub use adapter::AgyAdapter;
use minicore_host_protocol::Fault;
pub use profile::{
    AgyConfig, AgyLaunchSpec, AgyUsageProfile, BuiltinToolsPolicy, MINICORE_BRIDGE_AGENT,
    expand_tilde, resolve_agy_launch, sync_minicore_bridge_plugin,
};

/// Serve the AGY adapter over stdin and stdout.
pub async fn serve() -> Result<(), Fault> {
    minicore_ext_acp::serve(AgyAdapter).await
}
