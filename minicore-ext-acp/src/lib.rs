//! Agent Client Protocol runner and loopback Streamable HTTP MCP bridge.
mod adapter;
mod callbacks;
mod compaction;
mod control;
mod driver;
mod host;
mod mcp;
mod permissions;
mod projector;
mod protocol;
mod rpc;
mod runner;
mod selection;
mod session_pool;
mod shutdown;
mod usage;

pub use adapter::*;
pub use driver::serve;
pub use mcp::{MINICORE_MCP_SERVER_NAME, McpServer, McpTenantHandle};
