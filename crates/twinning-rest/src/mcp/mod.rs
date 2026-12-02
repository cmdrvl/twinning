//! Model Context Protocol catalog and transport support.

pub mod catalog;
pub mod dispatcher;
#[cfg(feature = "mcp-duckdb")]
mod duckdb;
pub mod listener;
pub mod report;
pub mod stdio;
pub mod stubs;
pub mod version;
