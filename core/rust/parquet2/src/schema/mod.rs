pub use super::thrift_format::SchemaElement;

pub use crate::parquet_bridge::Repetition;

/// Maximum permitted nesting depth for a Parquet schema tree.
/// Enforced before constructing the tree so deeply nested hostile files
/// return a clean error instead of overflowing the worker thread stack.
pub const MAX_SCHEMA_DEPTH: usize = 128;

pub mod io_message;
pub mod io_thrift;

pub mod types;
