//! CLOR (Central Logical Orchestration Runtime) coordinates partitioned tasks across
//! nodes and rebuilds the final result in plan order.

mod engine;

pub use engine::{Clor, ClorError, ExecutionReport, ExecutionStats};
