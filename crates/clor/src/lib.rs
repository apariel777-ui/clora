//! CLOR (Central Logical Orchestration Runtime) coordinates partitioned tasks across
//! nodes and rebuilds the final result in plan order.

mod engine;
pub mod network;

pub use engine::{Clor, ClorError, ExecutionReport, ExecutionStats};
pub use network::{emit, Coordinator, CoordinatorConfig};
