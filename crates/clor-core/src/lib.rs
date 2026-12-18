//! Core data types shared by every CLOR module.

pub mod ids;
pub mod node;
pub mod plan;
pub mod resources;
pub mod task;
pub mod value;

pub use ids::{NodeId, TaskId, WorkloadId};
pub use node::{HardwareCapabilities, NodeAvailability, NodeHealth, NodeRegistration};
pub use plan::{AggregationOp, DagError, ExecutionPlan, PlanError, TaskDag, WorkUnit, Workload};
pub use resources::Resources;
pub use task::{
    ExecutionMetadata, Priority, StateTransition, TaskOperation, TaskOutput, TaskSpec, TaskState,
};
pub use value::{DataValue, Tensor, TensorError};
