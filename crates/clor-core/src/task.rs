use crate::ids::{NodeId, TaskId};
use crate::resources::Resources;
use crate::value::DataValue;
use serde::{Deserialize, Serialize};

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub enum Priority {
    Low,
    #[default]
    Normal,
    High,
    Critical,
}

/// An executable task in the plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub id: TaskId,
    pub label: String,
    /// Position in the original execution plan. Aggregation follows this order.
    pub sequence: u32,
    pub unit: String,
    pub operation: TaskOperation,
    pub dependencies: Vec<TaskId>,
    pub requirements: Resources,
    pub priority: Priority,
    pub timeout_ms: u64,
    /// Extra attempts allowed after the first attempt fails or times out.
    pub max_retries: u32,
}

impl TaskSpec {
    pub fn max_attempts(&self) -> u32 {
        self.max_retries.saturating_add(1)
    }
}

/// Operation executed by a node. V0.1 operations are deterministic data operations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TaskOperation {
    Produce { value: DataValue },
    ConcatDependencies { separator: Vec<u8> },
    SumDependencyTensors,
    ConcatDependencyTensors { axis: usize },
}

/// The task lifecycle. Retries move Failed / TimedOut back to Assigned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TaskState {
    Created,
    Partitioned,
    Assigned,
    Running,
    OutputReceived,
    DependenciesChecked,
    Aggregated,
    Completed,
    Failed,
    TimedOut,
    Cancelled,
}

impl TaskState {
    pub fn is_active(self) -> bool {
        matches!(self, TaskState::Assigned | TaskState::Running)
    }

    pub fn name(self) -> &'static str {
        match self {
            TaskState::Created => "Created",
            TaskState::Partitioned => "Partitioned",
            TaskState::Assigned => "Assigned",
            TaskState::Running => "Running",
            TaskState::OutputReceived => "OutputReceived",
            TaskState::DependenciesChecked => "DependenciesChecked",
            TaskState::Aggregated => "Aggregated",
            TaskState::Completed => "Completed",
            TaskState::Failed => "Failed",
            TaskState::TimedOut => "TimedOut",
            TaskState::Cancelled => "Cancelled",
        }
    }
}

impl std::fmt::Display for TaskState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateTransition {
    pub from: TaskState,
    pub to: TaskState,
    pub attempt: u32,
    pub node_id: Option<NodeId>,
    pub reason: Option<String>,
}

/// A result produced by a node for one task attempt.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskOutput {
    pub task_id: TaskId,
    pub sequence: u32,
    pub attempt: u32,
    pub node_id: NodeId,
    pub value: DataValue,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionMetadata {
    pub node_id: NodeId,
    pub attempt: u32,
    pub execution_ms: u64,
    pub isolated: bool,
    pub detail: String,
}
