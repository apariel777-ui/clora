//! Selects nodes for ready tasks using capability, availability, load and priority.

use clor_core::{NodeId, Resources, TaskId, TaskSpec};
use node_registry::{NodeRecord, NodeRegistry, RegistryError};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("no suitable node for task {task_id}: {reason}")]
    NoSuitableNode { task_id: TaskId, reason: String },
    #[error("registry error: {0}")]
    Registry(#[from] RegistryError),
}

/// Request to place one ready task. On retry, `avoid_node` is the node that just failed.
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleRequest {
    pub task: TaskSpec,
    pub avoid_node: Option<NodeId>,
}

impl ScheduleRequest {
    pub fn new(task: TaskSpec) -> Self {
        Self {
            task,
            avoid_node: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledTask {
    pub task_id: TaskId,
    pub node_id: NodeId,
}

#[derive(Debug, Clone, Default)]
pub struct Scheduler;

impl Scheduler {
    pub fn new() -> Self {
        Self
    }

    /// Place a batch of ready tasks. Tasks are processed in priority order (highest first),
    /// then by original sequence, so scarce capacity goes to the most important work.
    /// Resources are reserved in the registry as each task is placed.
    pub async fn schedule_batch(
        &self,
        requests: &[ScheduleRequest],
        registry: &NodeRegistry,
    ) -> Vec<Result<ScheduledTask, SchedulerError>> {
        let mut ordered: Vec<&ScheduleRequest> = requests.iter().collect();
        ordered.sort_by(|a, b| {
            b.task
                .priority
                .cmp(&a.task.priority)
                .then_with(|| a.task.sequence.cmp(&b.task.sequence))
                .then_with(|| a.task.id.cmp(&b.task.id))
        });
        let mut outcomes = Vec::with_capacity(ordered.len());
        for request in ordered {
            outcomes.push(self.schedule_one(request, registry).await);
        }
        outcomes
    }

    async fn schedule_one(
        &self,
        request: &ScheduleRequest,
        registry: &NodeRegistry,
    ) -> Result<ScheduledTask, SchedulerError> {
        let task = &request.task;
        let nodes = registry.list().await;
        let mut candidates: Vec<NodeRecord> = nodes
            .into_iter()
            .filter(|node| node.is_schedulable())
            .filter(|node| task.requirements.fits_within(&node.available_resources()))
            .collect();

        if candidates.is_empty() {
            return Err(SchedulerError::NoSuitableNode {
                task_id: task.id.clone(),
                reason: format!("no available node has resources {:?}", task.requirements),
            });
        }

        // Prefer a different node for retries, but fall back to the avoided node if needed.
        if let Some(avoid) = &request.avoid_node {
            let alternatives: Vec<NodeRecord> = candidates
                .iter()
                .filter(|node| &node.id != avoid)
                .cloned()
                .collect();
            if !alternatives.is_empty() {
                candidates = alternatives;
            }
        }

        candidates.sort_by_key(|node| score_node(task, node));

        let mut last_reason = String::from("all candidate nodes changed before assignment");
        for node in candidates {
            match registry
                .allocate(&node.id, &task.id, task.requirements)
                .await
            {
                Ok(_) => {
                    return Ok(ScheduledTask {
                        task_id: task.id.clone(),
                        node_id: node.id,
                    })
                }
                Err(
                    RegistryError::InsufficientResources { .. }
                    | RegistryError::NodeUnavailable(_)
                    | RegistryError::NodeNotFound(_),
                ) => {
                    last_reason = format!("node {} became unavailable", node.id);
                }
                Err(err) => return Err(SchedulerError::Registry(err)),
            }
        }

        Err(SchedulerError::NoSuitableNode {
            task_id: task.id.clone(),
            reason: last_reason,
        })
    }
}

/// Lower score wins. Order: projected peak utilization, GPU specialization penalty,
/// current active task count, node id for deterministic tie-breaking.
fn score_node(task: &TaskSpec, node: &NodeRecord) -> (u64, u8, usize, NodeId) {
    let total = node.total_resources();
    let allocated = node.allocated_resources();
    let requested = task.requirements;
    let pressure_bps = projected_pressure_bps(&allocated, &requested, &total);
    let gpu_mismatch = u8::from(requested.gpu_count == 0 && total.gpu_count > 0);
    (
        pressure_bps,
        gpu_mismatch,
        node.active_tasks(),
        node.id.clone(),
    )
}

/// Maximum projected utilization over all resource dimensions, in basis points (0..=1_000_000).
fn projected_pressure_bps(allocated: &Resources, requested: &Resources, total: &Resources) -> u64 {
    let dimensions = [
        (
            allocated.cpu_cores as u128 + requested.cpu_cores as u128,
            total.cpu_cores as u128,
        ),
        (
            allocated.gpu_count as u128 + requested.gpu_count as u128,
            total.gpu_count as u128,
        ),
        (
            allocated.gpu_memory_mb as u128 + requested.gpu_memory_mb as u128,
            total.gpu_memory_mb as u128,
        ),
        (
            allocated.memory_mb as u128 + requested.memory_mb as u128,
            total.memory_mb as u128,
        ),
        (
            allocated.storage_mb as u128 + requested.storage_mb as u128,
            total.storage_mb as u128,
        ),
        (
            allocated.network_mbps as u128 + requested.network_mbps as u128,
            total.network_mbps as u128,
        ),
    ];
    dimensions
        .iter()
        .filter(|(_, capacity)| *capacity > 0)
        .map(|(used, capacity)| ((used * 1_000_000) / capacity).min(1_000_000) as u64)
        .max()
        .unwrap_or(0)
}
