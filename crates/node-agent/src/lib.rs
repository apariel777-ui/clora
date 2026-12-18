//! Runs on participating nodes: registers with CLOR, validates assignments and executes
//! them in an isolated execution context (separate future, panic boundary, owned inputs).
//! `network` adds the real gRPC node runtime used by separate node processes.
//!
//! V0.2 isolation is logical (owned inputs, panic boundary, separate process).
//! OS/container sandboxing is a later milestone.

pub mod network;

pub use network::{NodeConfig, NodeRuntime};

use clor_core::{
    DataValue, ExecutionMetadata, HardwareCapabilities, NodeId, NodeRegistration, Resources,
    TaskOperation, TaskOutput, Tensor,
};
use futures_util::FutureExt;
use node_registry::{NodeRecord, NodeRegistry, RegistryError};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use thiserror::Error;
use transport::TaskAssignment;

#[derive(Debug, Error)]
pub enum AgentError {
    #[error("registration failed: {0}")]
    Registry(#[from] RegistryError),
    #[error("coordinator rejected this node: {0}")]
    Rejected(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    /// The task fails as if its computation returned an error.
    TaskFailure,
    /// The node drops the connection mid-execution.
    Disconnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultRule {
    pub task_id: Option<clor_core::TaskId>,
    pub label: Option<String>,
    pub attempt: Option<u32>,
    pub kind: FaultKind,
}

impl FaultRule {
    pub fn task_failure() -> Self {
        Self {
            task_id: None,
            label: None,
            attempt: None,
            kind: FaultKind::TaskFailure,
        }
    }

    pub fn disconnect() -> Self {
        Self {
            task_id: None,
            label: None,
            attempt: None,
            kind: FaultKind::Disconnect,
        }
    }

    pub fn for_label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(label.into());
        self
    }

    pub fn for_attempt(mut self, attempt: u32) -> Self {
        self.attempt = Some(attempt);
        self
    }

    fn matches(&self, assignment: &TaskAssignment) -> bool {
        self.task_id
            .as_ref()
            .map(|id| id == &assignment.task_id)
            .unwrap_or(true)
            && self
                .label
                .as_ref()
                .map(|label| label == &assignment.label)
                .unwrap_or(true)
            && self
                .attempt
                .map(|attempt| attempt == assignment.attempt)
                .unwrap_or(true)
    }
}

/// Simulator behaviour for a node. Not used by real executors.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodePolicy {
    /// Fixed delay per task label, used for deterministic completion-order tests.
    pub per_label_delay_ms: BTreeMap<String, u64>,
    /// Delay used when no per-label delay matches.
    pub default_delay_ms: Option<u64>,
    /// Reproducible random delay range, inclusive: (min_ms, max_ms, seed).
    pub random_delay: Option<(u64, u64, u64)>,
    pub faults: Vec<FaultRule>,
    /// Deliver every successful result twice.
    pub duplicate_results: bool,
}

impl NodePolicy {
    pub fn deterministic() -> Self {
        Self::default()
    }

    pub fn with_label_delay(mut self, label: impl Into<String>, delay_ms: u64) -> Self {
        self.per_label_delay_ms.insert(label.into(), delay_ms);
        self
    }

    pub fn with_fixed_delay(mut self, delay_ms: u64) -> Self {
        self.default_delay_ms = Some(delay_ms);
        self
    }

    pub fn with_random_delay(mut self, min_ms: u64, max_ms: u64, seed: u64) -> Self {
        self.random_delay = Some((min_ms, max_ms.max(min_ms), seed));
        self
    }

    pub fn with_fault(mut self, rule: FaultRule) -> Self {
        self.faults.push(rule);
        self
    }

    pub fn with_duplicate_results(mut self) -> Self {
        self.duplicate_results = true;
        self
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum AgentOutcome {
    Completed {
        output: TaskOutput,
        metadata: ExecutionMetadata,
        duplicate_delivery: bool,
    },
    Failed(String),
    Disconnected(String),
}

#[derive(Debug, Clone)]
pub struct NodeAgent {
    node_id: NodeId,
    name: String,
    capabilities: HardwareCapabilities,
    policy: NodePolicy,
}

impl NodeAgent {
    /// Register with CLOR's registry, reporting hardware capabilities, and get a node id.
    pub async fn register(
        registry: &NodeRegistry,
        registration: NodeRegistration,
        policy: NodePolicy,
    ) -> Result<Self, AgentError> {
        let record = registry.register(registration).await?;
        Ok(Self::from_record(record, policy))
    }

    pub fn from_record(record: NodeRecord, policy: NodePolicy) -> Self {
        Self::from_identity(record.id, record.name, record.capabilities, policy)
    }

    /// Build an agent around the identity assigned by a remote coordinator.
    pub fn from_identity(
        node_id: NodeId,
        name: impl Into<String>,
        capabilities: HardwareCapabilities,
        policy: NodePolicy,
    ) -> Self {
        Self {
            node_id,
            name: name.into(),
            capabilities,
            policy,
        }
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn capabilities(&self) -> &HardwareCapabilities {
        &self.capabilities
    }

    pub fn available_resources(&self) -> Resources {
        self.capabilities.resources
    }

    pub fn registration(&self) -> NodeRegistration {
        NodeRegistration::new(self.name.clone(), self.capabilities.clone())
    }

    /// Execute one assignment. Inputs are owned by this call. Panics are caught and
    /// converted to a failure. Dropping the returned future cancels execution.
    pub async fn execute(&self, assignment: TaskAssignment) -> AgentOutcome {
        if assignment.node_id != self.node_id {
            return AgentOutcome::Failed(format!(
                "assignment targets node {} but this agent is {}",
                assignment.node_id, self.node_id
            ));
        }
        if !assignment
            .requirements
            .fits_within(&self.capabilities.resources)
        {
            return AgentOutcome::Failed(format!(
                "node {} cannot satisfy requirements {:?}",
                self.node_id, assignment.requirements
            ));
        }

        let delay_ms = self.delay_for(&assignment);
        let panic_task_id = assignment.task_id.clone();
        let fault = self
            .policy
            .faults
            .iter()
            .find(|rule| rule.matches(&assignment))
            .map(|rule| rule.kind);
        let duplicate_delivery = self.policy.duplicate_results;
        let label = assignment.label.clone();
        let task_id = assignment.task_id.clone();
        let attempt = assignment.attempt;
        let sequence = assignment.sequence;
        let node_id = self.node_id.clone();
        let node_name = self.name.clone();
        let operation = assignment.operation;
        let inputs = assignment.inputs;

        // Isolated execution: owned inputs, panic boundary, no shared mutable state.
        let execution = AssertUnwindSafe(async move {
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            if let Some(kind) = fault {
                return match kind {
                    FaultKind::TaskFailure => Err(AgentOutcome::Failed(format!(
                        "simulated task failure on node {node_id} for {label} attempt {attempt}"
                    ))),
                    FaultKind::Disconnect => Err(AgentOutcome::Disconnected(format!(
                        "simulated disconnect on node {node_id} during {label} attempt {attempt}"
                    ))),
                };
            }
            let value = execute_operation(&operation, &inputs)
                .map_err(|err| AgentOutcome::Failed(format!("execution error: {err}")))?;
            let output = TaskOutput {
                task_id,
                sequence,
                attempt,
                node_id: node_id.clone(),
                value,
            };
            let metadata = ExecutionMetadata {
                node_id,
                attempt,
                execution_ms: delay_ms,
                isolated: true,
                detail: format!("executed by simulated node {node_name} in an isolated future"),
            };
            Ok(AgentOutcome::Completed {
                output,
                metadata,
                duplicate_delivery,
            })
        })
        .catch_unwind()
        .await;

        match execution {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(outcome)) => outcome,
            Err(_) => AgentOutcome::Failed(format!(
                "task {panic_task_id} panicked inside the node execution boundary"
            )),
        }
    }

    fn delay_for(&self, assignment: &TaskAssignment) -> u64 {
        if let Some(delay) = self.policy.per_label_delay_ms.get(&assignment.label) {
            return *delay;
        }
        if let Some(delay) = self.policy.default_delay_ms {
            return delay;
        }
        if let Some((min_ms, max_ms, seed)) = self.policy.random_delay {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            seed.hash(&mut hasher);
            assignment.task_id.hash(&mut hasher);
            assignment.attempt.hash(&mut hasher);
            let mut rng = StdRng::seed_from_u64(hasher.finish());
            return rng.gen_range(min_ms..=max_ms);
        }
        0
    }
}

fn execute_operation(operation: &TaskOperation, inputs: &[DataValue]) -> Result<DataValue, String> {
    match operation {
        TaskOperation::Produce { value } => Ok(value.clone()),
        TaskOperation::ConcatDependencies { separator } => {
            if inputs.is_empty() {
                return Err("ConcatDependencies needs at least one dependency input".to_owned());
            }
            let mut bytes = Vec::new();
            for (index, input) in inputs.iter().enumerate() {
                match input {
                    DataValue::Bytes(chunk) => {
                        if index > 0 {
                            bytes.extend_from_slice(separator);
                        }
                        bytes.extend_from_slice(chunk);
                    }
                    other => {
                        return Err(format!(
                            "ConcatDependencies needs bytes inputs, got {}",
                            other.kind()
                        ))
                    }
                }
            }
            Ok(DataValue::Bytes(bytes))
        }
        TaskOperation::SumDependencyTensors => {
            if inputs.is_empty() {
                return Err("SumDependencyTensors needs at least one dependency input".to_owned());
            }
            let tensors = collect_input_tensors(inputs)?;
            Ok(DataValue::Tensor(
                Tensor::sum(&tensors).map_err(|err| err.to_string())?,
            ))
        }
        TaskOperation::ConcatDependencyTensors { axis } => {
            if inputs.is_empty() {
                return Err(
                    "ConcatDependencyTensors needs at least one dependency input".to_owned(),
                );
            }
            let tensors = collect_input_tensors(inputs)?;
            Ok(DataValue::Tensor(
                Tensor::concat(&tensors, *axis).map_err(|err| err.to_string())?,
            ))
        }
    }
}

fn collect_input_tensors(inputs: &[DataValue]) -> Result<Vec<Tensor>, String> {
    inputs
        .iter()
        .map(|input| match input {
            DataValue::Tensor(tensor) => Ok(tensor.clone()),
            other => Err(format!("expected tensor input, got {}", other.kind())),
        })
        .collect()
}
