//! Communication boundary between CLOR and nodes.
//!
//! Defines the transport trait, message types, Tonic/Protobuf wire types, and the
//! coordinator-side `NetworkTransport` used for gRPC node connections. The simulator
//! still supplies an in-process transport for V0.1 acceptance tests.

pub mod limits;
pub mod network;
pub mod tls;

pub use limits::Limits;
pub use network::NetworkTransport;

use async_trait::async_trait;
use clor_core::{
    DataValue, ExecutionMetadata, HardwareCapabilities, NodeId, NodeRegistration, Priority,
    Resources, TaskId, TaskOperation, TaskOutput, WorkloadId,
};
use futures_core::Stream;
use std::collections::BTreeMap;
use std::pin::Pin;
use thiserror::Error;

// Generated Tonic stubs return `Result<_, tonic::Status>`, and generated protobuf
// enums carry large message variants. Suppress those lints for generated code only.
#[allow(clippy::result_large_err, clippy::large_enum_variant)]
pub mod proto {
    tonic::include_proto!("clor.v1");
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TransportError {
    #[error("node {0} is not connected")]
    NodeDisconnected(NodeId),
    #[error("node {0} was not found")]
    NodeNotFound(NodeId),
    #[error("transport I/O error: {0}")]
    Io(String),
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("authentication failed: {0}")]
    Authentication(String),
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// Everything a node needs to execute one task attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskAssignment {
    pub task_id: TaskId,
    pub workload_id: WorkloadId,
    pub label: String,
    pub sequence: u32,
    pub attempt: u32,
    pub node_id: NodeId,
    pub operation: TaskOperation,
    pub dependency_ids: Vec<TaskId>,
    /// Outputs of `dependency_ids` in the same order.
    pub inputs: Vec<DataValue>,
    pub requirements: Resources,
    pub timeout_ms: u64,
    pub priority: Priority,
}

/// Messages streamed from a node during one attempt.
#[derive(Debug, Clone, PartialEq)]
pub enum NodeReport {
    Started {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
    },
    Completed {
        output: TaskOutput,
        metadata: ExecutionMetadata,
    },
    Failed {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
        error: String,
    },
}

/// A stream of node reports. Dropping the stream cancels the attempt.
pub type ReportStream =
    Pin<Box<dyn Stream<Item = Result<NodeReport, TransportError>> + Send + 'static>>;

#[async_trait]
pub trait Transport: Send + Sync {
    /// Send an assignment to its target node and return a stream of reports.
    async fn dispatch(&self, assignment: TaskAssignment) -> Result<ReportStream, TransportError>;
}

pub fn resources_to_proto(resources: &Resources) -> proto::ResourceVector {
    proto::ResourceVector {
        cpu_cores: resources.cpu_cores,
        gpu_count: resources.gpu_count,
        gpu_memory_mb: resources.gpu_memory_mb,
        memory_mb: resources.memory_mb,
        storage_mb: resources.storage_mb,
        network_mbps: resources.network_mbps,
    }
}

pub fn resources_from_proto(resources: &proto::ResourceVector) -> Resources {
    Resources {
        cpu_cores: resources.cpu_cores,
        gpu_count: resources.gpu_count,
        gpu_memory_mb: resources.gpu_memory_mb,
        memory_mb: resources.memory_mb,
        storage_mb: resources.storage_mb,
        network_mbps: resources.network_mbps,
    }
}

fn capabilities_to_proto(
    capabilities: &HardwareCapabilities,
) -> proto::HardwareCapabilitiesMessage {
    proto::HardwareCapabilitiesMessage {
        total: Some(resources_to_proto(&capabilities.resources)),
        cpu_model: capabilities.cpu_model.clone(),
        labels: capabilities.labels.clone().into_iter().collect(),
    }
}

fn capabilities_from_proto(
    capabilities: &proto::HardwareCapabilitiesMessage,
) -> Result<HardwareCapabilities, TransportError> {
    let total = capabilities
        .total
        .as_ref()
        .ok_or_else(|| TransportError::Serialization("missing total resources".to_owned()))?;
    let labels: BTreeMap<String, String> = capabilities
        .labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    Ok(HardwareCapabilities {
        resources: resources_from_proto(total),
        cpu_model: capabilities.cpu_model.clone(),
        labels,
    })
}

pub fn registration_to_proto(
    auth_token: &str,
    registration: &NodeRegistration,
) -> proto::RegisterNodeRequest {
    proto::RegisterNodeRequest {
        auth_token: auth_token.to_owned(),
        name: registration.name.clone(),
        capabilities: Some(capabilities_to_proto(&registration.capabilities)),
    }
}

pub fn registration_from_proto(
    request: &proto::RegisterNodeRequest,
) -> Result<NodeRegistration, TransportError> {
    let capabilities = request
        .capabilities
        .as_ref()
        .ok_or_else(|| TransportError::Serialization("missing capabilities".to_owned()))?;
    Ok(NodeRegistration {
        name: request.name.clone(),
        capabilities: capabilities_from_proto(capabilities)?,
    })
}

fn priority_to_proto(priority: Priority) -> i32 {
    match priority {
        Priority::Low => proto::TaskPriority::Low as i32,
        Priority::Normal => proto::TaskPriority::Normal as i32,
        Priority::High => proto::TaskPriority::High as i32,
        Priority::Critical => proto::TaskPriority::Critical as i32,
    }
}

fn priority_from_proto(value: i32) -> Result<Priority, TransportError> {
    match proto::TaskPriority::try_from(value) {
        Ok(proto::TaskPriority::Low) => Ok(Priority::Low),
        Ok(proto::TaskPriority::Normal) => Ok(Priority::Normal),
        Ok(proto::TaskPriority::High) => Ok(Priority::High),
        Ok(proto::TaskPriority::Critical) => Ok(Priority::Critical),
        Err(_) => Err(TransportError::Protocol(format!(
            "unknown task priority value {value}"
        ))),
    }
}

pub fn assignment_to_proto(
    auth_token: &str,
    assignment: &TaskAssignment,
) -> Result<proto::TaskAssignmentMessage, TransportError> {
    let operation_json = serde_json::to_string(&assignment.operation)
        .map_err(|err| TransportError::Serialization(err.to_string()))?;
    let mut input_values_json = Vec::with_capacity(assignment.inputs.len());
    for input in &assignment.inputs {
        input_values_json.push(
            serde_json::to_string(input)
                .map_err(|err| TransportError::Serialization(err.to_string()))?,
        );
    }
    Ok(proto::TaskAssignmentMessage {
        auth_token: auth_token.to_owned(),
        task_id: assignment.task_id.to_string(),
        workload_id: assignment.workload_id.to_string(),
        label: assignment.label.clone(),
        sequence: assignment.sequence,
        attempt: assignment.attempt,
        node_id: assignment.node_id.to_string(),
        operation_json,
        dependency_ids: assignment
            .dependency_ids
            .iter()
            .map(TaskId::to_string)
            .collect(),
        input_values_json,
        requirements: Some(resources_to_proto(&assignment.requirements)),
        timeout_ms: assignment.timeout_ms,
        priority: priority_to_proto(assignment.priority),
    })
}

pub fn assignment_from_proto(
    message: &proto::TaskAssignmentMessage,
) -> Result<TaskAssignment, TransportError> {
    let operation: TaskOperation = serde_json::from_str(&message.operation_json)
        .map_err(|err| TransportError::Serialization(err.to_string()))?;
    let mut inputs = Vec::with_capacity(message.input_values_json.len());
    for raw in &message.input_values_json {
        inputs.push(
            serde_json::from_str::<DataValue>(raw)
                .map_err(|err| TransportError::Serialization(err.to_string()))?,
        );
    }
    let requirements = message
        .requirements
        .as_ref()
        .map(resources_from_proto)
        .unwrap_or_default();
    Ok(TaskAssignment {
        task_id: TaskId::new(message.task_id.clone()),
        workload_id: WorkloadId::new(message.workload_id.clone()),
        label: message.label.clone(),
        sequence: message.sequence,
        attempt: message.attempt,
        node_id: NodeId::new(message.node_id.clone()),
        operation,
        dependency_ids: message
            .dependency_ids
            .iter()
            .map(|id| TaskId::new(id.clone()))
            .collect(),
        inputs,
        requirements,
        timeout_ms: message.timeout_ms,
        priority: priority_from_proto(message.priority)?,
    })
}

pub fn result_to_proto(
    auth_token: &str,
    output: &TaskOutput,
    metadata: Option<&ExecutionMetadata>,
) -> Result<proto::TaskResultMessage, TransportError> {
    let value_json = serde_json::to_string(&output.value)
        .map_err(|err| TransportError::Serialization(err.to_string()))?;
    Ok(proto::TaskResultMessage {
        auth_token: auth_token.to_owned(),
        task_id: output.task_id.to_string(),
        sequence: output.sequence,
        attempt: output.attempt,
        node_id: output.node_id.to_string(),
        value_json,
        metadata: metadata.map(|meta| proto::ExecutionMetadataMessage {
            node_id: meta.node_id.to_string(),
            attempt: meta.attempt,
            execution_ms: meta.execution_ms,
            isolated: meta.isolated,
            detail: meta.detail.clone(),
        }),
    })
}

pub fn result_from_proto(
    message: &proto::TaskResultMessage,
) -> Result<(TaskOutput, Option<ExecutionMetadata>), TransportError> {
    let value: DataValue = serde_json::from_str(&message.value_json)
        .map_err(|err| TransportError::Serialization(err.to_string()))?;
    let output = TaskOutput {
        task_id: TaskId::new(message.task_id.clone()),
        sequence: message.sequence,
        attempt: message.attempt,
        node_id: NodeId::new(message.node_id.clone()),
        value,
    };
    let metadata = message.metadata.as_ref().map(|meta| ExecutionMetadata {
        node_id: NodeId::new(meta.node_id.clone()),
        attempt: meta.attempt,
        execution_ms: meta.execution_ms,
        isolated: meta.isolated,
        detail: meta.detail.clone(),
    });
    Ok((output, metadata))
}
