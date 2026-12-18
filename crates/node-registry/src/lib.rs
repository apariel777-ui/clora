//! Registers compute nodes, assigns unique IDs and tracks capacity, health and allocations.

use clor_core::{
    HardwareCapabilities, NodeAvailability, NodeHealth, NodeId, NodeRegistration, Resources, TaskId,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::RwLock;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RegistryError {
    #[error("node name must not be empty")]
    EmptyNodeName,
    #[error("invalid node capabilities: {0}")]
    InvalidCapabilities(String),
    #[error("node {0} not found")]
    NodeNotFound(NodeId),
    #[error("node {0} is not available for new assignments")]
    NodeUnavailable(NodeId),
    #[error("task {task_id} is already allocated on node {node_id}")]
    TaskAlreadyAllocated { node_id: NodeId, task_id: TaskId },
    #[error("node {node_id} cannot satisfy task {task_id}: requested {requested:?}, available {available:?}")]
    InsufficientResources {
        node_id: NodeId,
        task_id: TaskId,
        requested: Box<Resources>,
        available: Box<Resources>,
    },
    #[error("no allocation for task {task_id} on node {node_id}")]
    AllocationNotFound { node_id: NodeId, task_id: TaskId },
    #[error("resource accounting overflow on node {0}")]
    ResourceOverflow(NodeId),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub id: NodeId,
    pub name: String,
    pub capabilities: HardwareCapabilities,
    pub health: NodeHealth,
    pub availability: NodeAvailability,
    pub last_heartbeat: u64,
    /// Available resources reported with the most recent heartbeat, if any.
    pub reported_available: Option<Resources>,
    allocations: BTreeMap<TaskId, Resources>,
}

impl NodeRecord {
    pub fn total_resources(&self) -> Resources {
        self.capabilities.resources
    }

    pub fn allocated_resources(&self) -> Resources {
        self.allocations
            .values()
            .fold(Resources::default(), |acc, item| {
                acc.checked_add(item).unwrap_or(Resources {
                    cpu_cores: u32::MAX,
                    gpu_count: u32::MAX,
                    gpu_memory_mb: u64::MAX,
                    memory_mb: u64::MAX,
                    storage_mb: u64::MAX,
                    network_mbps: u64::MAX,
                })
            })
    }

    pub fn available_resources(&self) -> Resources {
        let total = self.total_resources();
        let allocated = self.allocated_resources();
        Resources {
            cpu_cores: total.cpu_cores.saturating_sub(allocated.cpu_cores),
            gpu_count: total.gpu_count.saturating_sub(allocated.gpu_count),
            gpu_memory_mb: total.gpu_memory_mb.saturating_sub(allocated.gpu_memory_mb),
            memory_mb: total.memory_mb.saturating_sub(allocated.memory_mb),
            storage_mb: total.storage_mb.saturating_sub(allocated.storage_mb),
            network_mbps: total.network_mbps.saturating_sub(allocated.network_mbps),
        }
    }

    pub fn active_tasks(&self) -> usize {
        self.allocations.len()
    }

    pub fn is_schedulable(&self) -> bool {
        self.availability == NodeAvailability::Available && self.health != NodeHealth::Unhealthy
    }

    pub fn allocation_for(&self, task_id: &TaskId) -> Option<&Resources> {
        self.allocations.get(task_id)
    }
}

#[derive(Debug, Default)]
struct RegistryState {
    nodes: BTreeMap<NodeId, NodeRecord>,
    next_node_number: u64,
}

#[derive(Debug, Clone, Default)]
pub struct NodeRegistry {
    inner: Arc<RwLock<RegistryState>>,
}

impl NodeRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a node and assign it the next unique `node-N` identifier.
    pub async fn register(
        &self,
        registration: NodeRegistration,
    ) -> Result<NodeRecord, RegistryError> {
        if registration.name.trim().is_empty() {
            return Err(RegistryError::EmptyNodeName);
        }
        let resources = registration.capabilities.resources;
        if resources.cpu_cores == 0 {
            return Err(RegistryError::InvalidCapabilities(
                "cpu_cores must be greater than zero".to_owned(),
            ));
        }
        if resources.memory_mb == 0 {
            return Err(RegistryError::InvalidCapabilities(
                "memory_mb must be greater than zero".to_owned(),
            ));
        }
        if resources.gpu_count == 0 && resources.gpu_memory_mb > 0 {
            return Err(RegistryError::InvalidCapabilities(
                "gpu_memory_mb requires gpu_count > 0".to_owned(),
            ));
        }

        let mut state = self.inner.write().await;
        let id = loop {
            state.next_node_number += 1;
            let candidate = NodeId::new(format!("node-{}", state.next_node_number));
            if !state.nodes.contains_key(&candidate) {
                break candidate;
            }
        };
        let record = NodeRecord {
            id: id.clone(),
            name: registration.name,
            capabilities: registration.capabilities,
            health: NodeHealth::Healthy,
            availability: NodeAvailability::Available,
            last_heartbeat: 0,
            reported_available: None,
            allocations: BTreeMap::new(),
        };
        state.nodes.insert(id, record.clone());
        Ok(record)
    }

    pub async fn get(&self, node_id: &NodeId) -> Result<NodeRecord, RegistryError> {
        self.inner
            .read()
            .await
            .nodes
            .get(node_id)
            .cloned()
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))
    }

    /// All nodes ordered by node id.
    pub async fn list(&self) -> Vec<NodeRecord> {
        self.inner.read().await.nodes.values().cloned().collect()
    }

    pub async fn len(&self) -> usize {
        self.inner.read().await.nodes.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.len().await == 0
    }

    pub async fn available_resources(&self, node_id: &NodeId) -> Result<Resources, RegistryError> {
        Ok(self.get(node_id).await?.available_resources())
    }

    /// Reserve resources for a task on a node. Fails if the node cannot satisfy the request.
    pub async fn allocate(
        &self,
        node_id: &NodeId,
        task_id: &TaskId,
        requirements: Resources,
    ) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        if !node.is_schedulable() {
            return Err(RegistryError::NodeUnavailable(node_id.clone()));
        }
        if node.allocations.contains_key(task_id) {
            return Err(RegistryError::TaskAlreadyAllocated {
                node_id: node_id.clone(),
                task_id: task_id.clone(),
            });
        }
        let available = node.available_resources();
        if !requirements.fits_within(&available) {
            return Err(RegistryError::InsufficientResources {
                node_id: node_id.clone(),
                task_id: task_id.clone(),
                requested: Box::new(requirements),
                available: Box::new(available),
            });
        }
        let allocated = node
            .allocated_resources()
            .checked_add(&requirements)
            .ok_or_else(|| RegistryError::ResourceOverflow(node_id.clone()))?;
        if !allocated.fits_within(&node.total_resources()) {
            return Err(RegistryError::ResourceOverflow(node_id.clone()));
        }
        node.allocations.insert(task_id.clone(), requirements);
        Ok(node.clone())
    }

    /// Release a finished task's reservation and return the freed resources.
    pub async fn release(
        &self,
        node_id: &NodeId,
        task_id: &TaskId,
    ) -> Result<Resources, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.allocations
            .remove(task_id)
            .ok_or_else(|| RegistryError::AllocationNotFound {
                node_id: node_id.clone(),
                task_id: task_id.clone(),
            })
    }

    pub async fn set_health(
        &self,
        node_id: &NodeId,
        health: NodeHealth,
    ) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.health = health;
        Ok(node.clone())
    }

    pub async fn set_availability(
        &self,
        node_id: &NodeId,
        availability: NodeAvailability,
    ) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.availability = availability;
        Ok(node.clone())
    }

    /// Take a node out of service: unavailable and unhealthy.
    pub async fn mark_offline(&self, node_id: &NodeId) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.availability = NodeAvailability::Unavailable;
        node.health = NodeHealth::Unhealthy;
        Ok(node.clone())
    }

    pub async fn record_heartbeat(&self, node_id: &NodeId) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.last_heartbeat = node.last_heartbeat.saturating_add(1);
        Ok(node.clone())
    }

    /// Record a heartbeat that also reports the node's available resources.
    pub async fn record_heartbeat_with_resources(
        &self,
        node_id: &NodeId,
        available: Resources,
    ) -> Result<NodeRecord, RegistryError> {
        let mut state = self.inner.write().await;
        let node = state
            .nodes
            .get_mut(node_id)
            .ok_or_else(|| RegistryError::NodeNotFound(node_id.clone()))?;
        node.last_heartbeat = node.last_heartbeat.saturating_add(1);
        node.reported_available = Some(available);
        Ok(node.clone())
    }
}
