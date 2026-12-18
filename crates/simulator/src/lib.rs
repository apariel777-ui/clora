//! Simulates several nodes on one computer using an in-process transport.

use async_trait::async_trait;
use clor_core::{NodeAvailability, NodeHealth, NodeId, NodeRegistration};
use futures_core::Stream;
use node_agent::{AgentError, AgentOutcome, NodeAgent, NodePolicy};
use node_registry::{NodeRegistry, RegistryError};
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use thiserror::Error;
use tokio::sync::{mpsc, RwLock};
use transport::{NodeReport, ReportStream, TaskAssignment, Transport, TransportError};

#[derive(Debug, Error)]
pub enum SimulationError {
    #[error("registry error: {0}")]
    Registry(#[from] RegistryError),
    #[error("agent error: {0}")]
    Agent(#[from] AgentError),
    #[error("node {0} is not part of this cluster")]
    UnknownNode(NodeId),
}

/// In-process transport. Each connected node is an `Arc<NodeAgent>`.
#[derive(Clone, Default)]
pub struct InMemoryTransport {
    nodes: Arc<RwLock<HashMap<NodeId, Arc<NodeAgent>>>>,
}

impl InMemoryTransport {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn add_node(&self, agent: Arc<NodeAgent>) {
        self.nodes
            .write()
            .await
            .insert(agent.node_id().clone(), agent);
    }

    pub async fn remove_node(&self, node_id: &NodeId) -> bool {
        self.nodes.write().await.remove(node_id).is_some()
    }
}

struct ChannelStream {
    rx: mpsc::Receiver<Result<NodeReport, TransportError>>,
}

impl Stream for ChannelStream {
    type Item = Result<NodeReport, TransportError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

#[async_trait]
impl Transport for InMemoryTransport {
    async fn dispatch(&self, assignment: TaskAssignment) -> Result<ReportStream, TransportError> {
        let target = assignment.node_id.clone();
        let agent = self
            .nodes
            .read()
            .await
            .get(&target)
            .cloned()
            .ok_or_else(|| TransportError::NodeDisconnected(target.clone()))?;

        let task_id = assignment.task_id.clone();
        let attempt = assignment.attempt;
        let node_id = assignment.node_id.clone();
        let (tx, rx) = mpsc::channel(8);
        // Keep a second sender to detect receiver cancellation (timeout / abort).
        let guard = tx.clone();

        let run = async move {
            let started = NodeReport::Started {
                task_id: task_id.clone(),
                attempt,
                node_id: node_id.clone(),
            };
            if tx.send(Ok(started)).await.is_err() {
                return;
            }
            match agent.execute(assignment).await {
                AgentOutcome::Completed {
                    output,
                    metadata,
                    duplicate_delivery,
                } => {
                    let report = NodeReport::Completed { output, metadata };
                    let _ = tx.send(Ok(report.clone())).await;
                    if duplicate_delivery {
                        let _ = tx.send(Ok(report)).await;
                    }
                }
                AgentOutcome::Failed(error) => {
                    let _ = tx
                        .send(Ok(NodeReport::Failed {
                            task_id,
                            attempt,
                            node_id,
                            error,
                        }))
                        .await;
                }
                AgentOutcome::Disconnected(error) => {
                    let _ = tx.send(Err(TransportError::Io(error))).await;
                }
            }
        };

        tokio::spawn(async move {
            tokio::select! {
                _ = run => {}
                // Dropping the report stream closes this channel and cancels the execution.
                _ = guard.closed() => {}
            }
        });

        Ok(Box::pin(ChannelStream { rx }))
    }
}

/// Configuration for one simulated node.
#[derive(Debug, Clone)]
pub struct SimulatedNodeSpec {
    pub registration: NodeRegistration,
    pub policy: NodePolicy,
}

impl SimulatedNodeSpec {
    pub fn new(name: impl Into<String>, capabilities: clor_core::HardwareCapabilities) -> Self {
        Self {
            registration: NodeRegistration::new(name, capabilities),
            policy: NodePolicy::deterministic(),
        }
    }

    pub fn with_policy(mut self, policy: NodePolicy) -> Self {
        self.policy = policy;
        self
    }
}

/// A set of simulated nodes sharing one registry and one in-process transport.
pub struct SimulationCluster {
    registry: NodeRegistry,
    transport: Arc<InMemoryTransport>,
}

impl SimulationCluster {
    pub async fn start(specs: Vec<SimulatedNodeSpec>) -> Result<Self, SimulationError> {
        let registry = NodeRegistry::new();
        let transport = Arc::new(InMemoryTransport::new());
        for spec in specs {
            let agent =
                Arc::new(NodeAgent::register(&registry, spec.registration, spec.policy).await?);
            transport.add_node(agent).await;
        }
        Ok(Self {
            registry,
            transport,
        })
    }

    pub fn registry(&self) -> NodeRegistry {
        self.registry.clone()
    }

    pub fn transport(&self) -> Arc<dyn Transport> {
        self.transport.clone()
    }

    pub async fn node_ids(&self) -> Vec<NodeId> {
        self.registry
            .list()
            .await
            .into_iter()
            .map(|node| node.id)
            .collect()
    }

    /// Take a node offline in both the registry and the transport.
    pub async fn disconnect_node(&self, node_id: &NodeId) -> Result<(), SimulationError> {
        if !self.transport.remove_node(node_id).await {
            return Err(SimulationError::UnknownNode(node_id.clone()));
        }
        self.registry
            .set_availability(node_id, NodeAvailability::Unavailable)
            .await?;
        self.registry
            .set_health(node_id, NodeHealth::Unhealthy)
            .await?;
        Ok(())
    }
}
