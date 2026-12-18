//! Coordinator-side network transport.
//!
//! Each connected node has a long-lived gRPC stream. `NetworkTransport` implements the
//! existing `Transport` trait by sending assignments over that stream and turning
//! inbound node messages into per-attempt report streams for the orchestration engine.

use crate::limits::Limits;
use crate::proto;
use crate::{
    assignment_to_proto, result_from_proto, NodeReport, ReportStream, TaskAssignment, Transport,
    TransportError,
};
use async_trait::async_trait;
use clor_core::{ExecutionMetadata, NodeId, TaskId, TaskOutput};
use futures_core::Stream;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

struct NodeChannel {
    tx: UnboundedSender<proto::CoordinatorMessage>,
    last_seen: Instant,
}

struct AttemptEntry {
    stream_id: u64,
    tx: UnboundedSender<Result<NodeReport, TransportError>>,
    node_id: NodeId,
}

#[derive(Default)]
struct HubState {
    channels: HashMap<NodeId, NodeChannel>,
    attempts: HashMap<(TaskId, u32), AttemptEntry>,
}

struct HubInner {
    auth_token: String,
    limits: Limits,
    state: Mutex<HubState>,
    next_stream_id: AtomicU64,
}

impl HubInner {
    fn send_report(
        &self,
        node_id: &NodeId,
        task_id: TaskId,
        attempt: u32,
        report: NodeReport,
    ) -> bool {
        let state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        match state.attempts.get(&(task_id, attempt)) {
            Some(entry) if &entry.node_id == node_id => entry.tx.send(Ok(report)).is_ok(),
            _ => false,
        }
    }

    fn finish_attempt(&self, node_id: &NodeId, task_id: &TaskId, attempt: u32) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let key = (task_id.clone(), attempt);
        let matches = state
            .attempts
            .get(&key)
            .is_some_and(|entry| &entry.node_id == node_id);
        if matches {
            // Dropping the sender lets the engine drain queued reports, then closes
            // the attempt stream.
            state.attempts.remove(&key);
        }
        matches
    }

    /// Called when the engine drops an attempt stream (timeout or abort). Removes the
    /// attempt and asks the node to stop executing it.
    fn release_attempt(&self, key: &(TaskId, u32), stream_id: u64, node_id: &NodeId) {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let matches = state
            .attempts
            .get(key)
            .is_some_and(|entry| entry.stream_id == stream_id);
        if !matches {
            return;
        }
        state.attempts.remove(key);
        if let Some(channel) = state.channels.get(node_id) {
            let _ = channel.tx.send(proto::CoordinatorMessage {
                payload: Some(proto::coordinator_message::Payload::Cancel(
                    proto::CancelTaskRequest {
                        auth_token: self.auth_token.clone(),
                        task_id: key.0.to_string(),
                        attempt: key.1,
                    },
                )),
            });
        }
    }
}

struct AttemptGuard {
    hub: Arc<HubInner>,
    key: (TaskId, u32),
    stream_id: u64,
    node_id: NodeId,
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        self.hub
            .release_attempt(&self.key, self.stream_id, &self.node_id);
    }
}

struct AttemptStream {
    rx: UnboundedReceiver<Result<NodeReport, TransportError>>,
    _guard: AttemptGuard,
}

impl Stream for AttemptStream {
    type Item = Result<NodeReport, TransportError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Coordinator-side transport for real node processes connected over gRPC.
#[derive(Clone)]
pub struct NetworkTransport {
    inner: Arc<HubInner>,
}

impl NetworkTransport {
    pub fn new(auth_token: impl Into<String>, limits: Limits) -> Self {
        Self {
            inner: Arc::new(HubInner {
                auth_token: auth_token.into(),
                limits,
                state: Mutex::new(HubState::default()),
                next_stream_id: AtomicU64::new(1),
            }),
        }
    }

    /// Register the outbound sender for a node channel. Replaces any previous channel
    /// for the same node id.
    pub fn attach_node(&self, node_id: NodeId, tx: UnboundedSender<proto::CoordinatorMessage>) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.channels.insert(
            node_id,
            NodeChannel {
                tx,
                last_seen: Instant::now(),
            },
        );
    }

    /// Remove a node channel and fail every attempt that was waiting on that node.
    pub fn detach_node(&self, node_id: &NodeId) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.channels.remove(node_id);
        let keys: Vec<(TaskId, u32)> = state
            .attempts
            .iter()
            .filter(|(_, entry)| &entry.node_id == node_id)
            .map(|(key, _)| key.clone())
            .collect();
        for key in keys {
            if let Some(entry) = state.attempts.remove(&key) {
                let _ = entry
                    .tx
                    .send(Err(TransportError::NodeDisconnected(node_id.clone())));
            }
        }
    }

    pub fn touch_node(&self, node_id: &NodeId) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if let Some(channel) = state.channels.get_mut(node_id) {
            channel.last_seen = Instant::now();
        }
    }

    pub fn connected_nodes(&self) -> Vec<NodeId> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let mut nodes: Vec<NodeId> = state.channels.keys().cloned().collect();
        nodes.sort();
        nodes
    }

    /// Nodes whose channel has been silent for longer than `timeout`.
    pub fn stale_nodes(&self, now: Instant, timeout: Duration) -> Vec<NodeId> {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let mut stale: Vec<NodeId> = state
            .channels
            .iter()
            .filter(|(_, channel)| now.duration_since(channel.last_seen) > timeout)
            .map(|(node_id, _)| node_id.clone())
            .collect();
        stale.sort();
        stale
    }

    pub fn has_attempt(&self, task_id: &TaskId, attempt: u32) -> bool {
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        state.attempts.contains_key(&(task_id.clone(), attempt))
    }

    /// Route one inbound stream message from `node_id` to the waiting attempt stream.
    /// Returns true when the message found a matching attempt.
    pub fn deliver(&self, node_id: &NodeId, message: proto::NodeMessage) -> bool {
        use proto::node_message::Payload;
        let Some(payload) = message.payload else {
            return false;
        };
        self.touch_node(node_id);
        match payload {
            Payload::Started(started) => {
                let started_node = NodeId::new(started.node_id);
                if &started_node != node_id {
                    return false;
                }
                let task_id = TaskId::new(started.task_id);
                self.inner.send_report(
                    node_id,
                    task_id.clone(),
                    started.attempt,
                    NodeReport::Started {
                        task_id,
                        attempt: started.attempt,
                        node_id: started_node,
                    },
                )
            }
            Payload::Result(result) => {
                if let Err(reason) = self.inner.limits.check_result_message(&result) {
                    let result_node = NodeId::new(result.node_id.clone());
                    if &result_node != node_id {
                        return false;
                    }
                    let task_id = TaskId::new(result.task_id.clone());
                    return self.inner.send_report(
                        node_id,
                        task_id.clone(),
                        result.attempt,
                        NodeReport::Failed {
                            task_id,
                            attempt: result.attempt,
                            node_id: result_node,
                            error: format!("result rejected by limits: {reason}"),
                        },
                    );
                }
                let (output, metadata) = match result_from_proto(&result) {
                    Ok(decoded) => decoded,
                    Err(_) => return false,
                };
                self.deliver_result(node_id, output, metadata)
            }
            Payload::Failed(failed) => {
                let failed_node = NodeId::new(failed.node_id);
                if &failed_node != node_id {
                    return false;
                }
                let task_id = TaskId::new(failed.task_id);
                self.inner.send_report(
                    node_id,
                    task_id.clone(),
                    failed.attempt,
                    NodeReport::Failed {
                        task_id,
                        attempt: failed.attempt,
                        node_id: failed_node,
                        error: failed.error,
                    },
                )
            }
            Payload::Finished(finished) => {
                if &NodeId::new(finished.node_id) != node_id {
                    return false;
                }
                self.inner
                    .finish_attempt(node_id, &TaskId::new(finished.task_id), finished.attempt)
            }
            Payload::Hello(_) | Payload::Heartbeat(_) => false,
        }
    }

    /// Route a structured result from `node_id`. Returns true when an attempt was waiting.
    pub fn deliver_result(
        &self,
        node_id: &NodeId,
        output: TaskOutput,
        metadata: Option<ExecutionMetadata>,
    ) -> bool {
        if &output.node_id != node_id {
            return false;
        }
        let task_id = output.task_id.clone();
        let attempt = output.attempt;
        let metadata = metadata.unwrap_or_else(|| ExecutionMetadata {
            node_id: output.node_id.clone(),
            attempt,
            execution_ms: 0,
            isolated: true,
            detail: "result delivered over the network".to_owned(),
        });
        self.inner.send_report(
            node_id,
            task_id,
            attempt,
            NodeReport::Completed { output, metadata },
        )
    }
}

#[async_trait]
impl Transport for NetworkTransport {
    async fn dispatch(&self, assignment: TaskAssignment) -> Result<ReportStream, TransportError> {
        let node_id = assignment.node_id.clone();
        let key = (assignment.task_id.clone(), assignment.attempt);
        let message = assignment_to_proto(&self.inner.auth_token, &assignment)?;
        self.inner
            .limits
            .check_assignment_message(&message)
            .map_err(|reason| {
                TransportError::Protocol(format!("assignment rejected by limits: {reason}"))
            })?;
        let stream_id = self.inner.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();

        {
            let mut state = self
                .inner
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.attempts.contains_key(&key) {
                return Err(TransportError::Protocol(format!(
                    "attempt {} for task {} is already in flight",
                    assignment.attempt, assignment.task_id
                )));
            }
            let Some(channel) = state.channels.get(&node_id) else {
                return Err(TransportError::NodeDisconnected(node_id));
            };
            let channel_tx = channel.tx.clone();
            if channel_tx
                .send(proto::CoordinatorMessage {
                    payload: Some(proto::coordinator_message::Payload::Assignment(message)),
                })
                .is_err()
            {
                state.channels.remove(&node_id);
                return Err(TransportError::NodeDisconnected(node_id));
            }
            state.attempts.insert(
                key.clone(),
                AttemptEntry {
                    stream_id,
                    tx,
                    node_id: node_id.clone(),
                },
            );
        }

        let guard = AttemptGuard {
            hub: self.inner.clone(),
            key,
            stream_id,
            node_id,
        };
        Ok(Box::pin(AttemptStream { rx, _guard: guard }))
    }
}
