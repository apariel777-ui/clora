//! Real node runtime: connects to the CLOR coordinator over gRPC, registers its
//! capabilities, sends heartbeats, receives task assignments on a long-lived stream,
//! executes them with the existing `NodeAgent`, and returns structured results.

use crate::{AgentError, AgentOutcome, NodeAgent, NodePolicy};
use clor_core::{HardwareCapabilities, NodeId, NodeRegistration, TaskId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
use tracing::{info, warn};
use transport::proto;
use transport::{
    assignment_from_proto, registration_to_proto, resources_to_proto, result_to_proto, Limits,
    TaskAssignment,
};

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub coordinator_url: String,
    pub auth_token: String,
    pub name: String,
    pub capabilities: HardwareCapabilities,
    pub policy: NodePolicy,
    /// Heartbeat interval requested when registering (used if the coordinator does not
    /// return one).
    pub heartbeat_interval: Duration,
    /// PEM-encoded CA certificate used to verify the coordinator's TLS certificate.
    pub tls_ca_pem: String,
    /// PEM-encoded client certificate presented to the coordinator (mTLS).
    pub tls_client_cert_pem: String,
    /// PEM-encoded private key for the client certificate.
    pub tls_client_key_pem: String,
    pub limits: Limits,
}

impl NodeConfig {
    pub fn new(
        coordinator_url: impl Into<String>,
        auth_token: impl Into<String>,
        name: impl Into<String>,
        capabilities: HardwareCapabilities,
    ) -> Self {
        Self {
            coordinator_url: coordinator_url.into(),
            auth_token: auth_token.into(),
            name: name.into(),
            capabilities,
            policy: NodePolicy::deterministic(),
            heartbeat_interval: Duration::from_millis(500),
            tls_ca_pem: String::new(),
            tls_client_cert_pem: String::new(),
            tls_client_key_pem: String::new(),
            limits: Limits::default(),
        }
    }

    pub fn with_policy(mut self, policy: NodePolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    pub fn with_tls_ca_pem(mut self, ca_pem: impl Into<String>) -> Self {
        self.tls_ca_pem = ca_pem.into();
        self
    }

    pub fn with_tls_client_identity(
        mut self,
        cert_pem: impl Into<String>,
        key_pem: impl Into<String>,
    ) -> Self {
        self.tls_client_cert_pem = cert_pem.into();
        self.tls_client_key_pem = key_pem.into();
        self
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
}

enum SessionEnd {
    /// Connection dropped or ended; reconnect and register again.
    Disconnected(String),
    /// Authentication or protocol rejection; reconnecting cannot help.
    Fatal(AgentError),
}

type RunningTasks = Arc<Mutex<HashMap<(TaskId, u32), JoinHandle<()>>>>;

/// Runs one node agent process. Each connection registers with CLOR, opens the task
/// channel, and reconnects automatically when the connection is lost.
pub struct NodeRuntime {
    config: NodeConfig,
}

impl NodeRuntime {
    pub fn new(config: NodeConfig) -> Self {
        Self { config }
    }

    pub async fn run_forever(&self) -> Result<(), AgentError> {
        loop {
            match self.run_session().await {
                Ok(SessionEnd::Disconnected(reason)) | Err(SessionEnd::Disconnected(reason)) => {
                    warn!(reason=%reason, "connection to coordinator lost; reconnecting");
                }
                Ok(SessionEnd::Fatal(err)) | Err(SessionEnd::Fatal(err)) => return Err(err),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    async fn run_session(&self) -> Result<SessionEnd, SessionEnd> {
        use proto::clor_control_client::ClorControlClient;
        use proto::node_message::Payload;

        if self.config.tls_ca_pem.trim().is_empty() {
            return Err(SessionEnd::Fatal(AgentError::Rejected(
                "a TLS CA certificate is required to connect to the coordinator".to_owned(),
            )));
        }
        if self.config.tls_client_cert_pem.trim().is_empty()
            || self.config.tls_client_key_pem.trim().is_empty()
        {
            return Err(SessionEnd::Fatal(AgentError::Rejected(
                "a TLS client certificate and key are required for mutual TLS".to_owned(),
            )));
        }
        let identity = Identity::from_pem(
            self.config.tls_client_cert_pem.clone(),
            self.config.tls_client_key_pem.clone(),
        );
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(self.config.tls_ca_pem.clone()))
            .identity(identity);
        let channel = Endpoint::from_shared(self.config.coordinator_url.clone())
            .map_err(|err| SessionEnd::Fatal(AgentError::Rejected(err.to_string())))?
            .tls_config(tls)
            .map_err(|err| SessionEnd::Fatal(AgentError::Rejected(err.to_string())))?
            .connect()
            .await
            .map_err(|err| SessionEnd::Disconnected(format!("connect failed: {err}")))?;
        let max_message_size = self.config.limits.max_message_bytes;
        let mut client = ClorControlClient::new(channel)
            .max_decoding_message_size(max_message_size)
            .max_encoding_message_size(max_message_size);

        let registration =
            NodeRegistration::new(self.config.name.clone(), self.config.capabilities.clone());
        let response = client
            .register_node(registration_to_proto(
                &self.config.auth_token,
                &registration,
            ))
            .await
            .map_err(classify_status)?
            .into_inner();
        let node_id = NodeId::new(response.node_id);
        let heartbeat_ms = if response.heartbeat_interval_ms > 0 {
            response.heartbeat_interval_ms
        } else {
            self.config.heartbeat_interval.as_millis() as u64
        };
        info!(node=%node_id, name=%self.config.name, "registered with coordinator");

        let agent = NodeAgent::from_identity(
            node_id.clone(),
            self.config.name.clone(),
            self.config.capabilities.clone(),
            self.config.policy.clone(),
        );

        let (out_tx, out_rx) = mpsc::channel::<proto::NodeMessage>(256);
        let hello = proto::NodeMessage {
            payload: Some(Payload::Hello(proto::ChannelHello {
                auth_token: self.config.auth_token.clone(),
                node_id: node_id.to_string(),
            })),
        };
        out_tx
            .send(hello)
            .await
            .map_err(|_| SessionEnd::Disconnected("outbound channel closed".to_owned()))?;

        let mut inbound = client
            .open_channel(ReceiverStream::new(out_rx))
            .await
            .map_err(classify_status)?
            .into_inner();

        // Heartbeats report the node's currently available resources and keep the
        // coordinator's connection status fresh.
        let hb_tx = out_tx.clone();
        let hb_token = self.config.auth_token.clone();
        let hb_node = node_id.clone();
        let hb_available = self.config.capabilities.resources;
        let heartbeat_task: JoinHandle<()> = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(heartbeat_ms.max(50)));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let heartbeat = proto::NodeMessage {
                    payload: Some(Payload::Heartbeat(proto::HeartbeatRequest {
                        auth_token: hb_token.clone(),
                        node_id: hb_node.to_string(),
                        available: Some(resources_to_proto(&hb_available)),
                    })),
                };
                if hb_tx.send(heartbeat).await.is_err() {
                    break;
                }
            }
        });

        let running: RunningTasks = Arc::new(Mutex::new(HashMap::new()));

        let end = loop {
            match inbound.message().await {
                Ok(Some(message)) => match message.payload {
                    Some(proto::coordinator_message::Payload::Assignment(assignment)) => {
                        if NodeId::new(assignment.node_id.clone()) != node_id {
                            warn!(
                                task=%assignment.task_id,
                                target=%assignment.node_id,
                                "ignoring assignment for another node"
                            );
                            continue;
                        }
                        if let Err(reason) =
                            self.config.limits.check_assignment_message(&assignment)
                        {
                            warn!(
                                task=%assignment.task_id,
                                attempt=assignment.attempt,
                                reason=%reason,
                                "assignment rejected by limits"
                            );
                            send_failed_without_running(
                                out_tx.clone(),
                                assignment.task_id,
                                assignment.attempt,
                                node_id.to_string(),
                                format!("assignment rejected by limits: {reason}"),
                            )
                            .await;
                            continue;
                        }
                        let assignment = match assignment_from_proto(&assignment) {
                            Ok(assignment) => assignment,
                            Err(err) => {
                                warn!(error=%err, "ignoring malformed assignment");
                                continue;
                            }
                        };
                        spawn_remote_task(
                            agent.clone(),
                            assignment,
                            out_tx.clone(),
                            self.config.auth_token.clone(),
                            self.config.limits,
                            running.clone(),
                        );
                    }
                    Some(proto::coordinator_message::Payload::Cancel(cancel)) => {
                        let key = (TaskId::new(cancel.task_id), cancel.attempt);
                        let handle = running
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .remove(&key);
                        if let Some(handle) = handle {
                            handle.abort();
                            info!(task=%key.0, attempt=key.1, "task cancelled by coordinator");
                        }
                    }
                    None => {}
                },
                Ok(None) => {
                    break SessionEnd::Disconnected("coordinator closed the channel".to_owned())
                }
                Err(status) => break SessionEnd::Disconnected(status.to_string()),
            }
        };

        heartbeat_task.abort();
        {
            let mut guard = running.lock().unwrap_or_else(|err| err.into_inner());
            for (_, handle) in guard.drain() {
                handle.abort();
            }
        }
        Ok(end)
    }
}

async fn send_failed_without_running(
    out_tx: mpsc::Sender<proto::NodeMessage>,
    task_id: String,
    attempt: u32,
    node_id: String,
    error: String,
) {
    use proto::node_message::Payload;
    let _ = out_tx
        .send(proto::NodeMessage {
            payload: Some(Payload::Failed(proto::TaskFailedMessage {
                task_id: task_id.clone(),
                attempt,
                node_id: node_id.clone(),
                error,
            })),
        })
        .await;
    let _ = out_tx
        .send(proto::NodeMessage {
            payload: Some(Payload::Finished(proto::TaskFinishedMessage {
                task_id,
                attempt,
                node_id,
            })),
        })
        .await;
}

fn spawn_remote_task(
    agent: NodeAgent,
    assignment: TaskAssignment,
    out_tx: mpsc::Sender<proto::NodeMessage>,
    auth_token: String,
    limits: Limits,
    running: RunningTasks,
) {
    use proto::node_message::Payload;

    let key = (assignment.task_id.clone(), assignment.attempt);
    let node_id = assignment.node_id.clone();
    let task_id = assignment.task_id.clone();
    let attempt = assignment.attempt;
    let label = assignment.label.clone();
    let task_key = key.clone();
    let task_running = running.clone();

    let handle = tokio::spawn(async move {
        let started = proto::NodeMessage {
            payload: Some(Payload::Started(proto::TaskStartedMessage {
                task_id: task_id.to_string(),
                attempt,
                node_id: node_id.to_string(),
            })),
        };
        if out_tx.send(started).await.is_err() {
            return;
        }
        info!(task=%task_id, label=%label, attempt, node=%node_id, "task started");

        let finished = proto::NodeMessage {
            payload: Some(Payload::Finished(proto::TaskFinishedMessage {
                task_id: task_id.to_string(),
                attempt,
                node_id: node_id.to_string(),
            })),
        };

        match agent.execute(assignment).await {
            AgentOutcome::Completed {
                output,
                metadata,
                duplicate_delivery,
            } => {
                let result = match result_to_proto(&auth_token, &output, Some(&metadata)) {
                    Ok(result) => result,
                    Err(err) => {
                        let _ = out_tx
                            .send(proto::NodeMessage {
                                payload: Some(Payload::Failed(proto::TaskFailedMessage {
                                    task_id: task_id.to_string(),
                                    attempt,
                                    node_id: node_id.to_string(),
                                    error: format!("result serialization failed: {err}"),
                                })),
                            })
                            .await;
                        return;
                    }
                };
                if let Err(reason) = limits.check_result_message(&result) {
                    let _ = out_tx
                        .send(proto::NodeMessage {
                            payload: Some(Payload::Failed(proto::TaskFailedMessage {
                                task_id: task_id.to_string(),
                                attempt,
                                node_id: node_id.to_string(),
                                error: format!("result rejected by limits: {reason}"),
                            })),
                        })
                        .await;
                    let _ = out_tx.send(finished).await;
                    return;
                }
                let message = proto::NodeMessage {
                    payload: Some(Payload::Result(result)),
                };
                let _ = out_tx.send(message.clone()).await;
                if duplicate_delivery {
                    let _ = out_tx.send(message).await;
                }
                let _ = out_tx.send(finished).await;
                info!(task=%task_id, label=%label, attempt, node=%node_id, "result sent");
            }
            AgentOutcome::Failed(error) | AgentOutcome::Disconnected(error) => {
                let _ = out_tx
                    .send(proto::NodeMessage {
                        payload: Some(Payload::Failed(proto::TaskFailedMessage {
                            task_id: task_id.to_string(),
                            attempt,
                            node_id: node_id.to_string(),
                            error,
                        })),
                    })
                    .await;
                let _ = out_tx.send(finished).await;
            }
        }
        task_running
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&task_key);
    });
    running
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .insert(key, handle);
}

fn classify_status(status: tonic::Status) -> SessionEnd {
    match status.code() {
        tonic::Code::Unauthenticated
        | tonic::Code::PermissionDenied
        | tonic::Code::InvalidArgument
        | tonic::Code::Unimplemented => SessionEnd::Fatal(AgentError::Rejected(status.to_string())),
        _ => SessionEnd::Disconnected(status.to_string()),
    }
}
