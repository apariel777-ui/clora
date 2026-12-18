//! Coordinator network service: gRPC server implementation of `ClorControl`.
//!
//! Registers node processes, tracks connections with heartbeats, attaches node channels
//! to the `NetworkTransport` used by the existing orchestration engine, and marks nodes
//! offline when their channel closes or heartbeats stop.

use clor_core::{NodeAvailability, NodeHealth, NodeId};
use node_registry::{NodeRegistry, RegistryError};
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};
use transport::proto;
use transport::proto::clor_control_server::{ClorControl, ClorControlServer};
use transport::{
    registration_from_proto, resources_from_proto, result_from_proto, Limits, NetworkTransport,
    Transport,
};

/// Print one protocol line to stdout and flush it immediately. Used by CLI tools and
/// by the multi-process integration tests.
pub fn emit(line: impl AsRef<str>) {
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{}", line.as_ref());
    let _ = out.flush();
}

#[derive(Debug, Clone)]
pub struct CoordinatorConfig {
    pub auth_token: String,
    pub heartbeat_interval: Duration,
    pub node_timeout: Duration,
    pub limits: Limits,
}

impl CoordinatorConfig {
    pub fn new(auth_token: impl Into<String>) -> Self {
        Self {
            auth_token: auth_token.into(),
            heartbeat_interval: Duration::from_millis(500),
            node_timeout: Duration::from_millis(3_000),
            limits: Limits::default(),
        }
    }
}

struct Inner {
    config: CoordinatorConfig,
    registry: NodeRegistry,
    transport: NetworkTransport,
}

/// CLOR coordinator network service. Cloneable; share one instance between the gRPC
/// server, the orchestration engine and the heartbeat monitor.
#[derive(Clone)]
pub struct Coordinator {
    inner: Arc<Inner>,
}

impl Coordinator {
    pub fn new(config: CoordinatorConfig) -> Self {
        let transport = NetworkTransport::new(config.auth_token.clone(), config.limits);
        Self {
            inner: Arc::new(Inner {
                config,
                registry: NodeRegistry::new(),
                transport,
            }),
        }
    }

    pub fn registry(&self) -> NodeRegistry {
        self.inner.registry.clone()
    }

    pub fn transport(&self) -> Arc<dyn Transport> {
        Arc::new(self.inner.transport.clone())
    }

    pub fn connected_nodes(&self) -> Vec<NodeId> {
        self.inner.transport.connected_nodes()
    }

    pub fn service(&self) -> ClorControlServer<Self> {
        let max = self.inner.config.limits.max_message_bytes;
        ClorControlServer::new(self.clone())
            .max_decoding_message_size(max)
            .max_encoding_message_size(max)
    }

    /// Wait until at least `count` node processes have opened their channels.
    pub async fn wait_for_nodes(&self, count: usize, timeout: Duration) -> Result<(), String> {
        let deadline = Instant::now() + timeout;
        loop {
            let connected = self.connected_nodes().len();
            if connected >= count {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for {count} nodes; {connected} connected"
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Fail nodes whose channels have been silent longer than `node_timeout`.
    pub fn spawn_heartbeat_monitor(&self) -> JoinHandle<()> {
        let coordinator = self.clone();
        tokio::spawn(async move {
            let interval = coordinator
                .inner
                .config
                .heartbeat_interval
                .max(Duration::from_millis(50));
            loop {
                tokio::time::sleep(interval).await;
                let stale = coordinator
                    .inner
                    .transport
                    .stale_nodes(Instant::now(), coordinator.inner.config.node_timeout);
                for node_id in stale {
                    if let Ok(record) = coordinator.inner.registry.get(&node_id).await {
                        if record.availability == NodeAvailability::Available {
                            let _ = coordinator.inner.registry.mark_offline(&node_id).await;
                            emit(format!(
                                "NODE_OFFLINE {} {} reason=heartbeat_timeout",
                                record.id, record.name
                            ));
                        }
                    }
                    coordinator.inner.transport.detach_node(&node_id);
                }
            }
        })
    }

    #[allow(clippy::result_large_err)]
    fn authenticate(&self, token: &str) -> Result<(), Status> {
        if token == self.inner.config.auth_token {
            Ok(())
        } else {
            Err(Status::unauthenticated("invalid auth token"))
        }
    }

    async fn handle_node_message(&self, node_id: &NodeId, message: proto::NodeMessage) {
        use proto::node_message::Payload;
        if let Some(Payload::Heartbeat(heartbeat)) = &message.payload {
            if heartbeat.auth_token != self.inner.config.auth_token {
                warn!(node=%node_id, "heartbeat with invalid token ignored");
                return;
            }
            if NodeId::new(heartbeat.node_id.clone()) != *node_id {
                warn!(node=%node_id, "heartbeat with wrong node identity ignored");
                return;
            }
            let available = heartbeat
                .available
                .as_ref()
                .map(resources_from_proto)
                .unwrap_or_default();
            let total = match self.inner.registry.get(node_id).await {
                Ok(record) => record.capabilities.resources,
                Err(err) => {
                    warn!(node=%node_id, error=%err, "heartbeat from unknown node ignored");
                    return;
                }
            };
            if let Err(reason) = self
                .inner
                .config
                .limits
                .validate_available_resources(&total, &available)
            {
                warn!(node=%node_id, reason=%reason, "heartbeat rejected by limits");
                return;
            }
            match self
                .inner
                .registry
                .record_heartbeat_with_resources(node_id, available)
                .await
            {
                Ok(record) => {
                    self.inner.transport.touch_node(node_id);
                    if record.last_heartbeat == 1 {
                        emit(format!(
                            "NODE_HEARTBEAT {} cpu={} gpu={} memory_mb={}",
                            record.id,
                            available.cpu_cores,
                            available.gpu_count,
                            available.memory_mb
                        ));
                    }
                }
                Err(err) => warn!(node=%node_id, error=%err, "heartbeat rejected"),
            }
            return;
        }
        self.inner.transport.deliver(node_id, message);
    }
}

fn registry_status(err: RegistryError) -> Status {
    match err {
        RegistryError::EmptyNodeName | RegistryError::InvalidCapabilities(_) => {
            Status::invalid_argument(err.to_string())
        }
        RegistryError::NodeNotFound(_) => Status::not_found(err.to_string()),
        other => Status::internal(other.to_string()),
    }
}

#[tonic::async_trait]
impl ClorControl for Coordinator {
    async fn register_node(
        &self,
        request: Request<proto::RegisterNodeRequest>,
    ) -> Result<Response<proto::RegisterNodeResponse>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let registration = registration_from_proto(&request)
            .map_err(|err| Status::invalid_argument(err.to_string()))?;
        self.inner
            .config
            .limits
            .validate_registration(&registration)
            .map_err(Status::invalid_argument)?;
        let record = self
            .inner
            .registry
            .register(registration)
            .await
            .map_err(registry_status)?;
        info!(node=%record.id, name=%record.name, "node registered");
        emit(format!("NODE_REGISTERED {} {}", record.id, record.name));
        Ok(Response::new(proto::RegisterNodeResponse {
            node_id: record.id.to_string(),
            heartbeat_interval_ms: self.inner.config.heartbeat_interval.as_millis() as u64,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<proto::HeartbeatRequest>,
    ) -> Result<Response<proto::HeartbeatResponse>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let node_id = NodeId::new(request.node_id);
        let available = request
            .available
            .as_ref()
            .map(resources_from_proto)
            .unwrap_or_default();
        let record = self
            .inner
            .registry
            .get(&node_id)
            .await
            .map_err(registry_status)?;
        self.inner
            .config
            .limits
            .validate_available_resources(&record.capabilities.resources, &available)
            .map_err(Status::invalid_argument)?;
        self.inner
            .registry
            .record_heartbeat_with_resources(&node_id, available)
            .await
            .map_err(registry_status)?;
        self.inner.transport.touch_node(&node_id);
        Ok(Response::new(proto::HeartbeatResponse {
            acknowledged: true,
        }))
    }

    async fn report_update(
        &self,
        request: Request<proto::TaskUpdate>,
    ) -> Result<Response<proto::UpdateAck>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let node_id = NodeId::new(request.node_id);
        self.inner
            .registry
            .get(&node_id)
            .await
            .map_err(registry_status)?;
        debug!(task=%request.task_id, state=%request.state, node=%node_id, "update reported");
        Ok(Response::new(proto::UpdateAck { acknowledged: true }))
    }

    async fn submit_result(
        &self,
        request: Request<proto::TaskResultMessage>,
    ) -> Result<Response<proto::ResultAck>, Status> {
        let request = request.into_inner();
        self.authenticate(&request.auth_token)?;
        let node_id = NodeId::new(request.node_id.clone());
        self.inner
            .registry
            .get(&node_id)
            .await
            .map_err(registry_status)?;
        self.inner
            .config
            .limits
            .check_result_message(&request)
            .map_err(Status::invalid_argument)?;
        let (output, metadata) =
            result_from_proto(&request).map_err(|err| Status::invalid_argument(err.to_string()))?;
        let waiting = self
            .inner
            .transport
            .has_attempt(&output.task_id, output.attempt);
        let accepted = self
            .inner
            .transport
            .deliver_result(&node_id, output, metadata);
        Ok(Response::new(proto::ResultAck {
            accepted,
            duplicate: waiting && !accepted,
            message: if accepted {
                "result delivered to task".to_owned()
            } else {
                "no waiting attempt for this result".to_owned()
            },
        }))
    }

    type OpenChannelStream = ReceiverStream<Result<proto::CoordinatorMessage, Status>>;

    async fn open_channel(
        &self,
        request: Request<Streaming<proto::NodeMessage>>,
    ) -> Result<Response<Self::OpenChannelStream>, Status> {
        let mut inbound = request.into_inner();
        let (out_tx, out_rx) = mpsc::channel::<Result<proto::CoordinatorMessage, Status>>(128);
        let (hub_tx, mut hub_rx) = mpsc::unbounded_channel::<proto::CoordinatorMessage>();
        let coordinator = self.clone();

        // Bridge the transport hub's outbound queue to the gRPC response stream.
        tokio::spawn(async move {
            while let Some(message) = hub_rx.recv().await {
                if out_tx.send(Ok(message)).await.is_err() {
                    break;
                }
            }
        });

        tokio::spawn(async move {
            let hello = match tokio::time::timeout(Duration::from_secs(5), inbound.message()).await
            {
                Ok(Ok(Some(message))) => message,
                _ => return,
            };
            let Some(proto::node_message::Payload::Hello(hello)) = hello.payload else {
                warn!("channel closed: first message was not a hello");
                return;
            };
            if hello.auth_token != coordinator.inner.config.auth_token {
                warn!("channel closed: invalid auth token in hello");
                return;
            }
            let node_id = NodeId::new(hello.node_id);
            if let Err(err) = coordinator.inner.registry.get(&node_id).await {
                warn!(node=%node_id, error=%err, "channel closed: unknown node");
                return;
            }
            let _ = coordinator
                .inner
                .registry
                .set_availability(&node_id, NodeAvailability::Available)
                .await;
            let _ = coordinator
                .inner
                .registry
                .set_health(&node_id, NodeHealth::Healthy)
                .await;
            coordinator
                .inner
                .transport
                .attach_node(node_id.clone(), hub_tx.clone());
            let name = coordinator
                .inner
                .registry
                .get(&node_id)
                .await
                .map(|record| record.name)
                .unwrap_or_else(|_| "unknown".to_owned());
            info!(node=%node_id, name=%name, "node channel connected");
            emit(format!("NODE_CONNECTED {} {}", node_id, name));

            loop {
                match inbound.message().await {
                    Ok(Some(message)) => coordinator.handle_node_message(&node_id, message).await,
                    Ok(None) => {
                        debug!(node=%node_id, "node channel closed by peer");
                        break;
                    }
                    Err(status) => {
                        debug!(node=%node_id, error=%status, "node channel ended");
                        break;
                    }
                }
            }

            // Mark the node unusable first, then fail its waiting attempts so the
            // retry scheduler cannot pick the dead node again.
            if let Ok(record) = coordinator.inner.registry.get(&node_id).await {
                if record.availability == NodeAvailability::Available {
                    let _ = coordinator.inner.registry.mark_offline(&node_id).await;
                    emit(format!(
                        "NODE_OFFLINE {} {} reason=channel_closed",
                        record.id, record.name
                    ));
                }
            }
            coordinator.inner.transport.detach_node(&node_id);
        });

        Ok(Response::new(ReceiverStream::new(out_rx)))
    }
}
