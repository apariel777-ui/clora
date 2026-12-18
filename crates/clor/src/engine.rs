use aggregator::{AggregatedResult, AggregationError, Aggregator, IngestOutcome};
use clor_core::{
    DataValue, ExecutionPlan, NodeId, TaskId, TaskOutput, TaskSpec, TaskState, Workload,
};
use futures_util::StreamExt;
use node_registry::{NodeRegistry, RegistryError};
use partitioner::{Partitioner, PartitionerError};
use scheduler::{ScheduleRequest, Scheduler};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use task_manager::{TaskManager, TaskManagerError, TaskRecord};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::time::{Duration, Instant};
use tracing::{debug, info, warn};
use transport::{NodeReport, TaskAssignment, Transport};

#[derive(Debug, Error)]
pub enum ClorError {
    #[error("workload could not be partitioned: {0}")]
    Partitioner(#[from] PartitionerError),
    #[error("task manager error: {0}")]
    TaskManager(#[from] TaskManagerError),
    #[error("aggregation error: {0}")]
    Aggregation(#[from] AggregationError),
    #[error("node registry error: {0}")]
    Registry(#[from] RegistryError),
    #[error("task {task_id} is {state} after using all attempts: {error:?}")]
    TaskExhausted {
        task_id: TaskId,
        state: TaskState,
        error: Option<String>,
    },
    #[error("no further progress is possible: {pending}")]
    NoProgress { pending: String },
    #[error("internal orchestration error: {0}")]
    Internal(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionStats {
    pub attempts: u32,
    pub retries: u32,
    pub failed_attempts: u32,
    pub transport_failures: u32,
    pub timeouts: u32,
    pub duplicates_ignored: u32,
    pub stale_ignored: u32,
    pub conflicting_duplicates_rejected: u32,
}

#[derive(Debug, Clone)]
pub struct ExecutionReport {
    pub workload_id: clor_core::WorkloadId,
    pub final_result: AggregatedResult,
    /// Task ids in the order their first valid output was accepted.
    pub completion_order: Vec<TaskId>,
    /// Final task records in plan sequence order, including full state history.
    pub task_records: Vec<TaskRecord>,
    pub stats: ExecutionStats,
}

impl ExecutionReport {
    pub fn value(&self) -> &DataValue {
        &self.final_result.value
    }

    /// Labels of result tasks in the order used to build the final output.
    pub fn labels_in_aggregation_order(&self) -> Vec<&str> {
        self.final_result
            .included_tasks
            .iter()
            .filter_map(|id| self.record(id).map(|record| record.spec.label.as_str()))
            .collect()
    }

    /// Labels of tasks in the order their first outputs arrived.
    pub fn labels_in_completion_order(&self) -> Vec<&str> {
        self.completion_order
            .iter()
            .filter_map(|id| self.record(id).map(|record| record.spec.label.as_str()))
            .collect()
    }

    pub fn record(&self, task_id: &TaskId) -> Option<&TaskRecord> {
        self.task_records
            .iter()
            .find(|record| &record.spec.id == task_id)
    }

    pub fn record_by_label(&self, label: &str) -> Option<&TaskRecord> {
        self.task_records
            .iter()
            .find(|record| record.spec.label == label)
    }

    /// The sequence of states each task passed through, from `Created` onward.
    pub fn state_path(&self, label: &str) -> Option<Vec<TaskState>> {
        let record = self.record_by_label(label)?;
        let mut path = vec![TaskState::Created];
        path.extend(record.history.iter().map(|transition| transition.to));
        Some(path)
    }
}

enum EngineEvent {
    Started {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
    },
    Completed {
        output: TaskOutput,
    },
    Failed {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
        error: String,
        transport: bool,
    },
    TimedOut {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
        timeout_ms: u64,
    },
    StreamClosed {
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
    },
    /// The attempt driver finished its report stream (after delivering all duplicates).
    Finished {
        task_id: TaskId,
        attempt: u32,
    },
}

/// A running attempt ended without an accepted output.
enum AttemptLoss<'a> {
    Failed { error: &'a str, transport: bool },
    TimedOut { timeout_ms: u64 },
    StreamClosed,
}

/// Mutable state for one pipeline run.
#[derive(Default)]
struct RunState {
    /// Tasks with an active attempt that has not yet produced an accepted output.
    in_flight: HashSet<TaskId>,
    /// Attempt number of the report stream owned by each task, until the stream closes.
    open_streams: HashMap<TaskId, u32>,
    completion_order: Vec<TaskId>,
    stats: ExecutionStats,
    /// Stale reports ignored before they reached the aggregator.
    stale_events: u32,
}

#[derive(Clone)]
pub struct Clor {
    registry: NodeRegistry,
    transport: Arc<dyn Transport>,
    scheduler: Scheduler,
}

impl Clor {
    pub fn new(registry: NodeRegistry, transport: Arc<dyn Transport>) -> Self {
        Self {
            registry,
            transport,
            scheduler: Scheduler::new(),
        }
    }

    /// Run the complete pipeline:
    /// partition -> DAG -> schedule -> dispatch concurrently -> collect -> validate ->
    /// aggregate in plan order -> complete.
    pub async fn execute(&self, workload: Workload) -> Result<ExecutionReport, ClorError> {
        let plan = Partitioner::partition(&workload)?;
        let task_manager = TaskManager::new(&plan);
        task_manager.mark_all_partitioned().await?;
        let mut aggregator = Aggregator::new(plan.clone());

        let (event_tx, mut event_rx) = mpsc::unbounded_channel::<EngineEvent>();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let outcome: Result<ExecutionReport, ClorError> = async {
            let mut state = RunState::default();

            loop {
                let pending_notes = self
                    .dispatch_ready(
                        &plan,
                        &task_manager,
                        &aggregator,
                        &event_tx,
                        &shutdown_rx,
                        &mut state,
                    )
                    .await?;

                let records = task_manager.snapshot().await;
                let all_outputs_received = records
                    .iter()
                    .all(|record| is_output_ready(record.state));

                // Wait for every attempt stream to close so queued duplicates are processed.
                if all_outputs_received && state.open_streams.is_empty() {
                    break;
                }
                if state.in_flight.is_empty() && !all_outputs_received {
                    let mut detail = records
                        .iter()
                        .filter(|record| record.state != TaskState::Completed)
                        .map(|record| {
                            format!(
                                "{} [{}] state={} last_error={:?}",
                                record.spec.label, record.spec.id, record.state, record.last_error
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("; ");
                    if !pending_notes.is_empty() {
                        detail.push_str(" | scheduler: ");
                        detail.push_str(&pending_notes.join("; "));
                    }
                    return Err(ClorError::NoProgress { pending: detail });
                }

                let event = event_rx
                    .recv()
                    .await
                    .ok_or_else(|| ClorError::Internal("event channel closed".to_owned()))?;

                match event {
                    EngineEvent::Started {
                        task_id,
                        attempt,
                        node_id,
                    } => {
                        let record = task_manager.record(&task_id).await?;
                        if record.state == TaskState::Assigned
                            && record.attempts_started == attempt
                            && record.assigned_node.as_ref() == Some(&node_id)
                        {
                            task_manager.mark_running(&task_id, &node_id, attempt).await?;
                            debug!(task=%task_id, attempt, node=%node_id, "task running");
                        } else {
                            debug!(
                                task=%task_id,
                                attempt,
                                state=%record.state,
                                "ignored stale Started report"
                            );
                        }
                    }
                    EngineEvent::Completed { output } => {
                        let task_id = output.task_id.clone();
                        let attempt = output.attempt;
                        let node_id = output.node_id.clone();
                        let record = task_manager.record(&task_id).await?;
                        let is_current_running = record.state == TaskState::Running
                            && record.attempts_started == attempt
                            && record.assigned_node.as_ref() == Some(&node_id);

                        if is_current_running {
                            task_manager.mark_output_received(output.clone()).await?;
                            match aggregator.ingest(output) {
                                Ok(IngestOutcome::Accepted) => {
                                    self.release_allocation(&node_id, &task_id).await?;
                                    state.completion_order.push(task_id.clone());
                                    state.in_flight.remove(&task_id);
                                    info!(
                                        task=%task_id,
                                        label=%record.spec.label,
                                        attempt,
                                        node=%node_id,
                                        "output received"
                                    );
                                }
                                Ok(other) => {
                                    return Err(ClorError::Internal(format!(
                                        "aggregator returned {other:?} for the first output of task {task_id}"
                                    )))
                                }
                                Err(err) => return Err(ClorError::Aggregation(err)),
                            }
                        } else if record
                            .accepted_output
                            .as_ref()
                            .is_some_and(|accepted| accepted.attempt == attempt)
                        {
                            // Duplicate delivery of the accepted attempt. It never changes task
                            // state and never replaces the canonical output.
                            match aggregator.ingest(output) {
                                Ok(IngestOutcome::DuplicateIgnored) => {
                                    warn!(task=%task_id, attempt, "duplicate output ignored");
                                }
                                Ok(IngestOutcome::StaleIgnored) => {
                                    debug!(task=%task_id, attempt, "stale duplicate ignored");
                                }
                                Ok(IngestOutcome::Accepted) => {
                                    return Err(ClorError::Internal(format!(
                                        "duplicate of task {task_id} attempt {attempt} was unexpectedly accepted"
                                    )))
                                }
                                Err(err) => {
                                    warn!(
                                        task=%task_id,
                                        attempt,
                                        error=%err,
                                        "rejected duplicate output; canonical output kept"
                                    );
                                }
                            }
                        } else {
                            state.stale_events += 1;
                            warn!(
                                task=%task_id,
                                attempt,
                                current_attempt = record.attempts_started,
                                state=%record.state,
                                "ignored stale completion from an old attempt"
                            );
                        }
                    }
                    EngineEvent::Failed {
                        task_id,
                        attempt,
                        node_id,
                        error,
                        transport,
                    } => {
                        self.handle_attempt_loss(
                            task_id,
                            attempt,
                            node_id,
                            AttemptLoss::Failed {
                                error: &error,
                                transport,
                            },
                            &task_manager,
                            &mut state,
                        )
                        .await?;
                    }
                    EngineEvent::TimedOut {
                        task_id,
                        attempt,
                        node_id,
                        timeout_ms,
                    } => {
                        self.handle_attempt_loss(
                            task_id,
                            attempt,
                            node_id,
                            AttemptLoss::TimedOut { timeout_ms },
                            &task_manager,
                            &mut state,
                        )
                        .await?;
                    }
                    EngineEvent::StreamClosed {
                        task_id,
                        attempt,
                        node_id,
                    } => {
                        self.handle_attempt_loss(
                            task_id,
                            attempt,
                            node_id,
                            AttemptLoss::StreamClosed,
                            &task_manager,
                            &mut state,
                        )
                        .await?;
                    }
                    EngineEvent::Finished { task_id, attempt } => {
                        if state.open_streams.get(&task_id) == Some(&attempt) {
                            state.open_streams.remove(&task_id);
                            debug!(task=%task_id, attempt, "attempt report stream finished");
                        }
                    }
                }
            }

            // Outputs received -> task ids and dependencies checked -> aggregated -> completed.
            aggregator.validate_dependencies()?;
            for spec in &plan.tasks {
                task_manager.mark_dependencies_checked(&spec.id).await?;
            }
            let final_result = aggregator.aggregate()?;
            for spec in &plan.tasks {
                task_manager.mark_aggregated(&spec.id).await?;
            }
            for spec in &plan.tasks {
                task_manager.mark_completed(&spec.id).await?;
            }

            let task_records = task_manager.snapshot().await;
            let aggregator_stats = aggregator.stats();
            let mut stats = state.stats;
            stats.duplicates_ignored = aggregator_stats.duplicates_ignored;
            stats.stale_ignored = aggregator_stats.stale_ignored + state.stale_events;
            stats.conflicting_duplicates_rejected =
                aggregator_stats.conflicting_duplicates_rejected;

            Ok(ExecutionReport {
                workload_id: plan.workload_id.clone(),
                final_result,
                completion_order: state.completion_order,
                task_records,
                stats,
            })
        }
        .await;

        // Stop any attempt drivers that are still waiting, then release reservations
        // if the run aborted with an error.
        let _ = shutdown_tx.send(true);
        if outcome.is_err() {
            self.cleanup_after_abort(&plan, &task_manager).await;
        }
        outcome
    }

    async fn dispatch_ready(
        &self,
        plan: &ExecutionPlan,
        task_manager: &TaskManager,
        aggregator: &Aggregator,
        event_tx: &mpsc::UnboundedSender<EngineEvent>,
        shutdown: &watch::Receiver<bool>,
        state: &mut RunState,
    ) -> Result<Vec<String>, ClorError> {
        let records = task_manager.snapshot().await;
        let by_id: BTreeMap<&TaskId, &TaskRecord> = records
            .iter()
            .map(|record| (&record.spec.id, record))
            .collect();

        let mut requests = Vec::new();
        for spec in &plan.tasks {
            if state.in_flight.contains(&spec.id) {
                continue;
            }
            let record = by_id.get(&spec.id).ok_or_else(|| {
                ClorError::Internal(format!("task {} is missing from the task manager", spec.id))
            })?;
            let eligible = match record.state {
                TaskState::Partitioned => true,
                TaskState::Failed | TaskState::TimedOut => record.can_retry(),
                _ => false,
            };
            if !eligible {
                continue;
            }
            // A dependent task can start as soon as each dependency's output has been
            // accepted. `Completed` is only assigned at the end of the pipeline.
            let dependencies_ready = spec.dependencies.iter().all(|dependency| {
                by_id.get(dependency).is_some_and(|record| {
                    record.accepted_output.is_some() && is_output_ready(record.state)
                })
            });
            if !dependencies_ready {
                continue;
            }
            let avoid_node = if record.state == TaskState::Partitioned {
                None
            } else {
                record.assigned_node.clone()
            };
            requests.push(ScheduleRequest {
                task: spec.clone(),
                avoid_node,
            });
        }

        if requests.is_empty() {
            return Ok(Vec::new());
        }

        let outcomes = self
            .scheduler
            .schedule_batch(&requests, &self.registry)
            .await;
        let mut notes = Vec::new();
        for outcome in outcomes {
            match outcome {
                Ok(scheduled) => {
                    let spec = plan.task(&scheduled.task_id).ok_or_else(|| {
                        ClorError::Internal(format!(
                            "scheduler returned unknown task {}",
                            scheduled.task_id
                        ))
                    })?;
                    let assignment = match self
                        .prepare_assignment(
                            plan,
                            spec,
                            &scheduled.node_id,
                            task_manager,
                            aggregator,
                            &mut state.stats,
                        )
                        .await
                    {
                        Ok(assignment) => assignment,
                        Err(err) => {
                            let _ = self
                                .registry
                                .release(&scheduled.node_id, &scheduled.task_id)
                                .await;
                            return Err(err);
                        }
                    };
                    let task_id = assignment.task_id.clone();
                    let attempt = assignment.attempt;
                    let node_id = assignment.node_id.clone();
                    state.in_flight.insert(task_id.clone());
                    state.open_streams.insert(task_id.clone(), attempt);
                    spawn_attempt(
                        self.transport.clone(),
                        assignment,
                        event_tx.clone(),
                        shutdown.clone(),
                    );
                    info!(
                        task=%task_id,
                        label=%spec.label,
                        attempt,
                        node=%node_id,
                        priority=?spec.priority,
                        timeout_ms=spec.timeout_ms,
                        "task assigned"
                    );
                }
                Err(err) => {
                    warn!(%err, "ready task cannot be placed yet");
                    notes.push(err.to_string());
                }
            }
        }
        Ok(notes)
    }

    async fn prepare_assignment(
        &self,
        plan: &ExecutionPlan,
        spec: &TaskSpec,
        node_id: &NodeId,
        task_manager: &TaskManager,
        aggregator: &Aggregator,
        stats: &mut ExecutionStats,
    ) -> Result<TaskAssignment, ClorError> {
        let mut inputs = Vec::with_capacity(spec.dependencies.len());
        for dependency in &spec.dependencies {
            let output = aggregator.output(dependency).ok_or_else(|| {
                ClorError::Internal(format!(
                    "dependency {dependency} of task {} has no accepted output",
                    spec.id
                ))
            })?;
            inputs.push(output.value.clone());
        }

        let attempt = task_manager.assign(&spec.id, node_id).await?;
        stats.attempts += 1;
        if attempt > 1 {
            stats.retries += 1;
        }

        Ok(TaskAssignment {
            task_id: spec.id.clone(),
            workload_id: plan.workload_id.clone(),
            label: spec.label.clone(),
            sequence: spec.sequence,
            attempt,
            node_id: node_id.clone(),
            operation: spec.operation.clone(),
            dependency_ids: spec.dependencies.clone(),
            inputs,
            requirements: spec.requirements,
            timeout_ms: spec.timeout_ms,
            priority: spec.priority,
        })
    }

    /// Record a failed, timed-out or disconnected attempt, release its reservation and
    /// return `TaskExhausted` when no attempts remain.
    async fn handle_attempt_loss(
        &self,
        task_id: TaskId,
        attempt: u32,
        node_id: NodeId,
        loss: AttemptLoss<'_>,
        task_manager: &TaskManager,
        state: &mut RunState,
    ) -> Result<(), ClorError> {
        let record = task_manager.record(&task_id).await?;
        if !(record.state.is_active()
            && record.attempts_started == attempt
            && record.assigned_node.as_ref() == Some(&node_id))
        {
            debug!(
                task=%task_id,
                attempt,
                state=%record.state,
                "ignored stale attempt-loss report"
            );
            return Ok(());
        }

        match loss {
            AttemptLoss::Failed { error, transport } => {
                task_manager.fail(&task_id, attempt, error).await?;
                state.stats.failed_attempts += 1;
                if transport {
                    state.stats.transport_failures += 1;
                }
            }
            AttemptLoss::TimedOut { timeout_ms } => {
                task_manager.timeout(&task_id, attempt, timeout_ms).await?;
                state.stats.timeouts += 1;
            }
            AttemptLoss::StreamClosed => {
                task_manager
                    .fail(
                        &task_id,
                        attempt,
                        "connection closed before a result was received",
                    )
                    .await?;
                state.stats.failed_attempts += 1;
                state.stats.transport_failures += 1;
            }
        }

        self.release_allocation(&node_id, &task_id).await?;
        state.in_flight.remove(&task_id);
        let updated = task_manager.record(&task_id).await?;
        if updated.can_retry() {
            warn!(
                task=%task_id,
                attempt,
                node=%node_id,
                state=%updated.state,
                error=?updated.last_error,
                "attempt ended without a result; task is eligible for retry"
            );
            Ok(())
        } else {
            Err(ClorError::TaskExhausted {
                task_id,
                state: updated.state,
                error: updated.last_error,
            })
        }
    }

    async fn release_allocation(
        &self,
        node_id: &NodeId,
        task_id: &TaskId,
    ) -> Result<(), ClorError> {
        match self.registry.release(node_id, task_id).await {
            Ok(_) | Err(RegistryError::AllocationNotFound { .. }) => Ok(()),
            Err(err) => Err(ClorError::Registry(err)),
        }
    }

    /// Release every reservation this run could have made. This also covers placements
    /// that the scheduler reserved but the engine did not reach before an error.
    async fn cleanup_after_abort(&self, plan: &ExecutionPlan, task_manager: &TaskManager) {
        let nodes = self.registry.list().await;
        for spec in &plan.tasks {
            for node in &nodes {
                match self.registry.release(&node.id, &spec.id).await {
                    Ok(_) | Err(RegistryError::AllocationNotFound { .. }) => {}
                    Err(err) => warn!(
                        task=%spec.id,
                        node=%node.id,
                        error=%err,
                        "failed to release reservation during cleanup"
                    ),
                }
            }
        }
        for record in task_manager.snapshot().await {
            if record.state.is_active() {
                if let Err(err) = task_manager
                    .cancel(&record.spec.id, "pipeline aborted")
                    .await
                {
                    debug!(error=%err, "task was already terminal during cleanup");
                }
            }
        }
    }
}

fn is_output_ready(state: TaskState) -> bool {
    matches!(
        state,
        TaskState::OutputReceived
            | TaskState::DependenciesChecked
            | TaskState::Aggregated
            | TaskState::Completed
    )
}

/// Drive one attempt: call the transport, stream reports, enforce the task timeout and
/// stop on cancellation. Identity fields are checked against the assignment.
fn spawn_attempt(
    transport: Arc<dyn Transport>,
    assignment: TaskAssignment,
    tx: mpsc::UnboundedSender<EngineEvent>,
    shutdown: watch::Receiver<bool>,
) {
    let task_id = assignment.task_id.clone();
    let attempt = assignment.attempt;
    let finished_tx = tx.clone();
    tokio::spawn(async move {
        run_attempt(transport, assignment, tx, shutdown).await;
        let _ = finished_tx.send(EngineEvent::Finished { task_id, attempt });
    });
}

async fn run_attempt(
    transport: Arc<dyn Transport>,
    assignment: TaskAssignment,
    tx: mpsc::UnboundedSender<EngineEvent>,
    shutdown: watch::Receiver<bool>,
) {
    let task_id = assignment.task_id.clone();
    let attempt = assignment.attempt;
    let node_id = assignment.node_id.clone();
    let timeout_ms = assignment.timeout_ms;
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let mut shutdown = shutdown;

    let mut stream = {
        let dispatch_future = transport.dispatch(assignment);
        tokio::pin!(dispatch_future);
        tokio::select! {
            _ = shutdown.changed() => return,
            result = tokio::time::timeout_at(deadline, &mut dispatch_future) => {
                match result {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(err)) => {
                        let _ = tx.send(EngineEvent::Failed {
                            task_id,
                            attempt,
                            node_id,
                            error: err.to_string(),
                            transport: true,
                        });
                        return;
                    }
                    Err(_) => {
                        let _ = tx.send(EngineEvent::TimedOut {
                            task_id,
                            attempt,
                            node_id,
                            timeout_ms,
                        });
                        return;
                    }
                }
            }
        }
    };

    let mut terminal_sent = false;
    loop {
        let next = tokio::select! {
            _ = shutdown.changed() => break,
            next = tokio::time::timeout_at(deadline, stream.next()) => next,
        };

        match next {
            Err(_) => {
                // Deadline passed. A completed task is not a timeout; we are only waiting
                // for the stream to close at this point.
                if !terminal_sent {
                    let _ = tx.send(EngineEvent::TimedOut {
                        task_id,
                        attempt,
                        node_id,
                        timeout_ms,
                    });
                }
                break;
            }
            Ok(None) => {
                if !terminal_sent {
                    let _ = tx.send(EngineEvent::StreamClosed {
                        task_id,
                        attempt,
                        node_id,
                    });
                }
                break;
            }
            Ok(Some(Err(err))) => {
                let _ = tx.send(EngineEvent::Failed {
                    task_id,
                    attempt,
                    node_id,
                    error: err.to_string(),
                    transport: true,
                });
                break;
            }
            Ok(Some(Ok(report))) => match report {
                NodeReport::Started {
                    task_id: report_task,
                    attempt: report_attempt,
                    node_id: report_node,
                } => {
                    if report_task != task_id || report_attempt != attempt || report_node != node_id
                    {
                        let _ = tx.send(EngineEvent::Failed {
                            task_id,
                            attempt,
                            node_id,
                            error: "protocol error: Started identity does not match assignment"
                                .to_owned(),
                            transport: false,
                        });
                        break;
                    }
                    if tx
                        .send(EngineEvent::Started {
                            task_id: task_id.clone(),
                            attempt,
                            node_id: node_id.clone(),
                        })
                        .is_err()
                    {
                        break;
                    }
                }
                NodeReport::Completed {
                    output,
                    metadata: _,
                } => {
                    if output.task_id != task_id
                        || output.attempt != attempt
                        || output.node_id != node_id
                    {
                        let _ = tx.send(EngineEvent::Failed {
                            task_id,
                            attempt,
                            node_id,
                            error: "protocol error: result identity does not match assignment"
                                .to_owned(),
                            transport: false,
                        });
                        break;
                    }
                    terminal_sent = true;
                    if tx.send(EngineEvent::Completed { output }).is_err() {
                        break;
                    }
                    // Keep reading: a node may deliver the same result more than once.
                }
                NodeReport::Failed {
                    task_id: report_task,
                    attempt: report_attempt,
                    node_id: report_node,
                    error,
                } => {
                    let error = if report_task == task_id
                        && report_attempt == attempt
                        && report_node == node_id
                    {
                        error
                    } else {
                        format!(
                            "protocol error: Failed identity does not match assignment ({error})"
                        )
                    };
                    let _ = tx.send(EngineEvent::Failed {
                        task_id,
                        attempt,
                        node_id,
                        error,
                        transport: false,
                    });
                    break;
                }
            },
        }
    }
    // Dropping `stream` here cancels the attempt on the transport side.
}
