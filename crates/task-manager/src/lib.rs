//! Owns the lifecycle of every task, including retries, failures, timeouts and cancellation.

use clor_core::{ExecutionPlan, NodeId, StateTransition, TaskId, TaskOutput, TaskSpec, TaskState};
use std::collections::BTreeMap;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum TaskManagerError {
    #[error("task {0} not found")]
    TaskNotFound(TaskId),
    #[error("task {task_id} cannot move from {from} to {to}")]
    InvalidTransition {
        task_id: TaskId,
        from: TaskState,
        to: TaskState,
    },
    #[error("task {task_id} attempt mismatch: expected {expected}, got {actual}")]
    AttemptMismatch {
        task_id: TaskId,
        expected: u32,
        actual: u32,
    },
    #[error("task {task_id} is assigned to node {expected}, not {actual}")]
    NodeMismatch {
        task_id: TaskId,
        expected: NodeId,
        actual: NodeId,
    },
    #[error("task {task_id} has used all {attempts} attempts")]
    NoAttemptsRemaining { task_id: TaskId, attempts: u32 },
    #[error("task {task_id} has no accepted output")]
    MissingOutput { task_id: TaskId },
}

#[derive(Debug, Clone, PartialEq)]
pub struct TaskRecord {
    pub spec: TaskSpec,
    pub state: TaskState,
    pub attempts_started: u32,
    pub assigned_node: Option<NodeId>,
    pub accepted_output: Option<TaskOutput>,
    pub last_error: Option<String>,
    pub history: Vec<StateTransition>,
}

impl TaskRecord {
    pub fn max_attempts(&self) -> u32 {
        self.spec.max_attempts()
    }

    /// True when the last attempt failed or timed out and another attempt is allowed.
    pub fn can_retry(&self) -> bool {
        matches!(self.state, TaskState::Failed | TaskState::TimedOut)
            && self.attempts_started < self.max_attempts()
    }
}

#[derive(Debug)]
struct TaskStore {
    order: Vec<TaskId>,
    records: BTreeMap<TaskId, TaskRecord>,
}

#[derive(Debug, Clone)]
pub struct TaskManager {
    inner: Arc<Mutex<TaskStore>>,
}

impl TaskManager {
    /// Create records in state `Created` for every task in the plan.
    pub fn new(plan: &ExecutionPlan) -> Self {
        let order: Vec<TaskId> = plan.tasks.iter().map(|task| task.id.clone()).collect();
        let records = plan
            .tasks
            .iter()
            .map(|spec| {
                (
                    spec.id.clone(),
                    TaskRecord {
                        spec: spec.clone(),
                        state: TaskState::Created,
                        attempts_started: 0,
                        assigned_node: None,
                        accepted_output: None,
                        last_error: None,
                        history: Vec::new(),
                    },
                )
            })
            .collect();
        Self {
            inner: Arc::new(Mutex::new(TaskStore { order, records })),
        }
    }

    /// Move every task from Created to Partitioned.
    pub async fn mark_all_partitioned(&self) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let ids = store.order.clone();
        for id in ids {
            let record = store
                .records
                .get_mut(&id)
                .ok_or_else(|| TaskManagerError::TaskNotFound(id.clone()))?;
            if record.state != TaskState::Created {
                return Err(TaskManagerError::InvalidTransition {
                    task_id: id,
                    from: record.state,
                    to: TaskState::Partitioned,
                });
            }
            push_transition(record, TaskState::Partitioned, None);
        }
        Ok(())
    }

    /// Assign a task to a node. Allowed from Partitioned (first attempt) or from a
    /// Failed / TimedOut state when retries remain. Returns the attempt number (1-based).
    pub async fn assign(
        &self,
        task_id: &TaskId,
        node_id: &NodeId,
    ) -> Result<u32, TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = store
            .records
            .get_mut(task_id)
            .ok_or_else(|| TaskManagerError::TaskNotFound(task_id.clone()))?;
        match record.state {
            TaskState::Partitioned => {}
            TaskState::Failed | TaskState::TimedOut => {
                if record.attempts_started >= record.max_attempts() {
                    return Err(TaskManagerError::NoAttemptsRemaining {
                        task_id: task_id.clone(),
                        attempts: record.attempts_started,
                    });
                }
            }
            from => {
                return Err(TaskManagerError::InvalidTransition {
                    task_id: task_id.clone(),
                    from,
                    to: TaskState::Assigned,
                })
            }
        }
        record.attempts_started += 1;
        record.assigned_node = Some(node_id.clone());
        record.last_error = None;
        push_transition(record, TaskState::Assigned, None);
        Ok(record.attempts_started)
    }

    pub async fn mark_running(
        &self,
        task_id: &TaskId,
        node_id: &NodeId,
        attempt: u32,
    ) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, task_id)?;
        check_attempt(record, task_id, attempt)?;
        if record.state != TaskState::Assigned {
            return Err(TaskManagerError::InvalidTransition {
                task_id: task_id.clone(),
                from: record.state,
                to: TaskState::Running,
            });
        }
        check_node(record, task_id, node_id)?;
        push_transition(record, TaskState::Running, None);
        Ok(())
    }

    /// Accept the output of the current running attempt.
    pub async fn mark_output_received(&self, output: TaskOutput) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, &output.task_id)?;
        check_attempt(record, &output.task_id, output.attempt)?;
        if record.state != TaskState::Running {
            return Err(TaskManagerError::InvalidTransition {
                task_id: output.task_id.clone(),
                from: record.state,
                to: TaskState::OutputReceived,
            });
        }
        check_node(record, &output.task_id, &output.node_id)?;
        if record.accepted_output.is_some() {
            return Err(TaskManagerError::InvalidTransition {
                task_id: output.task_id.clone(),
                from: record.state,
                to: TaskState::OutputReceived,
            });
        }
        record.accepted_output = Some(output);
        push_transition(record, TaskState::OutputReceived, None);
        Ok(())
    }

    /// Mark the current attempt as failed. The task may be assigned again if retries remain.
    pub async fn fail(
        &self,
        task_id: &TaskId,
        attempt: u32,
        error: impl Into<String>,
    ) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, task_id)?;
        check_attempt(record, task_id, attempt)?;
        if !record.state.is_active() {
            return Err(TaskManagerError::InvalidTransition {
                task_id: task_id.clone(),
                from: record.state,
                to: TaskState::Failed,
            });
        }
        record.last_error = Some(error.into());
        push_transition(record, TaskState::Failed, record.last_error.clone());
        Ok(())
    }

    /// Mark the current attempt as timed out. The task may be assigned again if retries remain.
    pub async fn timeout(
        &self,
        task_id: &TaskId,
        attempt: u32,
        after_ms: u64,
    ) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, task_id)?;
        check_attempt(record, task_id, attempt)?;
        if !record.state.is_active() {
            return Err(TaskManagerError::InvalidTransition {
                task_id: task_id.clone(),
                from: record.state,
                to: TaskState::TimedOut,
            });
        }
        record.last_error = Some(format!("attempt {attempt} timed out after {after_ms} ms"));
        push_transition(record, TaskState::TimedOut, record.last_error.clone());
        Ok(())
    }

    /// Cancel a task that has not completed yet.
    pub async fn cancel(
        &self,
        task_id: &TaskId,
        reason: impl Into<String>,
    ) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, task_id)?;
        if !matches!(
            record.state,
            TaskState::Created
                | TaskState::Partitioned
                | TaskState::Assigned
                | TaskState::Running
                | TaskState::OutputReceived
                | TaskState::DependenciesChecked
                | TaskState::Aggregated
        ) {
            return Err(TaskManagerError::InvalidTransition {
                task_id: task_id.clone(),
                from: record.state,
                to: TaskState::Cancelled,
            });
        }
        push_transition(record, TaskState::Cancelled, Some(reason.into()));
        Ok(())
    }

    pub async fn mark_dependencies_checked(
        &self,
        task_id: &TaskId,
    ) -> Result<(), TaskManagerError> {
        self.transition_from(
            task_id,
            TaskState::OutputReceived,
            TaskState::DependenciesChecked,
        )
        .await
    }

    pub async fn mark_aggregated(&self, task_id: &TaskId) -> Result<(), TaskManagerError> {
        self.transition_from(
            task_id,
            TaskState::DependenciesChecked,
            TaskState::Aggregated,
        )
        .await
    }

    pub async fn mark_completed(&self, task_id: &TaskId) -> Result<(), TaskManagerError> {
        self.transition_from(task_id, TaskState::Aggregated, TaskState::Completed)
            .await
    }

    async fn transition_from(
        &self,
        task_id: &TaskId,
        from: TaskState,
        to: TaskState,
    ) -> Result<(), TaskManagerError> {
        let mut store = self.inner.lock().await;
        let record = mutable_record(&mut store, task_id)?;
        if record.state != from {
            return Err(TaskManagerError::InvalidTransition {
                task_id: task_id.clone(),
                from: record.state,
                to,
            });
        }
        push_transition(record, to, None);
        Ok(())
    }

    pub async fn state(&self, task_id: &TaskId) -> Result<TaskState, TaskManagerError> {
        Ok(self.record(task_id).await?.state)
    }

    pub async fn record(&self, task_id: &TaskId) -> Result<TaskRecord, TaskManagerError> {
        let store = self.inner.lock().await;
        store
            .records
            .get(task_id)
            .cloned()
            .ok_or_else(|| TaskManagerError::TaskNotFound(task_id.clone()))
    }

    /// Records in original plan sequence order.
    pub async fn snapshot(&self) -> Vec<TaskRecord> {
        let store = self.inner.lock().await;
        store
            .order
            .iter()
            .filter_map(|id| store.records.get(id).cloned())
            .collect()
    }

    pub async fn accepted_output(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<TaskOutput>, TaskManagerError> {
        Ok(self.record(task_id).await?.accepted_output)
    }
}

fn mutable_record<'a>(
    store: &'a mut TaskStore,
    task_id: &TaskId,
) -> Result<&'a mut TaskRecord, TaskManagerError> {
    store
        .records
        .get_mut(task_id)
        .ok_or_else(|| TaskManagerError::TaskNotFound(task_id.clone()))
}

fn check_attempt(
    record: &TaskRecord,
    task_id: &TaskId,
    attempt: u32,
) -> Result<(), TaskManagerError> {
    if record.attempts_started != attempt {
        return Err(TaskManagerError::AttemptMismatch {
            task_id: task_id.clone(),
            expected: record.attempts_started,
            actual: attempt,
        });
    }
    Ok(())
}

fn check_node(
    record: &TaskRecord,
    task_id: &TaskId,
    node_id: &NodeId,
) -> Result<(), TaskManagerError> {
    match &record.assigned_node {
        Some(expected) if expected == node_id => Ok(()),
        Some(expected) => Err(TaskManagerError::NodeMismatch {
            task_id: task_id.clone(),
            expected: expected.clone(),
            actual: node_id.clone(),
        }),
        None => Err(TaskManagerError::NodeMismatch {
            task_id: task_id.clone(),
            expected: NodeId::new("<none>"),
            actual: node_id.clone(),
        }),
    }
}

fn push_transition(record: &mut TaskRecord, to: TaskState, reason: Option<String>) {
    let from = record.state;
    record.state = to;
    record.history.push(StateTransition {
        from,
        to,
        attempt: record.attempts_started,
        node_id: record.assigned_node.clone(),
        reason,
    });
}
