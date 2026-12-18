//! Collects node outputs by task id and sequence, validates them, and rebuilds the
//! final result in plan order, independent of completion order.

use clor_core::{
    AggregationOp, DataValue, ExecutionPlan, TaskId, TaskOutput, Tensor, TensorError, WorkloadId,
};
use std::collections::BTreeMap;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq)]
pub enum AggregationError {
    #[error("output for unknown task {0}")]
    UnknownTask(TaskId),
    #[error("task {task_id} sequence mismatch: expected {expected}, got {actual}")]
    SequenceMismatch {
        task_id: TaskId,
        expected: u32,
        actual: u32,
    },
    #[error("conflicting duplicate output for task {task_id}")]
    ConflictingDuplicate { task_id: TaskId },
    #[error("missing output for task {0}")]
    MissingOutput(TaskId),
    #[error("task {task_id} is missing dependency output {dependency}")]
    MissingDependency { task_id: TaskId, dependency: TaskId },
    #[error("output type mismatch: {0}")]
    TypeMismatch(String),
    #[error("tensor error: {0}")]
    Tensor(#[from] TensorError),
    #[error("plan bug: {0}")]
    Plan(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum IngestOutcome {
    Accepted,
    /// The same output was delivered again. The stored output is unchanged.
    DuplicateIgnored,
    /// An output from an older attempt arrived after a newer attempt was accepted.
    StaleIgnored,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AggregatorStats {
    pub accepted: u32,
    pub duplicates_ignored: u32,
    pub stale_ignored: u32,
    pub conflicting_duplicates_rejected: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AggregatedResult {
    pub workload_id: WorkloadId,
    pub value: DataValue,
    /// Result-task ids in the order used for aggregation (plan sequence order).
    pub included_tasks: Vec<TaskId>,
    pub aggregation: AggregationOp,
}

#[derive(Debug, Clone)]
pub struct Aggregator {
    plan: ExecutionPlan,
    outputs: BTreeMap<TaskId, TaskOutput>,
    stats: AggregatorStats,
}

impl Aggregator {
    pub fn new(plan: ExecutionPlan) -> Self {
        Self {
            plan,
            outputs: BTreeMap::new(),
            stats: AggregatorStats::default(),
        }
    }

    /// Accept an output from any node. Completion order is irrelevant.
    /// A duplicate with the same content is ignored. A duplicate with different content
    /// is rejected and never replaces the stored output.
    pub fn ingest(&mut self, output: TaskOutput) -> Result<IngestOutcome, AggregationError> {
        let spec = self
            .plan
            .task(&output.task_id)
            .ok_or_else(|| AggregationError::UnknownTask(output.task_id.clone()))?
            .clone();

        if let Some(existing) = self.outputs.get(&output.task_id) {
            if output.attempt < existing.attempt {
                self.stats.stale_ignored += 1;
                return Ok(IngestOutcome::StaleIgnored);
            }
            if output.attempt == existing.attempt && output.value == existing.value {
                self.stats.duplicates_ignored += 1;
                return Ok(IngestOutcome::DuplicateIgnored);
            }
            // Either a conflicting payload for the accepted attempt, or an unexpected newer
            // attempt after an output was already accepted. Keep the accepted output.
            self.stats.conflicting_duplicates_rejected += 1;
            return Err(AggregationError::ConflictingDuplicate {
                task_id: output.task_id,
            });
        }

        if output.sequence != spec.sequence {
            return Err(AggregationError::SequenceMismatch {
                task_id: output.task_id,
                expected: spec.sequence,
                actual: output.sequence,
            });
        }
        self.outputs.insert(output.task_id.clone(), output);
        self.stats.accepted += 1;
        Ok(IngestOutcome::Accepted)
    }

    pub fn output(&self, task_id: &TaskId) -> Option<&TaskOutput> {
        self.outputs.get(task_id)
    }

    pub fn outputs(&self) -> &BTreeMap<TaskId, TaskOutput> {
        &self.outputs
    }

    pub fn stats(&self) -> &AggregatorStats {
        &self.stats
    }

    /// Validate that every task has an output and every declared dependency is present.
    pub fn validate_dependencies(&self) -> Result<(), AggregationError> {
        for spec in &self.plan.tasks {
            if !self.outputs.contains_key(&spec.id) {
                return Err(AggregationError::MissingOutput(spec.id.clone()));
            }
            for dependency in &spec.dependencies {
                if !self.outputs.contains_key(dependency) {
                    return Err(AggregationError::MissingDependency {
                        task_id: spec.id.clone(),
                        dependency: dependency.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    /// Validate all outputs and aggregate the plan's result tasks in plan sequence order.
    pub fn aggregate(&self) -> Result<AggregatedResult, AggregationError> {
        self.validate_dependencies()?;

        let mut result_outputs: Vec<&TaskOutput> = Vec::with_capacity(self.plan.result_tasks.len());
        for task_id in &self.plan.result_tasks {
            let output = self
                .outputs
                .get(task_id)
                .ok_or_else(|| AggregationError::MissingOutput(task_id.clone()))?;
            result_outputs.push(output);
        }
        result_outputs.sort_by_key(|output| output.sequence);

        let value = match &self.plan.aggregation {
            AggregationOp::OrderedConcat { separator } => {
                let mut bytes = Vec::new();
                for (index, output) in result_outputs.iter().enumerate() {
                    match &output.value {
                        DataValue::Bytes(chunk) => {
                            if index > 0 {
                                bytes.extend_from_slice(separator);
                            }
                            bytes.extend_from_slice(chunk);
                        }
                        other => {
                            return Err(AggregationError::TypeMismatch(format!(
                                "OrderedConcat needs bytes, task {} produced {}",
                                output.task_id,
                                other.kind()
                            )))
                        }
                    }
                }
                DataValue::Bytes(bytes)
            }
            AggregationOp::TensorConcat { axis } => {
                let tensors = collect_tensors(&result_outputs)?;
                DataValue::Tensor(Tensor::concat(&tensors, *axis)?)
            }
            AggregationOp::TensorSum => {
                let tensors = collect_tensors(&result_outputs)?;
                DataValue::Tensor(Tensor::sum(&tensors)?)
            }
        };

        Ok(AggregatedResult {
            workload_id: self.plan.workload_id.clone(),
            value,
            included_tasks: result_outputs
                .iter()
                .map(|output| output.task_id.clone())
                .collect(),
            aggregation: self.plan.aggregation.clone(),
        })
    }
}

fn collect_tensors(outputs: &[&TaskOutput]) -> Result<Vec<Tensor>, AggregationError> {
    outputs
        .iter()
        .map(|output| match &output.value {
            DataValue::Tensor(tensor) => Ok(tensor.clone()),
            other => Err(AggregationError::TypeMismatch(format!(
                "tensor aggregation needs tensors, task {} produced {}",
                output.task_id,
                other.kind()
            ))),
        })
        .collect()
}
