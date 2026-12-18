//! Divides a workload into tasks, assigns durable IDs and sequence positions,
//! and records dependencies as a DAG.

use clor_core::{
    DataValue, ExecutionPlan, PlanError, TaskId, TaskOperation, TaskSpec, Tensor, WorkUnit,
    Workload,
};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PartitionerError {
    #[error("workload must contain at least one unit")]
    EmptyWorkload,
    #[error("unit name must not be empty")]
    EmptyUnitName,
    #[error("duplicate unit name: {unit}")]
    DuplicateUnit { unit: String },
    #[error("unit {unit} depends on unknown unit {dependency}")]
    UnknownDependency { unit: String, dependency: String },
    #[error("unit {unit} lists dependency {dependency} more than once")]
    DuplicateDependency { unit: String, dependency: String },
    #[error("dependency cycle contains units: {0:?}")]
    DependencyCycle(Vec<String>),
    #[error("unit {unit} must have at least one shard")]
    ZeroShards { unit: String },
    #[error("unit {unit} cannot be split into {shards} shards: {reason}")]
    InvalidSharding {
        unit: String,
        shards: u32,
        reason: String,
    },
    #[error("unit {unit} uses a dependency operation that cannot be sharded")]
    UnshardableOperation { unit: String },
    #[error("unit {unit} must have timeout_ms > 0")]
    InvalidTimeout { unit: String },
    #[error("invalid execution plan: {0}")]
    InvalidPlan(#[from] PlanError),
}

pub struct Partitioner;

impl Partitioner {
    /// Partition a workload into an executable plan. Task IDs are deterministic:
    /// `{workload_id}/task-{sequence:04}`.
    pub fn partition(workload: &Workload) -> Result<ExecutionPlan, PartitionerError> {
        if workload.units.is_empty() {
            return Err(PartitionerError::EmptyWorkload);
        }

        let mut unit_by_name: BTreeMap<&str, &WorkUnit> = BTreeMap::new();
        for unit in &workload.units {
            if unit.name.trim().is_empty() {
                return Err(PartitionerError::EmptyUnitName);
            }
            if unit.shards == 0 {
                return Err(PartitionerError::ZeroShards {
                    unit: unit.name.clone(),
                });
            }
            if unit.timeout_ms == 0 {
                return Err(PartitionerError::InvalidTimeout {
                    unit: unit.name.clone(),
                });
            }
            if unit_by_name.insert(unit.name.as_str(), unit).is_some() {
                return Err(PartitionerError::DuplicateUnit {
                    unit: unit.name.clone(),
                });
            }
        }

        // Validate unit-level dependency graph.
        let mut indegree: BTreeMap<&str, usize> = BTreeMap::new();
        let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for unit in &workload.units {
            let mut seen = BTreeSet::new();
            for dep_name in &unit.depends_on {
                if !unit_by_name.contains_key(dep_name.as_str()) {
                    return Err(PartitionerError::UnknownDependency {
                        unit: unit.name.clone(),
                        dependency: dep_name.clone(),
                    });
                }
                if !seen.insert(dep_name.as_str()) {
                    return Err(PartitionerError::DuplicateDependency {
                        unit: unit.name.clone(),
                        dependency: dep_name.clone(),
                    });
                }
            }
            indegree.insert(unit.name.as_str(), unit.depends_on.len());
            for dep_name in &unit.depends_on {
                edges
                    .entry(dep_name.as_str())
                    .or_default()
                    .push(unit.name.as_str());
            }
        }
        let mut queue: Vec<&str> = indegree
            .iter()
            .filter(|(_, degree)| **degree == 0)
            .map(|(name, _)| *name)
            .collect();
        let mut visited = 0usize;
        while let Some(name) = queue.pop() {
            visited += 1;
            if let Some(dependents) = edges.get(name) {
                for dependent in dependents {
                    if let Some(degree) = indegree.get_mut(dependent) {
                        *degree -= 1;
                        if *degree == 0 {
                            queue.push(dependent);
                        }
                    }
                }
            }
        }
        if visited != workload.units.len() {
            let mut cycle: Vec<String> = indegree
                .into_iter()
                .filter(|(_, degree)| *degree > 0)
                .map(|(name, _)| name.to_owned())
                .collect();
            cycle.sort();
            return Err(PartitionerError::DependencyCycle(cycle));
        }

        // Assign IDs and sequence positions before building dependencies.
        let mut unit_task_ids: BTreeMap<String, Vec<TaskId>> = BTreeMap::new();
        let mut next_sequence = 0u32;
        for unit in &workload.units {
            let mut ids = Vec::with_capacity(unit.shards as usize);
            for _ in 0..unit.shards {
                let id = TaskId::new(format!("{}/task-{:04}", workload.id, next_sequence));
                ids.push(id);
                next_sequence += 1;
            }
            unit_task_ids.insert(unit.name.clone(), ids);
        }

        let mut tasks = Vec::new();
        let mut sequence = 0u32;
        for unit in &workload.units {
            let shard_operations = shard_operation(unit)?;
            let mut dependencies = Vec::new();
            for dep_name in &unit.depends_on {
                if let Some(ids) = unit_task_ids.get(dep_name) {
                    for id in ids {
                        if !dependencies.contains(id) {
                            dependencies.push(id.clone());
                        }
                    }
                }
            }
            let shard_count = shard_operations.len() as u32;
            for (shard_index, operation) in shard_operations.into_iter().enumerate() {
                let label = if shard_count == 1 {
                    unit.name.clone()
                } else {
                    format!("{}[{}/{}]", unit.name, shard_index + 1, shard_count)
                };
                let id = unit_task_ids[&unit.name][shard_index].clone();
                tasks.push(TaskSpec {
                    id,
                    label,
                    sequence,
                    unit: unit.name.clone(),
                    operation,
                    dependencies: dependencies.clone(),
                    requirements: unit.requirements,
                    priority: unit.priority,
                    timeout_ms: unit.timeout_ms,
                    max_retries: unit.max_retries,
                });
                sequence += 1;
            }
        }

        Ok(ExecutionPlan::new(
            workload.id.clone(),
            workload.name.clone(),
            tasks,
            workload.aggregation.clone(),
        )?)
    }
}

/// Expand a unit into one operation per shard. Dependent operations always produce one shard.
fn shard_operation(unit: &WorkUnit) -> Result<Vec<TaskOperation>, PartitionerError> {
    match &unit.operation {
        TaskOperation::Produce { value } => {
            if unit.shards == 1 {
                return Ok(vec![unit.operation.clone()]);
            }
            Ok(split_value(unit, value, unit.shards as usize)?
                .into_iter()
                .map(|value| TaskOperation::Produce { value })
                .collect())
        }
        _ if unit.shards == 1 => Ok(vec![unit.operation.clone()]),
        _ => Err(PartitionerError::UnshardableOperation {
            unit: unit.name.clone(),
        }),
    }
}

fn split_value(
    unit: &WorkUnit,
    value: &DataValue,
    shards: usize,
) -> Result<Vec<DataValue>, PartitionerError> {
    match value {
        DataValue::Bytes(bytes) => {
            if bytes.len() < shards {
                return Err(PartitionerError::InvalidSharding {
                    unit: unit.name.clone(),
                    shards: shards as u32,
                    reason: format!("payload has only {} bytes", bytes.len()),
                });
            }
            let base = bytes.len() / shards;
            let remainder = bytes.len() % shards;
            let mut chunks = Vec::with_capacity(shards);
            let mut offset = 0usize;
            for index in 0..shards {
                let len = base + usize::from(index < remainder);
                chunks.push(DataValue::Bytes(bytes[offset..offset + len].to_vec()));
                offset += len;
            }
            Ok(chunks)
        }
        DataValue::Tensor(tensor) => {
            if tensor.shape.is_empty() || tensor.shape[0] < shards {
                return Err(PartitionerError::InvalidSharding {
                    unit: unit.name.clone(),
                    shards: shards as u32,
                    reason: format!(
                        "first dimension {:?} is smaller than shard count",
                        tensor.shape.first()
                    ),
                });
            }
            let rows = tensor.shape[0];
            let base = rows / shards;
            let remainder = rows % shards;
            let inner: usize = tensor.shape[1..].iter().product();
            let mut chunks = Vec::with_capacity(shards);
            let mut row_offset = 0usize;
            for index in 0..shards {
                let rows_in_shard = base + usize::from(index < remainder);
                let mut shape = tensor.shape.clone();
                shape[0] = rows_in_shard;
                let start = row_offset * inner;
                let end = start + rows_in_shard * inner;
                chunks.push(DataValue::Tensor(
                    Tensor::new(shape, tensor.data[start..end].to_vec()).map_err(|err| {
                        PartitionerError::InvalidSharding {
                            unit: unit.name.clone(),
                            shards: shards as u32,
                            reason: err.to_string(),
                        }
                    })?,
                ));
                row_offset += rows_in_shard;
            }
            Ok(chunks)
        }
    }
}
