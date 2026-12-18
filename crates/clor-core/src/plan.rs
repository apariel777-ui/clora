use crate::ids::{TaskId, WorkloadId};
use crate::resources::Resources;
use crate::task::{Priority, TaskOperation, TaskSpec};
use crate::value::DataValue;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagError {
    UnknownDependency { task: TaskId, dependency: TaskId },
    Cycle(Vec<TaskId>),
}

impl fmt::Display for DagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DagError::UnknownDependency { task, dependency } => {
                write!(f, "task {task} depends on unknown task {dependency}")
            }
            DagError::Cycle(tasks) => write!(f, "dependency cycle contains: {tasks:?}"),
        }
    }
}

impl std::error::Error for DagError {}

/// Directed acyclic graph: task -> tasks it depends on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskDag {
    edges: BTreeMap<TaskId, Vec<TaskId>>,
}

impl TaskDag {
    pub fn from_tasks(tasks: &[TaskSpec]) -> Result<Self, DagError> {
        let mut edges = BTreeMap::new();
        for task in tasks {
            let mut deps = Vec::new();
            for dep in &task.dependencies {
                if !deps.contains(dep) {
                    deps.push(dep.clone());
                }
            }
            edges.insert(task.id.clone(), deps);
        }
        let dag = Self { edges };
        dag.validate()?;
        Ok(dag)
    }

    pub fn nodes(&self) -> impl Iterator<Item = &TaskId> {
        self.edges.keys()
    }

    pub fn dependencies(&self, task_id: &TaskId) -> &[TaskId] {
        self.edges.get(task_id).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn dependents(&self, task_id: &TaskId) -> Vec<TaskId> {
        self.edges
            .iter()
            .filter(|(_, deps)| deps.iter().any(|dep| dep == task_id))
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// Validate that all dependencies exist and return a deterministic topological order.
    pub fn validate(&self) -> Result<Vec<TaskId>, DagError> {
        for (task, deps) in &self.edges {
            for dep in deps {
                if !self.edges.contains_key(dep) {
                    return Err(DagError::UnknownDependency {
                        task: task.clone(),
                        dependency: dep.clone(),
                    });
                }
            }
        }

        let mut indegree: BTreeMap<TaskId, usize> = self
            .edges
            .iter()
            .map(|(task, deps)| (task.clone(), deps.len()))
            .collect();
        let mut ready: BTreeSet<TaskId> = indegree
            .iter()
            .filter(|(_, degree)| **degree == 0)
            .map(|(task, _)| task.clone())
            .collect();
        let mut order = Vec::with_capacity(self.edges.len());

        while let Some(task) = ready.iter().next().cloned() {
            ready.remove(&task);
            order.push(task.clone());
            for (candidate, deps) in &self.edges {
                if deps.iter().any(|dep| dep == &task) {
                    if let Some(degree) = indegree.get_mut(candidate) {
                        *degree -= 1;
                        if *degree == 0 {
                            ready.insert(candidate.clone());
                        }
                    }
                }
            }
        }

        if order.len() != self.edges.len() {
            let mut remaining: Vec<TaskId> = indegree
                .into_iter()
                .filter(|(_, degree)| *degree > 0)
                .map(|(task, _)| task)
                .collect();
            remaining.sort();
            return Err(DagError::Cycle(remaining));
        }
        Ok(order)
    }
}

/// High-level unit of work. The partitioner expands each unit into one or more tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkUnit {
    pub name: String,
    pub operation: TaskOperation,
    pub shards: u32,
    pub depends_on: Vec<String>,
    pub requirements: Resources,
    pub priority: Priority,
    pub timeout_ms: u64,
    pub max_retries: u32,
}

impl WorkUnit {
    pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;
    pub const DEFAULT_MAX_RETRIES: u32 = 2;

    pub fn new(name: impl Into<String>, operation: TaskOperation) -> Self {
        Self {
            name: name.into(),
            operation,
            shards: 1,
            depends_on: Vec::new(),
            requirements: Resources::cpu(1),
            priority: Priority::Normal,
            timeout_ms: Self::DEFAULT_TIMEOUT_MS,
            max_retries: Self::DEFAULT_MAX_RETRIES,
        }
    }

    pub fn produce(name: impl Into<String>, value: DataValue) -> Self {
        Self::new(name, TaskOperation::Produce { value })
    }

    pub fn with_shards(mut self, shards: u32) -> Self {
        self.shards = shards;
        self
    }

    pub fn depends_on<I, S>(mut self, dependencies: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.depends_on = dependencies.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_requirements(mut self, requirements: Resources) -> Self {
        self.requirements = requirements;
        self
    }

    pub fn with_priority(mut self, priority: Priority) -> Self {
        self.priority = priority;
        self
    }

    pub fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggregationOp {
    /// Concatenate byte outputs in plan sequence order.
    OrderedConcat { separator: Vec<u8> },
    /// Concatenate tensor outputs along an axis in plan sequence order.
    TensorConcat { axis: usize },
    /// Sum tensor outputs element-wise.
    TensorSum,
}

impl AggregationOp {
    pub fn ordered_concat() -> Self {
        Self::OrderedConcat {
            separator: Vec::new(),
        }
    }

    pub fn ordered_concat_with_separator(separator: impl Into<Vec<u8>>) -> Self {
        Self::OrderedConcat {
            separator: separator.into(),
        }
    }

    pub fn tensor_concat(axis: usize) -> Self {
        Self::TensorConcat { axis }
    }

    pub fn tensor_sum() -> Self {
        Self::TensorSum
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Workload {
    pub id: WorkloadId,
    pub name: String,
    pub units: Vec<WorkUnit>,
    pub aggregation: AggregationOp,
}

impl Workload {
    pub fn new(
        id: impl Into<WorkloadId>,
        name: impl Into<String>,
        units: Vec<WorkUnit>,
        aggregation: AggregationOp,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            units,
            aggregation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError {
    EmptyPlan,
    DuplicateTask(TaskId),
    SequenceMismatch {
        task: TaskId,
        expected: u32,
        actual: u32,
    },
    Dag(DagError),
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanError::EmptyPlan => write!(f, "an execution plan needs at least one task"),
            PlanError::DuplicateTask(task) => write!(f, "duplicate task id {task}"),
            PlanError::SequenceMismatch {
                task,
                expected,
                actual,
            } => {
                write!(f, "task {task} has sequence {actual}, expected {expected}")
            }
            PlanError::Dag(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for PlanError {}

/// The partitioned, validated execution plan owned by CLOR.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecutionPlan {
    pub workload_id: WorkloadId,
    pub name: String,
    /// Tasks sorted by `sequence`, with sequence 0..n.
    pub tasks: Vec<TaskSpec>,
    pub dag: TaskDag,
    /// Tasks with no dependents, sorted by sequence. Only these are aggregated.
    pub result_tasks: Vec<TaskId>,
    pub aggregation: AggregationOp,
}

impl ExecutionPlan {
    /// Build and validate a plan. Tasks must already be ordered by sequence 0..n.
    pub fn new(
        workload_id: WorkloadId,
        name: String,
        mut tasks: Vec<TaskSpec>,
        aggregation: AggregationOp,
    ) -> Result<Self, PlanError> {
        if tasks.is_empty() {
            return Err(PlanError::EmptyPlan);
        }
        tasks.sort_by_key(|task| task.sequence);
        let mut seen = BTreeSet::new();
        for (index, task) in tasks.iter().enumerate() {
            if !seen.insert(task.id.clone()) {
                return Err(PlanError::DuplicateTask(task.id.clone()));
            }
            if task.sequence != index as u32 {
                return Err(PlanError::SequenceMismatch {
                    task: task.id.clone(),
                    expected: index as u32,
                    actual: task.sequence,
                });
            }
        }
        let dag = TaskDag::from_tasks(&tasks).map_err(PlanError::Dag)?;
        let result_tasks = tasks
            .iter()
            .filter(|task| dag.dependents(&task.id).is_empty())
            .map(|task| task.id.clone())
            .collect();
        Ok(Self {
            workload_id,
            name,
            tasks,
            dag,
            result_tasks,
            aggregation,
        })
    }

    pub fn task(&self, task_id: &TaskId) -> Option<&TaskSpec> {
        self.tasks.iter().find(|task| &task.id == task_id)
    }

    pub fn task_index(&self, task_id: &TaskId) -> Option<usize> {
        self.tasks.iter().position(|task| &task.id == task_id)
    }

    /// Deterministic topological order of task ids.
    pub fn topological_order(&self) -> Vec<TaskId> {
        let mut queue: VecDeque<TaskId> = VecDeque::new();
        let mut indegree: BTreeMap<TaskId, usize> = self
            .tasks
            .iter()
            .map(|task| (task.id.clone(), self.dag.dependencies(&task.id).len()))
            .collect();
        for task in &self.tasks {
            if indegree[&task.id] == 0 {
                queue.push_back(task.id.clone());
            }
        }
        let mut order = Vec::with_capacity(self.tasks.len());
        while let Some(id) = queue.pop_front() {
            order.push(id.clone());
            for task in &self.tasks {
                if task.dependencies.contains(&id) {
                    if let Some(degree) = indegree.get_mut(&task.id) {
                        *degree -= 1;
                        if *degree == 0 {
                            queue.push_back(task.id.clone());
                        }
                    }
                }
            }
        }
        order
    }
}
