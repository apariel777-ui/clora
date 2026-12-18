//! CLOR V0.1 acceptance tests.

use aggregator::{AggregationError, Aggregator, IngestOutcome};
use clor::{Clor, ClorError};
use clor_core::{
    AggregationOp, DataValue, ExecutionPlan, HardwareCapabilities, NodeId, NodeRegistration,
    Priority, Resources, TaskId, TaskOperation, TaskOutput, TaskSpec, TaskState, Tensor, WorkUnit,
    Workload,
};
use node_agent::{FaultRule, NodePolicy};
use node_registry::{NodeRecord, NodeRegistry};
use partitioner::{Partitioner, PartitionerError};
use scheduler::{ScheduleRequest, Scheduler};
use simulator::{SimulatedNodeSpec, SimulationCluster};
use std::collections::HashSet;
use task_manager::{TaskManager, TaskManagerError};

fn bytes(text: &str) -> DataValue {
    DataValue::Bytes(text.as_bytes().to_vec())
}

fn cpu_node(cpu: u32) -> HardwareCapabilities {
    HardwareCapabilities::new(Resources::new(cpu, 0, 0, 8_192, 50_000, 1_000), "test-cpu")
}

fn node_spec(
    name: &str,
    capabilities: HardwareCapabilities,
    policy: NodePolicy,
) -> SimulatedNodeSpec {
    SimulatedNodeSpec::new(name, capabilities).with_policy(policy)
}

async fn start_cpu_cluster(node_count: usize, policy: NodePolicy) -> SimulationCluster {
    let specs = (0..node_count)
        .map(|index| node_spec(&format!("sim-{index}"), cpu_node(4), policy.clone()))
        .collect();
    SimulationCluster::start(specs)
        .await
        .expect("simulated cluster starts")
}

fn clor_for(cluster: &SimulationCluster) -> Clor {
    Clor::new(cluster.registry(), cluster.transport())
}

async fn register_node(registry: &NodeRegistry, name: &str, resources: Resources) -> NodeRecord {
    registry
        .register(NodeRegistration::new(
            name,
            HardwareCapabilities::new(resources, "cpu"),
        ))
        .await
        .unwrap()
}

fn ordered_workload(id: &str, labels: &[&str], separator: &[u8]) -> Workload {
    let units = labels
        .iter()
        .map(|label| {
            WorkUnit::produce(*label, bytes(label))
                .with_requirements(Resources::cpu(1))
                .with_timeout_ms(5_000)
                .with_max_retries(2)
        })
        .collect();
    Workload::new(
        id,
        "ordered test workload",
        units,
        AggregationOp::ordered_concat_with_separator(separator.to_vec()),
    )
}

fn success_path() -> Vec<TaskState> {
    vec![
        TaskState::Created,
        TaskState::Partitioned,
        TaskState::Assigned,
        TaskState::Running,
        TaskState::OutputReceived,
        TaskState::DependenciesChecked,
        TaskState::Aggregated,
        TaskState::Completed,
    ]
}

async fn assert_registry_clean(registry: &NodeRegistry) {
    for node in registry.list().await {
        assert_eq!(
            node.allocated_resources(),
            Resources::default(),
            "node {} still has allocated resources",
            node.id
        );
        assert_eq!(
            node.active_tasks(),
            0,
            "node {} still has active tasks",
            node.id
        );
    }
}

fn task_spec(id: &str, priority: Priority) -> TaskSpec {
    TaskSpec {
        id: TaskId::new(id),
        label: id.to_owned(),
        sequence: 0,
        unit: id.to_owned(),
        operation: TaskOperation::Produce { value: bytes("x") },
        dependencies: Vec::new(),
        requirements: Resources::cpu(1),
        priority,
        timeout_ms: 1_000,
        max_retries: 0,
    }
}

#[tokio::test]
async fn independent_tasks_finish_c_a_d_b_and_always_aggregate_a_b_c_d() {
    // Every node takes longer for A than C, longer for D than A and longer for B than D.
    // With one task per node, outputs arrive in the order C, A, D, B.
    let policy = NodePolicy::deterministic()
        .with_label_delay("C", 50)
        .with_label_delay("A", 200)
        .with_label_delay("D", 350)
        .with_label_delay("B", 500);
    let cluster = start_cpu_cluster(4, policy).await;
    let engine = clor_for(&cluster);
    let workload = ordered_workload("acceptance-order", &["A", "B", "C", "D"], b"");

    // Repeat the run to show the result is reproducible.
    for run in 0..3 {
        let report = engine
            .execute(workload.clone())
            .await
            .expect("workload succeeds");

        assert_eq!(report.value(), &bytes("ABCD"));
        assert_eq!(
            report.labels_in_completion_order(),
            vec!["C", "A", "D", "B"],
            "run {run}: completion order must be C -> A -> D -> B"
        );
        assert_eq!(
            report.labels_in_aggregation_order(),
            vec!["A", "B", "C", "D"],
            "run {run}: aggregation must follow plan order"
        );
        assert_eq!(report.final_result.included_tasks.len(), 4);

        for label in ["A", "B", "C", "D"] {
            let record = report.record_by_label(label).expect("task record exists");
            assert_eq!(record.state, TaskState::Completed);
            assert_eq!(record.attempts_started, 1);
            assert_eq!(record.accepted_output.as_ref().unwrap().value, bytes(label));
            assert_eq!(
                report.state_path(label),
                Some(success_path()),
                "task {label} must pass through every lifecycle state"
            );
        }

        // Four independent tasks on four nodes: each task should use a different node.
        let nodes: HashSet<NodeId> = report
            .task_records
            .iter()
            .filter_map(|record| record.assigned_node.clone())
            .collect();
        assert_eq!(
            nodes.len(),
            4,
            "run {run}: tasks should spread over all four nodes"
        );

        assert_eq!(report.stats.attempts, 4);
        assert_eq!(report.stats.retries, 0);
        assert_eq!(report.stats.failed_attempts, 0);
        assert_eq!(report.stats.timeouts, 0);
        assert_eq!(report.stats.duplicates_ignored, 0);
        assert_eq!(report.stats.conflicting_duplicates_rejected, 0);
        assert_registry_clean(&cluster.registry()).await;
    }
}

#[tokio::test]
async fn dependent_task_waits_for_inputs_and_leaf_outputs_aggregate_in_plan_order() {
    let policy = NodePolicy::deterministic()
        .with_label_delay("A", 180)
        .with_label_delay("B", 30)
        .with_label_delay("C", 0)
        .with_label_delay("D", 70);
    let cluster = start_cpu_cluster(3, policy).await;
    let clor = Clor::new(cluster.registry(), cluster.transport());

    let workload = Workload::new(
        "dependency-test",
        "dependent task joins two inputs",
        vec![
            WorkUnit::produce("A", bytes("hello"))
                .with_timeout_ms(3_000)
                .with_max_retries(1),
            WorkUnit::produce("B", bytes("world"))
                .with_timeout_ms(3_000)
                .with_max_retries(1),
            WorkUnit::new(
                "C",
                TaskOperation::ConcatDependencies {
                    separator: b" ".to_vec(),
                },
            )
            .depends_on(["A", "B"])
            .with_requirements(Resources::cpu(2))
            .with_priority(Priority::High)
            .with_timeout_ms(3_000)
            .with_max_retries(1),
            WorkUnit::produce("D", bytes("!"))
                .with_timeout_ms(3_000)
                .with_max_retries(1),
        ],
        AggregationOp::ordered_concat(),
    );

    // Check the DAG recorded by the partitioner.
    let plan = Partitioner::partition(&workload).expect("plan is valid");
    assert_eq!(plan.tasks.len(), 4);
    let c_spec = plan.tasks.iter().find(|task| task.unit == "C").unwrap();
    let a_id = plan
        .tasks
        .iter()
        .find(|task| task.unit == "A")
        .unwrap()
        .id
        .clone();
    let b_id = plan
        .tasks
        .iter()
        .find(|task| task.unit == "B")
        .unwrap()
        .id
        .clone();
    assert_eq!(c_spec.dependencies, vec![a_id.clone(), b_id.clone()]);
    let dag_order = plan.topological_order();
    let position = |id: &TaskId| dag_order.iter().position(|item| item == id).unwrap();
    assert!(position(&a_id) < position(&c_spec.id));
    assert!(position(&b_id) < position(&c_spec.id));
    assert_eq!(
        plan.result_tasks,
        vec![
            c_spec.id.clone(),
            plan.tasks
                .iter()
                .find(|task| task.unit == "D")
                .unwrap()
                .id
                .clone()
        ]
    );

    let report = clor.execute(workload).await.expect("workload succeeds");

    // C needs A and B, so it must run after both. D is independent and finishes earlier,
    // but aggregation still puts C before D because C has the earlier sequence.
    let completion = report.labels_in_completion_order();
    assert_eq!(
        completion.last(),
        Some(&"C"),
        "dependent task must finish last here"
    );
    assert!(completion.contains(&"D"));
    let c_index = completion.iter().position(|label| *label == "C").unwrap();
    let a_index = completion.iter().position(|label| *label == "A").unwrap();
    let b_index = completion.iter().position(|label| *label == "B").unwrap();
    let d_index = completion.iter().position(|label| *label == "D").unwrap();
    assert!(a_index < c_index && b_index < c_index);
    assert!(
        d_index < c_index,
        "D should finish before C to prove plan-order aggregation"
    );
    assert_eq!(report.labels_in_aggregation_order(), vec!["C", "D"]);
    assert_eq!(report.value(), &bytes("hello world!"));

    let c_record = report.record_by_label("C").unwrap();
    assert_eq!(c_record.state, TaskState::Completed);
    assert_eq!(c_record.attempts_started, 1);
    assert_eq!(
        c_record.accepted_output.as_ref().unwrap().value,
        bytes("hello world")
    );
    assert_eq!(report.state_path("C"), Some(success_path()));
    assert_eq!(report.stats.attempts, 4);
    assert_eq!(report.stats.retries, 0);
    assert_registry_clean(&cluster.registry()).await;
}

#[test]
fn partitioner_rejects_dependency_cycles() {
    let workload = Workload::new(
        "cycle",
        "cycle test",
        vec![
            WorkUnit::produce("A", bytes("a")).depends_on(["B"]),
            WorkUnit::produce("B", bytes("b")).depends_on(["A"]),
        ],
        AggregationOp::ordered_concat(),
    );
    match Partitioner::partition(&workload) {
        Err(PartitionerError::DependencyCycle(units)) => assert_eq!(units, vec!["A", "B"]),
        other => panic!("expected a dependency cycle error, got {other:?}"),
    }
}

#[tokio::test]
async fn failed_task_is_retried_on_a_different_node() {
    let faulty = NodePolicy::deterministic().with_fault(
        FaultRule::task_failure()
            .for_label("compute")
            .for_attempt(1),
    );
    let cluster = SimulationCluster::start(vec![
        node_spec("faulty", cpu_node(4), faulty),
        node_spec("healthy", cpu_node(4), NodePolicy::deterministic()),
    ])
    .await
    .unwrap();
    let node_ids = cluster.node_ids().await;
    assert_eq!(node_ids.len(), 2);

    let workload = Workload::new(
        "retry-test",
        "retry after task failure",
        vec![WorkUnit::produce("compute", bytes("ok"))
            .with_requirements(Resources::cpu(1))
            .with_timeout_ms(2_000)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );

    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("retry succeeds");

    assert_eq!(report.value(), &bytes("ok"));
    let record = report.record_by_label("compute").unwrap();
    assert_eq!(record.state, TaskState::Completed);
    assert_eq!(record.attempts_started, 2);
    assert_eq!(record.assigned_node.as_ref(), Some(&node_ids[1]));
    assert_eq!(
        report.state_path("compute"),
        Some(vec![
            TaskState::Created,
            TaskState::Partitioned,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::Failed,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::OutputReceived,
            TaskState::DependenciesChecked,
            TaskState::Aggregated,
            TaskState::Completed,
        ])
    );

    let first_assignment = record
        .history
        .iter()
        .find(|t| t.to == TaskState::Assigned)
        .unwrap();
    assert_eq!(first_assignment.attempt, 1);
    assert_eq!(first_assignment.node_id.as_ref(), Some(&node_ids[0]));
    let failure = record
        .history
        .iter()
        .find(|t| t.to == TaskState::Failed)
        .unwrap();
    assert_eq!(failure.attempt, 1);
    assert!(failure
        .reason
        .as_deref()
        .unwrap_or("")
        .contains("simulated task failure"));

    assert_eq!(report.stats.attempts, 2);
    assert_eq!(report.stats.retries, 1);
    assert_eq!(report.stats.failed_attempts, 1);
    assert_eq!(report.stats.transport_failures, 0);
    assert_eq!(report.stats.timeouts, 0);
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn node_disconnect_mid_execution_is_retried_and_does_not_lose_the_task() {
    let disconnecting = NodePolicy::deterministic()
        .with_fault(FaultRule::disconnect().for_label("job").for_attempt(1));
    let cluster = SimulationCluster::start(vec![
        node_spec("flaky", cpu_node(4), disconnecting),
        node_spec("stable", cpu_node(4), NodePolicy::deterministic()),
    ])
    .await
    .unwrap();
    let node_ids = cluster.node_ids().await;

    let workload = Workload::new(
        "disconnect-test",
        "node disconnects mid-task",
        vec![WorkUnit::produce("job", bytes("survived"))
            .with_requirements(Resources::cpu(1))
            .with_timeout_ms(2_000)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );
    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("retry succeeds after disconnect");

    assert_eq!(report.value(), &bytes("survived"));
    let record = report.record_by_label("job").unwrap();
    assert_eq!(record.attempts_started, 2);
    assert_eq!(record.assigned_node.as_ref(), Some(&node_ids[1]));
    assert_eq!(
        report.state_path("job"),
        Some(vec![
            TaskState::Created,
            TaskState::Partitioned,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::Failed,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::OutputReceived,
            TaskState::DependenciesChecked,
            TaskState::Aggregated,
            TaskState::Completed,
        ])
    );
    assert_eq!(report.stats.attempts, 2);
    assert_eq!(report.stats.retries, 1);
    assert_eq!(report.stats.failed_attempts, 1);
    assert_eq!(report.stats.transport_failures, 1);
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn task_that_keeps_failing_returns_a_typed_error_and_releases_resources() {
    let always_faulty = NodePolicy::deterministic().with_fault(FaultRule::task_failure());
    let cluster = start_cpu_cluster(1, always_faulty).await;
    let workload = Workload::new(
        "exhausted-failure",
        "task always fails",
        vec![WorkUnit::produce("doomed", bytes("never"))
            .with_timeout_ms(2_000)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );
    let error = clor_for(&cluster)
        .execute(workload)
        .await
        .expect_err("task must fail after all attempts");

    match error {
        ClorError::TaskExhausted { state, error, .. } => {
            assert_eq!(state, TaskState::Failed);
            assert!(error.unwrap_or_default().contains("simulated task failure"));
        }
        other => panic!("expected TaskExhausted, got {other}"),
    }
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn timeout_marks_the_attempt_timed_out_and_retries_on_another_node() {
    let slow = NodePolicy::deterministic().with_label_delay("slow", 400);
    let fast = NodePolicy::deterministic().with_label_delay("slow", 5);
    let cluster = SimulationCluster::start(vec![
        node_spec("slow-node", cpu_node(4), slow),
        node_spec("fast-node", cpu_node(4), fast),
    ])
    .await
    .unwrap();
    let node_ids = cluster.node_ids().await;

    let workload = Workload::new(
        "timeout-test",
        "timed out attempt is retried",
        vec![WorkUnit::produce("slow", bytes("finished"))
            .with_requirements(Resources::cpu(1))
            .with_timeout_ms(80)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );
    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("retry after timeout succeeds");

    assert_eq!(report.value(), &bytes("finished"));
    let record = report.record_by_label("slow").unwrap();
    assert_eq!(record.attempts_started, 2);
    assert_eq!(record.assigned_node.as_ref(), Some(&node_ids[1]));
    assert_eq!(
        report.state_path("slow"),
        Some(vec![
            TaskState::Created,
            TaskState::Partitioned,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::TimedOut,
            TaskState::Assigned,
            TaskState::Running,
            TaskState::OutputReceived,
            TaskState::DependenciesChecked,
            TaskState::Aggregated,
            TaskState::Completed,
        ])
    );
    let timed_out = record
        .history
        .iter()
        .find(|t| t.to == TaskState::TimedOut)
        .unwrap();
    assert_eq!(timed_out.attempt, 1);
    assert_eq!(timed_out.node_id.as_ref(), Some(&node_ids[0]));
    assert_eq!(
        timed_out.reason.as_deref(),
        Some("attempt 1 timed out after 80 ms")
    );
    assert_eq!(report.stats.attempts, 2);
    assert_eq!(report.stats.retries, 1);
    assert_eq!(report.stats.timeouts, 1);
    assert_eq!(report.stats.failed_attempts, 0);
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn repeated_timeouts_end_in_a_timed_out_error() {
    let too_slow = NodePolicy::deterministic().with_label_delay("slow", 400);
    let cluster = start_cpu_cluster(1, too_slow).await;
    let workload = Workload::new(
        "exhausted-timeout",
        "task always times out",
        vec![WorkUnit::produce("slow", bytes("never"))
            .with_timeout_ms(60)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );
    let error = clor_for(&cluster)
        .execute(workload)
        .await
        .expect_err("task must time out after all attempts");
    match error {
        ClorError::TaskExhausted { state, .. } => assert_eq!(state, TaskState::TimedOut),
        other => panic!("expected TaskExhausted in TimedOut state, got {other}"),
    }
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn duplicate_responses_are_ignored_and_cannot_duplicate_aggregated_output() {
    let policy = NodePolicy::deterministic()
        .with_duplicate_results()
        .with_label_delay("A", 140)
        .with_label_delay("B", 60)
        .with_label_delay("C", 20)
        .with_label_delay("D", 100);
    let cluster = start_cpu_cluster(2, policy).await;
    let workload = ordered_workload("duplicate-test", &["A", "B", "C", "D"], b"|");

    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("duplicates must not fail the workload");

    assert_eq!(report.value(), &bytes("A|B|C|D"));
    assert_eq!(
        report.labels_in_aggregation_order(),
        vec!["A", "B", "C", "D"]
    );
    // Four accepted outputs, each delivered twice. The duplicate is never counted as
    // a new completion and never appended twice to the aggregate.
    assert_eq!(report.completion_order.len(), 4);
    let unique: HashSet<&TaskId> = report.completion_order.iter().collect();
    assert_eq!(unique.len(), 4);
    assert_eq!(report.stats.attempts, 4);
    assert_eq!(report.stats.retries, 0);
    assert_eq!(report.stats.duplicates_ignored, 4);
    assert_eq!(report.stats.conflicting_duplicates_rejected, 0);
    for record in &report.task_records {
        assert_eq!(record.state, TaskState::Completed);
        assert_eq!(record.attempts_started, 1);
        assert_eq!(report.state_path(&record.spec.label), Some(success_path()));
    }
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn unavailable_node_is_not_scheduled() {
    let cluster = start_cpu_cluster(2, NodePolicy::deterministic()).await;
    let node_ids = cluster.node_ids().await;
    // Take node-1 offline before the workload starts.
    cluster.disconnect_node(&node_ids[0]).await.unwrap();

    let workload = Workload::new(
        "offline-node",
        "offline node is skipped",
        vec![WorkUnit::produce("job", bytes("done"))
            .with_timeout_ms(2_000)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );
    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("workload runs on the remaining node");

    assert_eq!(report.value(), &bytes("done"));
    let record = report.record_by_label("job").unwrap();
    assert_eq!(record.assigned_node.as_ref(), Some(&node_ids[1]));
    assert_eq!(record.attempts_started, 1);
    assert_eq!(report.stats.attempts, 1);
    assert_eq!(report.stats.retries, 0);
    assert_eq!(report.stats.failed_attempts, 0);
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn randomized_delays_duplicates_and_a_transient_failure_still_give_plan_order() {
    // T2 fails on its first attempt wherever it lands, then succeeds on retry.
    let policy = |seed: u64| {
        NodePolicy::deterministic()
            .with_random_delay(5, 60, seed)
            .with_duplicate_results()
            .with_fault(FaultRule::task_failure().for_label("T2").for_attempt(1))
    };
    let cluster = SimulationCluster::start(vec![
        node_spec("r0", cpu_node(4), policy(11)),
        node_spec("r1", cpu_node(4), policy(22)),
        node_spec("r2", cpu_node(4), policy(33)),
    ])
    .await
    .unwrap();
    let workload = ordered_workload("randomized", &["T0", "T1", "T2", "T3", "T4", "T5"], b"");
    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("randomized run succeeds");

    assert_eq!(report.value(), &bytes("T0T1T2T3T4T5"));
    assert_eq!(
        report.labels_in_aggregation_order(),
        vec!["T0", "T1", "T2", "T3", "T4", "T5"]
    );
    assert_eq!(report.labels_in_completion_order().len(), 6);
    assert_eq!(report.stats.attempts, 7);
    assert_eq!(report.stats.retries, 1);
    assert_eq!(report.stats.failed_attempts, 1);
    assert_eq!(report.stats.duplicates_ignored, 6);
    for record in &report.task_records {
        assert_eq!(record.state, TaskState::Completed);
    }
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn resource_aware_scheduler_respects_gpu_memory_and_balances_load() {
    let registry = NodeRegistry::new();
    let small = register_node(
        &registry,
        "small-cpu",
        Resources::new(2, 0, 0, 4_096, 20_000, 1_000),
    )
    .await;
    let large = register_node(
        &registry,
        "large-cpu",
        Resources::new(4, 0, 0, 16_384, 20_000, 1_000),
    )
    .await;
    let gpu = register_node(
        &registry,
        "gpu-node",
        Resources::new(8, 2, 16_000, 32_768, 20_000, 1_000),
    )
    .await;

    let mut gpu_task = task_spec("gpu-task", Priority::High);
    gpu_task.sequence = 0;
    gpu_task.requirements = Resources::cpu(1).with_gpu(1, 8_000).with_memory_mb(2_048);
    let mut big_memory_task = task_spec("big-memory", Priority::Normal);
    big_memory_task.sequence = 1;
    big_memory_task.requirements = Resources::cpu(1).with_memory_mb(20_000);
    let mut cpu_task_a = task_spec("cpu-a", Priority::Low);
    cpu_task_a.sequence = 2;
    cpu_task_a.requirements = Resources::cpu(1).with_memory_mb(1_024);
    let mut cpu_task_b = task_spec("cpu-b", Priority::Low);
    cpu_task_b.sequence = 3;
    cpu_task_b.requirements = Resources::cpu(1).with_memory_mb(1_024);

    let scheduler = Scheduler::new();
    let outcomes = scheduler
        .schedule_batch(
            &[
                ScheduleRequest::new(cpu_task_a.clone()),
                ScheduleRequest::new(gpu_task.clone()),
                ScheduleRequest::new(big_memory_task.clone()),
                ScheduleRequest::new(cpu_task_b.clone()),
            ],
            &registry,
        )
        .await;

    let mut placed: Vec<(TaskId, NodeId)> = Vec::new();
    for outcome in outcomes {
        let scheduled = outcome.expect("every task fits somewhere");
        placed.push((scheduled.task_id, scheduled.node_id));
    }
    let node_for = |id: &TaskId| {
        placed
            .iter()
            .find(|(task_id, _)| task_id == id)
            .map(|(_, node_id)| node_id.clone())
            .unwrap()
    };

    // Only the GPU node can run the GPU task or the 20 GB memory task.
    assert_eq!(node_for(&gpu_task.id), gpu.id);
    assert_eq!(node_for(&big_memory_task.id), gpu.id);

    // The two small CPU tasks go to the two remaining nodes instead of piling onto the
    // already loaded GPU node or onto a single CPU node.
    let small_assignments = [node_for(&cpu_task_a.id), node_for(&cpu_task_b.id)];
    assert!(small_assignments.contains(&small.id));
    assert!(small_assignments.contains(&large.id));
    assert_ne!(small_assignments[0], small_assignments[1]);

    // No node is overloaded and GPU capacity is respected.
    for node in registry.list().await {
        let allocated = node.allocated_resources();
        assert!(
            allocated.fits_within(&node.total_resources()),
            "node {} is overloaded: {:?} > {:?}",
            node.id,
            allocated,
            node.total_resources()
        );
    }
    let gpu_record = registry.get(&gpu.id).await.unwrap();
    assert_eq!(gpu_record.active_tasks(), 2);
    assert_eq!(gpu_record.available_resources().gpu_count, 1);
    assert_eq!(
        gpu_record.available_resources().memory_mb,
        32_768 - 2_048 - 20_000
    );
}

#[tokio::test]
async fn scheduler_gives_scarce_capacity_to_higher_priority_tasks() {
    let registry = NodeRegistry::new();
    register_node(
        &registry,
        "only-node",
        Resources::new(2, 0, 0, 8_192, 20_000, 1_000),
    )
    .await;

    let mut low = task_spec("low", Priority::Low);
    low.sequence = 0;
    low.requirements = Resources::cpu(2);
    let mut high = task_spec("high", Priority::High);
    high.sequence = 1;
    high.requirements = Resources::cpu(2);

    let scheduler = Scheduler::new();
    // Submit low first; priority must still let high take the only fitting slot.
    let outcomes = scheduler
        .schedule_batch(
            &[
                ScheduleRequest::new(low.clone()),
                ScheduleRequest::new(high.clone()),
            ],
            &registry,
        )
        .await;
    let mut high_scheduled = false;
    let mut low_rejected = false;
    for outcome in outcomes {
        match outcome {
            Ok(scheduled) => {
                assert_eq!(scheduled.task_id, high.id);
                high_scheduled = true;
            }
            Err(err) => {
                low_rejected = true;
                match err {
                    scheduler::SchedulerError::NoSuitableNode { task_id, .. } => {
                        assert_eq!(task_id, low.id)
                    }
                    other => panic!("unexpected scheduler error: {other}"),
                }
            }
        }
    }
    assert!(high_scheduled);
    assert!(low_rejected);
    let node = registry.list().await.pop().unwrap();
    assert_eq!(node.allocated_resources().cpu_cores, 2);
}

#[tokio::test]
async fn partitioner_splits_bytes_into_shards_and_aggregator_rebuilds_in_order() {
    let policy = NodePolicy::deterministic()
        .with_label_delay("chunked[1/3]", 120)
        .with_label_delay("chunked[2/3]", 20)
        .with_label_delay("chunked[3/3]", 60);
    let cluster = start_cpu_cluster(3, policy).await;
    let workload = Workload::new(
        "sharded-bytes",
        "split ten bytes into three shards",
        vec![WorkUnit::produce("chunked", bytes("abcdefghij"))
            .with_shards(3)
            .with_requirements(Resources::cpu(1))
            .with_timeout_ms(3_000)
            .with_max_retries(1)],
        AggregationOp::ordered_concat(),
    );

    let plan = Partitioner::partition(&workload).unwrap();
    assert_eq!(plan.tasks.len(), 3);
    assert_eq!(
        plan.tasks
            .iter()
            .map(|task| task.label.as_str())
            .collect::<Vec<_>>(),
        vec!["chunked[1/3]", "chunked[2/3]", "chunked[3/3]"]
    );
    assert_eq!(
        plan.tasks
            .iter()
            .map(|task| task.sequence)
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        plan.tasks
            .iter()
            .map(|task| task.id.as_str())
            .collect::<Vec<_>>(),
        vec![
            "sharded-bytes/task-0000",
            "sharded-bytes/task-0001",
            "sharded-bytes/task-0002"
        ]
    );

    let report = clor_for(&cluster)
        .execute(workload)
        .await
        .expect("sharded workload succeeds");
    assert_eq!(report.value(), &bytes("abcdefghij"));
    // Shards finish out of plan order but are concatenated in sequence order.
    assert_eq!(
        report.labels_in_completion_order(),
        vec!["chunked[2/3]", "chunked[3/3]", "chunked[1/3]"]
    );
    assert_eq!(
        report.labels_in_aggregation_order(),
        vec!["chunked[1/3]", "chunked[2/3]", "chunked[3/3]"]
    );
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn tensor_sum_and_tensor_concat_follow_plan_order_not_completion_order() {
    let policy = NodePolicy::deterministic()
        .with_label_delay("X", 120)
        .with_label_delay("Y", 60)
        .with_label_delay("Z", 10);
    let cluster = start_cpu_cluster(3, policy).await;

    let tensor_units = || {
        vec![
            WorkUnit::produce(
                "X",
                DataValue::tensor(vec![2, 2], vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
            )
            .with_timeout_ms(3_000),
            WorkUnit::produce(
                "Y",
                DataValue::tensor(vec![2, 2], vec![10.0, 20.0, 30.0, 40.0]).unwrap(),
            )
            .with_timeout_ms(3_000),
            WorkUnit::produce(
                "Z",
                DataValue::tensor(vec![2, 2], vec![100.0, 200.0, 300.0, 400.0]).unwrap(),
            )
            .with_timeout_ms(3_000),
        ]
    };

    let sum_workload = Workload::new(
        "tensor-sum",
        "sum three tensors",
        tensor_units(),
        AggregationOp::tensor_sum(),
    );
    let sum_report = clor_for(&cluster)
        .execute(sum_workload)
        .await
        .expect("tensor sum succeeds");
    assert_eq!(sum_report.labels_in_completion_order(), vec!["Z", "Y", "X"]);
    assert_eq!(
        sum_report.value(),
        &DataValue::tensor(vec![2, 2], vec![111.0, 222.0, 333.0, 444.0]).unwrap()
    );

    let concat_workload = Workload::new(
        "tensor-concat",
        "concatenate three tensors along axis 0",
        tensor_units(),
        AggregationOp::tensor_concat(0),
    );
    let concat_report = clor_for(&cluster)
        .execute(concat_workload)
        .await
        .expect("tensor concat succeeds");
    assert_eq!(
        concat_report.labels_in_completion_order(),
        vec!["Z", "Y", "X"]
    );
    let expected = Tensor::new(
        vec![6, 2],
        vec![
            1.0, 2.0, 3.0, 4.0, 10.0, 20.0, 30.0, 40.0, 100.0, 200.0, 300.0, 400.0,
        ],
    )
    .unwrap();
    assert_eq!(concat_report.value(), &DataValue::Tensor(expected));
    assert_registry_clean(&cluster.registry()).await;
}

#[tokio::test]
async fn aggregator_handles_arbitrary_ingest_order_and_rejects_conflicting_duplicates() {
    let workload = ordered_workload("aggregator-unit", &["A", "B", "C", "D"], b"");
    let plan: ExecutionPlan = Partitioner::partition(&workload).unwrap();
    let specs: Vec<TaskSpec> = plan.tasks.clone();
    let output_for = |index: usize, value: DataValue, attempt: u32| TaskOutput {
        task_id: specs[index].id.clone(),
        sequence: specs[index].sequence,
        attempt,
        node_id: NodeId::new("node-9"),
        value,
    };

    // Ingest in completion order C, A, D, B.
    let mut aggregator = Aggregator::new(plan.clone());
    for (index, value) in [(2, "C"), (0, "A"), (3, "D"), (1, "B")] {
        assert_eq!(
            aggregator
                .ingest(output_for(index, bytes(value), 1))
                .unwrap(),
            IngestOutcome::Accepted
        );
    }
    // Identical duplicate is ignored.
    assert_eq!(
        aggregator.ingest(output_for(0, bytes("A"), 1)).unwrap(),
        IngestOutcome::DuplicateIgnored
    );
    // Conflicting duplicate is rejected and leaves the canonical output untouched.
    match aggregator.ingest(output_for(0, bytes("EVIL"), 1)) {
        Err(AggregationError::ConflictingDuplicate { task_id }) => {
            assert_eq!(task_id, specs[0].id)
        }
        other => panic!("expected ConflictingDuplicate, got {other:?}"),
    }
    // A stale attempt arriving late is ignored.
    let mut stale = output_for(1, bytes("B-stale"), 0);
    stale.attempt = 0;
    assert_eq!(
        aggregator.ingest(stale).unwrap(),
        IngestOutcome::StaleIgnored
    );
    // All task outputs are present, so the plan can be aggregated.
    aggregator.validate_dependencies().unwrap();
    let result = aggregator.aggregate().unwrap();
    assert_eq!(result.value, bytes("ABCD"));
    assert_eq!(aggregator.stats().accepted, 4);
    assert_eq!(aggregator.stats().duplicates_ignored, 1);
    assert_eq!(aggregator.stats().stale_ignored, 1);
    assert_eq!(aggregator.stats().conflicting_duplicates_rejected, 1);
    assert_eq!(aggregator.output(&specs[0].id).unwrap().value, bytes("A"));

    // Missing outputs and missing dependencies are detected.
    let mut incomplete = Aggregator::new(plan);
    incomplete.ingest(output_for(0, bytes("A"), 1)).unwrap();
    match incomplete.aggregate() {
        Err(AggregationError::MissingOutput(task_id)) => assert_eq!(task_id, specs[1].id),
        other => panic!("expected MissingOutput, got {other:?}"),
    }
}

#[tokio::test]
async fn aggregator_supports_tensor_concatenation_on_any_axis() {
    let units = vec![
        WorkUnit::produce(
            "T0",
            DataValue::tensor(vec![2, 2, 1], vec![1.0, 2.0, 3.0, 4.0]).unwrap(),
        ),
        WorkUnit::produce(
            "T1",
            DataValue::tensor(vec![2, 2, 1], vec![10.0, 20.0, 30.0, 40.0]).unwrap(),
        ),
    ];
    let workload = Workload::new(
        "axis-concat",
        "concat along axis 1",
        units,
        AggregationOp::tensor_concat(1),
    );
    let plan = Partitioner::partition(&workload).unwrap();
    let specs = plan.tasks.clone();
    let mut aggregator = Aggregator::new(plan);
    for (unit, data) in [
        ("T1", vec![10.0, 20.0, 30.0, 40.0]),
        ("T0", vec![1.0, 2.0, 3.0, 4.0]),
    ] {
        let spec = specs.iter().find(|spec| spec.unit == unit).unwrap();
        aggregator
            .ingest(TaskOutput {
                task_id: spec.id.clone(),
                sequence: spec.sequence,
                attempt: 1,
                node_id: NodeId::new("n1"),
                value: DataValue::tensor(vec![2, 2, 1], data).unwrap(),
            })
            .unwrap();
    }
    let result = aggregator.aggregate().unwrap();
    // Shape [2, 4, 1]: row 0 = [1, 2, 10, 20], row 1 = [3, 4, 30, 40].
    assert_eq!(
        result.value,
        DataValue::tensor(
            vec![2, 4, 1],
            vec![1.0, 2.0, 10.0, 20.0, 3.0, 4.0, 30.0, 40.0]
        )
        .unwrap()
    );
}

#[tokio::test]
async fn task_manager_cancels_tasks_and_rejects_invalid_transitions() {
    let workload = ordered_workload("cancel-test", &["A"], b"");
    let plan = Partitioner::partition(&workload).unwrap();
    let task_id = plan.tasks[0].id.clone();
    let manager = TaskManager::new(&plan);

    assert_eq!(manager.state(&task_id).await.unwrap(), TaskState::Created);
    // A task cannot be assigned before it is partitioned.
    let node = NodeId::new("node-1");
    assert!(matches!(
        manager.assign(&task_id, &node).await,
        Err(TaskManagerError::InvalidTransition { .. })
    ));

    manager.mark_all_partitioned().await.unwrap();
    assert_eq!(
        manager.state(&task_id).await.unwrap(),
        TaskState::Partitioned
    );
    manager
        .cancel(&task_id, "operator cancelled")
        .await
        .unwrap();
    assert_eq!(manager.state(&task_id).await.unwrap(), TaskState::Cancelled);

    // A cancelled task cannot be assigned or cancelled again.
    assert!(matches!(
        manager.assign(&task_id, &node).await,
        Err(TaskManagerError::InvalidTransition { .. })
    ));
    assert!(matches!(
        manager.cancel(&task_id, "again").await,
        Err(TaskManagerError::InvalidTransition { .. })
    ));
    let record = manager.record(&task_id).await.unwrap();
    let transitions: Vec<(TaskState, TaskState)> = record
        .history
        .iter()
        .map(|transition| (transition.from, transition.to))
        .collect();
    assert_eq!(
        transitions,
        vec![
            (TaskState::Created, TaskState::Partitioned),
            (TaskState::Partitioned, TaskState::Cancelled),
        ]
    );
}
