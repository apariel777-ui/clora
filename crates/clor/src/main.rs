//! CLOR V0.1 demo: four simulated nodes, four independent tasks that finish
//! C -> A -> D -> B, and a final result rebuilt as A -> B -> C -> D.

use clor::{Clor, ExecutionReport};
use clor_core::{AggregationOp, DataValue, HardwareCapabilities, Resources, WorkUnit, Workload};
use node_agent::NodePolicy;
use simulator::{SimulatedNodeSpec, SimulationCluster};
use tracing_subscriber::EnvFilter;

fn node(name: &str, cpu: u32, gpu: u32, memory_mb: u64) -> SimulatedNodeSpec {
    let resources = Resources::new(
        cpu,
        gpu,
        if gpu > 0 { 16_000 } else { 0 },
        memory_mb,
        50_000,
        1_000,
    );
    let capabilities = HardwareCapabilities::new(resources, "simulated-cpu");
    SimulatedNodeSpec::new(name, capabilities)
}

/// Every node finishes A at 100 ms, C at 40 ms, D at 220 ms and B at 340 ms.
fn ordered_policy() -> NodePolicy {
    NodePolicy::deterministic()
        .with_label_delay("A", 100)
        .with_label_delay("B", 340)
        .with_label_delay("C", 40)
        .with_label_delay("D", 220)
}

fn print_report(report: &ExecutionReport) {
    println!(
        "Completion order : {}",
        report.labels_in_completion_order().join(" -> ")
    );
    println!(
        "Aggregation order: {}",
        report.labels_in_aggregation_order().join(" -> ")
    );
    match report.value() {
        DataValue::Bytes(bytes) => {
            println!("Final result     : {}", String::from_utf8_lossy(bytes));
        }
        DataValue::Tensor(tensor) => {
            println!(
                "Final result     : tensor {:?} {:?}",
                tensor.shape, tensor.data
            );
        }
    }
    println!("Task states:");
    for record in &report.task_records {
        let states = report
            .state_path(&record.spec.label)
            .unwrap_or_default()
            .iter()
            .map(|state| state.name())
            .collect::<Vec<_>>()
            .join(" -> ");
        println!(
            "  {} on {}: {} (attempts: {})",
            record.spec.label,
            record
                .assigned_node
                .as_ref()
                .map(|node| node.as_str())
                .unwrap_or("-"),
            states,
            record.attempts_started
        );
    }
    println!(
        "Stats            : attempts={} retries={} failures={} timeouts={} duplicates_ignored={}",
        report.stats.attempts,
        report.stats.retries,
        report.stats.failed_attempts,
        report.stats.timeouts,
        report.stats.duplicates_ignored
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("clor=info")),
        )
        .with_writer(std::io::stderr)
        .try_init();

    println!("CLOR V0.1 demo: four independent tasks on four simulated nodes");
    println!("Delays are set so tasks finish in order C -> A -> D -> B.\n");

    let cluster = SimulationCluster::start(vec![
        node("alpha", 4, 0, 8_192).with_policy(ordered_policy()),
        node("beta", 8, 1, 16_384).with_policy(ordered_policy()),
        node("gamma", 4, 0, 8_192).with_policy(ordered_policy()),
        node("delta", 8, 2, 32_768).with_policy(ordered_policy()),
    ])
    .await?;

    let workload = Workload::new(
        "demo-order",
        "four independent tasks",
        vec![
            WorkUnit::produce("A", DataValue::bytes(b"A".to_vec()))
                .with_requirements(Resources::cpu(1)),
            WorkUnit::produce("B", DataValue::bytes(b"B".to_vec()))
                .with_requirements(Resources::cpu(1)),
            WorkUnit::produce("C", DataValue::bytes(b"C".to_vec()))
                .with_requirements(Resources::cpu(1)),
            WorkUnit::produce("D", DataValue::bytes(b"D".to_vec()))
                .with_requirements(Resources::cpu(1)),
        ],
        AggregationOp::ordered_concat_with_separator(b"|".to_vec()),
    );

    let clor = Clor::new(cluster.registry(), cluster.transport());
    let report = clor.execute(workload).await?;
    print_report(&report);

    let completion = report.labels_in_completion_order().join(" -> ");
    let aggregation = report.labels_in_aggregation_order().join(" -> ");
    let final_result = match report.value() {
        DataValue::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        DataValue::Tensor(_) => "<tensor>".to_owned(),
    };
    println!();
    if completion == "C -> A -> D -> B"
        && aggregation == "A -> B -> C -> D"
        && final_result == "A|B|C|D"
    {
        println!("PASS: completion order was C -> A -> D -> B and CLOR rebuilt A -> B -> C -> D.");
        Ok(())
    } else {
        Err(format!(
            "unexpected result: completion={completion}, aggregation={aggregation}, value={final_result}"
        )
        .into())
    }
}
