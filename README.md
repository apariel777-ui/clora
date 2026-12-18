# CLOR — Central Logical Orchestration Runtime (V0.1)

CLOR is the coordinator of the CLORA distributed AI system. It partitions a workload into tasks, records task dependencies as a DAG, places ready tasks on suitable nodes, collects results from nodes in any completion order, validates them, and rebuilds the final result in the original plan order.

**Principle:** CLOR owns orchestration and coordination. Nodes perform assigned computation.

## Workspace

| Crate | Role |
| --- | --- |
| `clor-core` | IDs, resources, node capabilities, task specs, task states, DAG, execution plan, values and tensor operations |
| `node-registry` | Node registration, unique `node-N` IDs, health/availability, resource reservations and release |
| `partitioner` | Splits workload units into tasks (bytes/tensor sharding), assigns IDs and sequence positions, validates the DAG |
| `scheduler` | Priority-ordered node selection using capabilities, availability, resources and projected load |
| `task-manager` | Task lifecycle, attempts, failure, timeout, cancellation and retries |
| `aggregator` | Output collection by task ID and sequence, duplicate/stale/conflict handling, dependency validation, ordered concat, tensor concat, tensor sum |
| `transport` | `Transport` trait, message types, Protobuf contract and generated Tonic client/server scaffolding |
| `node-agent` | Registers with CLOR, checks assignments, executes operations in an isolated future with a panic boundary |
| `simulator` | In-process transport and simulated nodes with delays, faults, disconnects and duplicate deliveries |
| `clor` | The orchestration engine, demo binary and acceptance tests |

## Pipeline

```
workload received
  -> workload partitioned
  -> dependencies identified (DAG)
  -> tasks scheduled (priority order)
  -> nodes selected (capability + availability + load)
  -> tasks assigned
  -> tasks executed concurrently
  -> outputs received (any order)
  -> task IDs and dependencies checked
  -> outputs aggregated in plan sequence order
  -> final result returned
```

Normal task lifecycle:

```
Created -> Partitioned -> Assigned -> Running -> OutputReceived
        -> DependenciesChecked -> Aggregated -> Completed
```

Failure paths use `Failed`, `TimedOut` and `Cancelled`. `Failed` and `TimedOut` can return to `Assigned` while attempts remain.

## Run

```bash
cargo test --workspace
cargo run -p clor
```

The demo starts four simulated nodes. Tasks A, B, C and D have delays that make them finish in the order C, A, D, B. CLOR reports completion order `C -> A -> D -> B`, aggregation order `A -> B -> C -> D`, and final result `A|B|C|D`.

Structured logs go to stderr. Set `RUST_LOG=clor=debug` for more detail.

## Acceptance tests

`crates/clor/tests/acceptance.rs` covers:

- Four independent tasks finish C → A → D → B and always aggregate A → B → C → D (repeated runs).
- Dependent tasks wait for inputs; leaf outputs aggregate in plan order, not completion order.
- Dependency cycles are rejected.
- Failed tasks retry on another node; exhausted retries return a typed error.
- Node disconnect mid-execution is retried without losing work.
- Timeouts mark the attempt `TimedOut` and retry; repeated timeouts end in an error.
- Duplicate responses are ignored; conflicting duplicates are rejected and never replace accepted output.
- Unavailable nodes are skipped.
- Randomized delays, duplicates and a transient failure still produce plan-order output.
- Resource-aware scheduling respects GPU, GPU memory, RAM and priority, and balances load.
- Sharding bytes and tensors rebuilds the original payload; tensor sum and tensor concatenation follow plan order.
- Arbitrary output ingest order, stale attempts, missing outputs, cancellation and invalid transitions.
- Protobuf assignment, result and registration messages round-trip all fields.

## V0.1 boundaries

Implemented: workspace, async orchestration, core types, registration, partitioning with sharding, scheduling, concurrent simulated execution, lifecycle and retries, aggregation, simulator, automated tests.

Not implemented in V0.1:

- Real neural-network inference, model-weight loading, TFHE-rs, zero-knowledge proofs, DAO governance.
- Production network transport. The Protobuf contract and Tonic scaffolding compile and the messages round-trip, but the orchestrator uses the in-process transport. TLS, token verification and real gRPC clients/servers are later milestones.
- OS-level sandboxing for node execution. V0.1 isolation is logical: owned inputs, panic containment, deadline enforcement and cancellation on drop.
