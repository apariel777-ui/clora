# CLOR — Central Logical Orchestration Runtime (V0.2)

CLOR is the coordinator of the CLORA distributed AI system. It partitions a workload into tasks, records task dependencies as a DAG, places ready tasks on suitable nodes, collects results from nodes in any completion order, validates them, and rebuilds the final result in the original plan order.

**Principle:** CLOR owns orchestration and coordination. Nodes perform assigned computation.

## Workspace

| Crate | Role |
| --- | --- |
| `clor-core` | IDs, resources, node capabilities, task specs, task states, DAG, execution plan, values and tensor operations |
| `node-registry` | Node registration, unique `node-N` IDs, health/availability, heartbeat tracking, resource reservations and release |
| `partitioner` | Splits workload units into tasks (bytes/tensor sharding), assigns IDs and sequence positions, validates the DAG |
| `scheduler` | Priority-ordered node selection using capabilities, availability, resources and projected load |
| `task-manager` | Task lifecycle, attempts, failure, timeout, cancellation and retries |
| `aggregator` | Output collection by task ID and sequence, duplicate/stale/conflict handling, dependency validation, ordered concat, tensor concat, tensor sum |
| `transport` | `Transport` trait, message types, Protobuf contract, generated Tonic scaffolding, `NetworkTransport`, payload/resource `Limits`, and local TLS certificate generation |
| `node-agent` | Executes assignments in an isolated future with a panic boundary; `NodeRuntime` connects to CLOR over gRPC |
| `simulator` | In-process transport and simulated nodes with delays, faults, disconnects and duplicate deliveries |
| `clor` | Orchestration engine, coordinator gRPC service, CLI binaries and tests |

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

## V0.2 network layer

CLOR runs a Tonic gRPC server (`ClorControl`). Each node-agent process is a gRPC client:

1. `RegisterNode` — announces its name and CPU, RAM, GPU and other capabilities. CLOR validates them, assigns a node ID and returns the heartbeat interval.
2. `OpenChannel` — opens a long-lived bidirectional stream and sends a `ChannelHello`.
3. Heartbeats — the node periodically sends its available resources. CLOR records them and tracks the connection status. A silent channel is marked offline after the node timeout.
4. Task assignment — CLOR sends `TaskAssignmentMessage` over the channel.
5. Execution — the node runs the task in its own process with the existing `NodeAgent` isolation and returns a structured result: task ID, node ID, attempt, status and output. It sends `TaskStarted`, then a `TaskResultMessage` or `TaskFailedMessage`, then `TaskFinished`.
6. Coordinator — results flow into the existing `Transport` trait, task manager and aggregator, so plan-order aggregation and duplicate/stale-attempt rules are unchanged.

TLS and limits:

- Every connection uses mutual TLS (mTLS). The coordinator serves a certificate and key and verifies the node's client certificate against a CA (`--tls-ca`). Each node verifies the coordinator against the same CA and presents its own client certificate and key (`--tls-cert`, `--tls-key`). A node that does not trust the CA or has no valid client certificate cannot connect.
- `--write-tls DIR` generates a local CA (`ca.pem`, `ca.key`), server certificate (`server.crt`, `server.key`) and node certificate (`node.crt`, `node.key`). Add `--tls-san HOST_OR_IP` (repeatable, comma-separated) to include extra DNS names or IP addresses in the server certificate for remote nodes.
- Private keys (`ca.key`, `server.key`, `node.key`) are created with mode 0600 on Unix. `--write-tls` never overwrites existing files; use a fresh directory to generate new material. Keep `ca.key` protected: it can issue node certificates. Use `transport::tls::issue_node_tls` with the CA certificate and key to issue one certificate per node.
- The CA is valid for 10 years. Server and node certificates are valid for 1 year and start 5 minutes in the past to allow small clock skew. Regenerate the certificates before they expire.
- The local CA only signs leaf certificates (path length 0).
- Strict limits are checked on both sides. Defaults: 1 MiB maximum gRPC message, 256 KiB maximum task payload (inputs and operation, or one result), 64-character node names, 256-character other text fields, and at most 256 CPU cores, 16 GPUs, 1 TiB GPU memory, 1 TiB RAM, 100 TB storage and 1 Tbps network per node. Task timeouts must be between 1 ms and 1 hour.
- The coordinator validates registration capabilities, heartbeats (reported availability must fit the registered capabilities) and result sizes. The node runtime validates every assignment before execution. Over-limit registrations are rejected; over-limit assignments and results become failed attempts.

Connection loss and recovery:

- When a node channel closes or its heartbeats stop, CLOR marks the node offline first, then fails its waiting attempts. In-flight tasks become `Failed` and are retried on another node when attempts remain.
- Nodes reconnect automatically, register again and open a new channel.
- A task timeout drops the attempt stream and sends `CancelTask` to the node. Later results for that attempt cannot be accepted because the attempt is no longer active.
- Duplicate results are forwarded on the attempt stream and ignored by the aggregator. The task manager accepts an output only once per attempt; a stale attempt can never complete a task twice.
- A pre-shared token (`--token`) is checked on registration, heartbeats, results and the channel hello. Wrong-token nodes are rejected.

### Run the multi-process demo

First generate local TLS files (use a path outside the repository or an ignored folder):

```bash
cargo run -p clor --bin clor-coordinator -- --write-tls ./tls
```

For a coordinator that remote nodes reach, add their DNS names or IP addresses:

```bash
cargo run -p clor --bin clor-coordinator -- --write-tls ./tls --tls-san coordinator.example,10.0.0.5
```

Start the coordinator in one terminal:

```bash
cargo run -p clor --bin clor-coordinator -- --listen 127.0.0.1:50051 --token clor-local-token --tls-cert ./tls/server.crt --tls-key ./tls/server.key --tls-ca ./tls/ca.pem --wait-nodes 2
```

Start two node-agent processes in two more terminals:

```bash
cargo run -p clor --bin clor-node -- --connect https://127.0.0.1:50051 --tls-ca ./tls/ca.pem --tls-cert ./tls/node.crt --tls-key ./tls/node.key --token clor-local-token --name worker-a --delay A=200 --delay B=450 --delay C=50 --delay D=350
cargo run -p clor --bin clor-node -- --connect https://127.0.0.1:50051 --tls-ca ./tls/ca.pem --tls-cert ./tls/node.crt --tls-key ./tls/node.key --token clor-local-token --name worker-b --delay A=200 --delay B=450 --delay C=50 --delay D=350
```

The coordinator waits until both node processes connect, runs tasks A, B, C and D, and prints the completion order, aggregation order and final result. The tasks finish in the order `C -> A -> D -> B` and CLOR rebuilds `A -> B -> C -> D` (`A|B|C|D`).

Useful node flags: `--tls-ca FILE`, `--tls-cert FILE`, `--tls-key FILE`, `--default-delay-ms MS`, `--duplicate-results`, `--cpu N`, `--memory-mb N`, `--gpu N`, `--gpu-memory-mb N`, `--heartbeat-ms MS`. Coordinator flags: `--tls-cert FILE`, `--tls-key FILE`, `--tls-ca FILE`, `--write-tls DIR`, `--tls-san HOST_OR_IP`, `--timeout-ms MS`, `--heartbeat-ms MS`, `--node-timeout-ms MS`, `--wait-nodes N`, `--listen ADDR`.

### Simulated demo (V0.1)

```bash
cargo run -p clor
```

This runs four simulated nodes in one process with the in-process transport.

## Tests

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

`crates/clor/tests/acceptance.rs` (V0.1) covers:

- Four independent tasks finish C -> A -> D -> B and always aggregate A -> B -> C -> D.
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

`crates/clor/tests/network.rs` launches the coordinator and workers as separate processes over TLS and covers:

- A worker connects over TLS and completes the workload with the correct output.
- A worker with an untrusted CA cannot complete the TLS handshake and never registers.
- A worker with a client certificate from another CA fails mutual TLS and never registers.
- Registration, capability reporting, heartbeats, task assignment, gRPC result delivery and plan-order output with two independent workers.
- Worker process killed mid-task: the disconnect is detected, the node is marked offline, and its tasks are retried on the remaining worker.
- Task timeouts over gRPC: timed-out attempts are cancelled and retried on another worker, and late results are ignored.
- Duplicate results delivered twice over gRPC are counted once and never duplicate the aggregated output.
- A worker with a wrong token is rejected and never registers.
- A worker that exceeds resource limits is rejected and never registers.

`crates/transport/tests/limits.rs` covers registration, availability, assignment and result limits, oversized assignment rejection, local TLS material generation, node certificate issuance, private key permissions (0600), refusal to overwrite files, and empty PEM rejection.

## Boundaries

Implemented: real gRPC coordinator/worker communication, mutual TLS with CA verification and per-node certificate issuance from the saved CA key, pre-shared token authentication, payload and resource limits, multi-process execution, heartbeat-based connection tracking, reconnection, cancellation on timeout, disconnect recovery and safe retry, plus all V0.1 orchestration behaviour.

Not implemented yet:

- Real neural-network inference, model-weight loading, TFHE-rs, zero-knowledge proofs, DAO governance.
- Per-node credentials or certificate revocation beyond the pre-shared token and local CA.
- OS/container sandboxing for node execution. Node isolation is logical (owned inputs, panic boundary, separate process) and the coordinator enforces task deadlines, but a node process still has the permissions of its OS user.
- Cross-machine deployment with public certificates. The local CA and `--write-tls` flow are intended for trusted local clusters; use your own CA and keep the CA key and private keys protected before connecting remote hosts.


Experimental, not ready for use. CLOR V0.2 is under active development. Do not run it on machines or data you care about. Security features such as node authentication are not finished.
