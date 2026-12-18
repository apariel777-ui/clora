//! CLOR multi-process integration tests.
//!
//! Each test launches the `clor-coordinator` binary and one or more `clor-node`
//! binaries as separate OS processes. They communicate only through TLS-protected
//! gRPC connections over localhost TCP.

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const TOKEN: &str = "test-cluster-token";
static NEXT_TLS_DIR: AtomicU64 = AtomicU64::new(1);

/// Writes a fresh local CA and server certificate into a temporary directory.
/// The directory is removed when the test finishes.
struct TestTls {
    dir: PathBuf,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
    node_cert: PathBuf,
    node_key: PathBuf,
}

impl TestTls {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clor-tls-test-{}-{}",
            std::process::id(),
            NEXT_TLS_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        let paths = transport::tls::write_local_tls(&dir, &[]).expect("local TLS files are written");
        Self {
            dir,
            ca: paths.ca,
            cert: paths.cert,
            key: paths.key,
            node_cert: paths.node_cert,
            node_key: paths.node_key,
        }
    }

    fn ca(&self) -> &str {
        self.ca.to_str().expect("CA path is valid UTF-8")
    }

    fn cert(&self) -> &str {
        self.cert.to_str().expect("cert path is valid UTF-8")
    }

    fn key(&self) -> &str {
        self.key.to_str().expect("key path is valid UTF-8")
    }

    fn node_cert(&self) -> &str {
        self.node_cert.to_str().expect("node cert path is valid UTF-8")
    }

    fn node_key(&self) -> &str {
        self.node_key.to_str().expect("node key path is valid UTF-8")
    }
}

impl Drop for TestTls {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct Process {
    child: Child,
    lines: Arc<Mutex<Vec<String>>>,
    reader: Option<JoinHandle<()>>,
}

impl Process {
    fn spawn(mut command: Command) -> Self {
        command.stdout(Stdio::piped()).stderr(Stdio::null());
        let mut child = command.spawn().expect("process starts");
        let stdout = child.stdout.take().expect("stdout is piped");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                sink.lock().unwrap().push(line);
            }
        });
        Self {
            child,
            lines,
            reader: Some(reader),
        }
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }

    fn wait_for<F>(&self, predicate: F, timeout: Duration) -> Option<String>
    where
        F: Fn(&str) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(line) = self.lines().into_iter().find(|line| predicate(line)) {
                return Some(line);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn wait_exit(&mut self, timeout: Duration) -> std::process::ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait().expect("try_wait works") {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("process did not exit in time; output: {:#?}", self.lines());
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn kill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn spawn_coordinator(tls: &TestTls, wait_nodes: usize, extra: &[&str]) -> (Process, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clor-coordinator"));
    command.args([
        "--listen",
        "127.0.0.1:0",
        "--token",
        TOKEN,
        "--tls-cert",
        tls.cert(),
        "--tls-key",
        tls.key(),
        "--tls-ca",
        tls.ca(),
        "--wait-nodes",
        &wait_nodes.to_string(),
        "--wait-timeout-ms",
        "15000",
        "--heartbeat-ms",
        "150",
        "--node-timeout-ms",
        "2000",
    ]);
    command.args(extra);
    let coordinator = Process::spawn(command);
    let listening = coordinator
        .wait_for(
            |line| line.starts_with("LISTENING "),
            Duration::from_secs(10),
        )
        .unwrap_or_else(|| {
            panic!(
                "coordinator did not start listening; output: {:#?}",
                coordinator.lines()
            )
        });
    let address = listening.trim_start_matches("LISTENING ").trim();
    (coordinator, format!("https://{address}"))
}

fn spawn_node(tls: &TestTls, url: &str, name: &str, extra: &[&str]) -> Process {
    spawn_node_with_tls(url, tls.ca(), tls.node_cert(), tls.node_key(), name, extra)
}

fn spawn_node_with_tls(
    url: &str,
    ca: &str,
    cert: &str,
    key: &str,
    name: &str,
    extra: &[&str],
) -> Process {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clor-node"));
    command.args([
        "--connect",
        url,
        "--token",
        TOKEN,
        "--tls-ca",
        ca,
        "--tls-cert",
        cert,
        "--tls-key",
        key,
        "--name",
        name,
        "--heartbeat-ms",
        "150",
        "--cpu",
        "4",
        "--memory-mb",
        "8192",
    ]);
    command.args(extra);
    Process::spawn(command)
}

fn stat(lines: &[String], key: &str) -> u32 {
    let prefix = format!("{key}=");
    lines
        .iter()
        .find(|line| line.starts_with("STATS "))
        .and_then(|line| {
            line.split_whitespace()
                .find_map(|token| token.strip_prefix(&prefix))
        })
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("missing stat {key} in output: {lines:#?}"))
}

fn expect_pass(coordinator: &mut Process) {
    let result = coordinator
        .wait_for(|line| line.starts_with("RESULT "), Duration::from_secs(25))
        .unwrap_or_else(|| {
            panic!(
                "coordinator did not report a result; output: {:#?}",
                coordinator.lines()
            )
        });
    assert_eq!(
        result,
        "RESULT PASS",
        "coordinator reported failure; output: {:#?}",
        coordinator.lines()
    );
    let status = coordinator.wait_exit(Duration::from_secs(5));
    assert!(status.success(), "coordinator exit status: {status}");
}

#[test]
fn worker_connects_over_tls_and_completes_workload() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 1, &[]);
    assert!(
        url.starts_with("https://"),
        "coordinator must expose a TLS endpoint: {url}"
    );
    let _worker = spawn_node(&tls, &url, "tls-worker", &["--default-delay-ms", "20"]);

    expect_pass(&mut coordinator);
    let lines = coordinator.lines();
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("NODE_REGISTERED ") && line.contains("tls-worker")),
        "TLS worker must register: {lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("NODE_CONNECTED ") && line.contains("tls-worker")),
        "TLS worker must open its channel: {lines:#?}"
    );
    assert!(lines.iter().any(|line| line == "VALUE A|B|C|D"));
    assert!(lines
        .iter()
        .any(|line| line == "AGGREGATION A -> B -> C -> D"));
}

#[test]
fn worker_with_untrusted_ca_cannot_connect_over_tls() {
    let tls = TestTls::new();
    let other_tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 1, &[]);
    let _intruder = spawn_node_with_tls(
        &url,
        other_tls.ca(),
        other_tls.node_cert(),
        other_tls.node_key(),
        "untrusted",
        &[],
    );

    std::thread::sleep(Duration::from_millis(900));
    let lines = coordinator.lines();
    assert!(
        !lines
            .iter()
            .any(|line| line.starts_with("NODE_REGISTERED ")),
        "a worker that does not trust the coordinator certificate must not register: {lines:#?}"
    );
    assert!(!lines.iter().any(|line| line.starts_with("NODE_CONNECTED ")));
    coordinator.kill();
}

#[test]
fn worker_with_untrusted_client_certificate_cannot_connect() {
    let tls = TestTls::new();
    let other_tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 1, &[]);
    // The worker trusts the coordinator CA, but its client certificate is signed
    // by a different CA, so mutual TLS must reject it.
    let _intruder = spawn_node_with_tls(
        &url,
        tls.ca(),
        other_tls.node_cert(),
        other_tls.node_key(),
        "untrusted-client",
        &[],
    );

    std::thread::sleep(Duration::from_millis(900));
    let lines = coordinator.lines();
    assert!(
        !lines
            .iter()
            .any(|line| line.starts_with("NODE_REGISTERED ")),
        "a worker with an untrusted client certificate must not register: {lines:#?}"
    );
    assert!(!lines.iter().any(|line| line.starts_with("NODE_CONNECTED ")));
    coordinator.kill();
}

#[test]
fn coordinator_and_two_worker_processes_complete_workload_over_grpc() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 2, &[]);
    let delays = [
        "--delay", "A=200", "--delay", "B=450", "--delay", "C=50", "--delay", "D=350",
    ];
    let _worker_a = spawn_node(&tls, &url, "worker-a", &delays);
    let _worker_b = spawn_node(&tls, &url, "worker-b", &delays);

    expect_pass(&mut coordinator);
    let lines = coordinator.lines();

    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("NODE_REGISTERED "))
            .count(),
        2,
        "both worker processes must register: {lines:#?}"
    );
    assert!(lines
        .iter()
        .any(|line| line.starts_with("NODE_REGISTERED ") && line.contains("worker-a")));
    assert!(lines
        .iter()
        .any(|line| line.starts_with("NODE_REGISTERED ") && line.contains("worker-b")));
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("NODE_CONNECTED "))
            .count(),
        2,
        "both workers must open a channel: {lines:#?}"
    );
    assert!(
        lines
            .iter()
            .filter(|line| line.starts_with("NODE_HEARTBEAT "))
            .count()
            >= 2,
        "both workers must send heartbeats: {lines:#?}"
    );
    assert!(lines
        .iter()
        .any(|line| line.contains("cpu=4") && line.contains("memory_mb=8192")));
    assert!(
        !lines.iter().any(|line| line.starts_with("NODE_OFFLINE ")),
        "healthy workers must not go offline: {lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line == "COMPLETION C -> A -> D -> B"),
        "tasks must finish out of plan order: {lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line == "AGGREGATION A -> B -> C -> D"),
        "aggregation must follow plan order: {lines:#?}"
    );
    assert!(lines.iter().any(|line| line == "VALUE A|B|C|D"));
    assert_eq!(stat(&lines, "attempts"), 4);
    assert_eq!(stat(&lines, "retries"), 0);
    assert_eq!(stat(&lines, "failures"), 0);
    assert_eq!(stat(&lines, "timeouts"), 0);
    assert_eq!(stat(&lines, "duplicates_ignored"), 0);
}

#[test]
fn worker_disconnect_mid_task_is_detected_and_retried() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 2, &[]);
    // worker-a is slow, so its tasks are still running when it is killed.
    let mut slow = spawn_node(&tls, &url, "worker-a", &["--default-delay-ms", "1500"]);
    let _fast = spawn_node(&tls, &url, "worker-b", &["--default-delay-ms", "20"]);

    coordinator
        .wait_for(|line| line == "WORKLOAD_STARTED", Duration::from_secs(15))
        .unwrap_or_else(|| {
            panic!(
                "coordinator did not start the workload; output: {:#?}",
                coordinator.lines()
            )
        });
    std::thread::sleep(Duration::from_millis(400));
    slow.kill();

    expect_pass(&mut coordinator);
    let lines = coordinator.lines();
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("NODE_OFFLINE ") && line.contains("worker-a")),
        "coordinator must detect the lost worker: {lines:#?}"
    );
    assert!(lines.iter().any(|line| line == "VALUE A|B|C|D"));
    assert!(
        stat(&lines, "retries") >= 1,
        "disconnected tasks must be retried: {lines:#?}"
    );
    assert!(
        stat(&lines, "failures") >= 1,
        "lost attempts must be recorded as failed: {lines:#?}"
    );
    assert_eq!(stat(&lines, "timeouts"), 0);
}

#[test]
fn timed_out_tasks_are_retried_on_another_worker_process() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 2, &["--timeout-ms", "250"]);
    let _slow = spawn_node(&tls, &url, "worker-a", &["--default-delay-ms", "800"]);
    let _fast = spawn_node(&tls, &url, "worker-b", &["--default-delay-ms", "20"]);

    expect_pass(&mut coordinator);
    let lines = coordinator.lines();
    assert!(lines.iter().any(|line| line == "VALUE A|B|C|D"));
    assert_eq!(
        stat(&lines, "timeouts"),
        2,
        "the two tasks on the slow worker must time out: {lines:#?}"
    );
    assert_eq!(stat(&lines, "retries"), 2);
    assert_eq!(stat(&lines, "failures"), 0);
}

#[test]
fn duplicate_results_over_grpc_are_ignored_and_cannot_duplicate_output() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 2, &[]);
    let _worker_a = spawn_node(
        &tls,
        &url,
        "worker-a",
        &["--default-delay-ms", "20", "--duplicate-results"],
    );
    let _worker_b = spawn_node(
        &tls,
        &url,
        "worker-b",
        &["--default-delay-ms", "20", "--duplicate-results"],
    );

    expect_pass(&mut coordinator);
    let lines = coordinator.lines();
    assert!(lines.iter().any(|line| line == "VALUE A|B|C|D"));
    assert_eq!(
        stat(&lines, "duplicates_ignored"),
        4,
        "every result arrived twice and was counted once: {lines:#?}"
    );
    assert_eq!(stat(&lines, "attempts"), 4);
    assert_eq!(stat(&lines, "retries"), 0);
}

#[test]
fn worker_with_wrong_token_is_rejected() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 1, &[]);
    let mut command = Command::new(env!("CARGO_BIN_EXE_clor-node"));
    command.args([
        "--connect",
        &url,
        "--token",
        "wrong-token",
        "--tls-ca",
        tls.ca(),
        "--tls-cert",
        tls.node_cert(),
        "--tls-key",
        tls.node_key(),
        "--name",
        "intruder",
        "--heartbeat-ms",
        "150",
    ]);
    let mut intruder = Process::spawn(command);
    let status = intruder.wait_exit(Duration::from_secs(10));
    assert!(
        !status.success(),
        "a worker with a wrong token must exit with an error"
    );
    std::thread::sleep(Duration::from_millis(300));
    let lines = coordinator.lines();
    assert!(
        !lines
            .iter()
            .any(|line| line.starts_with("NODE_REGISTERED ")),
        "unauthenticated node must not register: {lines:#?}"
    );
    assert!(!lines.iter().any(|line| line.starts_with("NODE_CONNECTED ")));
    coordinator.kill();
}

#[test]
fn worker_exceeding_resource_limits_is_rejected() {
    let tls = TestTls::new();
    let (mut coordinator, url) = spawn_coordinator(&tls, 1, &[]);
    // The coordinator accepts at most 256 CPU cores per node.
    let mut oversized = spawn_node(&tls, &url, "oversized", &["--cpu", "257"]);
    let status = oversized.wait_exit(Duration::from_secs(10));
    assert!(
        !status.success(),
        "a worker that exceeds resource limits must be rejected"
    );
    std::thread::sleep(Duration::from_millis(300));
    let lines = coordinator.lines();
    assert!(
        !lines
            .iter()
            .any(|line| line.starts_with("NODE_REGISTERED ")),
        "oversized node must not register: {lines:#?}"
    );
    coordinator.kill();
}
