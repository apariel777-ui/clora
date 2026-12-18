//! Starts the TLS-enabled CLOR gRPC coordinator, waits for node-agent processes to
//! connect, then runs a four-task demo workload and prints the result.

use clor::{emit, Clor, Coordinator, CoordinatorConfig};
use clor_core::{AggregationOp, DataValue, Resources, WorkUnit, Workload};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;
use tokio_stream::wrappers::TcpListenerStream;
use tracing_subscriber::EnvFilter;
use transport::tls::{read_pem_file, write_local_tls};

const MAX_PEM_BYTES: usize = 65_536;

struct Options {
    listen: String,
    token: String,
    wait_nodes: usize,
    heartbeat_ms: u64,
    node_timeout_ms: u64,
    timeout_ms: u64,
    wait_timeout_ms: u64,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_ca: Option<String>,
    tls_san: Vec<String>,
    write_tls: Option<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:50051".to_owned(),
            token: "clor-local-token".to_owned(),
            wait_nodes: 2,
            heartbeat_ms: 500,
            node_timeout_ms: 3_000,
            timeout_ms: 10_000,
            wait_timeout_ms: 30_000,
            tls_cert: None,
            tls_key: None,
            tls_ca: None,
            tls_san: Vec::new(),
            write_tls: None,
        }
    }
}

fn parse_args() -> Result<Options, String> {
    let mut options = Options::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| -> Result<String, String> {
            args.next()
                .ok_or_else(|| format!("missing value for {name}"))
        };
        match arg.as_str() {
            "--listen" => options.listen = value("--listen")?,
            "--token" => options.token = value("--token")?,
            "--wait-nodes" => {
                options.wait_nodes = value("--wait-nodes")?
                    .parse()
                    .map_err(|_| "invalid --wait-nodes".to_owned())?
            }
            "--heartbeat-ms" => {
                options.heartbeat_ms = value("--heartbeat-ms")?
                    .parse()
                    .map_err(|_| "invalid --heartbeat-ms".to_owned())?
            }
            "--node-timeout-ms" => {
                options.node_timeout_ms = value("--node-timeout-ms")?
                    .parse()
                    .map_err(|_| "invalid --node-timeout-ms".to_owned())?
            }
            "--timeout-ms" => {
                options.timeout_ms = value("--timeout-ms")?
                    .parse()
                    .map_err(|_| "invalid --timeout-ms".to_owned())?
            }
            "--wait-timeout-ms" => {
                options.wait_timeout_ms = value("--wait-timeout-ms")?
                    .parse()
                    .map_err(|_| "invalid --wait-timeout-ms".to_owned())?
            }
            "--tls-cert" => options.tls_cert = Some(value("--tls-cert")?),
            "--tls-key" => options.tls_key = Some(value("--tls-key")?),
            "--tls-ca" => options.tls_ca = Some(value("--tls-ca")?),
            "--tls-san" => {
                let raw = value("--tls-san")?;
                for san in raw.split(',') {
                    let san = san.trim();
                    if san.is_empty() {
                        return Err("--tls-san contains an empty name".to_owned());
                    }
                    options.tls_san.push(san.to_owned());
                }
            }
            "--write-tls" => options.write_tls = Some(value("--write-tls")?),
            "--help" | "-h" => {
                println!(
                                         "clor-coordinator --tls-cert FILE --tls-key FILE --tls-ca FILE [--listen ADDR]\n\
                     [--token TOKEN] [--wait-nodes N] [--heartbeat-ms MS]\n\
                     [--node-timeout-ms MS] [--timeout-ms MS] [--wait-timeout-ms MS]\n\
                     clor-coordinator --write-tls DIR [--tls-san HOST_OR_IP]...\n\
                     (generate a local CA, server cert and key, and node cert and key)"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if options.write_tls.is_some() {
        return Ok(options);
    }
    if options.wait_nodes == 0 {
        return Err("--wait-nodes must be at least 1".to_owned());
    }
    if options.token.is_empty() {
        return Err("--token must not be empty".to_owned());
    }
    if options.tls_cert.is_none() || options.tls_key.is_none() || options.tls_ca.is_none() {
        return Err(
            "--tls-cert, --tls-key and --tls-ca are required; generate them with --write-tls DIR"
                .to_owned(),
        );
    }
    Ok(options)
}

fn demo_workload(timeout_ms: u64) -> Workload {
    let units = ["A", "B", "C", "D"]
        .into_iter()
        .map(|label| {
            WorkUnit::produce(label, DataValue::bytes(label.as_bytes().to_vec()))
                .with_requirements(Resources::cpu(1))
                .with_timeout_ms(timeout_ms)
                .with_max_retries(3)
        })
        .collect();
    Workload::new(
        "network-demo",
        "four independent tasks over gRPC",
        units,
        AggregationOp::ordered_concat_with_separator(b"|".to_vec()),
    )
}

#[tokio::main]
async fn main() -> ExitCode {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("clor=info,transport=info")),
        )
        .with_writer(std::io::stderr)
        .try_init();

    let options = match parse_args() {
        Ok(options) => options,
        Err(err) => {
            eprintln!("clor-coordinator: {err}");
            return ExitCode::from(2);
        }
    };

    if let Some(dir) = &options.write_tls {
        let sans: Vec<&str> = options.tls_san.iter().map(String::as_str).collect();
        match write_local_tls(Path::new(dir), &sans) {
            Ok(paths) => {
                emit(format!("TLS_CA {}", paths.ca.display()));
                emit(format!("TLS_CA_KEY {}", paths.ca_key.display()));
                emit(format!("TLS_CERT {}", paths.cert.display()));
                emit(format!("TLS_KEY {}", paths.key.display()));
                emit(format!("TLS_NODE_CERT {}", paths.node_cert.display()));
                emit(format!("TLS_NODE_KEY {}", paths.node_key.display()));
                return ExitCode::SUCCESS;
            }
            Err(err) => {
                eprintln!("clor-coordinator: {err}");
                return ExitCode::from(1);
            }
        }
    }

    let ca_pem = match read_pem_file(
        Path::new(options.tls_ca.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            emit(format!("RESULT FAIL {err}"));
            return ExitCode::from(1);
        }
    };
    let cert_pem = match read_pem_file(
        Path::new(options.tls_cert.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            emit(format!("RESULT FAIL {err}"));
            return ExitCode::from(1);
        }
    };
    let key_pem = match read_pem_file(
        Path::new(options.tls_key.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            emit(format!("RESULT FAIL {err}"));
            return ExitCode::from(1);
        }
    };

    let mut config = CoordinatorConfig::new(options.token.clone());
    config.heartbeat_interval = Duration::from_millis(options.heartbeat_ms);
    config.node_timeout = Duration::from_millis(options.node_timeout_ms);
    let coordinator = Coordinator::new(config);

    let listener = match tokio::net::TcpListener::bind(&options.listen).await {
        Ok(listener) => listener,
        Err(err) => {
            emit(format!("RESULT FAIL bind {}: {err}", options.listen));
            return ExitCode::from(1);
        }
    };
    let address = match listener.local_addr() {
        Ok(address) => address,
        Err(err) => {
            emit(format!("RESULT FAIL listener address: {err}"));
            return ExitCode::from(1);
        }
    };

    let identity = tonic::transport::Identity::from_pem(cert_pem, key_pem);
    let client_ca = tonic::transport::Certificate::from_pem(ca_pem);
    let tls = tonic::transport::ServerTlsConfig::new()
        .identity(identity)
        .client_ca_root(client_ca);
    let mut builder = match tonic::transport::Server::builder().tls_config(tls) {
        Ok(builder) => builder,
        Err(err) => {
            emit(format!("RESULT FAIL TLS configuration: {err}"));
            return ExitCode::from(1);
        }
    };
    emit(format!("LISTENING {address}"));

    let server = coordinator.service();
    tokio::spawn(async move {
        let incoming = TcpListenerStream::new(listener);
        if let Err(err) = builder
            .add_service(server)
            .serve_with_incoming(incoming)
            .await
        {
            eprintln!("coordinator server stopped: {err}");
        }
    });
    coordinator.spawn_heartbeat_monitor();

    if let Err(err) = coordinator
        .wait_for_nodes(
            options.wait_nodes,
            Duration::from_millis(options.wait_timeout_ms),
        )
        .await
    {
        emit(format!("RESULT FAIL {err}"));
        return ExitCode::from(1);
    }

    emit("WORKLOAD_STARTED");
    let clor = Clor::new(coordinator.registry(), coordinator.transport());
    match clor.execute(demo_workload(options.timeout_ms)).await {
        Ok(report) => {
            let completion = report.labels_in_completion_order().join(" -> ");
            let aggregation = report.labels_in_aggregation_order().join(" -> ");
            let value = match report.value() {
                DataValue::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                DataValue::Tensor(tensor) => {
                    format!("tensor {:?} {:?}", tensor.shape, tensor.data)
                }
            };
            emit(format!("COMPLETION {completion}"));
            emit(format!("AGGREGATION {aggregation}"));
            emit(format!("VALUE {value}"));
            emit(format!(
                "STATS attempts={} retries={} failures={} timeouts={} duplicates_ignored={}",
                report.stats.attempts,
                report.stats.retries,
                report.stats.failed_attempts,
                report.stats.timeouts,
                report.stats.duplicates_ignored
            ));
            if aggregation == "A -> B -> C -> D" && value == "A|B|C|D" {
                emit("RESULT PASS");
                ExitCode::SUCCESS
            } else {
                emit("RESULT FAIL unexpected output");
                ExitCode::from(1)
            }
        }
        Err(err) => {
            emit(format!("RESULT FAIL {err}"));
            ExitCode::from(1)
        }
    }
}
