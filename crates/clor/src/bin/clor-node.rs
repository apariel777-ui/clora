//! Starts one node-agent process that connects to a CLOR coordinator over gRPC.

use clor_core::{HardwareCapabilities, Resources};
use node_agent::{NodeConfig, NodePolicy, NodeRuntime};
use std::path::Path;
use std::time::Duration;
use tracing_subscriber::EnvFilter;
use transport::tls::read_pem_file;

const MAX_PEM_BYTES: usize = 65_536;

struct Options {
    connect: String,
    token: String,
    tls_ca: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    name: String,
    cpu: u32,
    gpu: u32,
    gpu_memory_mb: u64,
    memory_mb: u64,
    storage_mb: u64,
    network_mbps: u64,
    cpu_model: String,
    heartbeat_ms: u64,
    default_delay_ms: Option<u64>,
    label_delays: Vec<(String, u64)>,
    duplicate_results: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            connect: "https://127.0.0.1:50051".to_owned(),
            token: "clor-local-token".to_owned(),
            tls_ca: None,
            tls_cert: None,
            tls_key: None,
            name: "worker".to_owned(),
            cpu: 4,
            gpu: 0,
            gpu_memory_mb: 0,
            memory_mb: 8_192,
            storage_mb: 50_000,
            network_mbps: 1_000,
            cpu_model: "clor-node-cpu".to_owned(),
            heartbeat_ms: 500,
            default_delay_ms: None,
            label_delays: Vec::new(),
            duplicate_results: false,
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
        let parse_u64 = |name: &str, raw: String| -> Result<u64, String> {
            raw.parse()
                .map_err(|_| format!("invalid value for {name}: {raw}"))
        };
        match arg.as_str() {
            "--connect" => options.connect = value("--connect")?,
            "--token" => options.token = value("--token")?,
            "--tls-ca" => options.tls_ca = Some(value("--tls-ca")?),
            "--tls-cert" => options.tls_cert = Some(value("--tls-cert")?),
            "--tls-key" => options.tls_key = Some(value("--tls-key")?),
            "--name" => options.name = value("--name")?,
            "--cpu" => options.cpu = parse_u64("--cpu", value("--cpu")?)? as u32,
            "--gpu" => options.gpu = parse_u64("--gpu", value("--gpu")?)? as u32,
            "--gpu-memory-mb" => {
                options.gpu_memory_mb = parse_u64("--gpu-memory-mb", value("--gpu-memory-mb")?)?
            }
            "--memory-mb" => options.memory_mb = parse_u64("--memory-mb", value("--memory-mb")?)?,
            "--storage-mb" => {
                options.storage_mb = parse_u64("--storage-mb", value("--storage-mb")?)?
            }
            "--network-mbps" => {
                options.network_mbps = parse_u64("--network-mbps", value("--network-mbps")?)?
            }
            "--cpu-model" => options.cpu_model = value("--cpu-model")?,
            "--heartbeat-ms" => {
                options.heartbeat_ms = parse_u64("--heartbeat-ms", value("--heartbeat-ms")?)?
            }
            "--default-delay-ms" => {
                options.default_delay_ms = Some(parse_u64(
                    "--default-delay-ms",
                    value("--default-delay-ms")?,
                )?)
            }
            "--delay" => {
                let raw = value("--delay")?;
                let (label, delay) = raw
                    .split_once('=')
                    .ok_or_else(|| format!("--delay expects LABEL=MS, got {raw}"))?;
                let delay = parse_u64("--delay", delay.to_owned())?;
                options.label_delays.push((label.to_owned(), delay));
            }
            "--duplicate-results" => options.duplicate_results = true,
            "--help" | "-h" => {
                println!(
                                         "clor-node --connect URL --tls-ca FILE --tls-cert FILE --tls-key FILE\n\
                     [--token TOKEN] [--name NAME]\n\
                     [--cpu N] [--memory-mb N] [--gpu N] [--gpu-memory-mb N]\n\
                     [--storage-mb N] [--network-mbps N] [--heartbeat-ms MS]\n\
                     [--default-delay-ms MS] [--delay LABEL=MS]... [--duplicate-results]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    if options.name.trim().is_empty() {
        return Err("--name must not be empty".to_owned());
    }
    if options.token.is_empty() {
        return Err("--token must not be empty".to_owned());
    }
    if options.tls_ca.is_none() {
        return Err("--tls-ca FILE is required to verify the coordinator".to_owned());
    }
    if options.tls_cert.is_none() || options.tls_key.is_none() {
        return Err("--tls-cert FILE and --tls-key FILE are required for mutual TLS".to_owned());
    }
    Ok(options)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("node_agent=info,transport=warn")),
        )
        .with_writer(std::io::stderr)
        .try_init();

    let options = match parse_args() {
        Ok(options) => options,
        Err(err) => {
            eprintln!("clor-node: {err}");
            return std::process::ExitCode::from(2);
        }
    };

    let resources = Resources::new(
        options.cpu,
        options.gpu,
        options.gpu_memory_mb,
        options.memory_mb,
        options.storage_mb,
        options.network_mbps,
    );
    let capabilities = HardwareCapabilities::new(resources, options.cpu_model.clone());

    let mut policy = NodePolicy::deterministic();
    if let Some(delay) = options.default_delay_ms {
        policy = policy.with_fixed_delay(delay);
    }
    for (label, delay) in &options.label_delays {
        policy = policy.with_label_delay(label.clone(), *delay);
    }
    if options.duplicate_results {
        policy = policy.with_duplicate_results();
    }

    let ca_pem = match read_pem_file(
        Path::new(options.tls_ca.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            eprintln!("clor-node '{}': {err}", options.name);
            return std::process::ExitCode::from(1);
        }
    };
    let cert_pem = match read_pem_file(
        Path::new(options.tls_cert.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            eprintln!("clor-node '{}': {err}", options.name);
            return std::process::ExitCode::from(1);
        }
    };
    let key_pem = match read_pem_file(
        Path::new(options.tls_key.as_deref().unwrap_or_default()),
        MAX_PEM_BYTES,
    ) {
        Ok(pem) => pem,
        Err(err) => {
            eprintln!("clor-node '{}': {err}", options.name);
            return std::process::ExitCode::from(1);
        }
    };
    let config = NodeConfig::new(
        options.connect.clone(),
        options.token.clone(),
        options.name.clone(),
        capabilities,
    )
    .with_policy(policy)
    .with_tls_ca_pem(ca_pem)
    .with_tls_client_identity(cert_pem, key_pem)
    .with_heartbeat_interval(Duration::from_millis(options.heartbeat_ms));

    println!(
        "clor-node '{}' connecting to {}",
        options.name, options.connect
    );
    match NodeRuntime::new(config).run_forever().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("clor-node '{}': {err}", options.name);
            std::process::ExitCode::from(1)
        }
    }
}
