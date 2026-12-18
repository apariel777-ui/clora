//! Local TLS material: a private CA, a server certificate and node client
//! certificates signed by that CA. Used by the coordinator server, the node clients
//! and the integration tests. Clients must present a certificate signed by the CA,
//! so connections use mutual TLS (mTLS).

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use std::path::{Path, PathBuf};
use thiserror::Error;
use time::{Duration, OffsetDateTime};

/// Validity of the local CA certificate.
pub const CA_VALIDITY_DAYS: i64 = 3_650;
/// Validity of the server and node certificates.
pub const LEAF_VALIDITY_DAYS: i64 = 365;

#[derive(Debug, Error)]
pub enum TlsError {
    #[error("certificate error: {0}")]
    Certificate(#[from] rcgen::Error),
    #[error("cannot create {}: {source}", .path.display())]
    CreateDir {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("write {}: {source}", .path.display())]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("read {}: {source}", .path.display())]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{} is empty", .0.display())]
    Empty(PathBuf),
    #[error("{} is {} bytes, limit is {limit} bytes", .path.display(), .size)]
    TooLarge {
        path: PathBuf,
        size: usize,
        limit: usize,
    },
    #[error("{} already exists; refusing to overwrite", .0.display())]
    AlreadyExists(PathBuf),
}

#[derive(Debug, Clone)]
pub struct TlsBundle {
    pub ca_pem: String,
    pub ca_key_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
    pub node_cert_pem: String,
    pub node_key_pem: String,
}

#[derive(Debug, Clone)]
pub struct TlsPaths {
    pub ca: PathBuf,
    pub ca_key: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
    pub node_cert: PathBuf,
    pub node_key: PathBuf,
}

#[derive(Debug, Clone)]
pub struct NodeTlsBundle {
    pub cert_pem: String,
    pub key_pem: String,
}

fn validity(days: i64) -> (OffsetDateTime, OffsetDateTime) {
    let now = OffsetDateTime::now_utc();
    // Allow a small clock skew on the start date.
    (now - Duration::minutes(5), now + Duration::days(days))
}

/// Generate a fresh CA, a server certificate and one node client certificate.
/// The server certificate is valid for `localhost`, `127.0.0.1` and `extra_sans`.
/// `extra_sans` can contain DNS names and IP addresses.
pub fn generate_local_tls(extra_sans: &[&str]) -> Result<TlsBundle, TlsError> {
    let mut subject_alt_names = vec!["localhost".to_owned(), "127.0.0.1".to_owned()];
    subject_alt_names.extend(extra_sans.iter().map(|name| (*name).to_owned()));

    let (ca_not_before, ca_not_after) = validity(CA_VALIDITY_DAYS);
    let mut ca_params = CertificateParams::new(Vec::<String>::new())?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca_params.not_before = ca_not_before;
    ca_params.not_after = ca_not_after;
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "CLOR Local CA");
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca_key = KeyPair::generate()?;
    let ca_cert = ca_params.self_signed(&ca_key)?;

    let (leaf_not_before, leaf_not_after) = validity(LEAF_VALIDITY_DAYS);

    let mut server_params = CertificateParams::new(subject_alt_names)?;
    server_params.not_before = leaf_not_before;
    server_params.not_after = leaf_not_after;
    server_params
        .distinguished_name
        .push(DnType::CommonName, "clor-coordinator");
    server_params.is_ca = IsCa::NoCa;
    server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_key = KeyPair::generate()?;
    let server_cert = server_params.signed_by(&server_key, &ca_cert, &ca_key)?;

    let mut node_params = CertificateParams::new(Vec::<String>::new())?;
    node_params.not_before = leaf_not_before;
    node_params.not_after = leaf_not_after;
    node_params
        .distinguished_name
        .push(DnType::CommonName, "clor-node");
    node_params.is_ca = IsCa::NoCa;
    node_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    node_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let node_key = KeyPair::generate()?;
    let node_cert = node_params.signed_by(&node_key, &ca_cert, &ca_key)?;

    Ok(TlsBundle {
        ca_pem: ca_cert.pem(),
        ca_key_pem: ca_key.serialize_pem(),
        cert_pem: server_cert.pem(),
        key_pem: server_key.serialize_pem(),
        node_cert_pem: node_cert.pem(),
        node_key_pem: node_key.serialize_pem(),
    })
}

/// Issue an additional node client certificate from a saved CA certificate and CA key.
/// Use this to give each node its own certificate.
pub fn issue_node_tls(
    ca_cert_pem: &str,
    ca_key_pem: &str,
    common_name: &str,
) -> Result<NodeTlsBundle, TlsError> {
    let ca_params = CertificateParams::from_ca_cert_pem(ca_cert_pem)?;
    let ca_key = KeyPair::from_pem(ca_key_pem)?;
    let ca_cert = ca_params.self_signed(&ca_key)?;

    let (not_before, not_after) = validity(LEAF_VALIDITY_DAYS);
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.not_before = not_before;
    params.not_after = not_after;
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let key = KeyPair::generate()?;
    let cert = params.signed_by(&key, &ca_cert, &ca_key)?;
    Ok(NodeTlsBundle {
        cert_pem: cert.pem(),
        key_pem: key.serialize_pem(),
    })
}

fn write_file(path: &Path, data: &str, private: bool) -> Result<(), TlsError> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if private {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    let mut file = options.open(path).map_err(|source| {
        if source.kind() == std::io::ErrorKind::AlreadyExists {
            TlsError::AlreadyExists(path.to_path_buf())
        } else {
            TlsError::Write {
                path: path.to_path_buf(),
                source,
            }
        }
    })?;
    file.write_all(data.as_bytes()).map_err(|source| TlsError::Write {
        path: path.to_path_buf(),
        source,
    })
}

/// Write a fresh local CA, server certificate and node certificate into `dir` as
/// `ca.pem`, `ca.key`, `server.crt`, `server.key`, `node.crt` and `node.key`.
/// Private keys are created with mode 0600 on Unix. Existing files are never
/// overwritten.
pub fn write_local_tls(dir: &Path, extra_sans: &[&str]) -> Result<TlsPaths, TlsError> {
    std::fs::create_dir_all(dir).map_err(|source| TlsError::CreateDir {
        path: dir.to_path_buf(),
        source,
    })?;
    let bundle = generate_local_tls(extra_sans)?;
    let paths = TlsPaths {
        ca: dir.join("ca.pem"),
        ca_key: dir.join("ca.key"),
        cert: dir.join("server.crt"),
        key: dir.join("server.key"),
        node_cert: dir.join("node.crt"),
        node_key: dir.join("node.key"),
    };
    write_file(&paths.ca, &bundle.ca_pem, false)?;
    write_file(&paths.ca_key, &bundle.ca_key_pem, true)?;
    write_file(&paths.cert, &bundle.cert_pem, false)?;
    write_file(&paths.key, &bundle.key_pem, true)?;
    write_file(&paths.node_cert, &bundle.node_cert_pem, false)?;
    write_file(&paths.node_key, &bundle.node_key_pem, true)?;
    Ok(paths)
}

/// Read a PEM file, rejecting empty or oversized files.
pub fn read_pem_file(path: &Path, max_bytes: usize) -> Result<String, TlsError> {
    let metadata = std::fs::metadata(path).map_err(|source| TlsError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let size = metadata.len() as usize;
    if size > max_bytes {
        return Err(TlsError::TooLarge {
            path: path.to_path_buf(),
            size,
            limit: max_bytes,
        });
    }
    if size == 0 {
        return Err(TlsError::Empty(path.to_path_buf()));
    }
    let content = std::fs::read_to_string(path).map_err(|source| TlsError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    if content.trim().is_empty() {
        return Err(TlsError::Empty(path.to_path_buf()));
    }
    Ok(content)
}
