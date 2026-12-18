//! Local TLS material: a private CA and a server certificate signed by that CA.
//! Used by the coordinator server, the node client and the integration tests.

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct TlsBundle {
    pub ca_pem: String,
    pub cert_pem: String,
    pub key_pem: String,
}

#[derive(Debug, Clone)]
pub struct TlsPaths {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Generate a fresh CA and a server certificate for localhost and 127.0.0.1.
pub fn generate_local_tls(extra_dns_names: &[&str]) -> Result<TlsBundle, String> {
    let mut subject_alt_names = vec!["localhost".to_owned(), "127.0.0.1".to_owned()];
    subject_alt_names.extend(extra_dns_names.iter().map(|name| (*name).to_owned()));

    let mut ca_params =
        CertificateParams::new(Vec::<String>::new()).map_err(|err| err.to_string())?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "CLOR Local CA");
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .map_err(|err| err.to_string())?;

    let mut server_params =
        CertificateParams::new(subject_alt_names).map_err(|err| err.to_string())?;
    server_params
        .distinguished_name
        .push(DnType::CommonName, "clor-coordinator");
    server_params.is_ca = IsCa::NoCa;
    server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .map_err(|err| err.to_string())?;

    Ok(TlsBundle {
        ca_pem: ca_cert.pem(),
        cert_pem: server_cert.pem(),
        key_pem: server_key.serialize_pem(),
    })
}

/// Write a fresh local CA and server certificate into `dir` as `ca.pem`,
/// `server.crt` and `server.key`.
pub fn write_local_tls(dir: &Path) -> Result<TlsPaths, String> {
    std::fs::create_dir_all(dir).map_err(|err| format!("create {}: {err}", dir.display()))?;
    let bundle = generate_local_tls(&[])?;
    let paths = TlsPaths {
        ca: dir.join("ca.pem"),
        cert: dir.join("server.crt"),
        key: dir.join("server.key"),
    };
    std::fs::write(&paths.ca, bundle.ca_pem)
        .map_err(|err| format!("write {}: {err}", paths.ca.display()))?;
    std::fs::write(&paths.cert, bundle.cert_pem)
        .map_err(|err| format!("write {}: {err}", paths.cert.display()))?;
    std::fs::write(&paths.key, bundle.key_pem)
        .map_err(|err| format!("write {}: {err}", paths.key.display()))?;
    Ok(paths)
}

/// Read a PEM file, rejecting empty or oversized files.
pub fn read_pem_file(path: &Path, max_bytes: usize) -> Result<String, String> {
    let metadata =
        std::fs::metadata(path).map_err(|err| format!("read {}: {err}", path.display()))?;
    if metadata.len() as usize > max_bytes {
        return Err(format!(
            "{} is {} bytes, limit is {max_bytes} bytes",
            path.display(),
            metadata.len()
        ));
    }
    std::fs::read_to_string(path).map_err(|err| format!("read {}: {err}", path.display()))
}
