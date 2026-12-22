//! Installs and manages the local certificate authority.
use std::{fs, path::PathBuf};

#[cfg(target_os = "macos")]
use std::process::Command;

#[cfg(target_os = "windows")]
mod windows;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
};
#[cfg(target_os = "macos")]
use sha1::{Digest, Sha1};
use time::{Duration, OffsetDateTime};
use x509_parser::prelude::FromDer;

use crate::{config::managed_data_dir, Error, Result};

use super::CaState;

#[derive(Clone)]
pub struct CaManager {
    dir: PathBuf,
}

pub struct LoadedCa {
    pub issuer: Issuer<'static, KeyPair>,
}

impl CaManager {
    pub fn managed() -> Result<Self> {
        Ok(Self {
            dir: managed_data_dir()?.join("ca"),
        })
    }

    fn cert_path(&self) -> PathBuf {
        self.dir.join("ca.crt")
    }
    fn key_path(&self) -> PathBuf {
        self.dir.join("ca.key")
    }

    fn read_key_pem(&self) -> std::io::Result<String> {
        let bytes = fs::read(self.key_path())?;
        read_stored_key(&self.dir, &self.key_path(), &bytes)
    }

    pub fn state(&self) -> Result<CaState> {
        let cert = fs::read_to_string(self.cert_path());
        let key = self.read_key_pem();
        match (cert, key) {
            (Err(cert_error), Err(key_error))
                if cert_error.kind() == std::io::ErrorKind::NotFound
                    && key_error.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(CaState::Missing)
            }
            (Ok(cert), Ok(key)) => {
                if parse_issuer(&cert, &key).is_err() {
                    return Ok(CaState::Invalid);
                }
                Ok(if is_installed(&cert)? {
                    CaState::Ready
                } else {
                    CaState::Untrusted
                })
            }
            _ => Ok(CaState::Invalid),
        }
    }

    pub fn load(&self) -> Result<LoadedCa> {
        let cert = fs::read_to_string(self.cert_path())?;
        let key = self
            .read_key_pem()
            .map_err(|error| Error::Config(format!("read CA key: {error}")))?;
        Ok(LoadedCa {
            issuer: parse_issuer(&cert, &key)?,
        })
    }

    pub fn install_command(&self) -> Option<String> {
        let path = self.cert_path().to_string_lossy().replace('\'', "'\\''");
        match std::env::consts::OS {
            "macos" => dirs::home_dir().map(|_| {
                format!(
                    "sudo security add-trusted-cert -d -r trustRoot -p ssl -k /Library/Keychains/System.keychain '{}'",
                    path
                )
            }),
            "windows" => Some(format!(
                "certutil -addstore -f Root \"{}\"",
                self.cert_path().display()
            )),
            "linux" => {
                let anchor = linux_anchor_file();
                Some(format!(
                    "sudo cp '{}' '{}' && sudo {}",
                    path,
                    anchor.display(),
                    linux_refresh_command()
                ))
            }
            _ => None,
        }
    }

    pub fn initialize_local(&self) -> Result<()> {
        match self.state()? {
            CaState::Invalid => {
                return Err(Error::Config("CA files are incomplete or invalid".into()))
            }
            CaState::Ready => return Ok(()),
            CaState::Missing => self.generate()?,
            CaState::Untrusted => {}
        }
        Ok(())
    }

    fn generate(&self) -> Result<()> {
        fs::create_dir_all(&self.dir)?;
        #[cfg(unix)]
        fs::set_permissions(&self.dir, fs::Permissions::from_mode(0o700))?;

        // rcgen's ring backend (the shipped crypto stack) cannot generate RSA
        // keys, so new CAs use ECDSA P-256. Existing RSA CA PEM files still
        // load through KeyPair::from_pem and keep signing leaf certificates.
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
            .map_err(|error| Error::Config(format!("generate CA key: {error}")))?;
        let mut params = CertificateParams::new(Vec::<String>::new())
            .map_err(|error| Error::Config(format!("create CA parameters: {error}")))?;
        let mut name = DistinguishedName::new();
        name.push(DnType::CommonName, "Cursor BYOK Local CA");
        name.push(DnType::OrganizationName, "Cursor BYOK");
        params.distinguished_name = name;
        params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
        params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        params.not_before = OffsetDateTime::now_utc() - Duration::minutes(5);
        params.not_after = OffsetDateTime::now_utc() + Duration::days(3652);
        let cert = params
            .self_signed(&key)
            .map_err(|error| Error::Config(format!("generate CA certificate: {error}")))?;
        write_key(&self.dir, &self.key_path(), &key.serialize_pem())?;
        write_atomic(&self.cert_path(), cert.pem().as_bytes(), 0o644)?;
        Ok(())
    }
}

fn read_stored_key(
    dir: &std::path::Path,
    path: &std::path::Path,
    bytes: &[u8],
) -> std::io::Result<String> {
    #[cfg(target_os = "windows")]
    if windows::is_protected_key(bytes) {
        return windows::unprotect_key(bytes).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        });
    }
    let pem = String::from_utf8(bytes.to_vec())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    #[cfg(target_os = "windows")]
    if pem.contains("PRIVATE KEY") {
        write_key(dir, path, &pem).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::Other, error.to_string())
        })?;
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = (dir, path);
    }
    Ok(pem)
}

fn write_key(dir: &std::path::Path, path: &std::path::Path, pem: &str) -> Result<()> {
    #[cfg(target_os = "windows")]
    {
        // Restrict the directory first so the new key inherits that ACL.
        // Applying (OI)(CI) to the file itself drops the user's own access.
        windows::restrict_directory(dir)?;
        let protected = windows::protect_key(pem)?;
        write_atomic(path, &protected, 0o600)?;
        return Ok(());
    }
    #[cfg(not(target_os = "windows"))]
    {
        let _ = dir;
        write_atomic(path, pem.as_bytes(), 0o600)
    }
}

fn parse_issuer(cert: &str, key: &str) -> Result<Issuer<'static, KeyPair>> {
    let key =
        KeyPair::from_pem(key).map_err(|error| Error::Config(format!("parse CA key: {error}")))?;
    let pem = pem::parse(cert).map_err(|error| Error::Config(format!("parse CA PEM: {error}")))?;
    let (_, parsed) = x509_parser::certificate::X509Certificate::from_der(pem.contents())
        .map_err(|error| Error::Config(format!("parse CA X.509 certificate: {error}")))?;
    if parsed.public_key().subject_public_key.data.as_ref() != key.public_key_raw() {
        return Err(Error::Config(
            "CA certificate and private key do not match".into(),
        ));
    }
    if !parsed.validity().is_valid() {
        return Err(Error::Config(
            "CA certificate is outside its validity period".into(),
        ));
    }
    if !parsed
        .basic_constraints()
        .map_err(|error| Error::Config(format!("read CA constraints: {error}")))?
        .is_some_and(|constraints| constraints.value.ca)
    {
        return Err(Error::Config("certificate is not a CA".into()));
    }
    Issuer::from_ca_cert_pem(cert, key)
        .map_err(|error| Error::Config(format!("parse CA certificate: {error}")))
}

fn write_atomic(path: &std::path::Path, data: &[u8], _mode: u32) -> Result<()> {
    let temp = path.with_extension("tmp");
    fs::write(&temp, data)?;
    #[cfg(unix)]
    fs::set_permissions(&temp, fs::Permissions::from_mode(_mode))?;
    fs::rename(&temp, path)?;
    #[cfg(unix)]
    fs::set_permissions(path, fs::Permissions::from_mode(_mode))?;
    Ok(())
}

#[cfg(target_os = "macos")]
fn fingerprint(cert: &str) -> Result<String> {
    let pem = pem::parse(cert).map_err(|error| Error::Config(format!("parse CA PEM: {error}")))?;
    Ok(hex::encode_upper(Sha1::digest(pem.contents())))
}

#[cfg(target_os = "macos")]
fn is_installed(cert: &str) -> Result<bool> {
    let fingerprint = fingerprint(cert)?;
    for keychain in ["login.keychain-db", "/Library/Keychains/System.keychain"] {
        let output = Command::new("security")
            .args(["find-certificate", "-a", "-Z", keychain])
            .output()?;
        if output.status.success() && String::from_utf8_lossy(&output.stdout).contains(&fingerprint)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(target_os = "windows")]
fn is_installed(cert: &str) -> Result<bool> {
    windows::is_installed(cert)
}

#[cfg(target_os = "linux")]
fn is_installed(cert: &str) -> Result<bool> {
    // A system-wide anchor is the strongest signal and keeps the historical
    // behaviour for users who already ran update-ca-certificates.
    if let Ok(installed) = fs::read_to_string(linux_anchor_file()) {
        if installed.trim() == cert.trim() {
            return Ok(true);
        }
    }
    // Cursor is an Electron app and reads extra runtime arguments from
    // <config-home>/Cursor/argv.json. The installer points
    // `certificate-authority` at this CA, which needs no root.
    for argv_file in linux_cursor_argv_files() {
        if let Ok(content) = fs::read_to_string(&argv_file) {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&content) {
                if let Some(path) = value
                    .get("certificate-authority")
                    .and_then(|value| value.as_str())
                {
                    if fs::read_to_string(path)
                        .map(|text| text.trim() == cert.trim())
                        .unwrap_or(false)
                    {
                        return Ok(true);
                    }
                }
            }
        }
    }
    // Chromium also trusts the per-user NSS database. The installer records a
    // fingerprint once `certutil -A` succeeds, so startup never shells out.
    if let Some(data_dir) = std::env::var_os("CURSOR_BYOK_DATA_DIR").map(PathBuf::from) {
        if let Ok(content) = fs::read_to_string(data_dir.join("ca/trusted.json")) {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(&content) {
                let digest = value
                    .get("sha256")
                    .and_then(|value| value.as_str())
                    .unwrap_or_default();
                if !digest.is_empty() && digest.eq_ignore_ascii_case(&cert_sha256(cert.trim())) {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

#[cfg(target_os = "linux")]
fn cert_sha256(cert: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(cert.as_bytes()))
}

#[cfg(target_os = "linux")]
fn linux_cursor_argv_files() -> Vec<PathBuf> {
    // A systemd user service may not carry XDG_CONFIG_HOME even though the
    // installer had it, so both the XDG location and the historical
    // ~/.config/Cursor/argv.json stay readable.
    let mut files = Vec::new();
    if let Some(config) = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from) {
        files.push(config.join("Cursor").join("argv.json"));
    }
    if let Some(home) = dirs::home_dir() {
        let fallback = home.join(".config").join("Cursor").join("argv.json");
        if !files.contains(&fallback) {
            files.push(fallback);
        }
    }
    files
}

#[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
fn is_installed(cert: &str) -> Result<bool> {
    match fs::read_to_string(linux_anchor_file()) {
        Ok(installed) => Ok(installed.trim() == cert.trim()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

const LINUX_ANCHOR_NAME: &str = "cursor-byok-local-ca.crt";

fn linux_anchor_file() -> PathBuf {
    if PathBuf::from("/etc/pki/ca-trust/source/anchors").is_dir() {
        PathBuf::from("/etc/pki/ca-trust/source/anchors").join(LINUX_ANCHOR_NAME)
    } else if PathBuf::from("/etc/ca-certificates/trust-source/anchors").is_dir() {
        PathBuf::from("/etc/ca-certificates/trust-source/anchors").join(LINUX_ANCHOR_NAME)
    } else {
        PathBuf::from("/usr/local/share/ca-certificates").join(LINUX_ANCHOR_NAME)
    }
}

fn linux_refresh_command() -> &'static str {
    match linux_anchor_file().parent().and_then(|dir| dir.to_str()) {
        Some("/usr/local/share/ca-certificates") => "update-ca-certificates",
        _ => "update-ca-trust extract",
    }
}
