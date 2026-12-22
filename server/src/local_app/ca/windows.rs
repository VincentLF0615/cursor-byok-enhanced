//! Implements Windows-specific certificate authority integration.
//! Native Windows system root-store access without external command-line tools.

use std::{ffi::c_void, io, path::Path, process::Command, ptr, slice};

use windows_sys::Win32::Security::Cryptography::{
    CertCloseStore, CertEnumCertificatesInStore, CertOpenStore, CryptProtectData,
    CryptUnprotectData, CERT_STORE_OPEN_EXISTING_FLAG, CERT_STORE_PROV_SYSTEM_W,
    CERT_STORE_READONLY_FLAG, CERT_SYSTEM_STORE_CURRENT_USER, CERT_SYSTEM_STORE_LOCAL_MACHINE,
    CRYPTPROTECT_UI_FORBIDDEN, CRYPT_INTEGER_BLOB,
};

use crate::{Error, Result};

const ROOT_STORE: [u16; 5] = [b'R' as u16, b'O' as u16, b'O' as u16, b'T' as u16, 0];
const KEY_MAGIC: &[u8] = b"CURDPAPI1";

#[link(name = "kernel32")]
extern "system" {
    fn LocalFree(hmem: *mut c_void) -> *mut c_void;
}

pub(super) fn is_installed(cert: &str) -> Result<bool> {
    let der = certificate_der(cert)?;
    if store_contains(CERT_SYSTEM_STORE_CURRENT_USER, &der, true)? {
        return Ok(true);
    }
    // A CA left in the machine store by an older install still counts until the
    // installer removes it. Failing to open that store is not a trust hit.
    store_contains(CERT_SYSTEM_STORE_LOCAL_MACHINE, &der, false)
}

pub(super) fn is_protected_key(bytes: &[u8]) -> bool {
    bytes.starts_with(KEY_MAGIC)
}

pub(super) fn protect_key(pem: &str) -> Result<Vec<u8>> {
    let mut protected = KEY_MAGIC.to_vec();
    protected.extend(crypt_protect(pem.as_bytes())?);
    Ok(protected)
}

pub(super) fn unprotect_key(bytes: &[u8]) -> Result<String> {
    let protected = bytes
        .strip_prefix(KEY_MAGIC)
        .ok_or_else(|| Error::Config("CA key is not a DPAPI blob".into()))?;
    let plain = crypt_unprotect(protected)?;
    String::from_utf8(plain).map_err(|error| Error::Config(format!("CA key is not UTF-8: {error}")))
}

pub(super) fn restrict_directory(dir: &Path) -> Result<()> {
    restrict_path(dir)
}

fn restrict_path(path: &Path) -> Result<()> {
    let user = std::env::var("USERNAME")
        .map_err(|_| Error::Config("USERNAME is unset; cannot restrict the CA directory".into()))?;
    let status = Command::new("icacls")
        .arg(path)
        .args(["/inheritance:r", "/grant:r"])
        .arg(format!("{user}:(OI)(CI)F"))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(|error| Error::Config(format!("icacls failed to start: {error}")))?;
    if !status.success() {
        return Err(Error::Config(format!(
            "icacls could not restrict {}: {status}",
            path.display()
        )));
    }
    Ok(())
}

fn crypt_protect(data: &[u8]) -> Result<Vec<u8>> {
    crypt_blob(data, true)
}

fn crypt_unprotect(data: &[u8]) -> Result<Vec<u8>> {
    crypt_blob(data, false)
}

fn crypt_blob(data: &[u8], protect: bool) -> Result<Vec<u8>> {
    let input = CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(data.len())
            .map_err(|_| Error::Config("CA key is too large to protect".into()))?,
        pbData: data.as_ptr().cast_mut(),
    };
    let mut output = CRYPT_INTEGER_BLOB::default();
    let ok = unsafe {
        if protect {
            CryptProtectData(
                &input,
                ptr::null(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        } else {
            CryptUnprotectData(
                &input,
                ptr::null_mut(),
                ptr::null(),
                ptr::null(),
                ptr::null(),
                CRYPTPROTECT_UI_FORBIDDEN,
                &mut output,
            )
        }
    };
    if ok == 0 {
        return Err(Error::Config(format!(
            "DPAPI {} failed: {}",
            if protect { "protect" } else { "unprotect" },
            io::Error::last_os_error()
        )));
    }
    if output.pbData.is_null() {
        return Err(Error::Config("DPAPI returned an empty buffer".into()));
    }
    let plain = unsafe { slice::from_raw_parts(output.pbData, output.cbData as usize) }.to_vec();
    unsafe { LocalFree(output.pbData.cast()) };
    Ok(plain)
}

fn certificate_der(cert: &str) -> Result<Vec<u8>> {
    pem::parse(cert)
        .map(|pem| pem.into_contents())
        .map_err(|error| Error::Config(format!("parse CA PEM: {error}")))
}

fn store_contains(location: u32, der: &[u8], required: bool) -> Result<bool> {
    let store = match open_root_store(location) {
        Ok(store) => store,
        Err(error) if !required => {
            let _ = error;
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    let mut context = ptr::null();
    let mut found = false;
    loop {
        context = unsafe { CertEnumCertificatesInStore(store, context) };
        if context.is_null() {
            break;
        }
        let encoded = unsafe {
            slice::from_raw_parts((*context).pbCertEncoded, (*context).cbCertEncoded as usize)
        };
        if encoded == der {
            found = true;
            break;
        }
    }
    if !context.is_null() {
        unsafe { windows_sys::Win32::Security::Cryptography::CertFreeCertificateContext(context) };
    }
    close_store(store)?;
    Ok(found)
}

fn open_root_store(location: u32) -> Result<*mut c_void> {
    let flags = location | CERT_STORE_OPEN_EXISTING_FLAG | CERT_STORE_READONLY_FLAG;
    let store = unsafe {
        CertOpenStore(
            CERT_STORE_PROV_SYSTEM_W,
            0,
            0,
            flags,
            ROOT_STORE.as_ptr().cast(),
        )
    };
    if store.is_null() {
        return Err(Error::Config(format!(
            "open Windows Root store: {}",
            io::Error::last_os_error()
        )));
    }
    Ok(store)
}

fn close_store(store: *mut c_void) -> Result<()> {
    if unsafe { CertCloseStore(store, 0) } == 0 {
        return Err(Error::Config(format!(
            "close Windows certificate store: {}",
            io::Error::last_os_error()
        )));
    }
    Ok(())
}
