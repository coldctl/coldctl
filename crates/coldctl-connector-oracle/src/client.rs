//! Locates and initializes the Oracle Instant Client shipped inside the signed
//! connector package (`instantclient/` next to the executable).
//!
//! The host starts connectors with an empty environment. On Linux, Instant Client's
//! libraries must be on the loader path when the process starts (they carry no
//! RUNPATH), so `prepare` re-executes this same executable once with
//! LD_LIBRARY_PATH set. Ubuntu 24.04 and later ship libaio only as libaio.so.1t64;
//! a private link named libaio.so.1 is added for that case. A private TNS_ADMIN
//! turns off client diagnostic files. On Windows the library directory is passed
//! to the driver directly.
use coldctl_core::error::Error;
use std::path::PathBuf;
use std::sync::OnceLock;

const PRIVATE: &str = "COLDCTL_ORACLE_PRIVATE_DIR";
const CLIENT_DIR: &str = "instantclient";

fn bundled() -> Option<PathBuf> {
    let dir = std::env::current_exe().ok()?.parent()?.join(CLIENT_DIR);
    dir.is_dir().then_some(dir)
}

/// The private directory created by `prepare`, removed when the connector exits.
pub fn private_dir() -> Option<PathBuf> {
    std::env::var_os(PRIVATE).map(PathBuf::from)
}

fn private_config() -> std::io::Result<tempfile::TempDir> {
    let dir = tempfile::Builder::new()
        .prefix("coldctl-oracle")
        .tempdir()?;
    std::fs::write(
        dir.path().join("sqlnet.ora"),
        "DIAG_ADR_ENABLED=OFF\nTRACE_LEVEL_CLIENT=OFF\nLOG_DIRECTORY_CLIENT=/nonexistent\n",
    )?;
    Ok(dir)
}

/// Must run first in `main`, before any thread starts.
#[cfg(target_os = "linux")]
pub fn prepare() {
    use std::os::unix::process::CommandExt;
    if private_dir().is_some() {
        return;
    }
    let Some(client) = bundled() else {
        return;
    };
    let Ok(private) = private_config() else {
        return;
    };
    let mut path = vec![client];
    if let Some(aio) = libaio_t64_only() {
        if std::os::unix::fs::symlink(&aio, private.path().join("libaio.so.1")).is_ok() {
            path.push(private.path().to_path_buf());
        }
    }
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let joined = std::env::join_paths(&path).unwrap_or_default();
    let dir = private.keep();
    // exec only returns on failure; the connector then reports CLIENT_FAILED on connect.
    let _ = std::process::Command::new(exe)
        .args(std::env::args_os().skip(1))
        .env("LD_LIBRARY_PATH", joined)
        .env("TNS_ADMIN", &dir)
        .env(PRIVATE, &dir)
        .exec();
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(windows)]
pub fn prepare() {
    if let Ok(private) = private_config() {
        let dir = private.keep();
        // SAFETY: called first in main, before any other thread exists.
        unsafe {
            std::env::set_var("TNS_ADMIN", &dir);
            std::env::set_var(PRIVATE, &dir);
        }
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn prepare() {}

/// Some(path of libaio.so.1t64) when libaio.so.1 is absent from the system library directories.
#[cfg(target_os = "linux")]
fn libaio_t64_only() -> Option<PathBuf> {
    let dirs = [
        "/lib/x86_64-linux-gnu",
        "/usr/lib/x86_64-linux-gnu",
        "/lib/aarch64-linux-gnu",
        "/usr/lib/aarch64-linux-gnu",
        "/lib64",
        "/usr/lib64",
        "/lib",
        "/usr/lib",
    ];
    let exists = |name: &str| {
        dirs.iter()
            .map(|d| PathBuf::from(d).join(name))
            .find(|p| p.exists())
    };
    if exists("libaio.so.1").is_some() {
        return None;
    }
    exists("libaio.so.1t64")
}

/// Remove the private directory; called when the protocol loop ends.
pub fn cleanup() {
    if let Some(dir) = private_dir() {
        if dir.starts_with(std::env::temp_dir()) {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

static INIT: OnceLock<bool> = OnceLock::new();

/// Load Instant Client once. The bundled copy is preferred; without one (development
/// builds) the system loader path is used.
pub fn init() -> Result<(), Error> {
    let ok = *INIT.get_or_init(|| {
        let mut params = oracle::InitParams::new();
        if let Some(dir) = bundled() {
            if params.oracle_client_lib_dir(dir).is_err() {
                return false;
            }
        }
        if let Some(dir) = private_dir() {
            if params.oracle_client_config_dir(dir).is_err() {
                return false;
            }
        }
        params.default_driver_name("coldctl").is_ok() && params.init().is_ok()
    });
    if ok {
        Ok(())
    } else {
        Err(Error::Archive(crate::oracle::CLIENT_FAILED))
    }
}
