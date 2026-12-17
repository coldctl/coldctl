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
#[cfg(target_os = "linux")]
const VERSIONED: &str = "libclntsh.so.23.1";

fn bundled() -> Option<PathBuf> {
    let dir = std::env::current_exe().ok()?.parent()?.join(CLIENT_DIR);
    dir.is_dir().then_some(dir)
}

/// The private directory created by `prepare`, removed when the connector exits.
pub fn private_dir() -> Option<PathBuf> {
    std::env::var_os(PRIVATE).map(PathBuf::from)
}

const PREFIX: &str = "coldctl-oracle-";

/// The host may stop a connector without letting it clean up, so each start removes
/// private directories left by connector processes that no longer exist.
fn sweep() {
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(rest) = name.to_str().and_then(|n| n.strip_prefix(PREFIX)) else {
            continue;
        };
        let Some(pid) = rest.split('-').next().and_then(|p| p.parse::<u32>().ok()) else {
            continue;
        };
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if !metadata.is_dir() || pid == std::process::id() {
            continue;
        }
        #[cfg(target_os = "linux")]
        let gone = !std::path::Path::new(&format!("/proc/{pid}")).exists();
        #[cfg(not(target_os = "linux"))]
        let gone = metadata
            .modified()
            .ok()
            .and_then(|m| m.elapsed().ok())
            .is_some_and(|age| age > std::time::Duration::from_secs(86_400));
        if gone {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

fn private_config() -> std::io::Result<tempfile::TempDir> {
    sweep();
    let dir = tempfile::Builder::new()
        .prefix(&format!("{PREFIX}{}-", std::process::id()))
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
    // Packages hold no links: ODPI-C opens `libclntsh.so`, the library itself is
    // shipped under its versioned name.
    let _ = std::os::unix::fs::symlink(client.join(VERSIONED), private.path().join("libclntsh.so"));
    if let Some(aio) = libaio_t64_only() {
        let _ = std::os::unix::fs::symlink(&aio, private.path().join("libaio.so.1"));
    }
    let path = [client, private.path().to_path_buf()];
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
    if let Some(dir) = private_dir()
        && dir.starts_with(std::env::temp_dir())
    {
        let _ = std::fs::remove_dir_all(dir);
    }
}

static INIT: OnceLock<bool> = OnceLock::new();

/// Load Instant Client once. The bundled copy is preferred; without one (development
/// builds) the system loader path is used.
pub fn init() -> Result<(), Error> {
    let ok = *INIT.get_or_init(|| {
        let mut params = oracle::InitParams::new();
        // On Linux the private directory holds the libclntsh.so link to the bundled client.
        let linked = private_dir().filter(|d| d.join("libclntsh.so").exists());
        if let Some(dir) = linked.or_else(bundled)
            && params.oracle_client_lib_dir(dir).is_err()
        {
            return false;
        }
        if let Some(dir) = private_dir()
            && params.oracle_client_config_dir(dir).is_err()
        {
            return false;
        }
        params.default_driver_name("coldctl").is_ok() && params.init().is_ok()
    });
    if ok {
        Ok(())
    } else {
        Err(Error::Archive(crate::oracle::CLIENT_FAILED))
    }
}
