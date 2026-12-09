//! `stage` command: makes a local file available on the place's TFTP server,
//! like labgrid's `TFTPProviderDriver.stage()`, and prints the path the
//! target loads it from (e.g. with U-Boot's `tftpboot`).
//!
//! The exporter-side layout is the same as labgrid's `ManagedFile`, so files
//! staged by labgrid and labrust share the cache: the file is copied to
//! `/var/cache/labgrid/<user>/<sha256>/<name>` on the exporter host and
//! linked as `<internal>/<name>`; the target sees it as `<external><name>`.
//!
//! Differences from labgrid: the file is sent over a plain ssh connection
//! instead of rsync (so the exporter needs no rsync) and is not sent again
//! when the cache already has it; labgrid's check whether the local file is
//! on an NFS share that the exporter also sees is not done; paths are
//! shell-quoted.

use std::io::{IsTerminal, Write as _};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;

use crate::error::CliError;
use crate::net::ssh_options;
use crate::session::{select_resource, Session, Value};
use crate::util::{get_cache_user, path_dirname, path_join, shell_quote};

const CLS: &str = "RemoteTFTPProvider";
/// labgrid's own timeout for remote resources to become available
const AVAIL_TIMEOUT: Duration = Duration::from_secs(10);
/// exit code of the preparation script when the link path is taken
const NOT_A_SYMLINK: i32 = 3;

pub async fn stage(
    session: &Session,
    place: Option<&str>,
    file: &Path,
    name: Option<&str>,
    force_proxy: Option<&str>,
    verbose: u8,
) -> Result<(), CliError> {
    // ManagedFile resolves symlinks, so the cache gets the real file's name
    let local = std::fs::canonicalize(file)
        .ok()
        .filter(|p| p.is_file())
        .ok_or_else(|| CliError::User(format!("Local file {} not found", file.display())))?;
    let basename = local
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| CliError::User(format!("file name of {} is not valid UTF-8", local.display())))?
        .to_string();

    let place = session.get_acquired_place(place)?;
    let resources = session.target_resources(&place)?;
    let res = select_resource(&resources, CLS, name, &place.name)?;
    let entry = session.await_resource(res, Some(AVAIL_TIMEOUT)).await?;
    let param = |key: &str| {
        entry
            .param(key)
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| CliError::Server(format!("{CLS} {} has no valid '{key}' parameter", res.path)))
    };
    let (host, internal, external) = (param("host")?, param("internal")?, param("external")?);

    // like labgrid's ProxyManager._get_connection: an exporter that requires
    // a proxy is reached at its proxy host, otherwise -P/LG_PROXY is a jump host
    let required = entry.extra.get("proxy_required").is_some_and(Value::truthy);
    let proxy = entry.proxy(force_proxy)?;
    let (dest, jump) = match proxy {
        Some(p) if required => (p, None),
        p => (host.clone(), p.filter(|p| *p != host)),
    };
    let ssh = Ssh { dest, jump };

    let symlink = path_join(&internal, &basename);
    let target_path = format!("{external}{}", &symlink[internal.len()..]);

    let hash = {
        let path = local.clone();
        tokio::task::spawn_blocking(move || sha256_file(&path))
            .await
            .map_err(|e| CliError::User(format!("hashing failed: {e}")))?
            .map_err(|e| CliError::User(format!("cannot read {}: {e}", local.display())))?
    };
    let rdir = format!("/var/cache/labgrid/{}/{hash}", get_cache_user().map_err(CliError::User)?);
    let rfile = format!("{rdir}/{basename}");
    let (q_link, q_file) = (shell_quote(&symlink), shell_quote(&rfile));

    let prepare = format!(
        "if [ -e {q_link} ] && [ ! -L {q_link} ]; then exit {NOT_A_SYMLINK}; fi; \
         mkdir -p {} {} || exit 1; \
         if [ -f {q_file} ]; then ln -sfn {q_file} {q_link} && echo linked; else echo missing; fi",
        shell_quote(&rdir),
        shell_quote(path_dirname(&symlink)),
    );
    let (code, out) = ssh.run(&prepare).await?;
    match (code, out.trim()) {
        (0, "linked") => {
            if verbose > 0 {
                eprintln!("{basename} is already on {}, linked as {symlink}", ssh.dest);
            }
        }
        (0, "missing") => {
            if verbose > 0 {
                eprintln!("copying {} to {}:{rfile}", local.display(), ssh.dest);
            }
            let upload = format!(
                "t={q_file}.tmp.$$; cat > \"$t\" && mv -f \"$t\" {q_file} && ln -sfn {q_file} {q_link} \
                 || {{ rm -f \"$t\"; exit 1; }}"
            );
            ssh.upload(&upload, &local, &basename).await?;
        }
        (NOT_A_SYMLINK, _) => {
            return Err(CliError::User(format!("Path {symlink} exists but is not a symlink.")));
        }
        _ => {
            return Err(CliError::User(format!(
                "could not prepare {rdir} and {symlink} on {}",
                ssh.dest
            )));
        }
    }
    crate::util::print_line(&target_path);
    Ok(())
}

fn sha256_file(path: &Path) -> std::io::Result<String> {
    let mut f = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut f, &mut hasher)?;
    Ok(hasher.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// Shell commands on the exporter host, one ssh connection each.
struct Ssh {
    dest: String,
    /// jump host, used through a ProxyCommand as labgrid does
    jump: Option<String>,
}

impl Ssh {
    /// Arguments for `ssh` running `script` on the destination.
    fn args(&self, script: &str) -> Vec<String> {
        let mut args = ssh_options();
        if let Some(jump) = &self.jump {
            let mut proxy: Vec<String> = vec!["ssh".into()];
            proxy.extend(ssh_options());
            proxy.extend(["-W".into(), "[%h]:%p".into(), "--".into(), jump.clone()]);
            let proxy: Vec<String> = proxy.iter().map(|a| shell_quote(a)).collect();
            args.extend(["-o".into(), format!("ProxyCommand={}", proxy.join(" "))]);
        }
        args.extend(["--".into(), self.dest.clone(), script.into()]);
        args
    }

    fn command(&self, script: &str) -> Command {
        let mut cmd = Command::new("ssh");
        cmd.args(self.args(script));
        cmd.stderr(Stdio::inherit()).kill_on_drop(true);
        cmd
    }

    fn spawn_error(&self, e: std::io::Error) -> CliError {
        CliError::User(format!("failed to run ssh to {}: {e}", self.dest))
    }

    /// Run a script, returning its exit code and output.
    async fn run(&self, script: &str) -> Result<(i32, String), CliError> {
        let out = self
            .command(script)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .output()
            .await
            .map_err(|e| self.spawn_error(e))?;
        Ok((out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into_owned()))
    }

    /// Run a script with the file on its stdin, showing progress on a
    /// terminal.
    async fn upload(&self, script: &str, local: &Path, label: &str) -> Result<(), CliError> {
        let fail = |what: String| CliError::User(format!("copying {} to {} failed: {what}", local.display(), self.dest));
        let mut file = tokio::fs::File::open(local).await.map_err(|e| fail(e.to_string()))?;
        let total = file.metadata().await.map_err(|e| fail(e.to_string()))?.len();
        let mut child = self
            .command(script)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .map_err(|e| self.spawn_error(e))?;
        let mut stdin = child.stdin.take().expect("stdin is piped");

        let progress = std::io::stderr().is_terminal();
        let mut sent: u64 = 0;
        let mut buf = vec![0u8; 256 * 1024];
        let copied: std::io::Result<()> = async {
            loop {
                let n = file.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                stdin.write_all(&buf[..n]).await?;
                sent += n as u64;
                if progress {
                    let pct = (sent * 100).checked_div(total).unwrap_or(100);
                    eprint!("\r{label}: {pct}% ({:.1} of {:.1} MB)", mb(sent), mb(total));
                    let _ = std::io::stderr().flush();
                }
            }
            stdin.shutdown().await
        }
        .await;
        drop(stdin);
        if progress {
            eprintln!();
        }
        let status = child.wait().await.map_err(|e| fail(e.to_string()))?;
        // a failed write usually means ssh exited; its status says more
        if !status.success() {
            return Err(fail(format!("ssh exited with {status}")));
        }
        copied.map_err(|e| fail(e.to_string()))
    }
}

fn mb(bytes: u64) -> f64 {
    bytes as f64 / 1_000_000.0
}

#[cfg(test)]
mod tests {
    use super::{sha256_file, Ssh};

    #[test]
    fn ssh_args() {
        let direct = Ssh { dest: "exp".into(), jump: None };
        let args = direct.args("true");
        assert_eq!(args[args.len() - 3..], ["--", "exp", "true"]);
        assert!(!args.iter().any(|a| a.starts_with("ProxyCommand")));

        let jumped = Ssh { dest: "exp".into(), jump: Some("jump host".into()) };
        let args = jumped.args("true");
        let proxy = args.iter().find(|a| a.starts_with("ProxyCommand=")).unwrap();
        assert!(proxy.starts_with("ProxyCommand=ssh -x -o LogLevel=ERROR "), "{proxy}");
        assert!(proxy.ends_with(" -W '[%h]:%p' -- 'jump host'"), "{proxy}");
        assert_eq!(args[args.len() - 3..], ["--", "exp", "true"]);
    }

    #[test]
    fn sha256_of_file() {
        let path = std::env::temp_dir().join(format!("labrust-sha-{}", std::process::id()));
        std::fs::write(&path, b"hello\n").unwrap();
        let hash = sha256_file(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(hash, "5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03");
    }
}
