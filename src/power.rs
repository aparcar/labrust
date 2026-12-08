//! `power` command. Only `PDUDaemonPort` resources are supported; this
//! mirrors labgrid's `PDUDaemonDriver`.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::error::CliError;
use crate::net::Stream;
use crate::session::{select_resource, Session};
use crate::util::{join_host_port, split_host_port};

const PDUDAEMON_DEFAULT_PORT: u16 = 16421;
const PDUDAEMON_DEFAULT_DELAY: f64 = 5.0;
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// labgrid's own timeout for remote resources to become available
const AVAIL_TIMEOUT: Duration = Duration::from_secs(10);

/// Resource classes labgrid-client's `power` command can use. They are
/// considered in target order so that we pick the same resource labgrid
/// would, and fail clearly if that one is not a PDUDaemonPort.
const POWER_CLASSES: &[&str] = &[
    "NetworkPowerPort",
    "NetworkUSBPowerPort",
    "NetworkSiSPMPowerPort",
    "PDUDaemonPort",
    "TasmotaPowerPort",
    "NetworkYKUSHPowerPort",
    "NetworkSysfsGPIO",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum PowerAction {
    On,
    Off,
    Cycle,
    Get,
}

pub async fn power(
    session: &Session,
    place: Option<&str>,
    action: PowerAction,
    delay: Option<f64>,
    name: Option<&str>,
    force_proxy: Option<&str>,
) -> Result<(), CliError> {
    let place = session.get_acquired_place(place)?;
    let resources = session.target_resources(&place)?;

    let first = resources
        .iter()
        .filter(|r| name.is_none_or(|n| r.name == n))
        .find(|r| POWER_CLASSES.contains(&r.path.cls.as_str()))
        .ok_or_else(|| CliError::User("target has no compatible resource available".into()))?;
    if first.path.cls != "PDUDaemonPort" {
        return Err(CliError::User(format!(
            "power resource '{}' is a {}, but only PDUDaemonPort is supported (use --name to select another resource)",
            first.name, first.path.cls
        )));
    }
    let res = select_resource(&resources, "PDUDaemonPort", name, &place.name)?;
    let entry = session.await_resource(res, Some(AVAIL_TIMEOUT)).await?;

    let param = |key: &str| {
        entry.param(key).ok_or_else(|| {
            CliError::Server(format!("PDUDaemonPort {} has no '{key}' parameter", res.path))
        })
    };
    let host = param("host")?
        .as_str()
        .ok_or_else(|| CliError::Server(format!("PDUDaemonPort {} has an invalid host", res.path)))?;
    let pdu = param("pdu")?
        .as_str()
        .ok_or_else(|| CliError::Server(format!("PDUDaemonPort {} has an invalid pdu", res.path)))?;
    // labgrid converts the index with str()
    let index = match param("index")? {
        crate::session::Value::Str(s) => s.clone(),
        crate::session::Value::Int(i) => i.to_string(),
        crate::session::Value::UInt(u) => u.to_string(),
        _ => {
            return Err(CliError::Server(format!("PDUDaemonPort {} has an invalid index", res.path)));
        }
    };

    let cmd = match action {
        PowerAction::On => "on",
        PowerAction::Off => "off",
        PowerAction::Cycle => "reboot",
        PowerAction::Get => {
            return Err(CliError::Exception(
                "NotImplementedError: pdudaemon does not support retrieving the port's state".into(),
            ));
        }
    };
    let delay = delay.unwrap_or(PDUDAEMON_DEFAULT_DELAY);
    if !delay.is_finite() || delay < 0.0 {
        return Err(CliError::User(format!("invalid delay {delay}")));
    }

    let (host, port) = split_host_port(host).map_err(CliError::Server)?;
    let port = port.unwrap_or(PDUDAEMON_DEFAULT_PORT);
    let proxy = entry.proxy(force_proxy)?;

    let mut target = format!(
        "/power/control/{cmd}?hostname={}&port={}",
        requote(pdu),
        requote(&index)
    );
    if action == PowerAction::Cycle {
        target += &format!("&delay={}", delay.ceil() as u64);
    }
    http_get(&host, port, &target, proxy.as_deref()).await
}

/// Percent-encode like `requests.utils.requote_uri` does for characters that
/// are not allowed in a URL (labgrid builds the URL with an f-string).
fn requote(s: &str) -> String {
    const SAFE: &[u8] = b"!#$%&'()*+,/:;=?@[]~-._";
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || SAFE.contains(&b) {
            out.push(b as char);
        } else {
            out += &format!("%{b:02X}");
        }
    }
    out
}

/// Minimal HTTP/1.1 GET; succeeds on 2xx (like `raise_for_status`, without
/// following redirects, which pdudaemon does not use).
async fn http_get(host: &str, port: u16, target: &str, proxy: Option<&str>) -> Result<(), CliError> {
    // like requests: the port is omitted from Host when it is the default
    let authority = match (port, host.contains(':')) {
        (80, true) => format!("[{host}]"),
        (80, false) => host.to_string(),
        _ => join_host_port(host, port),
    };
    let url = format!("http://{}{target}", join_host_port(host, port));

    let request = format!(
        "GET {target} HTTP/1.1\r\nHost: {authority}\r\nUser-Agent: labrust/{}\r\nAccept: */*\r\nConnection: close\r\n\r\n",
        env!("CARGO_PKG_VERSION")
    );

    let response = tokio::time::timeout(HTTP_TIMEOUT, async {
        let mut stream = Stream::connect(host, port, proxy).await?;
        stream.write_all(request.as_bytes()).await?;
        stream.flush().await?;
        let mut buf = Vec::new();
        // read until the status line is complete (the body is irrelevant)
        let mut chunk = [0u8; 4096];
        while !buf.windows(2).any(|w| w == b"\r\n") {
            let n = stream.read(&mut chunk).await?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        Ok::<_, std::io::Error>(buf)
    })
    .await
    .map_err(|_| conn_error(format!("timeout waiting for pdudaemon response from {url}")))?
    .map_err(|e| conn_error(format!("pdudaemon request {url} failed: {e}")))?;

    let line_end = response
        .windows(2)
        .position(|w| w == b"\r\n")
        .ok_or_else(|| conn_error(format!("no valid HTTP response from pdudaemon for {url}")))?;
    let status_line = String::from_utf8_lossy(&response[..line_end]);
    let mut parts = status_line.splitn(3, ' ');
    let (version, code, reason) = (parts.next(), parts.next(), parts.next().unwrap_or(""));
    let code: u16 = match (version, code.and_then(|c| c.parse().ok())) {
        (Some(v), Some(c)) if v.starts_with("HTTP/") => c,
        _ => {
            return Err(conn_error(format!("invalid HTTP response from pdudaemon for {url}: {status_line}")));
        }
    };
    match code {
        200..=299 => Ok(()),
        400..=499 => Err(http_error(format!("{code} Client Error: {reason} for url: {url}"))),
        500..=599 => Err(http_error(format!("{code} Server Error: {reason} for url: {url}"))),
        _ => Err(http_error(format!("unexpected HTTP status {code} {reason} for url: {url}"))),
    }
}

/// `raise_for_status()` failing in labgrid's PDUDaemonDriver.
fn http_error(msg: String) -> CliError {
    CliError::Exception(format!("requests.exceptions.HTTPError: {msg}"))
}

/// `requests.get()` failing to talk to pdudaemon. (The message is labrust's
/// own; requests' wording of the cause is not reproduced.)
fn conn_error(msg: String) -> CliError {
    CliError::Exception(format!("requests.exceptions.ConnectionError: {msg}"))
}

#[cfg(test)]
mod tests {
    use super::requote;

    #[test]
    fn requote_like_requests() {
        assert_eq!(requote("pdu-1"), "pdu-1");
        assert_eq!(requote("my pdu"), "my%20pdu");
        assert_eq!(requote("ä"), "%C3%A4");
        assert_eq!(requote("a_b.c~"), "a_b.c~");
    }
}
