//! Byte-stream connections to exporter-side services, either direct (TCP) or
//! through an SSH proxy host.
//!
//! labgrid's Python client sets up `ssh -L` port forwards through a
//! ControlMaster connection. We use `ssh -W host:port` instead, which tunnels
//! exactly one connection over ssh's stdin/stdout: the destination sees the
//! same connection from the proxy host, and there is no local port to race on.
//! The ssh options match labgrid's `SSHConnection`.

use std::io;
use std::pin::Pin;
use std::process::Stdio;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, Join, ReadBuf};
use tokio::net::TcpStream;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

use crate::util::join_host_port;

pub fn ssh_connect_timeout() -> u64 {
    std::env::var("LG_SSH_CONNECT_TIMEOUT")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(30)
}

/// The ssh options labgrid's `SSHConnection` uses (base options plus those of
/// its ControlMaster connection).
pub fn ssh_options() -> Vec<String> {
    vec![
        "-x".into(),
        "-o".into(),
        "LogLevel=ERROR".into(),
        "-o".into(),
        "PasswordAuthentication=no".into(),
        "-o".into(),
        format!("ConnectTimeout={}", ssh_connect_timeout()),
        // same as labgrid: never ask the user to confirm host keys
        "-o".into(),
        "StrictHostKeyChecking=yes".into(),
    ]
}

/// A connection tunnelled through `ssh -W`. The ssh process is killed when
/// this is dropped.
pub struct SshStream {
    _child: Child,
    io: Join<ChildStdout, ChildStdin>,
}

impl SshStream {
    pub fn spawn(proxy: &str, host: &str, port: u16) -> io::Result<SshStream> {
        let mut child = Command::new("ssh")
            .args(ssh_options())
            .arg("-W")
            .arg(join_host_port(host, port))
            .arg("--")
            .arg(proxy)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| io::Error::new(e.kind(), format!("failed to run ssh: {e}")))?;
        let stdin = child.stdin.take().expect("stdin is piped");
        let stdout = child.stdout.take().expect("stdout is piped");
        Ok(SshStream {
            _child: child,
            io: tokio::io::join(stdout, stdin),
        })
    }
}

impl AsyncRead for SshStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for SshStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Either a direct TCP connection or one through an SSH proxy.
pub enum Stream {
    Tcp(TcpStream),
    Ssh(Box<SshStream>),
}

impl Stream {
    pub async fn connect(host: &str, port: u16, proxy: Option<&str>) -> io::Result<Stream> {
        match proxy {
            Some(proxy) => Ok(Stream::Ssh(Box::new(SshStream::spawn(proxy, host, port)?))),
            None => {
                let s = TcpStream::connect((host, port)).await.map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!("failed to connect to {}: {e}", join_host_port(host, port)),
                    )
                })?;
                s.set_nodelay(true)?;
                Ok(Stream::Tcp(s))
            }
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Ssh(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Ssh(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_flush(cx),
            Stream::Ssh(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Ssh(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}
