//! `console` command: connects the terminal to a `NetworkSerialPort`
//! (ser2net on the exporter), like labgrid-client does via microcom.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::signal::unix::{signal, Signal, SignalKind};
use tokio::sync::mpsc;

use crate::error::CliError;
use crate::net::Stream;
use crate::session::{select_resource, Session, TargetResource};
use crate::telnet::Telnet;
use crate::util::{join_host_port, split_host_port};

/// Ctrl-] ends the console session.
const ESCAPE: u8 = 0x1d;
/// labgrid waits this long for the serial port to become available
const AVAIL_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub struct ConsoleOptions {
    pub name: Option<String>,
    pub loop_: bool,
    pub listenonly: bool,
    pub logfile: Option<PathBuf>,
}

enum Outcome {
    /// the user or a signal ended the session, with this exit code
    Quit(i32),
    /// the place was released while waiting
    Released,
    /// the connection could not be made or was closed
    Lost,
}

/// Puts the terminal into raw mode and restores it when dropped.
struct RawMode {
    saved: libc::termios,
}

impl RawMode {
    fn enable() -> std::io::Result<RawMode> {
        // SAFETY: termios is plain data; fd 0 is checked to be a tty by the caller.
        unsafe {
            let mut saved: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(0, &mut saved) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut raw = saved;
            libc::cfmakeraw(&mut raw);
            if libc::tcsetattr(0, libc::TCSANOW, &raw) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(RawMode { saved })
        }
    }
}

impl Drop for RawMode {
    fn drop(&mut self) {
        // SAFETY: restores the attributes saved in enable().
        unsafe {
            libc::tcsetattr(0, libc::TCSANOW, &self.saved);
        }
    }
}

struct Io {
    raw: bool,
    input: Option<mpsc::UnboundedReceiver<Vec<u8>>>,
    sigterm: Signal,
    sigint: Signal,
    sighup: Signal,
    log: Option<File>,
    /// input typed while not connected, sent once connected (as it would be
    /// when microcom starts and reads stdin)
    pending: Vec<u8>,
}

enum Event {
    Input(Vec<u8>),
    InputClosed,
    Signal(i32),
}

impl Io {
    /// Status message on stderr; in raw mode a newline needs an explicit CR.
    fn msg(&self, text: &str) {
        let nl = if self.raw { "\r\n" } else { "\n" };
        let mut err = std::io::stderr().lock();
        let _ = write!(err, "{}{nl}", text.replace('\n', nl));
        let _ = err.flush();
    }

    async fn next(&mut self) -> Event {
        let input = async {
            match self.input.as_mut() {
                Some(rx) => rx.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            data = input => match data {
                Some(d) => Event::Input(d),
                None => Event::InputClosed,
            },
            // exit codes as for labgrid-client: SIGTERM exits cleanly,
            // SIGINT like KeyboardInterrupt, SIGHUP like the default action
            _ = self.sigterm.recv() => Event::Signal(0),
            _ = self.sigint.recv() => Event::Signal(1),
            _ = self.sighup.recv() => Event::Signal(128 + libc::SIGHUP),
        }
    }

    /// Wait for the user to quit while not connected; other input is kept
    /// for the next connection.
    async fn quit_requested(&mut self) -> i32 {
        loop {
            match self.next().await {
                Event::Input(d) if self.raw && d.contains(&ESCAPE) => return 0,
                Event::Input(d) => self.pending.extend_from_slice(&d),
                Event::InputClosed => self.input = None,
                Event::Signal(code) => return code,
            }
        }
    }
}

fn spawn_stdin_reader() -> mpsc::UnboundedReceiver<Vec<u8>> {
    let (tx, rx) = mpsc::unbounded_channel();
    // A plain thread: a blocking read on stdin cannot be cancelled. The
    // process exits via std::process::exit, which does not wait for it.
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        let mut buf = [0u8; 1024];
        loop {
            match stdin.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if tx.send(buf[..n].to_vec()).is_err() {
                        break;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    });
    rx
}

pub async fn console(
    session: &Session,
    place: Option<&str>,
    opts: ConsoleOptions,
    force_proxy: Option<&str>,
) -> Result<i32, CliError> {
    let place = session.get_acquired_place(place)?;
    let resources = session.target_resources(&place)?;
    let res = select_resource(&resources, "NetworkSerialPort", opts.name.as_deref(), &place.name)?
        .clone();

    let log = match &opts.logfile {
        Some(path) => Some(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| CliError::User(format!("cannot open log file {}: {e}", path.display())))?,
        ),
        None => None,
    };

    let sig = |kind| {
        signal(kind).map_err(|e| CliError::User(format!("cannot install signal handler: {e}")))
    };
    // SAFETY: isatty only inspects the file descriptor.
    let is_tty = unsafe { libc::isatty(0) } == 1;
    let raw = !opts.listenonly && is_tty;
    let mut io = Io {
        raw,
        input: None,
        sigterm: sig(SignalKind::terminate())?,
        sigint: sig(SignalKind::interrupt())?,
        sighup: sig(SignalKind::hangup())?,
        log,
        pending: Vec::new(),
    };
    // Declared after `io`, so the terminal is restored before anything is
    // printed by the caller.
    let _raw_mode = if raw {
        Some(RawMode::enable().map_err(|e| CliError::User(format!("cannot set terminal to raw mode: {e}")))?)
    } else {
        None
    };
    if !opts.listenonly {
        io.input = Some(spawn_stdin_reader());
    }

    loop {
        match attempt(session, &place.name, &res, &opts, force_proxy, &mut io).await? {
            Outcome::Quit(code) => return Ok(code),
            Outcome::Released => return Ok(0),
            Outcome::Lost => {
                if !opts.loop_ {
                    return Ok(1);
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            code = io.quit_requested() => return Ok(code),
        }
    }
}

async fn attempt(
    session: &Session,
    place_name: &str,
    res: &TargetResource,
    opts: &ConsoleOptions,
    force_proxy: Option<&str>,
    io: &mut Io,
) -> Result<Outcome, CliError> {
    // wait for the serial port to be available (forever with --loop)
    let timeout = if opts.loop_ { None } else { Some(AVAIL_TIMEOUT) };
    let entry = tokio::select! {
        entry = session.await_resource(res, timeout) => entry?,
        code = io.quit_requested() => return Ok(Outcome::Quit(code)),
    };

    let current = session.place_by_name(place_name);
    if current.as_ref().is_none_or(|p| p.acquired.is_none()) {
        io.msg("place released");
        return Ok(Outcome::Released);
    }

    let bad = |what: &str| CliError::Server(format!("NetworkSerialPort {} has an invalid {what}", res.path));
    let host_param = entry.param("host").and_then(|v| v.as_str()).ok_or_else(|| bad("host"))?;
    let (host, host_port) = split_host_port(host_param).map_err(CliError::Server)?;
    let port = match host_port {
        Some(p) => p,
        None => {
            let p = entry
                .param("port")
                .ok_or_else(|| CliError::Server(format!("Port is not set for NetworkSerialPort {}", res.path)))?;
            p.as_u64().and_then(|p| u16::try_from(p).ok()).ok_or_else(|| bad("port"))?
        }
    };
    let speed = match entry.param("speed") {
        None => 115200,
        Some(v) => v.as_u64().and_then(|s| u32::try_from(s).ok()).ok_or_else(|| bad("speed"))?,
    };
    let rfc2217 = match entry.param("protocol") {
        None => true,
        Some(v) => match v.as_str() {
            Some("rfc2217") => true,
            Some("raw") => false,
            _ => return Err(bad("protocol")),
        },
    };
    let proxy = entry.proxy(force_proxy)?;

    io.msg(&format!(
        "connecting to {} '{}' ({}) at {} ({}{}){}",
        res.path.cls,
        res.name,
        res.path,
        join_host_port(&host, port),
        if rfc2217 { "rfc2217" } else { "raw" },
        proxy.as_deref().map(|p| format!(" via {p}")).unwrap_or_default(),
        if io.raw { ", press Ctrl-] to exit" } else { "" },
    ));

    let stream = tokio::select! {
        s = tokio::time::timeout(CONNECT_TIMEOUT, Stream::connect(&host, port, proxy.as_deref())) => s,
        code = io.quit_requested() => return Ok(Outcome::Quit(code)),
    };
    let stream = match stream {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            io.msg(&e.to_string());
            return Ok(Outcome::Lost);
        }
        Err(_) => {
            io.msg("timeout connecting to serial port");
            return Ok(Outcome::Lost);
        }
    };
    let (mut rd, mut wr) = tokio::io::split(stream);

    let mut telnet = None;
    if rfc2217 {
        let (t, init) = Telnet::new(speed);
        telnet = Some(t);
        if wr.write_all(&init).await.is_err() {
            io.msg("connection lost");
            return Ok(Outcome::Lost);
        }
    }

    if !io.pending.is_empty() {
        let pending = std::mem::take(&mut io.pending);
        let mut out = Vec::new();
        match telnet.as_ref() {
            Some(t) => t.encode(&pending, &mut out),
            None => out.extend_from_slice(&pending),
        }
        if wr.write_all(&out).await.is_err() {
            io.msg("connection lost");
            return Ok(Outcome::Lost);
        }
    }

    let mut check = tokio::time::interval(Duration::from_secs(1));
    check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buf = vec![0u8; 16384];
    let mut data = Vec::new();
    let mut reply = Vec::new();
    let mut out = Vec::new();

    loop {
        tokio::select! {
            r = rd.read(&mut buf) => {
                let n = match r {
                    Ok(0) | Err(_) => {
                        io.msg("connection lost");
                        return Ok(Outcome::Lost);
                    }
                    Ok(n) => n,
                };
                data.clear();
                reply.clear();
                match telnet.as_mut() {
                    Some(t) => t.receive(&buf[..n], &mut data, &mut reply),
                    None => data.extend_from_slice(&buf[..n]),
                }
                if !data.is_empty() {
                    let mut stdout = std::io::stdout().lock();
                    let _ = stdout.write_all(&data);
                    let _ = stdout.flush();
                    if let Some(log) = io.log.as_mut()
                        && let Err(e) = log.write_all(&data) {
                            io.log = None;
                            io.msg(&format!("writing log file failed, logging stopped: {e}"));
                        }
                }
                if !reply.is_empty() && wr.write_all(&reply).await.is_err() {
                    io.msg("connection lost");
                    return Ok(Outcome::Lost);
                }
            }
            ev = io.next() => match ev {
                Event::Input(input) => {
                    let (send, quit) = match input.iter().position(|&b| io.raw && b == ESCAPE) {
                        Some(i) => (&input[..i], true),
                        None => (&input[..], false),
                    };
                    out.clear();
                    match telnet.as_ref() {
                        Some(t) => t.encode(send, &mut out),
                        None => out.extend_from_slice(send),
                    }
                    if !out.is_empty() && wr.write_all(&out).await.is_err() {
                        io.msg("connection lost");
                        return Ok(Outcome::Lost);
                    }
                    if quit {
                        let _ = wr.flush().await;
                        return Ok(Outcome::Quit(0));
                    }
                }
                Event::InputClosed => io.input = None,
                Event::Signal(code) => return Ok(Outcome::Quit(code)),
            },
            _ = check.tick() => {
                // stop if the place was released or we lost access to it
                match session.place_by_name(place_name) {
                    Some(p) => session.check_allowed(&p)?,
                    None => return Err(CliError::User(format!("place {place_name} was deleted"))),
                }
            }
        }
    }
}
