//! End-to-end tests: run the labrust binary against a fake coordinator that
//! implements the labgrid gRPC protocol like labgrid-coordinator does, plus a
//! fake ser2net (telnet/RFC 2217) and a fake pdudaemon.

#![allow(clippy::all, deprecated, dead_code)]

mod pb {
    tonic::include_proto!("labgrid");
}

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pb::coordinator_server::{Coordinator, CoordinatorServer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{TcpListenerStream, UnboundedReceiverStream};
use tonic::{Request, Response, Status, Streaming};

// ---------------------------------------------------------------------------
// fake coordinator
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CoordState {
    places: HashMap<String, pb::Place>,
    resources: Vec<pb::Resource>,
    clients: Vec<mpsc::UnboundedSender<Result<pb::ClientOutMessage, Status>>>,
    /// identities seen in metadata (x-lg-hostname/x-lg-name) of stream calls
    stream_identities: Vec<(String, String, String)>,
    startups: Vec<String>,
    calls: Vec<String>,
}

#[derive(Clone, Default)]
struct FakeCoordinator {
    st: Arc<Mutex<CoordState>>,
}

fn identity<T>(req: &Request<T>) -> Option<String> {
    let md = req.metadata();
    let host = md.get("x-lg-hostname")?.to_str().ok()?.to_string();
    match md.get("x-lg-name").and_then(|n| n.to_str().ok()) {
        Some(name) => Some(format!("{host}/{name}")),
        None => Some(host),
    }
}

fn place_update(p: &pb::Place) -> pb::ClientOutMessage {
    pb::ClientOutMessage {
        sync: None,
        updates: vec![pb::UpdateResponse { kind: Some(pb::update_response::Kind::Place(p.clone())) }],
    }
}

fn res_path(r: &pb::Resource) -> String {
    let p = r.path.as_ref().unwrap();
    format!("{}/{}/{}/{}", p.exporter_name.as_deref().unwrap_or(""), p.group_name, r.cls, p.resource_name)
}

impl FakeCoordinator {
    fn broadcast(&self, msg: pb::ClientOutMessage) {
        let st = self.st.lock().unwrap();
        for c in &st.clients {
            let _ = c.send(Ok(msg.clone()));
        }
    }

    fn add_place(&self, place: pb::Place) {
        self.st.lock().unwrap().places.insert(place.name.clone(), place);
    }

    fn add_resource(&self, r: pb::Resource) {
        self.st.lock().unwrap().resources.push(r);
    }

    /// release a place behind the client's back
    fn force_release(&self, name: &str) {
        let p = {
            let mut st = self.st.lock().unwrap();
            let p = st.places.get_mut(name).unwrap();
            p.acquired = None;
            p.acquired_resources.clear();
            p.clone()
        };
        self.broadcast(place_update(&p));
    }

    fn set_avail(&self, idx: usize, avail: bool) {
        let r = {
            let mut st = self.st.lock().unwrap();
            st.resources[idx].avail = avail;
            st.resources[idx].clone()
        };
        self.broadcast(pb::ClientOutMessage {
            sync: None,
            updates: vec![pb::UpdateResponse { kind: Some(pb::update_response::Kind::Resource(r)) }],
        });
    }
}

#[tonic::async_trait]
impl Coordinator for FakeCoordinator {
    async fn client_stream(
        &self,
        request: Request<Streaming<pb::ClientInMessage>>,
    ) -> Result<Response<std::pin::Pin<Box<dyn tokio_stream::Stream<Item = Result<pb::ClientOutMessage, Status>> + Send + 'static>>>, Status> {
        {
            let md = request.metadata();
            let get = |k: &str| md.get(k).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
            self.st.lock().unwrap().stream_identities.push((
                get("x-lg-hostname"),
                get("x-lg-name"),
                get("x-lg-user-agent"),
            ));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let mut input = request.into_inner();
        let me = self.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = input.message().await {
                use pb::client_in_message::Kind;
                match msg.kind {
                    Some(Kind::Sync(s)) => {
                        let _ = tx.send(Ok(pb::ClientOutMessage { sync: Some(s), updates: vec![] }));
                    }
                    Some(Kind::Startup(s)) => me.st.lock().unwrap().startups.push(s.name),
                    Some(Kind::Subscribe(s)) => {
                        let st = me.st.lock().unwrap();
                        let updates = match s.kind {
                            Some(pb::subscribe::Kind::AllPlaces(true)) => st
                                .places
                                .values()
                                .map(|p| pb::UpdateResponse {
                                    kind: Some(pb::update_response::Kind::Place(p.clone())),
                                })
                                .collect(),
                            Some(pb::subscribe::Kind::AllResources(true)) => st
                                .resources
                                .iter()
                                .map(|r| pb::UpdateResponse {
                                    kind: Some(pb::update_response::Kind::Resource(r.clone())),
                                })
                                .collect(),
                            _ => vec![],
                        };
                        drop(st);
                        let _ = tx.send(Ok(pb::ClientOutMessage { sync: None, updates }));
                        me.st.lock().unwrap().clients.push(tx.clone());
                    }
                    None => {}
                }
            }
        });
        Ok(Response::new(Box::pin(UnboundedReceiverStream::new(rx))))
    }

    async fn acquire_place(
        &self,
        request: Request<pb::AcquirePlaceRequest>,
    ) -> Result<Response<pb::AcquirePlaceResponse>, Status> {
        let who = identity(&request).ok_or_else(|| Status::failed_precondition("no identity"))?;
        let name = request.into_inner().placename;
        let p = {
            let mut st = self.st.lock().unwrap();
            st.calls.push(format!("acquire {name} by {who}"));
            let resources = st.resources.clone();
            let p = st
                .places
                .get_mut(&name)
                .ok_or_else(|| Status::invalid_argument(format!("Place {name} does not exist")))?;
            if p.acquired.is_some() {
                return Err(Status::failed_precondition(format!("Place {name} is already acquired")));
            }
            p.acquired = Some(who);
            p.acquired_resources = resources
                .iter()
                .filter(|r| {
                    let rp = res_path(r);
                    let parts: Vec<&str> = rp.split('/').collect();
                    p.matches.iter().any(|m| {
                        m.exporter == parts[0]
                            && m.group == parts[1]
                            && m.cls == parts[2]
                            && m.name.as_deref().is_none_or(|n| n == parts[3])
                    })
                })
                .map(res_path)
                .collect();
            p.clone()
        };
        self.broadcast(place_update(&p));
        Ok(Response::new(pb::AcquirePlaceResponse {}))
    }

    async fn release_place(
        &self,
        request: Request<pb::ReleasePlaceRequest>,
    ) -> Result<Response<pb::ReleasePlaceResponse>, Status> {
        let who = identity(&request).unwrap_or_default();
        let name = request.into_inner().placename;
        let p = {
            let mut st = self.st.lock().unwrap();
            st.calls.push(format!("release {name} by {who}"));
            let p = st
                .places
                .get_mut(&name)
                .ok_or_else(|| Status::invalid_argument(format!("Place {name} does not exist")))?;
            if p.acquired.is_none() {
                return Err(Status::failed_precondition(format!("Place {name} is not acquired")));
            }
            p.acquired = None;
            p.acquired_resources.clear();
            p.clone()
        };
        self.broadcast(place_update(&p));
        Ok(Response::new(pb::ReleasePlaceResponse {}))
    }
}

async fn start_coordinator(c: FakeCoordinator) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(CoordinatorServer::new(c))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    addr.to_string()
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

fn sv(s: &str) -> pb::MapValue {
    pb::MapValue { kind: Some(pb::map_value::Kind::StringValue(s.into())) }
}
fn uv(u: u64) -> pb::MapValue {
    pb::MapValue { kind: Some(pb::map_value::Kind::UintValue(u)) }
}
fn bv(b: bool) -> pb::MapValue {
    pb::MapValue { kind: Some(pb::map_value::Kind::BoolValue(b)) }
}

fn resource(group: &str, cls: &str, name: &str, params: Vec<(&str, pb::MapValue)>) -> pb::Resource {
    pb::Resource {
        path: Some(pb::resource::Path {
            exporter_name: Some("exp".into()),
            group_name: group.into(),
            resource_name: name.into(),
        }),
        cls: cls.into(),
        params: params.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        extra: [("proxy".to_string(), sv("exp.example")), ("proxy_required".to_string(), bv(false))]
            .into_iter()
            .collect(),
        acquired: String::new(),
        avail: true,
    }
}

fn mtch(group: &str, cls: &str, rename: Option<&str>) -> pb::ResourceMatch {
    pb::ResourceMatch {
        exporter: "exp".into(),
        group: group.into(),
        cls: cls.into(),
        name: None,
        rename: rename.map(Into::into),
    }
}

fn place(name: &str, matches: Vec<pb::ResourceMatch>) -> pb::Place {
    pb::Place { name: name.into(), matches, ..Default::default() }
}

struct Out {
    code: i32,
    stdout_raw: Vec<u8>,
    stdout: String,
    stderr: String,
}

async fn run(coord: &str, args: &[&str], stdin: &[u8]) -> Out {
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_labrust"))
        .args(args)
        .env("LG_COORDINATOR", coord)
        .env("LG_USERNAME", "alice")
        .env("LG_HOSTNAME", "box")
        .env("TZ", "UTC")
        .env_remove("LG_PLACE")
        .env_remove("LG_PROXY")
        .env_remove("LG_COORDINATOR_TLS")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut sin = child.stdin.take().unwrap();
    sin.write_all(stdin).await.unwrap();
    // keep stdin open: a closed stdin must not end the console
    let out = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .expect("labrust timed out")
        .unwrap();
    drop(sin);
    Out {
        code: out.status.code().unwrap_or(-1),
        stdout_raw: out.stdout.clone(),
        stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

/// Coordinator with place "board" (alias "brd"): a serial port, a pdudaemon
/// port; and place "other" with only a non-pdudaemon power port.
async fn setup(ser2net_port: u16, pdu_port: u16) -> (FakeCoordinator, String) {
    let c = FakeCoordinator::default();
    c.add_resource(resource(
        "g",
        "NetworkSerialPort",
        "serial",
        vec![("host", sv("127.0.0.1")), ("port", uv(ser2net_port as u64)), ("speed", uv(57600))],
    ));
    c.add_resource(resource(
        "g",
        "PDUDaemonPort",
        "pdu",
        vec![("host", sv(&format!("127.0.0.1:{pdu_port}"))), ("pdu", sv("my pdu")), ("index", sv("3"))],
    ));
    c.add_resource(resource(
        "h",
        "NetworkPowerPort",
        "NetworkPowerPort",
        vec![("model", sv("gude")), ("host", sv("x")), ("index", sv("1"))],
    ));
    let mut board = place("board", vec![mtch("g", "NetworkSerialPort", Some("console")), mtch("g", "PDUDaemonPort", None)]);
    board.aliases = vec!["brd".into()];
    board.comment = "test board".into();
    c.add_place(board);
    c.add_place(place("other", vec![mtch("h", "NetworkPowerPort", None)]));
    let addr = start_coordinator(c.clone()).await;
    (c, addr)
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn places_acquire_release() {
    let (c, addr) = setup(1, 1).await;

    let o = run(&addr, &["places"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(o.stdout.contains("board (brd)"), "{}", o.stdout);
    assert!(o.stdout.contains("test board"));
    assert!(o.stdout.contains("other"));

    // identity metadata and the legacy startup message
    {
        let st = c.st.lock().unwrap();
        let (host, name, ua) = &st.stream_identities[0];
        assert_eq!((host.as_str(), name.as_str()), ("box", "alice"));
        assert!(ua.starts_with("labrust "));
        assert_eq!(st.startups[0], "box/alice");
    }

    let o = run(&addr, &["-p", "missing", "acquire"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("place pattern missing matches nothing"), "{}", o.stderr);

    let o = run(&addr, &["-p", "o", "acquire"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("matches multiple places (board, other)"), "{}", o.stderr);

    let o = run(&addr, &["-p", "brd", "lock"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(o.stdout.trim(), "acquired place board");
    assert_eq!(c.st.lock().unwrap().calls, vec!["acquire board by box/alice"]);

    let o = run(&addr, &["-p", "board", "acquire"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("You have already acquired place board."), "{}", o.stderr);

    let o = run(&addr, &["places", "-a"], b"").await;
    assert!(o.stdout.contains("board") && !o.stdout.contains("other"), "{}", o.stdout);

    let o = run(&addr, &["-p", "board", "unlock"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(o.stdout.trim(), "released place board");

    let o = run(&addr, &["-p", "board", "release"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("place board is not acquired"), "{}", o.stderr);
}

#[tokio::test]
async fn command_aliases_and_option_abbreviations() {
    let (pdu_port, reqs) = fake_pdudaemon("200 OK").await;
    let (c, addr) = setup(1, pdu_port).await;

    // command aliases, as in labgrid-client
    let o = run(&addr, &["p"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(o.stdout.contains("board (brd)"), "{}", o.stdout);

    // unambiguous long-option prefixes, as with argparse's allow_abbrev
    let o = run(&addr, &["--pla", "board", "lock", "--allow"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(o.stdout.trim(), "acquired place board");

    let o = run(&addr, &["--place", "board", "pw", "cycle", "--del", "2"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    let first = reqs.lock().unwrap()[0].lines().next().unwrap().to_string();
    assert_eq!(first, "GET /power/control/reboot?hostname=my%20pdu&port=3&delay=2 HTTP/1.1");

    c.st.lock().unwrap().places.get_mut("board").unwrap().acquired = Some("otherhost/bob".into());
    let o = run(&addr, &["-p", "board", "unlock", "--ki"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(o.stdout.contains("released place board"), "{}", o.stdout);

    // ambiguous prefixes (--place/--proxy) and abbreviated commands are rejected
    let o = run(&addr, &["--p", "board", "places"], b"").await;
    assert_eq!(o.code, 2, "{}", o.stderr);
    let o = run(&addr, &["pla"], b"").await;
    assert_eq!(o.code, 2, "{}", o.stderr);
}

#[tokio::test]
async fn closed_stdout_ends_quietly() {
    use std::os::unix::process::ExitStatusExt;
    let (_c, addr) = setup(1, 1).await;
    let (rd, wr) = std::io::pipe().unwrap();
    drop(rd);
    let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_labrust"))
        .args(["places"])
        .env("LG_COORDINATOR", &addr)
        .env_remove("LG_PROXY")
        .stdin(Stdio::null())
        .stdout(wr)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
        .wait_with_output()
        .await
        .unwrap();
    assert_eq!(out.status.signal(), Some(libc::SIGPIPE), "{:?}", out);
    assert!(out.stderr.is_empty(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn resources_listing() {
    let (c, addr) = setup(1, 1).await;
    {
        let mut st = c.st.lock().unwrap();
        st.resources[1].acquired = "board".into(); // pdu
        let board = st.places.get_mut("board").unwrap();
        board.created = 1600000000.0;
        board.changed = 1700000000.5;
        board.tags = [("b".to_string(), "2".to_string()), ("a".to_string(), "1".to_string())].into();
        st.places.get_mut("other").unwrap().changed = 1650000000.0;
    }

    // sorted by exporter, group and resource name; the alias works too
    let o = run(&addr, &["r"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(o.stdout, "exp/g/PDUDaemonPort\nexp/g/NetworkSerialPort\nexp/h/NetworkPowerPort\n");

    for (args, want) in [
        (&["resources", "-a"][..], "exp/g/PDUDaemonPort\n"),
        (&["resources", "-e", "nope"], ""),
        (&["resources", "-e", "exp", "*/h/*"], "exp/h/NetworkPowerPort\n"),
        (&["resources", "exp/g/*/ser*"], "exp/g/NetworkSerialPort\n"),
        (&["resources", "exp/g/*/"], "exp/g/PDUDaemonPort\nexp/g/NetworkSerialPort\n"),
    ] {
        let o = run(&addr, args, b"").await;
        assert_eq!((o.code, o.stdout.as_str()), (0, want), "{args:?}: {}", o.stderr);
    }

    let o = run(&addr, &["resources", "exp/g"], b"").await;
    assert_eq!(o.code, 1);
    assert_eq!(o.stderr, "labrust: Error: invalid pattern format 'exp/g' (use 'exporter/group/cls/name')\n");

    // -v: details as pprint.pformat() of the resource (from Python 3.13)
    let o = run(&addr, &["-v", "resources", "*/*/PDUDaemonPort"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(
        o.stdout,
        "Exporter 'exp':
  Group 'g' (exp/g/*):
    Resource 'pdu' (exp/g/PDUDaemonPort[/pdu]):
      {'acquired': 'board',
       'avail': True,
       'cls': 'PDUDaemonPort',
       'params': {'extra': {'proxy': 'exp.example', 'proxy_required': False},
                  'host': '127.0.0.1:1',
                  'index': '3',
                  'pdu': 'my pdu'}}
"
    );

    // unavailable resources only show with -vv
    c.set_avail(2, false);
    let o = run(&addr, &["resources", "*/h/*"], b"").await;
    assert_eq!(o.stdout, "");
    let o = run(&addr, &["-vv", "resources", "*/h/*"], b"").await;
    assert_eq!(
        o.stdout,
        "Exporter 'exp':
  Group 'h' (exp/h/*):
    Resource 'NetworkPowerPort' (exp/h/NetworkPowerPort[/NetworkPowerPort]):
      {'acquired': None,
       'avail': False,
       'cls': 'NetworkPowerPort',
       'params': {'extra': {'proxy': 'exp.example', 'proxy_required': False},
                  'host': 'x',
                  'index': '1',
                  'model': 'gude'}}
"
    );

    // oldest matched place change first
    let o = run(&addr, &["-vv", "resources", "--sort-by-matched-place-change"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(
        o.stdout,
        format!(
            "{:<50} other: 2022-04-15\n{:<50} board: 2023-11-14\n{:<50} board: 2023-11-14\n",
            "exp/h/NetworkPowerPort", "exp/g/PDUDaemonPort", "exp/g/NetworkSerialPort"
        )
    );

    // places -v: labgrid's Place.show()
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);
    let o = run(&addr, &["-v", "places", "--sort-last-changed"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert_eq!(
        o.stdout,
        "Place 'other':
  matches:
    exp/h/NetworkPowerPort
  acquired: None
  acquired resources:
  created: 1970-01-01 00:00:00
  changed: 2022-04-15 05:20:00
Place 'board':
  aliases: brd
  comment: test board
  tags: a=1, b=2
  matches:
    exp/g/NetworkSerialPort -> console
    exp/g/PDUDaemonPort
  acquired: box/alice
  acquired resources:
    exp/g/NetworkSerialPort/serial -> console
    exp/g/PDUDaemonPort/pdu
  created: 2020-09-13 12:26:40
  changed: 2023-11-14 22:13:20.500000
"
    );
}

#[tokio::test]
async fn acquire_by_other_user_and_kick() {
    let (c, addr) = setup(1, 1).await;
    {
        let mut st = c.st.lock().unwrap();
        st.places.get_mut("board").unwrap().acquired = Some("otherhost/bob".into());
    }
    let o = run(&addr, &["-p", "board", "acquire"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("Place board is already acquired by otherhost/bob"), "{}", o.stderr);

    let o = run(&addr, &["-p", "board", "power", "on"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("not acquired by your user, acquired by bob"), "{}", o.stderr);

    let o = run(&addr, &["-p", "board", "release"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("use --kick"), "{}", o.stderr);

    let o = run(&addr, &["-p", "board", "release", "-k"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(o.stdout.contains("warning: kicking user (otherhost/bob)"));
}

#[tokio::test]
async fn unmatched_resources_block_acquire() {
    let (c, addr) = setup(1, 1).await;
    c.add_place(place("ghost", vec![mtch("nope", "NetworkSerialPort", None)]));
    let o = run(&addr, &["-p", "ghost", "acquire"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("Match exp/nope/NetworkSerialPort has no matching remote resource"), "{}", o.stderr);
    let o = run(&addr, &["-p", "ghost", "acquire", "--allow-unmatched"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
}

/// fake pdudaemon: records request heads, answers with the given status
async fn fake_pdudaemon(status: &'static str) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let reqs = Arc::new(Mutex::new(Vec::new()));
    let r = reqs.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = s.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            r.lock().unwrap().push(String::from_utf8_lossy(&buf).into_owned());
            let body = "Response accepted";
            let resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            s.write_all(resp.as_bytes()).await.unwrap();
        }
    });
    (port, reqs)
}

#[tokio::test]
async fn power_pdudaemon() {
    let (pdu_port, reqs) = fake_pdudaemon("200 OK").await;
    let (_c, addr) = setup(1, pdu_port).await;

    let o = run(&addr, &["-p", "board", "power", "on"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("place board is not acquired"), "{}", o.stderr);

    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);

    for args in [&["power", "on"][..], &["pw", "off"], &["power", "cycle"], &["power", "cycle", "-t", "2.1"]] {
        let mut a = vec!["-p", "board"];
        a.extend_from_slice(args);
        let o = run(&addr, &a, b"").await;
        assert_eq!(o.code, 0, "{args:?}: {}", o.stderr);
    }
    let reqs = reqs.lock().unwrap().clone();
    let lines: Vec<&str> = reqs.iter().map(|r| r.lines().next().unwrap()).collect();
    assert_eq!(
        lines,
        vec![
            "GET /power/control/on?hostname=my%20pdu&port=3 HTTP/1.1",
            "GET /power/control/off?hostname=my%20pdu&port=3 HTTP/1.1",
            "GET /power/control/reboot?hostname=my%20pdu&port=3&delay=5 HTTP/1.1",
            "GET /power/control/reboot?hostname=my%20pdu&port=3&delay=3 HTTP/1.1",
        ]
    );
    assert!(reqs[0].contains(&format!("\r\nHost: 127.0.0.1:{pdu_port}\r\n")));

    // labgrid-client dies with a traceback (exit code 2) ending in this line
    let o = run(&addr, &["-p", "board", "power", "get"], b"").await;
    assert_eq!(o.code, 2);
    assert_eq!(o.stderr, "NotImplementedError: pdudaemon does not support retrieving the port's state\n");

    let o = run(&addr, &["-p", "board", "power", "on", "-n", "nope"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("no compatible resource"), "{}", o.stderr);

    let o = run(&addr, &["-p", "board", "power", "on", "-n", "pdu"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
}

#[tokio::test]
async fn power_http_error_and_unsupported_class() {
    let (pdu_port, _) = fake_pdudaemon("503 Service Unavailable").await;
    let (_c, addr) = setup(1, pdu_port).await;
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);
    let o = run(&addr, &["-p", "board", "power", "on"], b"").await;
    assert_eq!(o.code, 2);
    assert!(
        o.stderr.starts_with(&format!(
            "requests.exceptions.HTTPError: 503 Server Error: Service Unavailable for url: http://127.0.0.1:{pdu_port}/power/control/on?"
        )),
        "{}",
        o.stderr
    );

    assert_eq!(run(&addr, &["-p", "other", "acquire"], b"").await.code, 0);
    let o = run(&addr, &["-p", "other", "power", "on"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("is a NetworkPowerPort, but only PDUDaemonPort is supported"), "{}", o.stderr);
}

/// fake ser2net with telnet(rfc2217): negotiates like ser2net, echoes data
/// upper-cased, and closes the connection after `close_after` data bytes.
async fn fake_ser2net(close_after: usize) -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let raw_in = Arc::new(Mutex::new(Vec::new()));
    let r = raw_in.clone();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = listener.accept().await.unwrap();
            let r = r.clone();
            tokio::spawn(async move {
                // ser2net offers these first
                s.write_all(&[255, 251, 3, 255, 251, 1, 255, 253, 0, 255, 251, 0, 255, 253, 44]).await.unwrap();
                s.write_all(b"login: ").await.unwrap();
                let mut data = 0usize;
                let mut chunk = [0u8; 1024];
                let mut iac = 0u8; // bytes of an IAC sequence to skip
                let mut in_sb = false;
                let mut saw_sb = false;
                loop {
                    let n = match s.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    r.lock().unwrap().extend_from_slice(&chunk[..n]);
                    let mut echo = Vec::new();
                    let mut i = 0;
                    while i < n {
                        let b = chunk[i];
                        if iac > 0 {
                            iac -= 1;
                        } else if in_sb {
                            if b == 255 && chunk.get(i + 1) == Some(&240) {
                                in_sb = false;
                                i += 1;
                            }
                        } else if b == 255 {
                            match chunk[i + 1] {
                                250 => {
                                    in_sb = true;
                                    saw_sb = true;
                                    i += 1;
                                }
                                255 => {
                                    echo.push(255);
                                    echo.push(255);
                                    data += 1;
                                    i += 1;
                                }
                                _ => iac = 2, // skip verb + option
                            }
                        } else {
                            echo.push(b.to_ascii_uppercase());
                            data += 1;
                        }
                        i += 1;
                    }
                    s.write_all(&echo).await.unwrap();
                    if data >= close_after && saw_sb {
                        return;
                    }
                }
            });
        }
    });
    (port, raw_in)
}

#[tokio::test]
async fn console_rfc2217() {
    let (ser_port, raw_in) = fake_ser2net(6).await;
    let (_c, addr) = setup(ser_port, 1).await;
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);

    let log = std::env::temp_dir().join(format!("labrust-test-{}.log", std::process::id()));
    let _ = std::fs::remove_file(&log);
    let o = run(
        &addr,
        &["-p", "board", "console", "--logfile", log.to_str().unwrap()],
        b"ab\xffcd\n",
    )
    .await;
    // the fake closes the connection after 6 bytes: "connection lost"
    assert_eq!(o.code, 1, "{}", o.stderr);
    assert!(o.stderr.contains("connecting to NetworkSerialPort 'console'"), "{}", o.stderr);
    assert!(o.stderr.contains("connection lost"), "{}", o.stderr);
    assert_eq!(o.stdout_raw, b"login: AB\xffCD\n");
    let logged = std::fs::read(&log).unwrap();
    assert_eq!(logged, b"login: AB\xffCD\n");
    let _ = std::fs::remove_file(&log);

    let sent = raw_in.lock().unwrap().clone();
    // initial negotiation, then SET-BAUDRATE 57600 once COM-PORT is enabled
    assert!(sent.starts_with(&[255, 251, 0, 255, 251, 3, 255, 251, 44, 255, 253, 0, 255, 253, 3]), "{sent:?}");
    let baud = [255, 250, 44, 1, 0, 0, 0xE1, 0x00, 255, 240];
    assert!(sent.windows(baud.len()).any(|w| w == baud), "{sent:?}");
    // data with 0xff escaped
    let data = b"ab\xff\xffcd\n";
    assert!(sent.windows(data.len()).any(|w| w == data), "{sent:?}");
}

#[tokio::test]
async fn console_stops_when_place_released() {
    let (ser_port, _) = fake_ser2net(usize::MAX).await;
    let (c, addr) = setup(ser_port, 1).await;
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);
    let c2 = c.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        c2.force_release("board");
    });
    let o = run(&addr, &["-p", "board", "console"], b"").await;
    assert_eq!(o.code, 1, "{}", o.stderr);
    assert!(o.stdout.starts_with("login: "), "{}", o.stdout);
    assert!(o.stderr.contains("labrust: Error: place board is not acquired"), "{}", o.stderr);
}

#[tokio::test]
async fn console_waits_for_availability() {
    let (ser_port, _) = fake_ser2net(2).await;
    let (c, addr) = setup(ser_port, 1).await;
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);
    c.set_avail(0, false);
    let c2 = c.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        c2.set_avail(0, true);
    });
    let o = run(&addr, &["-p", "board", "con"], b"xy").await;
    assert!(o.stdout.contains("login: XY"), "{} / {}", o.stdout, o.stderr);

    // not available within 10s: error
    c.set_avail(0, false);
    let o = run(&addr, &["-p", "board", "console"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("is not available"), "{}", o.stderr);
}

#[tokio::test]
async fn console_raw_protocol_and_loop() {
    // a raw TCP serial port: no telnet negotiation must be sent
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let got = Arc::new(Mutex::new(Vec::new()));
    let g = got.clone();
    tokio::spawn(async move {
        // two connections, to exercise --loop
        for i in 0..2 {
            let (mut s, _) = listener.accept().await.unwrap();
            s.write_all(format!("conn{i}").as_bytes()).await.unwrap();
            s.write_all(b"\xff\n").await.unwrap();
            let mut buf = [0u8; 64];
            let n = s.read(&mut buf).await.unwrap();
            g.lock().unwrap().extend_from_slice(&buf[..n]);
        }
    });
    let c = FakeCoordinator::default();
    c.add_resource(resource(
        "g",
        "NetworkSerialPort",
        "serial",
        vec![("host", sv(&format!("127.0.0.1:{port}"))), ("port", uv(1)), ("protocol", sv("raw"))],
    ));
    c.add_place(place("raw", vec![mtch("g", "NetworkSerialPort", None)]));
    let addr = start_coordinator(c.clone()).await;
    assert_eq!(run(&addr, &["-p", "raw", "acquire"], b"").await.code, 0);

    let c2 = c.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(3500)).await;
        c2.force_release("raw");
    });
    let o = run(&addr, &["-p", "raw", "console", "--loop"], b"q\xff").await;
    assert!(o.stdout_raw.starts_with(b"conn0\xff\n"), "{}", o.stdout);
    assert!(o.stdout.contains("conn1"), "{} / {}", o.stdout, o.stderr);
    // raw: bytes are passed unmodified (no IAC doubling); input sent once
    assert_eq!(&got.lock().unwrap()[..], b"q\xff");
    assert_ne!(o.code, 0);
}

fn tempdir(tag: &str) -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("labrust-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// Interactive use on a real terminal (via script(1)): raw mode, Ctrl-]
/// exits with 0, terminal settings are restored afterwards.
#[tokio::test]
async fn console_on_tty() {
    if std::process::Command::new("script").arg("--version").output().is_err() {
        eprintln!("script(1) not available, skipping");
        return;
    }
    let (ser_port, raw_in) = fake_ser2net(usize::MAX).await;
    let (_c, addr) = setup(ser_port, 1).await;
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);

    let cmd = format!(
        "{} -p board console; echo \"EXIT=$?\"; stty -a",
        env!("CARGO_BIN_EXE_labrust")
    );
    let mut child = tokio::process::Command::new("script")
        .args(["-qec", &cmd, "/dev/null"])
        .env("LG_COORDINATOR", &addr)
        .env("LG_USERNAME", "alice")
        .env("LG_HOSTNAME", "box")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut sin = child.stdin.take().unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // Ctrl-C must go to the target in raw mode, not kill the client
    sin.write_all(b"hi\x03\r").await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    sin.write_all(b"\x1d").await.unwrap();
    let out = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
        .await
        .expect("timeout")
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("login: HI"), "{stdout}");
    assert!(stdout.contains("EXIT=0"), "{stdout}");
    // canonical mode and echo are back on
    let stty = &stdout[stdout.find("EXIT=0").unwrap()..];
    assert!(stty.contains(" icanon") && stty.contains(" echo "), "{stty}");
    let sent = raw_in.lock().unwrap().clone();
    let data = b"hi\x03\r";
    assert!(sent.windows(data.len()).any(|w| w == data), "{sent:?}");
}

/// Resources marked proxy_required are reached through `ssh -W` to the
/// exporter's proxy host (here a stub ssh that relays with socat).
#[tokio::test]
async fn proxy_via_ssh() {
    if std::process::Command::new("socat").arg("-V").output().is_err() {
        eprintln!("socat not available, skipping");
        return;
    }
    let dir = tempdir("ssh");
    let log = dir.join("ssh.log");
    let ssh = dir.join("ssh");
    std::fs::write(
        &ssh,
        format!(
            "#!/bin/sh\necho \"$@\" >> {log}\nwhile [ \"$1\" != \"-W\" ]; do shift; done\nexec socat - TCP:$2\n",
            log = log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

    let (ser_port, _) = fake_ser2net(2).await;
    let (pdu_port, reqs) = fake_pdudaemon("200 OK").await;
    let (c, addr) = setup(ser_port, pdu_port).await;
    {
        let mut st = c.st.lock().unwrap();
        for r in st.resources.iter_mut() {
            r.extra.insert("proxy_required".into(), bv(true));
        }
    }
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);

    let path = format!("{}:{}", dir.display(), std::env::var("PATH").unwrap());
    let run_with_path = |args: Vec<&'static str>, input: &'static [u8]| {
        let addr = addr.clone();
        let path = path.clone();
        async move {
            let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_labrust"))
                .args(&args)
                .env("PATH", path)
                .env("LG_COORDINATOR", &addr)
                .env("LG_USERNAME", "alice")
                .env("LG_HOSTNAME", "box")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let mut sin = child.stdin.take().unwrap();
            sin.write_all(input).await.unwrap();
            let out = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
                .await
                .expect("timeout")
                .unwrap();
            drop(sin);
            out
        }
    };

    let out = run_with_path(vec!["-p", "board", "power", "off"], b"").await;
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(reqs.lock().unwrap().len(), 1);

    let out = run_with_path(vec!["-p", "board", "console"], b"ok").await;
    assert!(String::from_utf8_lossy(&out.stdout).contains("login: OK"));
    assert!(String::from_utf8_lossy(&out.stderr).contains("via exp.example"));

    // -P also tunnels the coordinator connection
    let out = run_with_path(vec!["-P", "jump.example", "places"], b"").await;
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stdout).contains("board"));

    let log = std::fs::read_to_string(&log).unwrap();
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 3, "{log}");
    assert!(lines[2].ends_with(&format!("-W {addr} -- jump.example")), "{log}");
    assert!(lines[0].ends_with(&format!("-W 127.0.0.1:{pdu_port} -- exp.example")), "{log}");
    assert!(lines[1].ends_with(&format!("-W 127.0.0.1:{ser_port} -- exp.example")), "{log}");
    assert!(lines[0].contains("-o StrictHostKeyChecking=yes"), "{log}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// `stage` copies a file into labgrid's cache on the exporter and links it
/// into the TFTP directory. A stub ssh runs the commands locally, with
/// /var/cache/labgrid moved into a temporary directory.
#[tokio::test]
async fn stage_tftp() {
    let dir = tempdir("stage");
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let log = dir.join("ssh.log");
    let ssh = bin.join("ssh");
    std::fs::write(
        &ssh,
        format!(
            "#!/bin/sh\necho \"$@\" >> '{log}'\n\
             case \" $* \" in *\" -W \"*) while [ \"$1\" != \"-W\" ]; do shift; done; exec socat - TCP:$2;; esac\n\
             while [ \"$1\" != \"--\" ]; do shift; done\nshift 2\n\
             exec sh -c \"$(printf '%s' \"$1\" | sed 's#/var/cache/labgrid#{dir}/cache#g')\"\n",
            log = log.display(),
            dir = dir.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

    let (c, addr) = setup(1, 1).await;
    let tftp = dir.join("tftp");
    c.add_resource(resource(
        "g",
        "RemoteTFTPProvider",
        "RemoteTFTPProvider",
        // labgrid appends the link path after `internal` to `external`
        vec![("host", sv("exp.example")), ("internal", sv(&format!("{}/", tftp.display()))), ("external", sv("boards/"))],
    ));
    c.st.lock().unwrap().places.get_mut("board").unwrap().matches.push(mtch("g", "RemoteTFTPProvider", None));
    assert_eq!(run(&addr, &["-p", "board", "acquire"], b"").await.code, 0);

    let src = dir.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let fw = src.join("my fw'.bin");
    std::fs::write(&fw, b"hello\n").unwrap();
    std::fs::write(src.join("taken.bin"), b"x").unwrap();
    std::fs::create_dir_all(&tftp).unwrap();
    std::fs::write(tftp.join("taken.bin"), b"not a link").unwrap();

    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let stage = |args: Vec<String>| {
        let (addr, path) = (addr.clone(), path.clone());
        async move {
            let out = tokio::process::Command::new(env!("CARGO_BIN_EXE_labrust"))
                .args(&args)
                .env("PATH", path)
                .env("LG_COORDINATOR", &addr)
                .env("LG_USERNAME", "alice")
                .env("LG_HOSTNAME", "box")
                .env("USER", "alice")
                .env_remove("LG_PROXY")
                .stdin(Stdio::null())
                .output();
            let out = tokio::time::timeout(Duration::from_secs(20), out).await.expect("timeout").unwrap();
            (
                out.status.code().unwrap_or(-1),
                String::from_utf8_lossy(&out.stdout).into_owned(),
                String::from_utf8_lossy(&out.stderr).into_owned(),
            )
        }
    };
    let args = |extra: &[&str], file: &std::path::Path| {
        let mut a: Vec<String> = extra.iter().map(|s| s.to_string()).collect();
        a.extend(["-p".into(), "board".into(), "stage".into(), file.to_str().unwrap().into()]);
        a
    };
    let ssh_calls = || std::fs::read_to_string(&log).unwrap_or_default().lines().map(String::from).collect::<Vec<_>>();

    // first upload: prepare + copy
    let (code, stdout, stderr) = stage(args(&[], &fw)).await;
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(stdout, "boards/my fw'.bin\n");
    let link = tftp.join("my fw'.bin");
    let cached = dir.join("cache/alice/5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03/my fw'.bin");
    assert_eq!(std::fs::read_link(&link).unwrap(), cached);
    assert_eq!(std::fs::read(&link).unwrap(), b"hello\n");
    let calls = ssh_calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(calls[0].contains("-o StrictHostKeyChecking=yes -- exp.example "), "{calls:?}");

    // already cached: only relinked, not sent again
    std::fs::remove_file(&link).unwrap();
    let (code, stdout, stderr) = stage(args(&[], &fw)).await;
    assert_eq!((code, stdout.as_str()), (0, "boards/my fw'.bin\n"), "{stderr}");
    assert_eq!(std::fs::read_link(&link).unwrap(), cached);
    assert_eq!(ssh_calls().len(), 3);

    // -P reaches the exporter through the jump host (and also tunnels the
    // coordinator connection, which the stub relays with socat)
    if std::process::Command::new("socat").arg("-V").output().is_ok() {
        let (code, _, stderr) = stage(args(&["-P", "jump.example"], &fw)).await;
        assert_eq!(code, 0, "{stderr}");
        let calls: Vec<String> = ssh_calls().into_iter().skip(3).filter(|c| c.contains("ProxyCommand")).collect();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert!(calls[0].contains("-W '[%h]:%p' -- jump.example -- exp.example "), "{calls:?}");
    } else {
        eprintln!("socat not available, skipping the -P part");
    }

    // an existing file in the TFTP directory is not replaced
    let (code, _, stderr) = stage(args(&[], &src.join("taken.bin"))).await;
    assert_eq!(code, 1);
    assert!(stderr.contains(&format!("Path {}/taken.bin exists but is not a symlink.", tftp.display())), "{stderr}");
    assert_eq!(std::fs::read(tftp.join("taken.bin")).unwrap(), b"not a link");

    let (code, _, stderr) = stage(args(&[], &src.join("missing.bin"))).await;
    assert_eq!(code, 1);
    assert!(stderr.contains("Local file") && stderr.contains("not found"), "{stderr}");

    let _ = std::fs::remove_dir_all(&dir);
}

/// TLS to the coordinator, verified against a CA given with --cacert.
#[tokio::test]
async fn tls_with_cacert() {
    let dir = tempdir("tls");
    let sh = |cmd: &str| {
        let ok = std::process::Command::new("sh")
            .arg("-c")
            .arg(cmd)
            .current_dir(&dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok, "{cmd}");
    };
    if std::process::Command::new("openssl").arg("version").output().is_err() {
        eprintln!("openssl not available, skipping");
        return;
    }
    sh("openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=testca");
    sh("openssl req -newkey rsa:2048 -nodes -keyout srv.key -out srv.csr -subj /CN=localhost");
    sh("printf 'subjectAltName=DNS:localhost\\nbasicConstraints=CA:FALSE\\n' > ext.cnf && openssl x509 -req -in srv.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out srv.pem -days 1 -extfile ext.cnf");

    let c = FakeCoordinator::default();
    c.add_place(place("tlsplace", vec![]));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let identity = tonic::transport::Identity::from_pem(
        std::fs::read(dir.join("srv.pem")).unwrap(),
        std::fs::read(dir.join("srv.key")).unwrap(),
    );
    tokio::spawn(
        tonic::transport::Server::builder()
            .tls_config(tonic::transport::ServerTlsConfig::new().identity(identity))
            .unwrap()
            .add_service(CoordinatorServer::new(c))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let addr = format!("localhost:{port}");
    let ca = dir.join("ca.pem");

    let o = run(&addr, &["--tls", "--cacert", ca.to_str().unwrap(), "places"], b"").await;
    assert_eq!(o.code, 0, "{}", o.stderr);
    assert!(o.stdout.contains("tlsplace"));

    // without the CA the certificate must be rejected
    let o = run(&addr, &["--tls", "places"], b"").await;
    assert_eq!(o.code, 1);
    assert!(o.stderr.contains("Server error"), "{}", o.stderr);
    let _ = std::fs::remove_dir_all(&dir);
}
