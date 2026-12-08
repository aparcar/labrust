//! Connection to the labgrid coordinator, mirroring
//! `labgrid.remote.client.ClientSession`.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::metadata::{AsciiMetadataValue, MetadataValue};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::error::CliError;
use crate::net::SshStream;
use crate::pb;
use crate::pb::coordinator_client::CoordinatorClient;
use crate::pyfmt::{self, PyObj};
use crate::util::{fnmatchcase, join_host_port, reservation_id_from_env, split_host_port};

pub const DEFAULT_COORDINATOR_PORT: u16 = 20408;
const USER_AGENT: &str = concat!("labrust ", env!("CARGO_PKG_VERSION"));

// ---------------------------------------------------------------------------
// data model
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    None,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(String),
}

impl Value {
    fn from_pb(v: &pb::MapValue) -> Value {
        use pb::map_value::Kind;
        match &v.kind {
            None => Value::None,
            Some(Kind::BoolValue(b)) => Value::Bool(*b),
            Some(Kind::IntValue(i)) => Value::Int(*i),
            Some(Kind::UintValue(u)) => Value::UInt(*u),
            Some(Kind::FloatValue(f)) => Value::Float(*f),
            Some(Kind::StringValue(s)) => Value::Str(s.clone()),
        }
    }

    /// Python truthiness.
    pub fn truthy(&self) -> bool {
        match self {
            Value::None => false,
            Value::Bool(b) => *b,
            Value::Int(i) => *i != 0,
            Value::UInt(u) => *u != 0,
            Value::Float(f) => *f != 0.0,
            Value::Str(s) => !s.is_empty(),
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    /// The Python object labgrid's `build_dict_from_map` makes of it.
    pub fn to_py(&self) -> PyObj {
        match self {
            Value::None => PyObj::None,
            Value::Bool(b) => PyObj::Bool(*b),
            Value::Int(i) => PyObj::Int(*i as i128),
            Value::UInt(u) => PyObj::Int(*u as i128),
            Value::Float(f) => PyObj::Float(*f),
            Value::Str(s) => PyObj::Str(s.clone()),
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::Int(i) => u64::try_from(*i).ok(),
            Value::UInt(u) => Some(*u),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ResourceEntry {
    pub cls: String,
    pub params: HashMap<String, Value>,
    pub extra: HashMap<String, Value>,
    pub acquired: Option<String>,
    pub avail: bool,
}

impl ResourceEntry {
    fn from_pb(r: &pb::Resource) -> ResourceEntry {
        ResourceEntry {
            cls: r.cls.clone(),
            params: r.params.iter().map(|(k, v)| (k.clone(), Value::from_pb(v))).collect(),
            extra: r.extra.iter().map(|(k, v)| (k.clone(), Value::from_pb(v))).collect(),
            acquired: Some(r.acquired.clone()).filter(|a| !a.is_empty()),
            avail: r.avail,
        }
    }

    /// labgrid's `ResourceEntry.asdict()`: the extra information is stored
    /// as the `extra` parameter (replacing a parameter of that name).
    pub fn to_py(&self) -> PyObj {
        let extra = self.extra.iter().map(|(k, v)| (k.clone(), v.to_py())).collect();
        let mut params: Vec<(String, PyObj)> =
            self.params.iter().filter(|(k, _)| *k != "extra").map(|(k, v)| (k.clone(), v.to_py())).collect();
        params.push(("extra".into(), PyObj::dict(extra)));
        PyObj::dict(vec![
            ("cls".into(), PyObj::Str(self.cls.clone())),
            ("params".into(), PyObj::dict(params)),
            ("acquired".into(), self.acquired.clone().map_or(PyObj::None, PyObj::Str)),
            ("avail".into(), PyObj::Bool(self.avail)),
        ])
    }

    pub fn param(&self, key: &str) -> Option<&Value> {
        self.params.get(key).filter(|v| **v != Value::None)
    }

    /// The SSH proxy to use for this resource, following labgrid's
    /// `ProxyManager.get_host_and_port`: `extra.proxy` if the exporter marked
    /// the resource as `proxy_required`, otherwise the forced proxy (`-P` /
    /// `LG_PROXY`), if any.
    pub fn proxy(&self, force_proxy: Option<&str>) -> Result<Option<String>, CliError> {
        if self.extra.get("proxy_required").is_some_and(Value::truthy) {
            return match self.extra.get("proxy").and_then(Value::as_str) {
                Some(p) if !p.is_empty() => Ok(Some(p.to_string())),
                _ => Err(CliError::Server(
                    "resource requires a proxy, but the exporter did not provide one".into(),
                )),
            };
        }
        Ok(force_proxy.map(str::to_string))
    }
}

#[derive(Clone, Debug)]
pub struct ResourceMatch {
    pub exporter: String,
    pub group: String,
    pub cls: String,
    pub name: Option<String>,
    pub rename: Option<String>,
}

impl ResourceMatch {
    /// labgrid's `ResourceMatch.fromstr`: `exporter/group/cls[/name]`.
    pub fn fromstr(pattern: &str) -> Result<ResourceMatch, CliError> {
        let parts: Vec<&str> = pattern.split('/').collect();
        if !(3..=4).contains(&parts.len()) {
            return Err(CliError::User(format!(
                "invalid pattern format '{pattern}' (use 'exporter/group/cls/name')"
            )));
        }
        Ok(ResourceMatch {
            exporter: parts[0].into(),
            group: parts[1].into(),
            cls: parts[2].into(),
            name: parts.get(3).map(|n| n.to_string()),
            rename: None,
        })
    }

    fn from_pb(m: &pb::ResourceMatch) -> ResourceMatch {
        ResourceMatch {
            exporter: m.exporter.clone(),
            group: m.group.clone(),
            cls: m.cls.clone(),
            name: m.name.clone(),
            // Python accesses pb2.rename without HasField and only uses it
            // when truthy
            rename: m.rename.clone().filter(|r| !r.is_empty()),
        }
    }

    /// `path` is (exporter, group, cls, name).
    pub fn is_match(&self, path: &ResourcePath) -> bool {
        if !fnmatchcase(&path.exporter, &self.exporter)
            || !fnmatchcase(&path.group, &self.group)
            || !fnmatchcase(&path.cls, &self.cls)
        {
            return false;
        }
        if let Some(pattern) = &self.name
            && !path.name.is_empty() && !pattern.is_empty() && !fnmatchcase(&path.name, pattern) {
                return false;
            }
        true
    }
}

impl fmt::Display for ResourceMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.exporter, self.group, self.cls)?;
        if let Some(name) = &self.name {
            write!(f, "/{name}")?;
        }
        if let Some(rename) = &self.rename {
            write!(f, " -> {rename}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ResourcePath {
    pub exporter: String,
    pub group: String,
    pub cls: String,
    pub name: String,
}

impl fmt::Display for ResourcePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}/{}", self.exporter, self.group, self.cls, self.name)
    }
}

#[derive(Clone, Debug)]
pub struct Place {
    pub name: String,
    pub aliases: Vec<String>,
    pub comment: String,
    pub matches: Vec<ResourceMatch>,
    pub acquired: Option<String>,
    pub acquired_resources: Vec<ResourcePath>,
    pub allowed: Vec<String>,
    pub tags: BTreeMap<String, String>,
    pub created: f64,
    pub changed: f64,
    pub reservation: Option<String>,
    /// Position in the order places were first announced; Python keeps its
    /// places dict in that order.
    pub seq: u64,
}

impl Place {
    fn from_pb(p: &pb::Place) -> Place {
        let acquired_resources = p
            .acquired_resources
            .iter()
            .filter_map(|path| {
                let parts: Vec<&str> = path.split('/').collect();
                match parts.as_slice() {
                    [e, g, c, n] => Some(ResourcePath {
                        exporter: e.to_string(),
                        group: g.to_string(),
                        cls: c.to_string(),
                        name: n.to_string(),
                    }),
                    _ => {
                        eprintln!("warning: ignoring malformed resource path '{path}' in place {}", p.name);
                        None
                    }
                }
            })
            .collect();
        Place {
            name: p.name.clone(),
            aliases: p.aliases.clone(),
            comment: p.comment.clone(),
            matches: p.matches.iter().map(ResourceMatch::from_pb).collect(),
            acquired: p.acquired.clone().filter(|a| !a.is_empty()),
            acquired_resources,
            allowed: p.allowed.clone(),
            tags: p.tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            created: p.created,
            changed: p.changed,
            reservation: p.reservation.clone(),
            seq: 0,
        }
    }

    pub fn getmatch(&self, path: &ResourcePath) -> Option<&ResourceMatch> {
        self.matches.iter().find(|m| m.is_match(path))
    }
}

/// labgrid's `Place.show(level)`.
fn show_place(place: &Place, level: usize) {
    let out = |line: String| crate::util::print_line(&format!("{}{line}", "  ".repeat(level)));
    if !place.aliases.is_empty() {
        let aliases: std::collections::BTreeSet<&str> = place.aliases.iter().map(String::as_str).collect();
        out(format!("aliases: {}", aliases.into_iter().collect::<Vec<_>>().join(", ")));
    }
    if !place.comment.is_empty() {
        out(format!("comment: {}", place.comment));
    }
    if !place.tags.is_empty() {
        let tags: Vec<String> = place.tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
        out(format!("tags: {}", tags.join(", ")));
    }
    out("matches:".into());
    // sorted by (exporter, group, cls); name and rename are not compared
    let mut matches: Vec<&ResourceMatch> = place.matches.iter().collect();
    matches.sort_by(|a, b| (&a.exporter, &a.group, &a.cls).cmp(&(&b.exporter, &b.group, &b.cls)));
    for m in matches {
        out(format!("  {m}"));
    }
    out(format!("acquired: {}", place.acquired.as_deref().unwrap_or("None")));
    out("acquired resources:".into());
    let mut acquired: Vec<&ResourcePath> = place.acquired_resources.iter().collect();
    acquired.sort_by(|a, b| (&a.exporter, &a.group, &a.cls, &a.name).cmp(&(&b.exporter, &b.group, &b.cls, &b.name)));
    for path in acquired {
        match place.getmatch(path).and_then(|m| m.rename.as_deref()) {
            Some(rename) => out(format!("  {path} -> {rename}")),
            None => out(format!("  {path}")),
        }
    }
    if !place.allowed.is_empty() {
        out(format!("allowed: {}", place.allowed.join(", ")));
    }
    out(format!("created: {}", pyfmt::datetime_str(place.created)));
    out(format!("changed: {}", pyfmt::datetime_str(place.changed)));
    if let Some(r) = place.reservation.as_deref().filter(|r| !r.is_empty()) {
        out(format!("reservation: {r}"));
    }
}

/// Options of the `resources` command.
pub struct ResourcesOptions {
    pub acquired: bool,
    pub exporter: Option<String>,
    pub sort_by_matched_place_change: bool,
    pub pattern: Option<String>,
    pub verbose: u8,
}

/// Split an `acquired` value (`host/user`).
fn split_acquired(acquired: &str) -> (&str, &str) {
    acquired.split_once('/').unwrap_or((acquired, ""))
}

#[derive(Default)]
pub struct State {
    pub places: BTreeMap<String, Place>,
    /// keyed by (exporter, group, resource name)
    pub resources: HashMap<(String, String, String), ResourceEntry>,
    next_seq: u64,
}

impl State {
    fn apply(&mut self, update: &pb::UpdateResponse) {
        use pb::update_response::Kind;
        match &update.kind {
            Some(Kind::Resource(r)) => {
                let path = r.path.clone().unwrap_or_default();
                let key = (path.exporter_name.unwrap_or_default(), path.group_name, path.resource_name);
                self.resources.insert(key, ResourceEntry::from_pb(r));
            }
            Some(Kind::DelResource(path)) => {
                let key = (
                    path.exporter_name.clone().unwrap_or_default(),
                    path.group_name.clone(),
                    path.resource_name.clone(),
                );
                self.resources.remove(&key);
            }
            Some(Kind::Place(p)) => {
                let mut place = Place::from_pb(p);
                place.seq = match self.places.get(&p.name) {
                    Some(old) => old.seq,
                    None => {
                        self.next_seq += 1;
                        self.next_seq
                    }
                };
                self.places.insert(p.name.clone(), place);
            }
            Some(Kind::DelPlace(name)) => {
                self.places.remove(name);
            }
            None => {}
        }
    }

    pub fn resource(&self, path: &ResourcePath) -> Option<&ResourceEntry> {
        self.resources
            .get(&(path.exporter.clone(), path.group.clone(), path.name.clone()))
    }
}

/// A resource of an acquired place, as it appears in the place's target.
#[derive(Clone, Debug)]
pub struct TargetResource {
    /// name inside the target (the match's rename, or the resource name)
    pub name: String,
    pub path: ResourcePath,
}

// ---------------------------------------------------------------------------
// identity
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Identity {
    pub user: String,
    pub hostname: String,
}

impl Identity {
    pub fn id(&self) -> String {
        format!("{}/{}", self.hostname, self.user)
    }
}

/// Adds labgrid's identity metadata (`x-lg-name`, `x-lg-hostname`,
/// `x-lg-user-agent`) to every call, like labgrid's
/// `IdentityClient*Interceptor`.
#[derive(Clone)]
pub struct IdentityInterceptor {
    name: Option<AsciiMetadataValue>,
    hostname: AsciiMetadataValue,
    user_agent: AsciiMetadataValue,
}

impl tonic::service::Interceptor for IdentityInterceptor {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let md = req.metadata_mut();
        if let Some(name) = &self.name {
            md.insert("x-lg-name", name.clone());
        }
        md.insert("x-lg-hostname", self.hostname.clone());
        md.insert("x-lg-user-agent", self.user_agent.clone());
        Ok(req)
    }
}

type Client = CoordinatorClient<InterceptedService<Channel, IdentityInterceptor>>;

// ---------------------------------------------------------------------------
// session
// ---------------------------------------------------------------------------

pub struct ConnectOptions<'a> {
    pub address: &'a str,
    pub tls: bool,
    pub cacert: Option<&'a Path>,
    pub proxy: Option<&'a str>,
    pub subscribe_resources: bool,
    pub identity: Identity,
}

struct Syncs {
    alive: bool,
    waiters: HashMap<u64, oneshot::Sender<()>>,
}

pub struct Session {
    client: Client,
    out: mpsc::UnboundedSender<pb::ClientInMessage>,
    pub state: Arc<Mutex<State>>,
    syncs: Arc<Mutex<Syncs>>,
    next_sync: AtomicU64,
    closing: Arc<AtomicBool>,
    pub identity: Identity,
}

fn ascii(value: &str, what: &str) -> Result<AsciiMetadataValue, CliError> {
    MetadataValue::try_from(value)
        .map_err(|_| CliError::User(format!("{what} '{value}' cannot be sent as gRPC metadata")))
}

impl Session {
    pub async fn connect(opts: ConnectOptions<'_>) -> Result<Session, CliError> {
        let (host, port) = split_host_port(opts.address)
            .map_err(|e| CliError::User(format!("invalid coordinator address: {e}")))?;
        let port = port.unwrap_or(DEFAULT_COORDINATOR_PORT);
        let scheme = if opts.tls { "https" } else { "http" };
        let uri = format!("{scheme}://{}", join_host_port(&host, port));

        let mut endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|e| CliError::User(format!("invalid coordinator address {uri}: {e}")))?
            // same keepalive settings as labgrid-client
            .http2_keep_alive_interval(Duration::from_millis(7500))
            .keep_alive_timeout(Duration::from_secs(10))
            .keep_alive_while_idle(true)
            .connect_timeout(Duration::from_secs(10));
        if opts.tls {
            let mut tls = ClientTlsConfig::new();
            tls = match opts.cacert {
                Some(path) => {
                    let pem = std::fs::read(path).map_err(|e| {
                        CliError::User(format!("failed to read CA certificate {}: {e}", path.display()))
                    })?;
                    tls.ca_certificate(Certificate::from_pem(pem))
                }
                None => tls.with_native_roots(),
            };
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|e| CliError::User(format!("invalid TLS configuration: {e}")))?;
        }

        let channel = match opts.proxy {
            None => endpoint.connect().await,
            Some(proxy) => {
                // the URI keeps the real coordinator name, so TLS verifies it
                let proxy = proxy.to_string();
                let (h, p) = (host.clone(), port);
                endpoint
                    .connect_with_connector(tower::service_fn(move |_: tonic::transport::Uri| {
                        let r = SshStream::spawn(&proxy, &h, p).map(hyper_util::rt::TokioIo::new);
                        async move { r }
                    }))
                    .await
            }
        }
        .map_err(|e| {
            CliError::Server(format!(
                "could not connect to coordinator {}: {}",
                join_host_port(&host, port),
                error_chain(&e)
            ))
        })?;

        let ident = &opts.identity;
        let interceptor = IdentityInterceptor {
            name: if ident.user.is_empty() { None } else { Some(ascii(&ident.user, "user name")?) },
            hostname: ascii(&ident.hostname, "host name")?,
            user_agent: AsciiMetadataValue::from_static(USER_AGENT),
        };
        let client = CoordinatorClient::with_interceptor(channel, interceptor);

        let (out, rx) = mpsc::unbounded_channel();
        let session = Session {
            client,
            out,
            state: Arc::default(),
            syncs: Arc::new(Mutex::new(Syncs { alive: true, waiters: HashMap::new() })),
            next_sync: AtomicU64::new(1),
            closing: Arc::default(),
            identity: opts.identity,
        };

        // The same sequence labgrid-client sends. Coordinators that support
        // identity metadata ignore the legacy startup message, older ones
        // (labgrid < 25.1) need it to register the session.
        use pb::client_in_message::Kind;
        #[allow(deprecated)]
        let startup = pb::StartupDone {
            version: USER_AGENT.to_string(),
            name: session.identity.id(),
        };
        #[allow(deprecated)]
        session.send(Kind::Startup(startup));
        session.send(Kind::Subscribe(pb::Subscribe {
            is_unsubscribe: None,
            kind: Some(pb::subscribe::Kind::AllPlaces(true)),
        }));
        if opts.subscribe_resources {
            session.send(Kind::Subscribe(pb::Subscribe {
                is_unsubscribe: None,
                kind: Some(pb::subscribe::Kind::AllResources(true)),
            }));
        }

        tokio::spawn(message_pump(
            session.client.clone(),
            rx,
            session.state.clone(),
            session.syncs.clone(),
            session.closing.clone(),
        ));

        session
            .sync()
            .await
            .map_err(|_| CliError::Server("Could not connect to coordinator".into()))?;
        Ok(session)
    }

    fn send(&self, kind: pb::client_in_message::Kind) {
        // fails only when the stream is gone, which sync() reports
        let _ = self.out.send(pb::ClientInMessage { kind: Some(kind) });
    }

    /// Wait until the coordinator has processed all previously sent messages
    /// (and we have received all updates it sent before).
    pub async fn sync(&self) -> Result<(), CliError> {
        let id = self.next_sync.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut syncs = self.syncs.lock().unwrap();
            if !syncs.alive {
                return Err(CliError::Server("connection to coordinator lost".into()));
            }
            syncs.waiters.insert(id, tx);
        }
        self.send(pb::client_in_message::Kind::Sync(pb::Sync { id }));
        rx.await
            .map_err(|_| CliError::Server("connection to coordinator lost".into()))
    }

    /// Close the update stream.
    pub fn close(&self) {
        self.closing.store(true, Ordering::SeqCst);
    }

    // -- place lookup (ClientSession._match_places / get_place) --------------

    fn match_places(&self, state: &State, pattern: &str) -> Result<Vec<String>, CliError> {
        if let Some(rid) = pattern.strip_prefix('+') {
            let rid = if rid.is_empty() {
                match reservation_id_from_env() {
                    Some(r) => r,
                    None => return Ok(vec![]),
                }
            } else {
                rid.to_string()
            };
            let result: Vec<String> = state
                .places
                .values()
                .filter(|p| p.reservation.as_deref() == Some(rid.as_str()))
                .map(|p| p.name.clone())
                .collect();
            if result.is_empty() {
                return Err(CliError::User(format!("reservation id {rid} matches nothing")));
            }
            return Ok(result);
        }

        let mut result: Vec<String> = Vec::new();
        let mut add = |name: &str| {
            if !result.iter().any(|n| n == name) {
                result.push(name.to_string());
            }
        };
        for (name, place) in &state.places {
            if name.contains(pattern) {
                add(name);
            }
            for alias in &place.aliases {
                let alias = match alias.split_once(':') {
                    Some((namespace, alias)) => {
                        if namespace != self.identity.user {
                            continue;
                        }
                        if alias == pattern {
                            // prefer the user's namespace
                            return Ok(vec![name.clone()]);
                        }
                        alias
                    }
                    None => alias.as_str(),
                };
                if alias.contains(pattern) {
                    add(name);
                }
            }
        }
        Ok(result)
    }

    pub fn get_place(&self, pattern: Option<&str>) -> Result<Place, CliError> {
        let pattern =
            pattern.ok_or_else(|| CliError::User("place pattern not specified".into()))?;
        let state = self.state.lock().unwrap();
        let mut places = self.match_places(&state, pattern)?;
        if places.is_empty() {
            return Err(CliError::User(format!("place pattern {pattern} matches nothing")));
        }
        if places.iter().any(|p| p == pattern) {
            return Ok(state.places[pattern].clone());
        }
        if places.len() > 1 {
            places.sort();
            return Err(CliError::User(format!(
                "pattern {pattern} matches multiple places ({})",
                places.join(", ")
            )));
        }
        Ok(state.places[&places[0]].clone())
    }

    /// Current state of a place, by exact name.
    pub fn place_by_name(&self, name: &str) -> Option<Place> {
        self.state.lock().unwrap().places.get(name).cloned()
    }

    pub fn check_allowed(&self, place: &Place) -> Result<(), CliError> {
        let acquired = place
            .acquired
            .as_deref()
            .ok_or_else(|| CliError::User(format!("place {} is not acquired", place.name)))?;
        let me = self.identity.id();
        if place.allowed.contains(&me) {
            return Ok(());
        }
        let (host, user) = split_acquired(acquired);
        if user != self.identity.user {
            return Err(CliError::User(format!(
                "place {name} is not acquired by your user, acquired by {user}. To work simultaneously, {user} can execute labgrid-client -p {name} share {me}",
                name = place.name
            )));
        }
        if host != self.identity.hostname {
            return Err(CliError::User(format!(
                "place {name} is not acquired on this computer, acquired on {host}. To share with this host, use labgrid-client -p {name} share {me} on the other host",
                name = place.name
            )));
        }
        Ok(())
    }

    pub fn get_acquired_place(&self, pattern: Option<&str>) -> Result<Place, CliError> {
        let place = self.get_place(pattern)?;
        self.check_allowed(&place)?;
        Ok(place)
    }

    // -- commands --------------------------------------------------------------

    /// labgrid-client's `places` (`print_places`).
    pub fn print_places(&self, acquired_only: bool, released_only: bool, sort_last_changed: bool, verbose: u8) {
        let state = self.state.lock().unwrap();
        let mut places: Vec<&Place> = state.places.values().collect();
        if sort_last_changed {
            // Python sorts its places dict (in arrival order) by `changed`
            places.sort_by_key(|p| p.seq);
            places.sort_by(|a, b| a.changed.total_cmp(&b.changed));
        }
        for place in places {
            if acquired_only && place.acquired.is_none() {
                continue;
            }
            if released_only && place.acquired.is_some() {
                continue;
            }
            if verbose > 0 {
                crate::util::print_line(&format!("Place '{}':", place.name));
                show_place(place, 1);
            } else {
                let mut line = place.name.clone();
                if !place.aliases.is_empty() {
                    line += &format!(" ({})", place.aliases.join(" "));
                }
                crate::util::print_line(&format!("{line:<40} {}", place.comment));
            }
        }
    }

    /// labgrid-client's `resources` (`print_resources`).
    pub fn print_resources(&self, opts: &ResourcesOptions) -> Result<(), CliError> {
        let pattern = match opts.pattern.as_deref() {
            Some(p) if !p.is_empty() => Some(ResourceMatch::fromstr(p)?),
            _ => None,
        };
        let state = self.state.lock().unwrap();

        // sorted by exporter, group and resource name, then filtered
        let mut keys: Vec<&(String, String, String)> = state.resources.keys().collect();
        keys.sort();
        let mut filtered: Vec<(ResourcePath, &ResourceEntry)> = Vec::new();
        for key in keys {
            let (exporter, group, name) = key;
            let res = &state.resources[key];
            if let Some(e) = opts.exporter.as_deref()
                && !e.is_empty()
                && exporter != e
            {
                continue;
            }
            if !(res.avail || opts.verbose >= 2) {
                continue;
            }
            if opts.acquired && res.acquired.is_none() {
                continue;
            }
            let path = ResourcePath {
                exporter: exporter.clone(),
                group: group.clone(),
                cls: res.cls.clone(),
                name: name.clone(),
            };
            if let Some(m) = &pattern
                && !m.is_match(&path)
            {
                continue;
            }
            filtered.push((path, res));
        }

        let out = crate::util::print_line;
        if opts.verbose > 0 && !opts.sort_by_matched_place_change {
            let mut last: Option<(&str, &str)> = None;
            for (path, res) in &filtered {
                if last.map(|l| l.0) != Some(path.exporter.as_str()) {
                    out(&format!("Exporter '{}':", path.exporter));
                }
                if last != Some((path.exporter.as_str(), path.group.as_str())) {
                    out(&format!("  Group '{}' ({}/{}/*):", path.group, path.exporter, path.group));
                }
                last = Some((&path.exporter, &path.group));
                out(&format!(
                    "    Resource '{name}' ({}/{}/{}[/{name}]):",
                    path.exporter,
                    path.group,
                    path.cls,
                    name = path.name
                ));
                out(&pyfmt::indent(&pyfmt::pformat(&res.to_py()), "      "));
            }
            return Ok(());
        }

        let mut results: Vec<(Option<Vec<&Place>>, &ResourcePath)> = Vec::new();
        for (path, _) in &filtered {
            let places = opts.sort_by_matched_place_change.then(|| {
                // matching places in arrival order, most recently changed first
                let mut places: Vec<&Place> = state.places.values().filter(|p| p.getmatch(path).is_some()).collect();
                places.sort_by_key(|p| p.seq);
                places.sort_by(|a, b| b.changed.total_cmp(&a.changed));
                places
            });
            results.push((places, path));
        }
        let key = |r: &(Option<Vec<&Place>>, &ResourcePath)| match &r.0 {
            Some(places) if !places.is_empty() => places[0].changed,
            _ => 0.0,
        };
        results.sort_by(|a, b| key(a).total_cmp(&key(b)));
        for (places, path) in results {
            let line = format!("{}/{}/{}", path.exporter, path.group, path.cls);
            match places {
                Some(places) => {
                    let info = if places.is_empty() {
                        "not used by any place".to_string()
                    } else {
                        places
                            .iter()
                            .map(|p| format!("{}: {}", p.name, pyfmt::date_str(p.changed)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    };
                    out(&format!("{line:<50} {info}"));
                }
                None => out(&line),
            }
        }
        Ok(())
    }

    pub async fn acquire(&self, pattern: Option<&str>, allow_unmatched: bool) -> Result<(), CliError> {
        let place = self.get_place(pattern)?;
        if let Some(acquired) = &place.acquired {
            let (host, user) = split_acquired(acquired);
            let me = self.identity.id();
            let sharehelp = format!("'labgrid-client -p {} share {me}' on {host}.", place.name);
            if user == self.identity.user {
                if host == self.identity.hostname {
                    return Err(CliError::User(format!(
                        "You have already acquired place {}.",
                        place.name
                    )));
                }
                return Err(CliError::User(format!(
                    "You have already acquired place {} on {host}. To work simultaneously, execute {sharehelp}",
                    place.name
                )));
            }
            return Err(CliError::User(format!(
                "Place {} is already acquired by {acquired}. To work simultaneously, {user} can execute {sharehelp}",
                place.name
            )));
        }
        if !allow_unmatched {
            let state = self.state.lock().unwrap();
            let paths: Vec<ResourcePath> = state
                .resources
                .iter()
                .map(|((exporter, group, name), r)| ResourcePath {
                    exporter: exporter.clone(),
                    group: group.clone(),
                    cls: r.cls.clone(),
                    name: name.clone(),
                })
                .collect();
            if let Some(m) = place.matches.iter().find(|m| !paths.iter().any(|p| m.is_match(p))) {
                return Err(CliError::User(format!("Match {m} has no matching remote resource")));
            }
        }
        self.client
            .clone()
            .acquire_place(pb::AcquirePlaceRequest { placename: place.name.clone() })
            .await
            .map_err(CliError::from_status)?;
        self.sync().await?;
        crate::util::print_line(&format!("acquired place {}", place.name));
        Ok(())
    }

    pub async fn release(&self, pattern: Option<&str>, kick: bool) -> Result<(), CliError> {
        let place = self.get_place(pattern)?;
        let acquired = place
            .acquired
            .as_deref()
            .ok_or_else(|| CliError::User(format!("place {} is not acquired", place.name)))?;
        let (_, user) = split_acquired(acquired);
        if user != self.identity.user {
            if !kick {
                return Err(CliError::User(format!(
                    "place {} is acquired by a different user ({acquired}), use --kick if you are sure",
                    place.name
                )));
            }
            crate::util::print_line(&format!("warning: kicking user ({acquired})"));
        }
        self.client
            .clone()
            .release_place(pb::ReleasePlaceRequest { placename: place.name.clone(), fromuser: None })
            .await
            .map_err(CliError::from_status)?;
        self.sync().await?;
        crate::util::print_line(&format!("released place {}", place.name));
        Ok(())
    }

    // -- target resources (ClientSession.get_target_resources) -----------------

    /// Resources of an acquired place, in the order labgrid builds its target.
    pub fn target_resources(&self, place: &Place) -> Result<Vec<TargetResource>, CliError> {
        self.check_allowed(place)?;
        let state = self.state.lock().unwrap();
        let mut result: Vec<TargetResource> = Vec::new();
        for path in &place.acquired_resources {
            let name = place
                .getmatch(path)
                .and_then(|m| m.rename.clone())
                .unwrap_or_else(|| path.name.clone());
            if state.resource(path).is_none() {
                return Err(CliError::Server(format!(
                    "place Place({}) has an orphaned resource (exporter {} disconnected?)",
                    place.name, path.exporter
                )));
            }
            let entry = TargetResource { name, path: path.clone() };
            // labgrid keys these by (name, cls); a later duplicate replaces
            // the earlier one in place
            match result
                .iter_mut()
                .find(|r| r.name == entry.name && r.path.cls == entry.path.cls)
            {
                Some(existing) => *existing = entry,
                None => result.push(entry),
            }
        }
        Ok(result)
    }

    /// Wait until the resource is available (as labgrid's
    /// `Target.await_resources` does for remote places) and return its
    /// current state. `timeout` of `None` waits forever.
    pub async fn await_resource(
        &self,
        res: &TargetResource,
        timeout: Option<Duration>,
    ) -> Result<ResourceEntry, CliError> {
        let start = Instant::now();
        loop {
            self.sync().await?;
            let entry = self.state.lock().unwrap().resource(&res.path).cloned();
            let Some(entry) = entry else {
                return Err(CliError::User(format!(
                    "remote resource {} was removed due to an exporter disconnect",
                    res.path
                )));
            };
            if entry.avail {
                return Ok(entry);
            }
            if timeout.is_some_and(|t| start.elapsed() >= t) {
                return Err(CliError::User(format!(
                    "resource {} ({}) is not available",
                    res.name, res.path
                )));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// `Target.get_resource(cls, name=name)`: select exactly one resource of the
/// given class, preferring one named "default" when no name was requested.
pub fn select_resource<'a>(
    resources: &'a [TargetResource],
    cls: &str,
    name: Option<&str>,
    place: &str,
) -> Result<&'a TargetResource, CliError> {
    let name = name.filter(|n| !n.is_empty());
    let mut found = Vec::new();
    let mut other_names = Vec::new();
    let mut default = None;
    for r in resources.iter().filter(|r| r.path.cls == cls) {
        if r.name == "default" {
            default = Some(r);
        }
        if let Some(n) = name
            && r.name != n {
                other_names.push(r.name.clone());
                continue;
            }
        found.push(r);
    }
    if name.is_none() && found.len() != 1
        && let Some(d) = default {
            found = vec![d];
        }
    let name_msg = name.map(|n| format!(" named '{n}'")).unwrap_or_default();
    match found.len() {
        1 => Ok(found[0]),
        0 if !other_names.is_empty() => Err(CliError::User(format!(
            "no {cls} resource{name_msg} found in place {place}, matching resources with other names: {}",
            other_names.join(", ")
        ))),
        0 => Err(CliError::User(format!("no {cls} resource{name_msg} found in place {place}"))),
        _ => Err(CliError::User(format!(
            "multiple {cls} resources found in place {place}, use a name to select one of: {}",
            found.iter().map(|r| r.name.as_str()).collect::<Vec<_>>().join(", ")
        ))),
    }
}

async fn message_pump(
    mut client: Client,
    rx: mpsc::UnboundedReceiver<pb::ClientInMessage>,
    state: Arc<Mutex<State>>,
    syncs: Arc<Mutex<Syncs>>,
    closing: Arc<AtomicBool>,
) {
    let result: Result<(), tonic::Status> = async {
        let mut stream = client
            .client_stream(UnboundedReceiverStream::new(rx))
            .await?
            .into_inner();
        while let Some(msg) = stream.message().await? {
            {
                let mut state = state.lock().unwrap();
                for update in &msg.updates {
                    state.apply(update);
                }
            }
            if let Some(sync) = msg.sync
                && let Some(waiter) = syncs.lock().unwrap().waiters.remove(&sync.id) {
                    let _ = waiter.send(());
                }
        }
        Ok(())
    }
    .await;

    if let Err(status) = result
        && !closing.load(Ordering::SeqCst) {
            eprintln!("coordinator connection failed: {}", status_message(&status));
        }
    let mut syncs = syncs.lock().unwrap();
    syncs.alive = false;
    syncs.waiters.clear(); // wakes all waiters with an error
}

fn status_message(status: &tonic::Status) -> String {
    if status.message().is_empty() {
        format!("{:?}", status.code())
    } else {
        status.message().to_string()
    }
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut msg = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        let s_msg = s.to_string();
        if !msg.contains(&s_msg) {
            msg += &format!(": {s_msg}");
        }
        src = s.source();
    }
    msg
}

impl CliError {
    pub fn from_status(status: tonic::Status) -> CliError {
        CliError::Server(status_message(&status))
    }
}
