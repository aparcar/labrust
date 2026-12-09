//! labrust: a minimal labgrid-client compatible client for the labgrid
//! coordinator (gRPC, labgrid >= 24.0). It supports listing, acquiring and
//! releasing places, power control via pdudaemon, serial console access and
//! staging files on the place's TFTP server.

mod console;
mod error;
mod net;
mod power;
mod pyfmt;
mod session;
mod stage;
mod telnet;
mod util;

#[allow(clippy::all, deprecated)]
mod pb {
    tonic::include_proto!("labgrid");
}

use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::error::CliError;
use crate::power::PowerAction;
use crate::session::{ConnectOptions, Identity, ResourcesOptions, Session};

const PROG: &str = "labrust";

#[derive(Parser)]
#[command(name = PROG, version, infer_long_args = true, about = "labgrid-client compatible client: places, power and console")]
struct Cli {
    /// coordinator HOST[:PORT] (default: value from env variable
    /// LG_COORDINATOR, otherwise 127.0.0.1:20408)
    #[arg(short = 'x', long, value_name = "ADDRESS")]
    coordinator: Option<String>,

    /// enable TLS gRPC channel (default: env variable LG_COORDINATOR_TLS)
    #[arg(long)]
    tls: bool,

    /// path to CA certificate or CA bundle for verifying the coordinator (in PEM format)
    #[arg(long, value_name = "CACERT")]
    cacert: Option<PathBuf>,

    /// place name/alias (default: value from env variable LG_PLACE)
    #[arg(short, long)]
    place: Option<String>,

    /// proxy connections via given ssh host (default: env variable LG_PROXY)
    #[arg(short = 'P', long)]
    proxy: Option<String>,

    /// more detailed output (repeat for even more)
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// list available places
    #[command(visible_alias = "p")]
    Places {
        #[arg(short, long)]
        acquired: bool,
        #[arg(short, long)]
        released: bool,
        /// sort by last changed date (oldest first)
        #[arg(long)]
        sort_last_changed: bool,
    },
    /// list available resources
    #[command(visible_alias = "r")]
    Resources {
        #[arg(short, long)]
        acquired: bool,
        #[arg(short, long)]
        exporter: Option<String>,
        /// sort by matched place's changed date (oldest first) and show place and date
        #[arg(long)]
        sort_by_matched_place_change: bool,
        /// only resources matching exporter/group/cls[/name] (wildcards allowed)
        #[arg(value_name = "MATCH")]
        pattern: Option<String>,
    },
    /// acquire a place
    #[command(visible_alias = "lock")]
    Acquire {
        /// allow missing resources for matches when locking the place
        #[arg(long)]
        allow_unmatched: bool,
    },
    /// release a place
    #[command(visible_alias = "unlock")]
    Release {
        /// release a place even if it is acquired by a different user
        #[arg(short, long)]
        kick: bool,
    },
    /// change a place's power status (pdudaemon)
    #[command(visible_alias = "pw")]
    Power {
        #[arg(value_enum)]
        action: PowerAction,
        /// wait time in seconds between off and on during cycle
        #[arg(short = 't', long)]
        delay: Option<f64>,
        /// optional resource name
        #[arg(short, long)]
        name: Option<String>,
    },
    /// connect to the console (exit with Ctrl-])
    #[command(visible_alias = "con")]
    Console {
        /// keep trying to connect if the console is unavailable
        #[arg(short = 'l', long = "loop")]
        loop_: bool,
        /// do not modify local terminal, do not send input from stdin
        #[arg(short = 'o', long)]
        listenonly: bool,
        /// optional resource name
        name: Option<String>,
        /// Log output to FILE
        #[arg(long, value_name = "FILE")]
        logfile: Option<PathBuf>,
    },
    /// copy a file to the place's TFTP server and print the path to load it from
    Stage {
        /// the file to stage
        file: PathBuf,
        /// optional RemoteTFTPProvider name
        #[arg(short, long)]
        name: Option<String>,
    },
}

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

async fn run(cli: Cli) -> Result<i32, CliError> {
    let address = cli
        .coordinator
        .clone()
        .or_else(|| env_nonempty("LG_COORDINATOR"))
        .unwrap_or_else(|| "127.0.0.1:20408".to_string());
    let tls = cli.tls
        || std::env::var("LG_COORDINATOR_TLS")
            .is_ok_and(|v| matches!(v.trim().to_lowercase().as_str(), "1" | "true"));
    let place = cli.place.clone().or_else(|| env_nonempty("LG_PLACE"));
    let proxy = cli.proxy.clone().filter(|p| !p.is_empty()).or_else(|| env_nonempty("LG_PROXY"));

    let identity = Identity {
        user: util::get_user().map_err(CliError::User)?,
        hostname: util::get_hostname().map_err(CliError::User)?,
    };
    // like labgrid-client, only these commands skip the resource list
    let subscribe_resources = !matches!(cli.command, Command::Places { .. } | Command::Release { .. });

    let session = Session::connect(ConnectOptions {
        address: &address,
        tls,
        cacert: cli.cacert.as_deref(),
        proxy: proxy.as_deref(),
        subscribe_resources,
        identity,
    })
    .await?;

    let place = place.as_deref();
    let result = match cli.command {
        Command::Places { acquired, released, sort_last_changed } => {
            session.print_places(acquired, released, sort_last_changed, cli.verbose);
            Ok(0)
        }
        Command::Resources { acquired, exporter, sort_by_matched_place_change, pattern } => {
            let opts = ResourcesOptions { acquired, exporter, sort_by_matched_place_change, pattern, verbose: cli.verbose };
            session.print_resources(&opts).map(|_| 0)
        }
        Command::Acquire { allow_unmatched } => session.acquire(place, allow_unmatched).await.map(|_| 0),
        Command::Release { kick } => session.release(place, kick).await.map(|_| 0),
        Command::Power { action, delay, name } => {
            power::power(&session, place, action, delay, name.as_deref(), proxy.as_deref())
                .await
                .map(|_| 0)
        }
        Command::Console { loop_, listenonly, name, logfile } => {
            let opts = console::ConsoleOptions { name, loop_, listenonly, logfile };
            console::console(&session, place, opts, proxy.as_deref()).await
        }
        Command::Stage { file, name } => {
            stage::stage(&session, place, &file, name.as_deref(), proxy.as_deref(), cli.verbose)
                .await
                .map(|_| 0)
        }
    };
    session.close();
    result
}

fn main() {
    let cli = Cli::parse();
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("{PROG}: error: cannot start runtime: {e}");
            std::process::exit(2);
        }
    };
    let code = match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(CliError::User(msg)) => {
            eprintln!("{PROG}: Error: {msg}");
            1
        }
        Err(CliError::Server(msg)) => {
            eprintln!("Server error: Error: {msg}");
            1
        }
        Err(CliError::Exception(line)) => {
            eprintln!("{line}");
            2
        }
    };
    let _ = std::io::Write::flush(&mut std::io::stdout());
    // exit without waiting for the blocking stdin reader thread
    std::process::exit(code);
}
