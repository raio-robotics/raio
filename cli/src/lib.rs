//! The `raio` command: inspect and control running raio apps, whether their nodes are written in
//! Rust or in Python.
//!
//! Every running app answers a small HTTP API on a Unix socket of its own in the user's runtime
//! directory ([`raio::introspect`]). The command lists the apps by listing those sockets, and asks
//! each app for what it shows; it never joins an app's connections.
//!
//! Each command is a module of [`commands`] with its own `Args` and `run`; [`output`] prints
//! tables and JSON for all of them.

mod commands;
mod output;

use std::ffi::OsString;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// An error that ends the command with a message.
type Result<T> = std::result::Result<T, String>;

/// Inspect and control running raio apps.
#[derive(Parser, Debug)]
#[command(name = "raio", version = raio::VERSION, disable_version_flag = true)]
struct Cli {
    /// Print version
    #[arg(short = 'V', short_alias = 'v', long, action = clap::ArgAction::Version)]
    version: Option<bool>,
    /// The socket of the app to ask, instead of finding apps in the runtime directory.
    #[arg(long = "endpoint", global = true, value_name = "SOCKET")]
    endpoint_socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// List the raio apps that run on this machine.
    Ps(commands::ps::Args),
    /// Show the nodes, ports, tasks and connections of a running app.
    Graph(commands::graph::Args),
    /// Shut a running app down, as ^C in its terminal would, and wait until it has ended.
    Shutdown(commands::shutdown::Args),
}

/// Run the command with these arguments, the first of which names the program; return the exit
/// status.
pub fn main(args: impl IntoIterator<Item = impl Into<OsString> + Clone>) -> i32 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(error) => {
            let _ = error.print();
            return error.exit_code();
        }
    };
    let endpoint_socket = cli.endpoint_socket.as_deref();
    let outcome = match cli.command {
        Command::Ps(args) => commands::ps::run(args, endpoint_socket),
        Command::Graph(args) => commands::graph::run(args, endpoint_socket),
        Command::Shutdown(args) => commands::shutdown::run(args, endpoint_socket),
    };
    match outcome {
        Ok(()) => 0,
        Err(message) => {
            eprintln!("raio: {message}");
            1
        }
    }
}
