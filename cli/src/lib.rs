//! The `raio` command: inspect and control raio apps, whether their nodes are written in Rust or
//! in Python.
//!
//! It reads only what apps publish through [`raio::introspect`]: the description that an app
//! writes when asked, and the registry of running apps. It never joins an app's connections.
//!
//! Each command is a module of [`commands`] with its own `Args` and `run`; [`output`] prints
//! tables and JSON for all of them.

mod commands;
mod output;

use std::ffi::OsString;

use clap::{Parser, Subcommand};

/// An error that ends the command with a message.
type Result<T> = std::result::Result<T, String>;

/// Inspect and control raio apps.
#[derive(Parser, Debug)]
#[command(name = "raio", version = raio::VERSION, disable_version_flag = true)]
struct Cli {
    /// Print version
    #[arg(short = 'V', short_alias = 'v', long, action = clap::ArgAction::Version)]
    version: Option<bool>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// List the raio apps that run on this machine.
    Ps(commands::ps::Args),
    /// Show the nodes, ports, tasks and connections of an app.
    Graph(commands::graph::Args),
    /// Shut a running app down, as ^C in its terminal would, and wait until it has ended.
    Stop(commands::stop::Args),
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
    let outcome = match cli.command {
        Command::Ps(args) => commands::ps::run(args),
        Command::Graph(args) => commands::graph::run(args),
        Command::Stop(args) => commands::stop::run(args),
    };
    match outcome {
        Ok(()) => 0,
        Err(message) => {
            eprintln!("raio: {message}");
            1
        }
    }
}
