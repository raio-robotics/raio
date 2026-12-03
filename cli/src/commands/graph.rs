//! `raio graph`: the nodes, ports, tasks and connections of an app, as text, JSON or a diagram.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use raio::diagram::{Diagram, PortKind};
use raio::introspect::{self, Description, PortRef};
use raio::time::Time;

use super::running_app;
use crate::Result;
use crate::output::{print_json, write_stdout};

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// The process id of a running app, a Python file, or a program; arguments for the program
    /// follow `--`.
    target: String,
    /// Arguments for the program.
    #[arg(last = true)]
    args: Vec<OsString>,
    /// Print the description as JSON.
    #[arg(long, conflicts_with = "output")]
    json: bool,
    /// Draw the diagram to this SVG file.
    #[arg(short, long)]
    output: Option<PathBuf>,
}

pub(crate) fn run(args: Args) -> Result<()> {
    let description = match args.target.parse::<u32>() {
        Ok(pid) => running_app(pid)?.description,
        Err(_) => describe_program(&args.target, &args.args)?,
    };
    description
        .validate()
        .map_err(|error| format!("invalid app description: {error}"))?;
    if let Some(path) = &args.output {
        let written = Diagram::from(&description).write(path);
        return written.map_err(|e| format!("cannot write {}: {e}", path.display()));
    }
    if args.json {
        return print_json(&description);
    }
    write_stdout(&to_text(&description))
}

/// Run a program, or a Python file, with `RAIO_DESCRIBE` set, and read what it writes. The
/// program's own output goes to standard error, so it never mixes with the description.
fn describe_program(target: &str, args: &[OsString]) -> Result<Description> {
    // A program without a path is looked up on PATH; a file must exist.
    if (target.ends_with(".py") || target.contains('/')) && !Path::new(target).is_file() {
        return Err(format!("{target}: no such file"));
    }
    let mut command = if target.ends_with(".py") {
        let python = std::env::var_os("RAIO_PYTHON").unwrap_or_else(|| "python3".into());
        let mut command = Command::new(python);
        command.arg(target);
        command
    } else {
        Command::new(executable(target))
    };
    let directory = introspect::private_temp_dir("raio-graph-")
        .map_err(|error| format!("cannot create a temporary description directory: {error}"))?;
    let file = directory.path().join("description.json");
    let status = command
        .args(args)
        .env(introspect::DESCRIBE, &file)
        .stdin(Stdio::null())
        .stdout(io::stderr())
        .status()
        .map_err(|e| format!("cannot run {target}: {e}"))?;
    if !status.success() {
        let code = (status.code()).map_or_else(|| status.to_string(), |c| format!("code {c}"));
        let mut message = format!("{target} failed before running an app (exit {code})");
        if target.ends_with(".py") {
            message += "; RAIO_PYTHON names the Python that has raio-py installed";
        }
        return Err(message);
    }
    let bytes = std::fs::read(&file).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => format!("{target} ended without running an app"),
        _ => format!("cannot read the description from {target}: {error}"),
    })?;
    serde_json::from_slice(&bytes).map_err(|e| format!("cannot read the description: {e}"))
}

/// A program in the current directory is run by its path, as a shell would not.
fn executable(target: &str) -> PathBuf {
    let path = PathBuf::from(target);
    if path.components().count() == 1 && path.is_file() {
        return Path::new(".").join(path);
    }
    path
}

/// Each node with its ports, tasks and reactions, then the connections.
fn to_text(description: &Description) -> String {
    let mut out = String::new();
    for node in &description.nodes {
        out += &format!("{} (node {})\n", node.name, node.id);
        for (kind, label) in [
            (PortKind::Input, "input"),
            (PortKind::Output, "output"),
            (PortKind::Action, "action"),
        ] {
            for port in node.ports.iter().filter(|port| port.kind == kind) {
                out += &format!("  {label:<9}{}\n", port.name);
            }
        }
        for task in &node.tasks {
            match &task.triggers {
                None => out += &format!("  task     {}\n", task.name),
                Some(triggers) => {
                    let port = |&port| {
                        port_name(
                            description,
                            PortRef {
                                node: node.id,
                                port,
                            },
                        )
                    };
                    let names: Vec<_> = triggers.iter().map(port).collect();
                    out += &format!("  reaction {} <- {}\n", task.name, names.join(", "));
                }
            }
        }
    }
    if !description.connections.is_empty() {
        out += "connections\n";
    }
    for connection in &description.connections {
        let end = |port: PortRef| {
            let node = &description.nodes[port.node - 1].name;
            format!("{node}.{}", port_name(description, port))
        };
        out += &format!("  {} -> {}", end(connection.from), end(connection.to));
        if connection.delay != Time::ZERO {
            out += &format!(" after {}", connection.delay);
        }
        if connection.physical {
            out += " (physical)";
        }
        out += "\n";
    }
    out
}

/// The name of a port, or its position if no field holds it.
fn port_name(description: &Description, port: PortRef) -> String {
    let ports = &description.nodes[port.node - 1].ports;
    let named = ports.get(port.port).map(|p| p.name.clone());
    named.unwrap_or_else(|| port.port.to_string())
}
