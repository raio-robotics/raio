//! `raio graph`: the nodes, ports, tasks and connections of a running app, as text, JSON or a
//! diagram.

use std::path::{Path, PathBuf};

use raio::diagram::{Diagram, PortKind};
use raio::introspect::{Description, PortRef};
use raio::time::Time;

use super::select_app;
use crate::Result;
use crate::output::{print_json, write_stdout};

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// The app's id as `raio ps` lists it, the start of the id, or its process id.
    #[arg(value_name = "APP")]
    app_name: Option<String>,
    /// Print the description as JSON.
    #[arg(long = "json", conflicts_with = "svg_path")]
    is_json: bool,
    /// Draw the diagram to this SVG file.
    #[arg(short = 'o', long = "output", value_name = "OUTPUT")]
    svg_path: Option<PathBuf>,
}

pub(crate) fn run(args: Args, endpoint_socket: Option<&Path>) -> Result<()> {
    let running_app = select_app(args.app_name.as_deref(), endpoint_socket)?;
    let app_id = &running_app.app_status.id;
    let graph_json = raio::introspect::request(&running_app.socket_path, "GET", "/graph", None)
        .map_err(|request_error| {
            format!("cannot read the graph of app {app_id}: {request_error}")
        })?;
    let description: Description = serde_json::from_slice(&graph_json)
        .map_err(|json_error| format!("cannot read the app's description: {json_error}"))?;
    description
        .validate()
        .map_err(|invalid_error| format!("invalid app description: {invalid_error}"))?;
    if let Some(svg_path) = &args.svg_path {
        let svg_written = Diagram::from(&description).write(svg_path);
        return svg_written
            .map_err(|write_error| format!("cannot write {}: {write_error}", svg_path.display()));
    }
    if args.is_json {
        return print_json(&description);
    }
    write_stdout(&to_text(&description))
}

/// Each node with its ports, tasks and reactions, then the connections. The description is valid,
/// so every node and port it refers to exists.
fn to_text(description: &Description) -> String {
    let mut graph_text = String::new();
    for node in &description.nodes {
        graph_text += &format!("{} (node {})\n", node.name, node.id);
        for (port_kind, kind_label) in [
            (PortKind::Input, "input"),
            (PortKind::Output, "output"),
            (PortKind::Action, "action"),
        ] {
            for port in node.ports.iter().filter(|port| port.kind == port_kind) {
                graph_text += &format!("  {kind_label:<9}{}\n", port.name);
            }
        }
        for task in &node.tasks {
            match &task.triggers {
                None => graph_text += &format!("  task     {}\n", task.name),
                Some(trigger_ports) => {
                    let trigger_names: Vec<_> = (trigger_ports.iter())
                        .map(|&trigger_port| node.ports[trigger_port].name.as_str())
                        .collect();
                    graph_text +=
                        &format!("  reaction {} <- {}\n", task.name, trigger_names.join(", "));
                }
            }
        }
    }
    if !description.connections.is_empty() {
        graph_text += "connections\n";
    }
    let port_label = |port_ref: PortRef| {
        let node = &description.nodes[port_ref.node - 1];
        format!("{}.{}", node.name, node.ports[port_ref.port].name)
    };
    for connection in &description.connections {
        graph_text += &format!(
            "  {} -> {}",
            port_label(connection.from),
            port_label(connection.to)
        );
        if connection.delay != Time::ZERO {
            graph_text += &format!(" after {}", connection.delay);
        }
        if connection.physical {
            graph_text += " (physical)";
        }
        graph_text += "\n";
    }
    graph_text
}
