//! What a running app tells tools about itself, such as the `raio` command.
//!
//! While an app runs, its launcher serves a small HTTP API on a Unix socket of its own in the
//! user's runtime directory: `GET /app` for its process and nodes, `GET /graph` for its
//! description, and `POST /shutdown`, which shuts the app down and answers once every node
//! process has exited. A tool lists the running apps by listing the sockets; the socket of an
//! app that has ended refuses connections, and the tool removes it. Every answer is JSON with a
//! schema version, so a tool can refuse what a newer raio wrote.

use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::coordinator::{Connection, PortId};
use crate::diagram::{Diagram, DiagramNode, DiagramTask, PortKind};
use crate::node::NodeId;
use crate::time::Time;

mod client;
mod http;
mod server;

pub use client::{AppListing, RunningApp, UnansweredApp, list_apps, list_apps_in, request};
pub use server::{AppServer, NodeProcess};

/// The version of the answers of the API; a change that drops or changes a field raises it.
pub const SCHEMA: u32 = 1;
/// The variable that sets the runtime directory, instead of the default.
pub const RUNTIME_DIR: &str = "RAIO_RUNTIME_DIR";

/// The nodes of an app, their ports, tasks and reactions, and the connections between them.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Description {
    pub schema: u32,
    /// The nodes in the order of their ids, which count from 1.
    pub nodes: Vec<NodeDescription>,
    pub connections: Vec<ConnectionDescription>,
}

impl Description {
    /// Check the invariants used by the text and SVG renderers.
    pub fn validate(&self) -> io::Result<()> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidData, message);
        if self.schema != SCHEMA {
            return Err(invalid(format!(
                "description schema {} is not {SCHEMA}",
                self.schema
            )));
        }
        for (index, node) in self.nodes.iter().enumerate() {
            if node.id != index + 1 {
                return Err(invalid(format!(
                    "expected node {}, found {}",
                    index + 1,
                    node.id
                )));
            }
            for trigger in node
                .tasks
                .iter()
                .flat_map(|task| task.triggers.iter().flatten())
            {
                let kind = node.ports.get(*trigger).map(|port| port.kind);
                if !matches!(kind, Some(PortKind::Input | PortKind::Action)) {
                    return Err(invalid(format!(
                        "invalid trigger port {trigger} on node {}",
                        node.id
                    )));
                }
            }
        }
        for link in &self.connections {
            for port in [link.from, link.to] {
                let node = port
                    .node
                    .checked_sub(1)
                    .and_then(|index| self.nodes.get(index));
                if node.and_then(|node| node.ports.get(port.port)).is_none() {
                    return Err(invalid(format!(
                        "invalid port {} on node {}",
                        port.port, port.node
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct NodeDescription {
    pub id: NodeId,
    pub name: String,
    /// The ports in the order of their positions.
    pub ports: Vec<PortDescription>,
    /// The tasks and reactions in the order in which the node declares them.
    pub tasks: Vec<DiagramTask>,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct PortDescription {
    pub name: String,
    pub kind: PortKind,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
pub struct PortRef {
    pub node: NodeId,
    /// The port's position among the ports of its node.
    pub port: usize,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct ConnectionDescription {
    pub from: PortRef,
    pub to: PortRef,
    pub delay: Time,
    pub physical: bool,
}

impl From<&Diagram> for Description {
    fn from(diagram: &Diagram) -> Self {
        let nodes = (1..).zip(&diagram.nodes).map(|(id, node)| NodeDescription {
            id,
            name: node.name.clone(),
            ports: (node.ports.iter())
                .map(|(name, kind)| PortDescription {
                    name: name.clone(),
                    kind: *kind,
                })
                .collect(),
            tasks: node.tasks.clone(),
        });
        let port = |port: PortId| PortRef {
            node: port.node_id,
            port: port.port_id,
        };
        let connections = diagram.connections.iter().map(|c| ConnectionDescription {
            from: port(c.from),
            to: port(c.to),
            delay: c.delay,
            physical: c.physical,
        });
        Self {
            schema: SCHEMA,
            nodes: nodes.collect(),
            connections: connections.collect(),
        }
    }
}

impl From<&Description> for Diagram {
    fn from(description: &Description) -> Self {
        let nodes = description.nodes.iter().map(|node| DiagramNode {
            name: node.name.clone(),
            ports: (node.ports.iter())
                .map(|port| (port.name.clone(), port.kind))
                .collect(),
            tasks: node.tasks.clone(),
        });
        let port = |port: PortRef| PortId {
            node_id: port.node,
            port_id: port.port,
        };
        let connections = description.connections.iter().map(|c| Connection {
            from: port(c.from),
            to: port(c.to),
            delay: c.delay,
            physical: c.physical,
        });
        Self {
            nodes: nodes.collect(),
            connections: connections.collect(),
        }
    }
}

/// A running app, as `GET /app` answers.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct AppStatus {
    pub schema: u32,
    /// The app's id, which is unique on this machine and never reused.
    pub id: String,
    /// The process of the launcher.
    pub pid: u32,
    /// The program and its arguments, as the launcher was started.
    pub command: Vec<String>,
    /// The directory the launcher was started in.
    pub working_dir: PathBuf,
    /// When the app's nodes started, in milliseconds since the Unix epoch.
    pub started_ms: u64,
    /// Where the app's coordinator listens for its nodes.
    pub coordinator_endpoint: String,
    /// The socket that serves this API.
    pub socket_path: PathBuf,
    pub nodes: Vec<NodeStatus>,
}

/// One node of a running app.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct NodeStatus {
    pub id: NodeId,
    pub name: String,
    pub pid: u32,
    #[serde(flatten)]
    pub state: NodeState,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
#[serde(tag = "state", rename_all = "lowercase")]
pub enum NodeState {
    Running,
    /// The node's process has exited, with this code unless a signal ended it.
    Exited {
        code: Option<i32>,
    },
}

/// The runtime directory: `RAIO_RUNTIME_DIR`, else `raio` in `XDG_RUNTIME_DIR`, else
/// `raio-<uid>` in the temporary directory.
pub fn runtime_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os(RUNTIME_DIR) {
        return PathBuf::from(dir);
    }
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("raio");
    }
    std::env::temp_dir().join(format!("raio-{}", effective_uid()))
}

/// The directory of the apps' sockets in a runtime directory, which must be private to this
/// user; `create` makes it and the runtime directory if they are missing.
fn apps_dir(runtime_dir: &Path, create: bool) -> io::Result<PathBuf> {
    let root = std::path::absolute(runtime_dir)?;
    let (parent, name) = root.parent().zip(root.file_name()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "the runtime directory must name a private directory",
        )
    })?;
    let root = trusted_directory(parent, create)?.join(name);
    private_directory(&root, create)?;
    let apps = root.join("apps");
    private_directory(&apps, create)?;
    Ok(apps)
}

fn effective_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

fn untrusted(dir: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("untrusted directory {}", dir.display()),
    )
}

fn create_private_dir(dir: &Path) -> io::Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn private_directory(dir: &Path, create: bool) -> io::Result<()> {
    if create {
        create_private_dir(dir)?;
    }
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.uid() != effective_uid() || meta.mode() & 0o077 != 0 {
        return Err(untrusted(dir));
    }
    Ok(())
}

/// Resolve parent aliases such as macOS /var, then make sure the resolved path cannot be replaced
/// by other users. Sticky shared directories may contain private, user-owned entries.
fn trusted_directory(dir: &Path, create: bool) -> io::Result<PathBuf> {
    let canonical = match dir.canonicalize() {
        Ok(canonical) => canonical,
        Err(error) if error.kind() == io::ErrorKind::NotFound && create => {
            let (parent, name) = dir.parent().zip(dir.file_name()).ok_or(error)?;
            let created = trusted_directory(parent, true)?.join(name);
            private_directory(&created, true)?;
            return Ok(created);
        }
        Err(error) => return Err(error),
    };
    let uid = effective_uid();
    let ancestors: Vec<_> = canonical.ancestors().collect();
    for ancestor in ancestors.into_iter().rev() {
        let meta = fs::symlink_metadata(ancestor)?;
        if !meta.is_dir()
            || (meta.uid() != uid && meta.uid() != 0)
            || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
        {
            return Err(untrusted(ancestor));
        }
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::MS;

    pub(super) fn diagram() -> Diagram {
        let diagram_node = |name: &str, kind| DiagramNode {
            name: name.to_string(),
            ports: vec![("value".to_string(), kind)],
            tasks: vec![DiagramTask {
                name: "run".to_string(),
                triggers: None,
            }],
        };
        Diagram {
            nodes: vec![
                diagram_node("Source", PortKind::Output),
                diagram_node("Sink", PortKind::Input),
            ],
            connections: vec![Connection {
                from: PortId {
                    node_id: 1,
                    port_id: 0,
                },
                to: PortId {
                    node_id: 2,
                    port_id: 0,
                },
                delay: 5 * MS,
                physical: false,
            }],
        }
    }

    /// A private runtime directory that is removed even if the test fails.
    pub(super) fn private_runtime_dir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("raio-runtime-")
            .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    #[test]
    fn a_description_survives_json_and_gives_back_its_diagram() {
        let description = Description::from(&diagram());
        let description_json = serde_json::to_string(&description).unwrap();
        assert!(
            description_json.contains(r#""kind":"output""#),
            "{description_json}"
        );
        let read_description: Description = serde_json::from_str(&description_json).unwrap();
        assert_eq!(read_description, description);
        let redrawn_diagram = Diagram::from(&read_description);
        assert_eq!(redrawn_diagram.nodes[1].name, "Sink");
        assert_eq!(redrawn_diagram.connections[0].delay, 5 * MS);
        assert!(read_description.validate().is_ok());
    }

    #[test]
    fn a_description_with_an_invalid_reference_is_rejected() {
        let mut description = Description::from(&diagram());
        description.connections[0].to.node = 0;
        assert!(
            description
                .validate()
                .unwrap_err()
                .to_string()
                .contains("node 0")
        );
    }

    #[test]
    fn a_node_state_is_a_field_of_its_node() {
        let node_status = NodeStatus {
            id: 1,
            name: "Camera".to_string(),
            pid: 7,
            state: NodeState::Exited { code: Some(0) },
        };
        let node_json = serde_json::to_value(&node_status).unwrap();
        assert_eq!(node_json["state"], "exited");
        assert_eq!(node_json["code"], 0);
        assert_eq!(
            serde_json::from_value::<NodeStatus>(node_json).unwrap(),
            node_status
        );
    }

    #[test]
    fn a_runtime_directory_that_others_can_read_is_refused() {
        let runtime_dir = private_runtime_dir();
        fs::set_permissions(
            runtime_dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        let apps_dir_error = apps_dir(runtime_dir.path(), true).unwrap_err();
        assert_eq!(apps_dir_error.kind(), io::ErrorKind::PermissionDenied);
    }
}
